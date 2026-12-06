package trevrpc

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"slices"
	"strconv"
	"time"

	"trev.zip/llc/trevrpc/trevrpc-go/qmux"
)

const (
	defaultTLSHandshakeTimeout = 10 * time.Second
	// http2ALPN and http1ALPN are the TLS application protocols of HTTP/2 and
	// HTTP/1.1, which carries WebSocket upgrades.
	http2ALPN = "h2"
	http1ALPN = "http/1.1"
	// acmeTLSALPN is the TLS application protocol of the ACME TLS-ALPN-01
	// challenge (RFC 8737), which a certificate authority validates over TCP
	// only.
	acmeTLSALPN = "acme-tls/1"
	// Accept failures that are not caused by closing the listener, such as
	// running out of file descriptors, are retried with backoff.
	minAcceptBackoff = 5 * time.Millisecond
	maxAcceptBackoff = time.Second
)

// listenTCP binds the TCP socket that serves clients that cannot use UDP. It
// must be called after listenQUIC.
func (l *Listener) listenTCP(addr string, options ListenOptions) (connSource, error) {
	tlsConfig, err := serverTCPTLSConfig(options.TLSConfig, l.runtime.options)
	if err != nil {
		return connSource{}, err
	}
	tcpAddr := options.TCPAddr
	if tcpAddr == "" {
		host, _, _ := net.SplitHostPort(addr)
		tcpAddr = net.JoinHostPort(host, strconv.Itoa(l.udp.LocalAddr().(*net.UDPAddr).Port))
	}
	userTimeout, err := resolveTCPUserTimeout("ListenOptions.TCPUserTimeout", options.TCPUserTimeout,
		l.runtime.options.ConnectionIdleTimeout, options.DisableTCPUserTimeout)
	if err != nil {
		return connSource{}, err
	}
	lc := tcpListenConfig(userTimeout)
	ln, err := lc.Listen(l.ctx, "tcp", tcpAddr)
	if err != nil {
		return connSource{}, err
	}
	l.tcp, l.tcpTLS = ln, tlsConfig
	l.handshakeTimeout = options.TLSHandshakeTimeout
	if l.handshakeTimeout <= 0 {
		l.handshakeTimeout = defaultTLSHandshakeTimeout
	}
	if l.runtime.options.servesHTTP() {
		l.httpTCP = newHTTPTCPServer(l, options.AltSvcPort)
	}

	return connSource{
		accept: func(ctx context.Context) (acceptedConn, error) {
			conn, err := acceptWithBackoff(ctx, ln)
			if err != nil {
				return acceptedConn{}, err
			}
			// Stamped before acceptConns registers the connection, so a
			// registered connection's accept time is in the past; tests
			// wait for the registration to start timing after it.
			accepted := time.Now()
			return acceptedConn{
				serve: func() { l.serveTCPConn(conn, accepted) },
				close: func(string) { _ = conn.Close() },
			}, nil
		},
		stop: func() error {
			err := ln.Close()
			if l.httpTCP != nil {
				l.httpTCP.shutdown(l.runtime.options.GracefulShutdownTimeout)
			}
			return err
		},
		release: func() {
			_ = ln.Close()
			if l.httpTCP != nil {
				l.httpTCP.close()
			}
		},
	}, nil
}

// acceptWithBackoff accepts the next connection, retrying failures that do
// not come from closing the listener, and gives it TCP_NOTSENT_LOWAT, as
// configureAcceptedTCP explains.
func acceptWithBackoff(ctx context.Context, ln net.Listener) (net.Conn, error) {
	backoff := minAcceptBackoff
	for {
		conn, err := ln.Accept()
		if err == nil {
			configureAcceptedTCP(conn)
			return conn, nil
		}
		if errors.Is(err, net.ErrClosed) {
			return nil, err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		backoff = min(backoff*2, maxAcceptBackoff)
	}
}

// serveTCPConn reads the PROXY header of a connection from a trusted proxy,
// completes the TLS handshake of one TCP connection and serves it on its
// negotiated ALPN until it ends. accepted is when the listener accepted it.
func (l *Listener) serveTCPConn(raw net.Conn, accepted time.Time) {
	ctx, cancel := context.WithTimeout(l.ctx, l.handshakeTimeout)
	defer cancel()
	socket := raw
	if trustedProxy(l.trustedTCPProxies, raw.RemoteAddr()) {
		proxied, err := readProxyHeaderBefore(ctx, raw)
		if err != nil {
			l.runtime.emitDiagnostic(ServerDiagnostic{
				Phase:      ServerDiagnosticProxyHeaderFailed,
				Err:        err,
				RemoteAddr: raw.RemoteAddr().String(),
			})
			_ = raw.Close()
			return
		}
		raw = proxied
	}
	conn := tls.Server(raw, l.tcpTLS)
	if err := conn.HandshakeContext(ctx); err != nil {
		l.runtime.emitDiagnostic(ServerDiagnostic{
			Phase:      ServerDiagnosticTLSHandshakeFailed,
			Message:    handshakeFailureMessage(socket, accepted),
			Err:        err,
			RemoteAddr: raw.RemoteAddr().String(),
		})
		_ = raw.Close()
		return
	}
	switch proto := conn.ConnectionState().NegotiatedProtocol; {
	case proto == QMuxALPN:
		session, err := l.openServerQMux(ctx, qmux.NewStreamConn(conn, qmuxMaxRecordSize))
		if err != nil {
			_ = conn.Close()
			return
		}
		cancel()
		l.serveQMuxSession(session, callPeer{addrPortOf(conn.RemoteAddr()), TransportQMux, tcpStatsSource(socket)}, nil)
	case l.httpTCP != nil && (proto == http2ALPN || proto == http1ALPN || proto == ""):
		cancel()
		l.httpTCP.serveConn(conn)
	default:
		// This ends an acmeTLSALPN connection too: the certificate authority
		// validates the challenge certificate the handshake presented and
		// sends nothing after it.
		_ = conn.Close()
	}
}

// serverTCPTLSConfig clones base and restricts it to the ALPN protocols the TCP
// listener serves, keeping acme-tls/1 when base lists it so that an ACME
// client's GetCertificate, such as autocert's, can answer TLS-ALPN-01
// challenges.
func serverTCPTLSConfig(base *tls.Config, options ServerOptions) (*tls.Config, error) {
	config, err := serverTLSConfig(base, options)
	if err != nil {
		return nil, err
	}
	config.NextProtos = []string{QMuxALPN}
	if options.servesHTTP2() {
		config.NextProtos = append(config.NextProtos, http2ALPN)
	}
	if options.servesHTTP1() {
		config.NextProtos = append(config.NextProtos, http1ALPN)
	}
	if slices.Contains(base.NextProtos, acmeTLSALPN) {
		config.NextProtos = append(config.NextProtos, acmeTLSALPN)
	}
	return config, nil
}
