package trevrpc

import (
	"crypto/tls"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/quicvarint"
	"github.com/quic-go/webtransport-go"
)

const (
	defaultSessionCacheSize = 64
	defaultTokenOrigins     = 32
	defaultTokensPerOrigin  = 4

	// defaultClientUniStreams is how many unidirectional streams a server may
	// have open toward a client: the message streams of its droppable
	// responses, and their credit comes back as the client reads them.
	defaultClientUniStreams = 128
	// httpUniStreams is what HTTP/3 needs besides them: its control stream and
	// the two QPACK streams.
	httpUniStreams = 3
)

// clientQUICConfig returns the QUIC configuration for a client connection.
// A stream's receive window holds one frame, and the connection's holds
// clientReceiveStreams frames up to 16 MiB, so that a stream that fills its
// window does not hold back the other calls on the connection. Servers never
// open bidirectional streams toward clients, so those are
// disabled. Unidirectional streams are open: they carry the message streams of
// the server's droppable responses (see DeliveryDroppable). Datagrams are
// enabled so that calls can use them (see DeliveryUnreliable); a call sets a
// flow for them only when the server advertised them as well.
func clientQUICConfig(base *quic.Config, maxFrameSize int) *quic.Config {
	config := cloneQUICConfig(base)
	streamWindow := frameReceiveWindow(maxFrameSize)
	connectionWindow := clientConnectionReceiveWindow(streamWindow)
	capWindow(&config.InitialStreamReceiveWindow, streamWindow)
	capWindow(&config.MaxStreamReceiveWindow, streamWindow)
	capWindow(&config.InitialConnectionReceiveWindow, connectionWindow)
	capWindow(&config.MaxConnectionReceiveWindow, connectionWindow)
	config.MaxIncomingStreams = -1
	if config.MaxIncomingUniStreams == 0 {
		config.MaxIncomingUniStreams = defaultClientUniStreams
	}
	config.EnableDatagrams = true
	return hardenQUICConfig(config)
}

// serverQUICConfig returns the QUIC configuration for the listener. Stream and
// connection flow control are derived from the server limits so that memory per
// connection stays bounded by the configured frame and stream sizes.
func serverQUICConfig(base *quic.Config, options ServerOptions) *quic.Config {
	config := cloneQUICConfig(base)
	streamWindow := frameReceiveWindow(options.MaxFrameSize)
	connectionWindow := connectionReceiveWindow(options, streamWindow)
	capWindow(&config.InitialStreamReceiveWindow, streamWindow)
	capWindow(&config.MaxStreamReceiveWindow, streamWindow)
	capWindow(&config.InitialConnectionReceiveWindow, connectionWindow)
	capWindow(&config.MaxConnectionReceiveWindow, connectionWindow)

	maxStreams := serverStreamLimit(options)
	if config.MaxIncomingStreams <= 0 || config.MaxIncomingStreams > maxStreams {
		config.MaxIncomingStreams = maxStreams
	}

	if options.ConnectionIdleTimeout > 0 {
		if config.MaxIdleTimeout == 0 {
			config.MaxIdleTimeout = options.ConnectionIdleTimeout
		}
		if config.KeepAlivePeriod == 0 {
			config.KeepAlivePeriod = options.ConnectionIdleTimeout / 2
		}
	}

	// Native clients and WebTransport sessions send datagram messages.
	config.EnableDatagrams = true
	if options.EnableWebTransport {
		config.EnableStreamResetPartialDelivery = true
		// webtransport-go refuses connections without it: it returns the
		// credit of each stream itself once it is done with the stream.
		// Native connections on the same listener release theirs on accept.
		config.RequireStreamCreditRelease = true
	}
	// Unidirectional streams carry the message streams of droppable requests
	// on native connections and WebTransport sessions, and the control and
	// QPACK streams of HTTP/3.
	maxUniStreams := maxStreams
	if options.servesHTTP() {
		maxUniStreams += httpUniStreams
	}
	if config.MaxIncomingUniStreams <= 0 || config.MaxIncomingUniStreams > maxUniStreams {
		config.MaxIncomingUniStreams = maxUniStreams
	}
	return hardenQUICConfig(config)
}

// serverWebTransportConfig returns the session flow control a WebTransport
// session grants its peer, mirroring the QUIC connection limits.
//
// Safari needs these SETTINGS. webtransport-go sends SETTINGS_WT_MAX_SESSIONS > 1,
// which under draft-ietf-webtrans-http3-14 §5.1 enables session flow control when
// the client also sends WT_INITIAL_* values, as Safari does. Without our own WT_INITIAL_* values the client's initial stream and data
// limits default to zero and it can never open a stream.
func serverWebTransportConfig(options ServerOptions) *webtransport.Config {
	window := connectionReceiveWindow(options, frameReceiveWindow(options.MaxFrameSize))
	return &webtransport.Config{
		MaxIncomingStreams: serverStreamLimit(options),
		// Unidirectional WebTransport streams carry the message streams of
		// droppable requests.
		MaxIncomingUniStreams: serverStreamLimit(options),
		MaxIncomingData:       int64(min(window, quicvarint.Max)),
	}
}

func cloneQUICConfig(base *quic.Config) *quic.Config {
	if base == nil {
		return &quic.Config{}
	}
	return base.Clone()
}

// hardenQUICConfig applies the settings TrevRPC never lets callers override.
func hardenQUICConfig(config *quic.Config) *quic.Config {
	// 0-RTT is accepted only by listeners with ListenOptions.EarlyData, which
	// set it again, and sent only by channels with DialOptions.EarlyData,
	// which dial with quic.DialAddrEarly: replayed calls must not run.
	config.Allow0RTT = false
	if config.TokenStore == nil {
		config.TokenStore = quic.NewLRUTokenStore(defaultTokenOrigins, defaultTokensPerOrigin)
	}
	return config
}

func capWindow(value *uint64, limit uint64) {
	if *value == 0 || *value > limit {
		*value = limit
	}
}

// listenTLSConfig returns the TLS configuration that Listen serves: base, or
// the configuration of ServerOptions.DevelopmentCertificate, which excludes
// base because the hashes it publishes would not match another certificate.
func listenTLSConfig(base *tls.Config, options ServerOptions) (*tls.Config, error) {
	if options.DevelopmentCertificate == nil {
		return base, nil
	}
	if base != nil {
		return nil, InvalidArgument("ListenOptions.TLSConfig must be nil with ServerOptions.DevelopmentCertificate, which supplies the server certificate")
	}
	return options.DevelopmentCertificate.TLSConfig(), nil
}

// serverTLSConfig clones base and restricts it to the ALPN protocols the
// listener serves.
func serverTLSConfig(base *tls.Config, options ServerOptions) (*tls.Config, error) {
	if base == nil || (len(base.Certificates) == 0 && base.GetCertificate == nil && base.GetConfigForClient == nil) {
		return nil, InvalidArgument("ListenOptions.TLSConfig or ServerOptions.DevelopmentCertificate must provide a server certificate")
	}
	config := base.Clone()
	config.NextProtos = []string{ALPN}
	if options.servesHTTP() {
		config.NextProtos = append(config.NextProtos, http3.NextProtoH3)
	}
	return config, nil
}

// clientTLSConfig clones base for a TrevRPC connection to host.
func clientTLSConfig(base *tls.Config, host string) *tls.Config {
	config := &tls.Config{}
	if base != nil {
		config = base.Clone()
	}
	config.NextProtos = []string{ALPN}
	if config.ServerName == "" {
		config.ServerName = host
	}
	if config.ClientSessionCache == nil {
		config.ClientSessionCache = tls.NewLRUClientSessionCache(defaultSessionCacheSize)
	}
	return config
}
