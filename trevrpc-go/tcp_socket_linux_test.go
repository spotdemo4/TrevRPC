//go:build linux

package trevrpc

import (
	"net"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// socketUserTimeout reads TCP_USER_TIMEOUT back from conn's socket.
func socketUserTimeout(t *testing.T, conn net.Conn) time.Duration {
	t.Helper()
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	return rawUserTimeout(t, raw)
}

// rawUserTimeout reads TCP_USER_TIMEOUT back from a socket.
func rawUserTimeout(t *testing.T, raw syscall.RawConn) time.Duration {
	t.Helper()
	return time.Duration(rawTCPOption(t, raw, unix.TCP_USER_TIMEOUT)) * time.Millisecond
}

// socketNotSentLowat reads TCP_NOTSENT_LOWAT back from conn's socket.
func socketNotSentLowat(t *testing.T, conn net.Conn) int {
	t.Helper()
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	return rawTCPOption(t, raw, unix.TCP_NOTSENT_LOWAT)
}

// rawTCPOption reads an IPPROTO_TCP option back from a socket.
func rawTCPOption(t *testing.T, raw syscall.RawConn, option int) int {
	t.Helper()
	var value int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		value, sockErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, option)
	}); err != nil {
		t.Fatal(err)
	}
	if sockErr != nil {
		t.Fatal(sockErr)
	}
	return value
}

// TestTCPOptionsReachAcceptedAndDialedSockets checks that the Control function sets
// TCP_NOTSENT_LOWAT and TCP_USER_TIMEOUT on a dialed socket, and on the sockets a listener
// accepts, which inherit them, and TCP_NOTSENT_LOWAT without a user timeout too.
func TestTCPOptionsReachAcceptedAndDialedSockets(t *testing.T) {
	lc := tcpListenConfig(7 * time.Second)
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	dialer := tcpDialer(9 * time.Second)
	client, err := dialer.DialContext(t.Context(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	server, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	if got := socketUserTimeout(t, server); got != 7*time.Second {
		t.Errorf("accepted socket: TCP_USER_TIMEOUT %v, want 7s", got)
	}
	if got := socketUserTimeout(t, client); got != 9*time.Second {
		t.Errorf("dialed socket: TCP_USER_TIMEOUT %v, want 9s", got)
	}
	for name, conn := range map[string]net.Conn{"accepted": server, "dialed": client} {
		if got := socketNotSentLowat(t, conn); got != tcpNotSentLowat {
			t.Errorf("%s socket: TCP_NOTSENT_LOWAT %d, want %d", name, got, tcpNotSentLowat)
		}
	}

	// Without a user timeout, the listener keeps Go's default, MPTCP where the kernel has it, whose
	// accepted sockets don't inherit TCP_NOTSENT_LOWAT, so acceptWithBackoff sets it. Both ends get
	// it, and not TCP_USER_TIMEOUT.
	plainConfig := tcpListenConfig(0)
	plainListener, err := plainConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = plainListener.Close() }()
	plainDialer := tcpDialer(0)
	other, err := plainDialer.DialContext(t.Context(), "tcp", plainListener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	otherServer, err := acceptWithBackoff(t.Context(), plainListener)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = otherServer.Close() }()
	for name, conn := range map[string]net.Conn{"accepted": otherServer, "dialed": other} {
		if got := socketNotSentLowat(t, conn); got != tcpNotSentLowat {
			t.Errorf("%s socket without a user timeout: TCP_NOTSENT_LOWAT %d, want %d", name, got, tcpNotSentLowat)
		}
	}
	if got := socketUserTimeout(t, other); got != 0 {
		t.Errorf("dialed socket without a user timeout: TCP_USER_TIMEOUT %v, want 0", got)
	}
}

// TestListenSetsTCPUserTimeout checks that Listen sets TCP_USER_TIMEOUT on its TCP listener, whose
// accepted sockets inherit it, with the default of the connection idle timeout, and
// TCP_NOTSENT_LOWAT whatever the timeout.
func TestListenSetsTCPUserTimeout(t *testing.T) {
	pki := newTestPKI(t)
	for _, tc := range []struct {
		name      string
		configure func(*ServerOptions)
		listen    ListenOptions
		want      time.Duration
	}{
		{"the connection idle timeout by default", nil, ListenOptions{}, 30 * time.Second},
		{"an explicit value", nil, ListenOptions{TCPUserTimeout: 7 * time.Second}, 7 * time.Second},
		{"disabled", nil, ListenOptions{DisableTCPUserTimeout: true}, 0},
		{"none without an idle timeout", func(o *ServerOptions) { o.DisableConnectionIdleTimeout = true }, ListenOptions{}, 0},
	} {
		server := NewServer()
		if tc.configure != nil {
			options := server.Options()
			tc.configure(&options)
			server.SetOptions(options)
		}
		listenOptions := tc.listen
		listenOptions.TLSConfig = pki.server
		listener := serveTestListener(t, server, listenOptions)
		raw, err := listener.tcp.(*net.TCPListener).SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		if got := rawTCPOption(t, raw, unix.TCP_NOTSENT_LOWAT); got != tcpNotSentLowat {
			t.Errorf("%s: TCP_NOTSENT_LOWAT %d, want %d", tc.name, got, tcpNotSentLowat)
		}
		if tc.want == 0 {
			// Without the option the listener keeps Go's default, MPTCP where the kernel has
			// it, whose sockets don't report TCP_USER_TIMEOUT at all.
			if protocol := rawProtocol(t, raw); protocol == unix.IPPROTO_MPTCP {
				continue
			}
		} else if protocol := rawProtocol(t, raw); protocol != unix.IPPROTO_TCP {
			t.Errorf("%s: protocol %d, want TCP", tc.name, protocol)
		}
		if got := rawUserTimeout(t, raw); got != tc.want {
			t.Errorf("%s: TCP_USER_TIMEOUT %v, want %v", tc.name, got, tc.want)
		}
	}
}

// rawProtocol reads a socket's protocol: IPPROTO_TCP or IPPROTO_MPTCP.
func rawProtocol(t *testing.T, raw syscall.RawConn) int {
	t.Helper()
	var protocol int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		protocol, sockErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_PROTOCOL)
	}); err != nil {
		t.Fatal(err)
	}
	if sockErr != nil {
		t.Fatal(sockErr)
	}
	return protocol
}

// TestDialSetsTCPUserTimeout checks that Dial gives its QMux over TLS dialer TCP_USER_TIMEOUT,
// 30 seconds by default, and TCP_NOTSENT_LOWAT whatever the timeout.
func TestDialSetsTCPUserTimeout(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListener(t, pki, nil)
	for _, tc := range []struct {
		name    string
		options DialOptions
		want    time.Duration
	}{
		{"30 s by default", DialOptions{}, 30 * time.Second},
		{"an explicit value", DialOptions{TCPUserTimeout: 9 * time.Second}, 9 * time.Second},
		{"disabled", DialOptions{DisableTCPUserTimeout: true}, 0},
	} {
		options := tc.options
		options.TLSConfig = pki.client
		options.Transport = TransportTCPOnly
		channel, err := Dial(t.Context(), listener.Addr().String(), options)
		if err != nil {
			t.Fatal(err)
		}
		closeOnCleanup(t, channel)
		conn, err := channel.connector.(*qmuxConnector).dialer.DialContext(t.Context(), "tcp", listener.TCPAddr().String())
		if err != nil {
			t.Fatal(err)
		}
		if got := socketUserTimeout(t, conn); got != tc.want {
			t.Errorf("%s: TCP_USER_TIMEOUT %v, want %v", tc.name, got, tc.want)
		}
		if got := socketNotSentLowat(t, conn); got != tcpNotSentLowat {
			t.Errorf("%s: TCP_NOTSENT_LOWAT %d, want %d", tc.name, got, tcpNotSentLowat)
		}
		_ = conn.Close()
	}
}
