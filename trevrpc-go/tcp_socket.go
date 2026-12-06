package trevrpc

import (
	"net"
	"syscall"
	"time"
)

// defaultTCPUserTimeout bounds unacknowledged data on a client's TCP connection by default: the
// server's default connection idle timeout.
const defaultTCPUserTimeout = 30 * time.Second

// tcpNotSentLowat is the TCP_NOTSENT_LOWAT of every TCP socket: the most bytes the kernel holds
// that it has not sent yet before the socket stops taking writes. Without it, Linux grows the send
// buffer up to net.ipv4.tcp_wmem's maximum, 4 MiB by default, and a call that writes as fast as it
// can keeps it full, so everything the QMux scheduler (or HTTP/2's) picks next waits behind that
// much of the call's data, whatever its priority: over a 50 Mbit/s link, about 170 ms. With 16 KiB
// the order on the wire stays with the scheduler, and the bytes in flight, which do not count
// against it, keep the link busy.
const tcpNotSentLowat = 16 << 10

// tcpControl returns the net.ListenConfig or net.Dialer Control function that sets
// TCP_NOTSENT_LOWAT, where the platform has it, and TCP_USER_TIMEOUT unless userTimeout is zero.
// Sockets a TCP listener accepts inherit both.
//
// QMux restarts its idle timeout on every record sent (draft-ietf-quic-qmux-02 section 7.1), so
// keep-alives keep a session to a vanished peer open for as long as its socket takes writes. With
// TCP_USER_TIMEOUT the kernel aborts a connection whose data stays unacknowledged that long, which
// is what a vanished peer leaves behind.
func tcpControl(userTimeout time.Duration) func(network, address string, c syscall.RawConn) error {
	return func(_, _ string, c syscall.RawConn) error {
		if err := setTCPNotSentLowat(c, tcpNotSentLowat); err != nil {
			return err
		}
		if userTimeout == 0 {
			return nil
		}
		return setTCPUserTimeout(c, userTimeout)
	}
}

// tcpListenConfig is the net.ListenConfig of the TCP listener, whose sockets get tcpControl's
// options. Go listens with MPTCP by default on Linux, but MPTCP sockets refuse TCP_USER_TIMEOUT,
// and Go falls back to TCP quietly when the Control function fails; so a listener with the timeout
// asks for TCP outright, and one without keeps Go's default.
func tcpListenConfig(userTimeout time.Duration) net.ListenConfig {
	lc := net.ListenConfig{Control: tcpControl(userTimeout)}
	if userTimeout > 0 {
		lc.SetMultipathTCP(false)
	}
	return lc
}

// configureAcceptedTCP sets TCP_NOTSENT_LOWAT on a connection the TCP listener accepted. A socket
// a TCP listener accepts inherits it, but one an MPTCP listener accepts does not, even when the
// connection falls back to TCP, and a listener without a user timeout listens with MPTCP where
// the kernel has it.
func configureAcceptedTCP(conn net.Conn) {
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	if raw, err := tcp.SyscallConn(); err == nil {
		_ = setTCPNotSentLowat(raw, tcpNotSentLowat)
	}
}

// tcpDialer is the net.Dialer of QMux over TLS connections, whose sockets get tcpControl's
// options, over TCP as tcpListenConfig explains.
func tcpDialer(userTimeout time.Duration) net.Dialer {
	dialer := net.Dialer{Control: tcpControl(userTimeout)}
	if userTimeout > 0 {
		dialer.SetMultipathTCP(false)
	}
	return dialer
}

// resolveTCPUserTimeout applies the defaults of the TCPUserTimeout options: zero means fallback,
// and disabled means none.
func resolveTCPUserTimeout(name string, timeout, fallback time.Duration, disabled bool) (time.Duration, error) {
	switch {
	case timeout < 0:
		return 0, InvalidArgument(name + " must not be negative")
	case disabled:
		return 0, nil
	case timeout == 0:
		return fallback, nil
	default:
		return timeout, nil
	}
}
