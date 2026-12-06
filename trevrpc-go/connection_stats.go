package trevrpc

import (
	"net"
	"syscall"
	"time"

	"github.com/quic-go/quic-go"
)

// ConnectionStats is a snapshot of what the transport knows about a
// connection: its round-trip time, congestion window and loss, as this end
// sees them. HandlerContext.ConnectionStats reads one for the connection a
// call runs on, and Channel.ConnectionStats for the channel's current
// connection. Every runtime reports the same fields (see the wiki's
// Connection Stats section).
//
// Each field reports whether the transport knows it. Native QUIC, HTTP/3 and
// WebTransport connections report every field, read from their QUIC
// connection. The TCP fallbacks (QMux over TLS, HTTP/2 and QMux over
// WebSocket) report the kernel's TCP_INFO on Linux, which has no latest RTT
// sample, and nothing but the transport elsewhere. On a server behind a
// trusted proxy (see ListenOptions.TrustedTCPProxies and TrustedUDPProxies)
// they describe the connection from the proxy, not from the client.
type ConnectionStats struct {
	transport TransportKind
	known     connectionStatsFields

	smoothedRTT, minRTT, latestRTT, rttVariation time.Duration

	congestionWindow, bytesSent, packetsSent, bytesLost, packetsLost uint64
}

// connectionStatsFields is the set of fields a ConnectionStats knows.
type connectionStatsFields uint16

const (
	statsSmoothedRTT connectionStatsFields = 1 << iota
	statsMinRTT
	statsLatestRTT
	statsRTTVariation
	statsCongestionWindow
	statsBytesSent
	statsPacketsSent
	statsBytesLost
	statsPacketsLost
)

// Transport is the transport of the connection, the same as
// HandlerContext.Transport or Channel.Transport.
func (s ConnectionStats) Transport() TransportKind { return s.transport }

// SmoothedRTT is the smoothed round-trip time (RFC 9002, Section 5.3; on TCP,
// the kernel's srtt).
func (s ConnectionStats) SmoothedRTT() (time.Duration, bool) {
	return s.smoothedRTT, s.known&statsSmoothedRTT != 0
}

// MinRTT is the smallest round-trip time seen on the connection's path.
func (s ConnectionStats) MinRTT() (time.Duration, bool) {
	return s.minRTT, s.known&statsMinRTT != 0
}

// LatestRTT is the most recent round-trip time sample. TCP does not report
// it.
func (s ConnectionStats) LatestRTT() (time.Duration, bool) {
	return s.latestRTT, s.known&statsLatestRTT != 0
}

// RTTVariation is the variation of the round-trip time samples (RFC 9002's
// rttvar; on TCP, the kernel's rttvar).
func (s ConnectionStats) RTTVariation() (time.Duration, bool) {
	return s.rttVariation, s.known&statsRTTVariation != 0
}

// CongestionWindow is this end's congestion window toward the peer, in
// bytes: how much it may have in flight.
func (s ConnectionStats) CongestionWindow() (uint64, bool) {
	return s.congestionWindow, s.known&statsCongestionWindow != 0
}

// BytesSent is how many bytes this end has sent on the connection,
// retransmissions included: QUIC packet bytes without UDP and IP headers, or
// TCP payload bytes.
func (s ConnectionStats) BytesSent() (uint64, bool) {
	return s.bytesSent, s.known&statsBytesSent != 0
}

// PacketsSent is how many packets this end has sent on the connection,
// lost ones included: QUIC packets, or TCP segments.
func (s ConnectionStats) PacketsSent() (uint64, bool) {
	return s.packetsSent, s.known&statsPacketsSent != 0
}

// BytesLost is how many of the bytes sent were declared lost. On TCP it is
// the bytes retransmitted, which also counts spurious retransmissions. Over
// QUIC it may decrease: a packet declared lost can still arrive.
func (s ConnectionStats) BytesLost() (uint64, bool) {
	return s.bytesLost, s.known&statsBytesLost != 0
}

// PacketsLost is how many of the packets sent were declared lost. On TCP it
// is the segments retransmitted, which also counts spurious retransmissions.
// Over QUIC it may decrease: a packet declared lost can still arrive.
func (s ConnectionStats) PacketsLost() (uint64, bool) {
	return s.packetsLost, s.known&statsPacketsLost != 0
}

// connectionStatsSource reads the stats of one connection into a snapshot.
type connectionStatsSource interface {
	readConnectionStats(*ConnectionStats)
}

// ConnectionStats returns a snapshot of the stats of the connection the call
// runs on, read when it is called. It reads a few counters, or makes one
// getsockopt call over TCP, so it is cheap enough to call for every message.
// A context that NewHandlerContext built reports only its Transport.
func (c HandlerContext) ConnectionStats() ConnectionStats {
	return readConnectionStats(c.Transport, c.stats)
}

// readConnectionStats reads a snapshot of the stats of a connection over
// transport from source, which may be nil to report only the transport.
func readConnectionStats(transport TransportKind, source connectionStatsSource) ConnectionStats {
	stats := ConnectionStats{transport: transport}
	if source != nil {
		source.readConnectionStats(&stats)
	}
	return stats
}

// quicConnStats reads the stats of a QUIC connection, which native QUIC,
// HTTP/3 and WebTransport calls share.
type quicConnStats struct {
	conn *quic.Conn
}

func (q quicConnStats) readConnectionStats(stats *ConnectionStats) {
	quicStats := q.conn.ConnectionStats()
	stats.congestionWindow = quicStats.CongestionWindow
	stats.bytesSent = quicStats.BytesSent
	stats.packetsSent = quicStats.PacketsSent
	stats.bytesLost = quicStats.BytesLost
	stats.packetsLost = quicStats.PacketsLost
	stats.known |= statsCongestionWindow | statsBytesSent | statsPacketsSent | statsBytesLost | statsPacketsLost
	// The RTT estimates are zero until the first sample, which the handshake
	// takes; a server that accepted 0-RTT could see a call before it.
	if quicStats.SmoothedRTT > 0 {
		stats.smoothedRTT = quicStats.SmoothedRTT
		stats.minRTT = quicStats.MinRTT
		stats.latestRTT = quicStats.LatestRTT
		stats.rttVariation = quicStats.MeanDeviation
		stats.known |= statsSmoothedRTT | statsMinRTT | statsLatestRTT | statsRTTVariation
	}
}

// quicStatsSource returns the stats source of conn when it is a QUIC
// connection, or nil.
func quicStatsSource(conn any) connectionStatsSource {
	if conn, ok := conn.(*quic.Conn); ok {
		return quicConnStats{conn}
	}
	return nil
}

// tcpStatsSource returns the stats source of the TCP socket under conn, which
// may be wrapped in TLS or a PROXY header, or nil when it has none or the
// platform does not report TCP stats.
func tcpStatsSource(conn net.Conn) connectionStatsSource {
	for {
		if socket, ok := conn.(syscall.Conn); ok {
			raw, err := socket.SyscallConn()
			if err != nil {
				return nil
			}
			return newTCPConnStats(raw)
		}
		wrapper, ok := conn.(interface{ NetConn() net.Conn })
		if !ok {
			return nil
		}
		conn = wrapper.NetConn()
	}
}
