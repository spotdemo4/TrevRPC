package trevrpc

import (
	"net"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// readTCPInfo returns the kernel's TCP_INFO for the socket raw controls, or
// false when it is closed or not a TCP socket. A kernel older than the
// struct leaves the fields it does not know zero.
func readTCPInfo(raw syscall.RawConn) (*unix.TCPInfo, bool) {
	var info *unix.TCPInfo
	var infoErr error
	if err := raw.Control(func(fd uintptr) {
		info, infoErr = unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
	}); err != nil || infoErr != nil {
		return nil, false
	}
	return info, true
}

// readConnTCPInfo returns the TCP_INFO of conn, which must be the socket
// itself, as readTCPInfo does.
func readConnTCPInfo(conn net.Conn) (*unix.TCPInfo, bool) {
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return nil, false
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return nil, false
	}
	return readTCPInfo(raw)
}

// tcpConnStats reads the stats of a TCP connection from its TCP_INFO. Reading
// a closed socket fails, so a call that outlives its connection reports
// nothing but its transport.
type tcpConnStats struct {
	raw syscall.RawConn
}

func newTCPConnStats(raw syscall.RawConn) connectionStatsSource {
	return tcpConnStats{raw}
}

func (t tcpConnStats) readConnectionStats(stats *ConnectionStats) {
	info, ok := readTCPInfo(t.raw)
	if !ok {
		return
	}
	// A connection that carries a call, or that a channel connected, has
	// finished its TLS handshake and taken RTT samples, so a zero below is a
	// field the kernel does not have:
	// tcpi_segs_out is from Linux 4.2, tcpi_min_rtt from 4.6, and
	// tcpi_bytes_sent and tcpi_bytes_retrans from 4.19.
	if info.Rtt > 0 {
		stats.smoothedRTT = time.Duration(info.Rtt) * time.Microsecond
		stats.rttVariation = time.Duration(info.Rttvar) * time.Microsecond
		stats.known |= statsSmoothedRTT | statsRTTVariation
	}
	if info.Min_rtt > 0 {
		stats.minRTT = time.Duration(info.Min_rtt) * time.Microsecond
		stats.known |= statsMinRTT
	}
	if info.Snd_cwnd > 0 && info.Snd_mss > 0 {
		stats.congestionWindow = uint64(info.Snd_cwnd) * uint64(info.Snd_mss)
		stats.known |= statsCongestionWindow
	}
	if info.Bytes_sent > 0 {
		stats.bytesSent = info.Bytes_sent
		stats.bytesLost = info.Bytes_retrans
		stats.known |= statsBytesSent | statsBytesLost
	}
	if info.Segs_out > 0 {
		stats.packetsSent = uint64(info.Segs_out)
		stats.known |= statsPacketsSent
	}
	stats.packetsLost = uint64(info.Total_retrans)
	stats.known |= statsPacketsLost
}
