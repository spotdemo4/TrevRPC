package trevrpc

import (
	"net"
	"net/netip"
)

// callPeer is how a client reached the server: its address, the transport of
// its connection or session and where that connection's stats come from.
type callPeer struct {
	// remoteAddr is the client address, the zero AddrPort when it is not
	// known.
	remoteAddr netip.AddrPort
	// transport is the transport of the connection or session, "" when it is
	// not known.
	transport TransportKind
	// stats reads the connection's stats, nil when the transport has none.
	stats connectionStatsSource
}

// peerStream is implemented by the server streams that know their peer.
type peerStream interface {
	trevrpcPeer() callPeer
}

// streamPeer returns the peer of the connection stream belongs to, or the
// zero callPeer when it is not known.
func streamPeer(stream rpcStream) callPeer {
	if peer, ok := stream.(peerStream); ok {
		return peer.trevrpcPeer()
	}
	return callPeer{}
}

// addrPortOf returns addr as an AddrPort, IPv4-mapped IPv6 addresses as IPv4,
// or the zero AddrPort when addr is not an IP address.
func addrPortOf(addr net.Addr) netip.AddrPort {
	var addrPort netip.AddrPort
	switch addr := addr.(type) {
	case *net.TCPAddr:
		addrPort = addr.AddrPort()
	case *net.UDPAddr:
		addrPort = addr.AddrPort()
	case nil:
	default:
		addrPort, _ = netip.ParseAddrPort(addr.String())
	}
	return unmapAddrPort(addrPort)
}

// remoteAddrOf returns the remote address of an HTTP request, as addrPortOf
// does.
func remoteAddrOf(remoteAddr string) netip.AddrPort {
	addrPort, _ := netip.ParseAddrPort(remoteAddr)
	return unmapAddrPort(addrPort)
}

func unmapAddrPort(addrPort netip.AddrPort) netip.AddrPort {
	if addrPort.Addr().Is4In6() {
		return netip.AddrPortFrom(addrPort.Addr().Unmap(), addrPort.Port())
	}
	return addrPort
}
