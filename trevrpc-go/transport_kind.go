package trevrpc

// TransportKind identifies the transport a connection or call is carried
// over. Its values are the names every TrevRPC runtime uses for them. A
// Channel connects over TransportQUIC or TransportQMux; a server serves
// calls over all six.
type TransportKind string

const (
	// TransportQUIC is native TrevRPC over QUIC (ALPN trevrpc/1).
	TransportQUIC TransportKind = "quic"
	// TransportQMux is native TrevRPC over QMux over TLS (ALPN qmux-02.trevrpc-1).
	TransportQMux TransportKind = "qmux"
	// TransportHTTP3 is the HTTP mapping (POST to HTTPPath) over HTTP/3.
	TransportHTTP3 TransportKind = "http3"
	// TransportHTTP2 is the HTTP mapping (POST to HTTPPath) over HTTP/2.
	TransportHTTP2 TransportKind = "http2"
	// TransportWebTransport is a browser session over WebTransport over
	// HTTP/3.
	TransportWebTransport TransportKind = "webtransport"
	// TransportWebSocket is a browser session over QMux over WebSocket.
	TransportWebSocket TransportKind = "websocket"
)

// TCPFallback reports whether k is one of the transports over TCP that stand
// in for a QUIC one where UDP is blocked: QMux over TLS, HTTP/2 or QMux over
// WebSocket. It is false for the transports over QUIC and for "".
func (k TransportKind) TCPFallback() bool {
	switch k {
	case TransportQMux, TransportHTTP2, TransportWebSocket:
		return true
	default:
		return false
	}
}
