package oteltrevrpc

import (
	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
)

// TransportKey is the key of the trevrpc.transport attribute: the transport a
// call arrived over, a trevrpc.TransportKind such as "quic" or "http2".
const TransportKey = attribute.Key("trevrpc.transport")

// transportAttributes are the attributes of each transport: network.transport,
// "quic" or "tcp", and trevrpc.transport. Built once, so that calls share them.
var transportAttributes = func() map[trevrpc.TransportKind][]attribute.KeyValue {
	attributes := make(map[trevrpc.TransportKind][]attribute.KeyValue)
	for _, kind := range []trevrpc.TransportKind{trevrpc.TransportQUIC, trevrpc.TransportHTTP3, trevrpc.TransportWebTransport} {
		attributes[kind] = []attribute.KeyValue{semconv.NetworkTransportQUIC, TransportKey.String(string(kind))}
	}
	for _, kind := range []trevrpc.TransportKind{trevrpc.TransportQMux, trevrpc.TransportHTTP2, trevrpc.TransportWebSocket} {
		attributes[kind] = []attribute.KeyValue{semconv.NetworkTransportTCP, TransportKey.String(string(kind))}
	}
	return attributes
}()
