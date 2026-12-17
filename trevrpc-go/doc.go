// Package trevrpc implements the TrevRPC runtime: an RPC framework like gRPC
// that carries calls over QUIC, with HTTP/3, WebTransport, and TCP fallbacks.
//
// Clients connect with [Dial] and use a [Channel] with generated service
// stubs. Servers register services on a [Server] and serve them with
// [Listen]. Failed calls carry a [Status].
//
// A method can choose how the messages of its streams travel in its schema, or
// with [WithDelivery] and [RouteDelivery]; see [Delivery]. The messages of an
// unreliable direction then travel as QUIC or WebTransport datagrams, and may be
// lost or reordered, and those of a droppable direction on a unidirectional
// stream of their own that [SupersedeResponses] and the SupersedeRequests
// method of client calls can abandon once a newer message makes them stale.
//
// Messages can be compressed with zstd: per message with dictionaries both
// peers hold ([Compression]), per message without a dictionary, which a method
// allows in its schema or with [WithPlainCompression] and
// [RoutePlainCompression] (see [PlainCompression]), and on long streams with
// one context per direction of a call, which a method allows in its schema or
// with [WithStreamCompression] and [RouteStreamCompression]; see
// [StreamCompression]. Those long streams also encode messages field by field
// against the direction's earlier ones, which [DialOptions] and
// [ServerOptions] can turn off with DisableFieldCompression.
package trevrpc
