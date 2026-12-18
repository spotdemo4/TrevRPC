//// What a method is: its path, how its messages are encoded, and what its
//// schema options allow. Code that protoc-gen-trevrpc-gleam generates
//// describes every method this way, for its client functions and routes.

import gleam/option.{type Option, None}

/// How the messages of one type are encoded and decoded. A message that
/// cannot be decoded is `Error(Nil)`.
pub type Codec(a) {
  Codec(encode: fn(a) -> BitArray, decode: fn(BitArray) -> Result(a, Nil))
}

/// How a direction's messages may be compressed without a dictionary: not
/// at all, each on its own, or with a context per call, for a direction
/// that streams.
pub type Compression {
  NoCompression
  MessageCompression
  StreamCompression
}

/// How a streaming direction's messages travel, as the method's
/// `trevrpc.method` options say: in order on the call's stream, each on a
/// unidirectional stream of its own, or in a datagram when it fits. A
/// `Droppable` or `Unreliable` direction is never stream-compressed; its
/// messages compress one by one. A `Droppable` direction sends every message
/// on a message stream of its own, which `handler.supersede` and
/// `client.supersede` can abandon once it is stale (all of them, or those a
/// tag selects, see `message_options`), and an `Unreliable` one
/// sends in datagrams, and on message streams what does not fit one.
/// Message streams, like datagrams, exist on native QUIC only (and the
/// server receives them on WebTransport): elsewhere the messages stay in
/// order on the call's stream. A setting for a direction that does not
/// stream has no effect.
pub type Delivery {
  Reliable
  Droppable
  Unreliable
}

/// How a call ranks against the other calls on its connection, with the
/// meaning of RFC 9218's urgency and incremental parameters. Urgency runs
/// from 0, most urgent, to 7, least urgent; values outside that count as the
/// nearest of them. An incremental call shares bandwidth with the other
/// incremental calls of its urgency, while one that is not goes ahead of
/// them, one call at a time. A call without a priority ranks as urgency 3,
/// incremental.
///
/// The client schedules its request stream by it, and the server its
/// response stream. Priority is advisory: it orders the data a sender has
/// queued, and never holds data back while the connection has room.
pub type Priority {
  Priority(urgency: Int, incremental: Bool)
}

pub type Method(request, response) {
  Method(
    /// `/package.Service/Method`.
    path: String,
    request: Codec(request),
    response: Codec(response),
    /// The protobuf full names of the messages, which pick their
    /// compression dictionaries; empty for none.
    request_type: String,
    response_type: String,
    request_compression: Compression,
    response_compression: Compression,
    /// How the requests and responses of a streaming direction travel.
    request_delivery: Delivery,
    response_delivery: Delivery,
    /// The default priority of the method's calls, which a call's own
    /// overrides, and of its responses, for calls whose request carries none.
    priority: Option(Priority),
    /// Whether the method's calls may run from 0-RTT early data, which can
    /// be replayed: the method's `early_data` option. A channel with
    /// `early_data` sends them early on a resumed connection, and a server
    /// with `early_data` runs them as they arrive; only unary and
    /// server-streaming methods can take it.
    early_data: Bool,
  )
}

/// A method whose messages are bytes, with no schema options.
pub fn raw(path: String) -> Method(BitArray, BitArray) {
  let codec = Codec(encode: fn(bytes) { bytes }, decode: Ok)
  Method(
    path:,
    request: codec,
    response: codec,
    request_type: "",
    response_type: "",
    request_compression: NoCompression,
    response_compression: NoCompression,
    request_delivery: Reliable,
    response_delivery: Reliable,
    priority: None,
    early_data: False,
  )
}
