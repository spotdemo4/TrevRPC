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
    /// Whether the requests and responses of a streaming direction may
    /// travel as datagrams.
    unreliable_requests: Bool,
    unreliable_responses: Bool,
    /// The default priority of the method's calls, which a call's own
    /// overrides, and of its responses, for calls whose request carries none.
    priority: Option(Priority),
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
    unreliable_requests: False,
    unreliable_responses: False,
    priority: None,
  )
}
