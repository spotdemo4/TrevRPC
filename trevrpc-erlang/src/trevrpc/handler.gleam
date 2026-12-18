//// A server call, as its handler sees it. A handler runs in a process of
//// its own, which alone can read and write the call; the server ends it
//// when the call's deadline passes, when the client cancels it, and on
//// shutdown.

import gleam/option.{type Option}
import trevrpc/connection_stats
import trevrpc/message_options.{type MessageOptions, type SupersedeFilter}
import trevrpc/metadata.{type Metadata}
import trevrpc/schema.{type Priority}
import trevrpc/status.{type Status}
import trevrpc/transport.{type Transport}

pub type Call(request, response)

/// Reads the next request of a client-streaming or bidirectional call:
/// `None` once the client sent them all.
@external(erlang, "trevrpc_gleam_ffi", "handler_recv")
pub fn recv(call: Call(request, response)) -> Result(Option(request), Status)

/// Sends a response of a server-streaming or bidirectional call, after the
/// headers if they are waiting.
@external(erlang, "trevrpc_gleam_ffi", "handler_send")
pub fn send(
  call: Call(request, response),
  response: response,
) -> Result(Nil, Status)

/// Sends a response as `send` does, tagged with `options`, which
/// `supersede_matching` can select it by (see `message_options`). The tag
/// matters only to a response that goes on a message stream, where the
/// options' `urgency` also gives its stream an urgency of its own. Options out
/// of range, a group that is not an unsigned 64-bit integer, a layer outside
/// 0 to 255 or a negative urgency, are an `InvalidArgument` error, and
/// nothing is sent.
@external(erlang, "trevrpc_gleam_ffi", "handler_send_with")
pub fn send_with(
  call: Call(request, response),
  response: response,
  options: MessageOptions,
) -> Result(Nil, Status)

/// Sends the response headers at once, before any response.
@external(erlang, "trevrpc_gleam_ffi", "send_headers")
pub fn send_headers(
  call: Call(request, response),
  headers: Metadata,
) -> Result(Nil, Status)

/// Sets the trailing metadata the call's status carries.
@external(erlang, "trevrpc_gleam_ffi", "set_trailers")
pub fn set_trailers(call: Call(request, response), trailers: Metadata) -> Nil

/// Changes the priority of the call's response stream, for the response data
/// not sent yet, so it matters to streaming responses; it may be called any
/// number of times. The response starts with the request's priority, or else
/// the method's default. The latest change wins, between this and the
/// client's priority updates. HTTP/2 ignores it. See `schema.Priority`.
@external(erlang, "trevrpc_gleam_ffi", "set_priority")
pub fn set_priority(call: Call(request, response), priority: Priority) -> Nil

/// The priority the client gave the call: the latest the server read, the
/// one its request carries until the client sends a priority update, if
/// either carries one.
@external(erlang, "trevrpc_gleam_ffi", "request_priority")
pub fn request_priority(call: Call(request, response)) -> Option(Priority)

/// The request metadata.
@external(erlang, "trevrpc_call", "metadata")
pub fn metadata(call: Call(request, response)) -> Metadata

/// The method's path, `/package.Service/Method`.
@external(erlang, "trevrpc_call", "method")
pub fn method(call: Call(request, response)) -> String

/// How many of the requests read so far arrived as datagrams.
@external(erlang, "trevrpc_call", "datagrams_received")
pub fn datagrams_received(call: Call(request, response)) -> Int

/// How many of the requests read so far arrived on message streams, which
/// carry the messages of a `schema.Droppable` direction (and those of a
/// `schema.Unreliable` one that did not fit a datagram) on native QUIC and
/// WebTransport.
@external(erlang, "trevrpc_call", "message_streams_received")
pub fn message_streams_received(call: Call(request, response)) -> Int

/// Abandons the responses that are still being written on message streams,
/// which a newer response makes worthless, such as a fresh snapshot of state
/// or the next video frame: each message stream of the response direction
/// that has not been written to its end yet is reset (QUIC `RESET_STREAM`,
/// code 1), so the client drops its message, and does not count towards the
/// STREAM_COUNT that ends the responses. That is the responses sent while
/// the connection had no room for another stream, or no stream credit; a
/// stream the connection took, its FIN included, is not reset, even before
/// the client acknowledged it, so its message still arrives. It affects only
/// the responses `send` already put on message streams, never those sent
/// afterwards, and does nothing where the call has no message streams: on a
/// method whose responses are not `Droppable` or `Unreliable`, when the
/// client did not ask for message streams, on transports other than native
/// QUIC, and on WebTransport.
@external(erlang, "trevrpc_gleam_ffi", "handler_supersede")
pub fn supersede(call: Call(request, response)) -> Nil

/// Abandons, as `supersede` does, only the responses that a filter selects by
/// the options they were sent with (see `send_with`), such as the responses of
/// the older groups of pictures with `BeforeGroup`, or the frames that no other
/// frame needs with `FromLayer`; the others are written as if nothing
/// happened. No filter selects every response, as `supersede` does. A filter
/// out of range is an `InvalidArgument` error, and nothing is abandoned.
/// `BeforeGroup` also drops the responses of the older groups that are sent after
/// it, so tag every message of such a call: an untagged one is group 0.
@external(erlang, "trevrpc_gleam_ffi", "handler_supersede_matching")
pub fn supersede_matching(
  call: Call(request, response),
  filters: List(SupersedeFilter),
) -> Result(Nil, Status)

/// What the call travelled over, such as `transport.Quic` for native QUIC
/// and `transport.Qmux` for the TCP fallback of a client whose network
/// blocks UDP.
@external(erlang, "trevrpc_gleam_ffi", "handler_transport")
pub fn transport(call: Call(request, response)) -> Transport

/// Whether the call runs from 0-RTT early data, before the handshake of its
/// connection completed, so that anyone on the path could have replayed it,
/// from any source address. Only a call of a route that takes early data runs
/// so, on a server with `early_data` and a native QUIC connection; every
/// other call waits for the handshake and gets `False`. Do not key rate
/// limits or authorization on the client's address when this is `True`.
@external(erlang, "trevrpc_call", "early_data")
pub fn early_data(call: Call(request, response)) -> Bool

/// Reads a snapshot of the stats of the connection the call runs on: its
/// round-trip time, congestion window, and what the server sent and lost
/// (see `connection_stats.ConnectionStats`).
///
/// Over TCP a read is one getsockopt. Over QUIC it is two synchronous calls
/// to the connection's process, which also handles every packet of the
/// connection and every call on it, without a timeout, so a read waits while
/// that process is busy. Read the stats of a QUIC call on a timer, such as
/// every 100 ms or every second, rather than for every message.
@external(erlang, "trevrpc_gleam_ffi", "connection_stats")
pub fn connection_stats(
  call: Call(request, response),
) -> connection_stats.ConnectionStats
