//// Calls on a channel. A call belongs to the process that started it,
//// which alone reads and writes it; if that process exits, the channel
//// cancels the call. A call is finished once it ends (`End` or an error)
//// or is cancelled; reading or writing it then, or from another process,
//// is an error with code `FailedPrecondition`.

import gleam/option.{type Option, None}
import trevrpc/channel.{type Channel}
import trevrpc/message_options.{type MessageOptions, type SupersedeFilter}
import trevrpc/message_timing.{type MessageTiming}
import trevrpc/metadata.{type Metadata}
import trevrpc/schema.{type Method, type Priority}
import trevrpc/status.{type Status}

/// A streaming call.
pub type Call(request, response)

pub type Options {
  Options(
    /// Milliseconds the call may take, sent to the server and enforced
    /// locally.
    timeout: Option(Int),
    /// The request metadata.
    metadata: Metadata,
    /// The most response messages the call takes; one more ends it with
    /// `ResourceExhausted`.
    max_response_messages: Option(Int),
    /// The most bytes its response messages may carry in all, decompressed;
    /// one more ends the call with `ResourceExhausted`.
    max_response_stream_body_size: Option(Int),
    /// Milliseconds the call may wait for its next response frame before it
    /// ends with `Unavailable`.
    stream_idle_timeout: Option(Int),
    /// The call's priority against the other calls on its connection, over
    /// the method's default; see `schema.Priority`.
    priority: Option(Priority),
    /// Whether the call records when each response message arrived, which
    /// `recv_timed` returns; see `message_timing.MessageTiming`. It applies
    /// only to server-streaming and bidirectional calls: a unary or
    /// client-streaming call has no timed receive, and the option has no effect
    /// on it.
    message_timing: Bool,
    /// Whether a server-streaming call takes `set_priority` changes while
    /// it runs. It holds back the end of its request stream until its
    /// response ends, to send them to the server: that keeps the request
    /// stream open, and costs the server a process that reads it. Servers
    /// of TrevRPC 1.14 and earlier wait for the end of the request stream
    /// before they run the call, so do not set it for calls to them.
    /// Client-streaming and bidirectional calls take changes without it,
    /// and unary calls have none.
    priority_updates: Bool,
  )
}

/// No timeout, no metadata, no limits on the responses, the method's
/// priority, no message timing, and no priority updates for a
/// server-streaming call.
pub fn options() -> Options {
  Options(
    timeout: None,
    metadata: metadata.new(),
    max_response_messages: None,
    max_response_stream_body_size: None,
    stream_idle_timeout: None,
    priority: None,
    message_timing: False,
    priority_updates: False,
  )
}

/// The response of a call with a single one, and its metadata.
pub type Reply(response) {
  Reply(message: response, headers: Metadata, trailers: Metadata)
}

/// What a streaming call reads: a response, or the end of the responses,
/// with the trailing metadata of the call's OK status.
pub type Received(response) {
  Message(response)
  End(trailers: Metadata)
}

@external(erlang, "trevrpc_gleam_ffi", "unary")
pub fn unary(
  channel: Channel,
  method: Method(request, response),
  request: request,
  options: Options,
) -> Result(Reply(response), Status)

/// Starts a server-streaming call; read its responses with `recv`.
@external(erlang, "trevrpc_gleam_ffi", "server_stream")
pub fn server_stream(
  channel: Channel,
  method: Method(request, response),
  request: request,
  options: Options,
) -> Result(Call(request, response), Status)

/// Starts a client-streaming call: `send` its requests, then
/// `close_and_recv` its response.
@external(erlang, "trevrpc_gleam_ffi", "client_stream")
pub fn client_stream(
  channel: Channel,
  method: Method(request, response),
  options: Options,
) -> Result(Call(request, response), Status)

@external(erlang, "trevrpc_gleam_ffi", "bidi")
pub fn bidi(
  channel: Channel,
  method: Method(request, response),
  options: Options,
) -> Result(Call(request, response), Status)

/// Why `send` did not send a request.
pub type SendError {
  /// The call ended, with this status (OK when the server finished it
  /// successfully); its responses can still be read.
  Ended(Status)
  /// The channel's validator rejected the request, with this status,
  /// normally `InvalidArgument` with the violations `violations.from_status`
  /// reads: it was not sent, and the call goes on. See `trevrpc/validator`.
  Invalid(Status)
}

/// Sends a request.
@external(erlang, "trevrpc_gleam_ffi", "send")
pub fn send(
  call: Call(request, response),
  request: request,
) -> Result(Nil, SendError)

/// Sends a request as `send` does, tagged with `options`, which
/// `supersede_matching` can select it by (see `message_options`). The tag
/// matters only to a request that goes on a message stream, where the
/// options' `urgency` also gives its stream an urgency of its own. Options out
/// of range, a group that is not an unsigned 64-bit integer, a layer outside
/// 0 to 255 or a negative urgency, are an `Invalid` error with an
/// `InvalidArgument` status, and nothing is sent.
@external(erlang, "trevrpc_gleam_ffi", "send_with")
pub fn send_with(
  call: Call(request, response),
  request: request,
  options: MessageOptions,
) -> Result(Nil, SendError)

/// Ends the requests.
@external(erlang, "trevrpc_gleam_ffi", "close_send")
pub fn close_send(call: Call(request, response)) -> Result(Nil, Status)

/// Reads the next response, or the end of the call.
@external(erlang, "trevrpc_gleam_ffi", "recv")
pub fn recv(call: Call(request, response)) -> Result(Received(response), Status)

/// Reads the next response, or the end of the call, as `recv` does, with when
/// the response arrived: `Some` for a message of a call started with
/// `message_timing: True`, `None` for every other message, and for the end of
/// the call.
@external(erlang, "trevrpc_gleam_ffi", "recv_timed")
pub fn recv_timed(
  call: Call(request, response),
) -> Result(#(Received(response), Option(MessageTiming)), Status)

/// Reads the next response, or the end of the call, as `recv_timed` does, but
/// waits for it at most `within` milliseconds: `Ok(None)` means none arrived
/// in time, and the call goes on. The call's timeout still ends it.
@external(erlang, "trevrpc_gleam_ffi", "recv_timed_within")
pub fn recv_timed_within(
  call: Call(request, response),
  within milliseconds: Int,
) -> Result(Option(#(Received(response), Option(MessageTiming))), Status)

/// Reads the next response, or the end of the call, as `recv` does, but
/// waits for it at most `within` milliseconds: `Ok(None)` means none arrived
/// in time, and the call goes on. The call's timeout still ends it.
@external(erlang, "trevrpc_gleam_ffi", "recv_within")
pub fn recv_within(
  call: Call(request, response),
  within milliseconds: Int,
) -> Result(Option(Received(response)), Status)

/// Ends the requests of a client-streaming call and reads its response.
@external(erlang, "trevrpc_gleam_ffi", "close_and_recv")
pub fn close_and_recv(call: Call(request, response)) -> Result(response, Status)

/// The response headers, reading as far as needed.
@external(erlang, "trevrpc_gleam_ffi", "headers")
pub fn headers(call: Call(request, response)) -> Result(Metadata, Status)

/// Abandons the requests that are still being written on message streams,
/// which a newer request makes worthless, such as a fresh snapshot of state
/// or the next video frame: each message stream of the request direction
/// that has not been written to its end yet is reset (QUIC `RESET_STREAM`,
/// code 1), so the server drops its message, and does not count towards the
/// STREAM_COUNT that ends the requests. That is the requests `send` handed
/// over while the connection had no room for another stream, or no stream
/// credit; a stream the connection took, its FIN included, is not reset, even
/// before the server acknowledged it, so its message still arrives. It
/// affects only the requests already put on message streams, never those sent
/// afterwards, and does nothing where the call has no message streams: when
/// the method's requests are not `Droppable` or `Unreliable`, before the
/// server's ANSWER accepted them, on connections other than native QUIC, and
/// on servers without them. A call that does not stream requests, or is
/// finished, returns an error.
@external(erlang, "trevrpc_gleam_ffi", "supersede")
pub fn supersede(call: Call(request, response)) -> Result(Nil, Status)

/// Abandons, as `supersede` does, only the requests that a filter selects by
/// the options they were sent with (see `send_with`), such as the requests of
/// the older groups of pictures with `BeforeGroup`, or the frames that no
/// other frame needs with `FromLayer`; the others are written as if nothing
/// happened. No filter selects every request, as `supersede` does. A filter
/// out of range is an `InvalidArgument` error, and nothing is abandoned.
/// `BeforeGroup` also drops the requests of the older groups that are sent after
/// it, so tag every message of such a call: an untagged one is group 0.
@external(erlang, "trevrpc_gleam_ffi", "supersede_matching")
pub fn supersede_matching(
  call: Call(request, response),
  filters: List(SupersedeFilter),
) -> Result(Nil, Status)

/// Changes the priority of the running call, which `Options.priority` or
/// the method's default set when it started; see `schema.Priority`. The
/// call's own streams take it at once, and the server, which schedules the
/// response by it, from when it reads it, in order with the requests. The
/// latest change wins. A server-streaming call started with
/// `Options.priority_updates` can be changed until its response ends, and a
/// client-streaming or bidirectional one until `close_send`; afterwards, and
/// for a server-streaming call without the option, it does nothing. It never waits for the
/// connection. Calling it from a process other than the call's is an error.
@external(erlang, "trevrpc_gleam_ffi", "client_set_priority")
pub fn set_priority(
  call: Call(request, response),
  priority: Priority,
) -> Result(Nil, Status)

/// Cancels the call.
@external(erlang, "trevrpc_gleam_ffi", "cancel")
pub fn cancel(call: Call(request, response)) -> Nil
