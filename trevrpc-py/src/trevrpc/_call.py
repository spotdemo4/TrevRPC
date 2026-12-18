"""Calls: the request and response streams of one RPC on one transport stream."""

from __future__ import annotations

import asyncio
import contextlib
import math
from collections import deque
from collections.abc import AsyncIterable, AsyncIterator, Callable, Iterable
from dataclasses import dataclass, replace
from types import TracebackType
from typing import TYPE_CHECKING, Any, Protocol, Self, TypedDict, override

from protobuf import Message

from ._arrival import Arrival, MessageTiming, timing
from ._compression import CallCompression, Compression, StreamBudget
from ._connection_metadata import CallConnectionMetadata, ConnectionMetadataSource
from ._datagram import HELD_BYTES, HELD_MESSAGES, DatagramFlow
from ._frames import FrameType, encode_frame
from ._message_flow import MessageStreamIntake, MessageStreamSender, PendingMessage
from ._message_options import UNTAGGED, MessageOptions, SupersedeFilter, message_options
from ._metadata import Metadata, MetadataInput, normalize_metadata, validate_metadata
from ._method import Delivery, Method, MethodKind, Priority
from ._priority_update import PriorityUpdates
from ._status import Code, TrevRpcError
from ._validator import MessageValidator
from ._varint import decode_varint
from ._wire import (
    RpcAnswer,
    RpcHeaders,
    RpcPriority,
    RpcRequest,
    RpcStatus,
    StreamCompression,
    WireError,
)

if TYPE_CHECKING:
    from ._stream import Stream

_MAX_TIMEOUT_NANOS = (1 << 64) - 1

_READ_AHEAD_MESSAGES = 32
_READ_AHEAD_BYTES = 1024 * 1024
"""A streaming call reads at most this far ahead of its caller, plus one message."""


class CallOptions(TypedDict, total=False):
    """Options of one call, passed to a generated client's methods as keyword arguments."""

    timeout: float
    """Deadline for the whole call in seconds, from its start to its final status."""
    metadata: MetadataInput
    """Request metadata. Keys are lowercased; the `trevrpc-` prefix is reserved."""
    max_frame_size: int
    """Largest frame accepted or sent, in bytes: from 1 up to the channel's `max_frame_size`, which
    is the default (4 MiB). The channel's sizes the connection's receive windows, so a larger value
    raises `INVALID_ARGUMENT`."""
    on_response_headers: Callable[[Metadata], None]
    """Called with the response headers, empty when the server sent none, as soon as they, the
    first message or the final status arrive. A callback that raises fails the call."""
    on_response_metadata: Callable[[Metadata], None]
    """Called with the trailing metadata of a successful call's final status, before its result is
    returned or its responses end. A failed call reports its metadata on the `TrevRpcError`."""
    priority: Priority
    """The call's priority (see `Priority`), over its method's default. A priority whose urgency is
    not a non-negative integer, or whose incremental is not a bool, raises `INVALID_ARGUMENT`."""
    priority_updates: bool
    """Lets a server-streaming call change its priority while it runs, with `set_priority()`. The
    call holds its request side open for the changes until the response ends, instead of ending it
    with the request message, which costs an open stream and, on the server, a reader for the rest
    of the request. Servers of TrevRPC 1.14 and earlier wait for the end of the request before they
    run the call, so a call with this option stalls there until their request timeout: leave it off
    against them. Client-streaming and bidirectional calls can change their priority without it,
    until they close their requests, and unary calls cannot."""
    message_timing: bool
    """Records when each response message arrived, which `recv_timed()` and `timed()` return with
    it (see `MessageTiming`). It reads the event loop's clock once per read of the transport that
    brings bytes of the call, which a call that does not use the times need not pay for. It has no
    effect on unary and client-streaming calls, which have no timed receive."""


@dataclass(frozen=True, slots=True)
class Status:
    """A call's final OK status."""

    code: Code
    message: str
    metadata: Metadata


class StreamOpener(Protocol):
    """What a call needs of a channel."""

    max_frame_size: int
    compression: Compression
    stream_budget: StreamBudget | None
    connection_metadata: ConnectionMetadataSource
    validator: MessageValidator | None

    async def open_stream(
        self, max_frame_size: int, priority: RpcPriority | None = None, *, early: bool = False
    ) -> Stream: ...


def _sends_early(method: Method[Message, Message], held: bool = False) -> bool:
    """Whether a call of `method` may go as 0-RTT early data, which anyone on the path can replay:
    its method takes early data, and it is a unary or server-streaming call whose request is
    complete when it is sent, without datagram messages or message streams, which need the
    handshake, and without priority updates (`held`)."""
    return (
        method.early_data
        and method.kind in (MethodKind.UNARY, MethodKind.SERVER_STREAMING)
        and method.request_delivery is Delivery.RELIABLE
        and method.response_delivery is Delivery.RELIABLE
        and not held
    )


def _priority(method: Method[Message, Message], options: CallOptions) -> RpcPriority | None:
    """The priority the call's REQUEST carries: its own, or else its method's."""
    priority = options.get("priority", method.priority)
    if priority is None:
        return None
    return _wire_priority(priority)


def _wire_priority(priority: Priority) -> RpcPriority:
    """A priority as the wire carries it, its urgency clamped to 7. Raises `INVALID_ARGUMENT` for
    an urgency that is not a non-negative integer, or an incremental that is not a bool."""
    urgency = getattr(priority, "urgency", None)
    incremental = getattr(priority, "incremental", None)
    if type(urgency) is not int or urgency < 0:
        raise TrevRpcError(Code.INVALID_ARGUMENT, "priority urgency must be an integer from 0 to 7")
    if type(incremental) is not bool:
        raise TrevRpcError(Code.INVALID_ARGUMENT, "priority incremental must be a bool")
    return RpcPriority(min(urgency, 7), incremental)


def _prepare(
    method: Method[Message, Message], options: CallOptions
) -> tuple[RpcRequest, float | None]:
    """The call's REQUEST, before its negotiation fields, and its deadline (on the event loop's
    clock)."""
    metadata = normalize_metadata(options.get("metadata"))
    timeout = options.get("timeout")
    timeout_nanos = 0
    deadline = None
    if timeout is not None:
        if not (timeout >= 0 and math.isfinite(timeout)):
            raise TrevRpcError(
                Code.INVALID_ARGUMENT, "RPC timeout must be a non-negative finite number of seconds"
            )
        timeout_nanos = max(1, math.ceil(timeout * 1e9))
        if timeout_nanos > _MAX_TIMEOUT_NANOS:
            raise TrevRpcError(
                Code.INVALID_ARGUMENT, "RPC timeout does not fit in 64-bit nanoseconds"
            )
        deadline = asyncio.get_running_loop().time() + timeout
    request = RpcRequest(
        method.path, metadata, method.kind, timeout_nanos, priority=_priority(method, options)
    )
    return request, deadline


def _negotiate(
    channel: StreamOpener,
    stream: Stream,
    method: Method[Message, Message],
    request: RpcRequest,
    metadata: CallConnectionMetadata,
    flow: DatagramFlow | None = None,
) -> tuple[CallCompression, RpcRequest]:
    """The call's compression on the stream's connection, and its REQUEST with the negotiation
    fields, its connection metadata, its flow and whether the flow takes message streams."""
    compression = CallCompression(
        channel.compression,
        stream.compression,
        channel.stream_budget,
        method,
        datagrams=flow is not None,
        max_frame_size=channel.max_frame_size,
    )
    request = replace(
        request,
        accept_dictionaries=compression.accept_dictionaries,
        dictionary_query=compression.dictionary_query,
        stream_compression=compression.stream_compression,
        field_compression=compression.field_compression,
        datagram_flow=flow.id if flow is not None else 0,
        message_streams=flow is not None and stream.connection.message_streams,
        connection_metadata=metadata.prepare(stream.connection.connection_metadata),
    )
    return compression, request


def _request_frame(request: RpcRequest) -> bytes:
    return encode_frame(FrameType.REQUEST, request.encode())


def _frame_limit(channel: StreamOpener, options: CallOptions) -> int:
    """The call's frame size limit. It cannot exceed the channel's, which sizes the connection's
    stream receive windows: a larger frame could never arrive in full."""
    limit = options.get("max_frame_size")
    if limit is None:
        return channel.max_frame_size
    if not 0 < limit <= channel.max_frame_size:
        raise TrevRpcError(
            Code.INVALID_ARGUMENT,
            f"max_frame_size must be between 1 and the channel's {channel.max_frame_size} bytes",
        )
    return limit


def _serialize(message: Message, max_frame_size: int, validator: MessageValidator | None) -> bytes:
    """A request message's bytes, which its frame then carries, compressed or not, once
    `validator`, if any, found it valid."""
    if validator is not None:
        validator.validate(message)
    try:
        payload = message.to_binary()
    except Exception as error:
        raise TrevRpcError(
            Code.INVALID_ARGUMENT, f"failed to encode request message: {error}"
        ) from error
    if len(payload) > max_frame_size:
        raise TrevRpcError(
            Code.RESOURCE_EXHAUSTED,
            f"request message of {len(payload)} bytes exceeds the {max_frame_size}-byte limit",
        )
    return payload


def _deadline_exceeded() -> TrevRpcError:
    return TrevRpcError(Code.DEADLINE_EXCEEDED, "deadline exceeded")


def _cancelled() -> TrevRpcError:
    return TrevRpcError(Code.CANCELLED, "call cancelled")


def _count(payload: bytes, name: str) -> int:
    """The count a DATAGRAM_COUNT or STREAM_COUNT frame carries: exactly one varint."""
    count = decode_varint(payload, 0)
    if count is None or count[1] != len(payload):
        raise TrevRpcError(Code.INTERNAL, f"malformed {name}")
    return count[0]


class _Response:
    """The response stream's grammar:
    `[ANSWER] [HEADERS] MESSAGE* [DATAGRAM_COUNT] [STREAM_COUNT] STATUS`."""

    __slots__ = (
        "_answered",
        "_compression",
        "_counted",
        "_kind",
        "_max_size",
        "_metadata",
        "_on_headers",
        "_on_metadata",
        "_seen",
        "_stream_counted",
        "answer",
        "datagram_count",
        "headers",
        "messages",
        "status",
        "stream_count",
    )

    def __init__(
        self,
        kind: MethodKind,
        options: CallOptions,
        compression: CallCompression,
        max_size: int,
        metadata: CallConnectionMetadata,
    ) -> None:
        self._kind = kind
        self._compression = compression
        self._metadata = metadata
        self._max_size = max_size
        self.answer: RpcAnswer | None = None
        self.datagram_count = 0
        """The datagrams the server sent, from DATAGRAM_COUNT."""
        self.stream_count = 0
        """The message streams the server ended, from STREAM_COUNT."""
        self._on_headers = options.get("on_response_headers")
        self._on_metadata = options.get("on_response_metadata")
        self._seen = False
        self._answered = False
        self._counted = False
        self._stream_counted = False
        self.headers: Metadata | None = None
        self.messages = 0
        self.status: RpcStatus | None = None

    def handle(self, frame_type: int, payload: bytes) -> bytes | None:
        """Takes one known frame; returns a message's payload, decompressed. Raises an `INTERNAL`
        `TrevRpcError` for a frame the grammar does not allow."""
        if self.status is not None:
            raise TrevRpcError(Code.INTERNAL, f"frame of type {frame_type} after STATUS")
        try:
            match frame_type:
                case (
                    FrameType.MESSAGE
                    | FrameType.ZSTD_MESSAGE
                    | FrameType.ZSTD_STREAM_MESSAGE
                    | FrameType.FIELD_MESSAGE
                    | FrameType.ZSTD_FIELD_MESSAGE
                ):
                    if self._stream_counted:
                        raise TrevRpcError(Code.INTERNAL, "MESSAGE after STREAM_COUNT")
                    if self._counted:
                        raise TrevRpcError(Code.INTERNAL, "MESSAGE after DATAGRAM_COUNT")
                    self._set_headers({})
                    self.messages += 1
                    if self.messages > 1 and self._kind in (
                        MethodKind.UNARY,
                        MethodKind.CLIENT_STREAMING,
                    ):
                        raise TrevRpcError(Code.INTERNAL, "more than one response message")
                    self._seen = True
                    return self._compression.decode(frame_type, payload, self._max_size)
                case FrameType.STATUS:
                    status = RpcStatus.decode(payload)
                    validate_metadata(status.metadata, Code.INTERNAL)
                    self._set_headers({})
                    self.status = status
                case FrameType.HEADERS:
                    if self._stream_counted:
                        raise TrevRpcError(Code.INTERNAL, "HEADERS after STREAM_COUNT")
                    if self._counted:
                        raise TrevRpcError(Code.INTERNAL, "HEADERS after DATAGRAM_COUNT")
                    if self.headers is not None:
                        raise TrevRpcError(Code.INTERNAL, "HEADERS after a message or HEADERS")
                    headers = RpcHeaders.decode(payload)
                    validate_metadata(headers.metadata, Code.INTERNAL)
                    self._seen = True
                    self._set_headers(headers.metadata)
                case FrameType.ANSWER:
                    if self._seen or self._answered:
                        raise TrevRpcError(Code.INTERNAL, "ANSWER after another frame")
                    answer = RpcAnswer.decode(payload)
                    self._answered = True
                    self.answer = answer
                    self._compression.learn(answer)
                    self._metadata.learn(answer)
                case FrameType.DATAGRAM_COUNT:
                    if self._stream_counted:
                        raise TrevRpcError(Code.INTERNAL, "DATAGRAM_COUNT after STREAM_COUNT")
                    if self._counted:
                        raise TrevRpcError(Code.INTERNAL, "second DATAGRAM_COUNT")
                    self.datagram_count = _count(payload, "DATAGRAM_COUNT")
                    self._counted = True
                    self._seen = True
                case FrameType.STREAM_COUNT:
                    if self._stream_counted:
                        raise TrevRpcError(Code.INTERNAL, "second STREAM_COUNT")
                    self.stream_count = _count(payload, "STREAM_COUNT")
                    self._stream_counted = True
                    self._seen = True
                case _:
                    raise TrevRpcError(Code.INTERNAL, f"frame of type {frame_type} on a response")
        except WireError as error:
            raise TrevRpcError(
                Code.INTERNAL, f"malformed frame of type {frame_type}: {error}"
            ) from error
        return None

    def _set_headers(self, headers: Metadata) -> None:
        if self.headers is None:
            self.headers = headers
            if self._on_headers is not None:
                self._on_headers(headers)

    def outcome(self) -> Status:
        """The call's OK status, or raises its error, once STATUS arrived."""
        status = self.status
        assert status is not None
        if status.code != Code.OK:
            raise TrevRpcError(status.code, status.message, status.metadata, status.details)
        if self._kind in (MethodKind.UNARY, MethodKind.CLIENT_STREAMING) and self.messages != 1:
            raise TrevRpcError(Code.INTERNAL, "OK status without a response message")
        if self._on_metadata is not None:
            self._on_metadata(status.metadata)
        return Status(Code.OK, status.message, status.metadata)


def _call_error(error: BaseException) -> TrevRpcError:
    """The call's error for an exception that ended a step of it."""
    if isinstance(error, TrevRpcError):
        return error
    if isinstance(error, asyncio.CancelledError):
        return _cancelled()
    return TrevRpcError.wrap(error)


def _refused(frame_type: int, payload: bytes) -> bool:
    """Whether the first frame of an optimistic call's response refuses it."""
    if frame_type != FrameType.STATUS:
        return False
    try:
        return RpcStatus.decode(payload).refused_stream_compression
    except WireError:
        return False


def _check_optimistic_answer(frame_type: int, payload: bytes) -> None:
    """An optimistic call's response starts with a STATUS, or an ANSWER accepting it."""
    if frame_type == FrameType.STATUS:
        return
    if frame_type == FrameType.ANSWER:
        try:
            if RpcAnswer.decode(payload).stream_compression:
                return
        except WireError:
            pass
    raise TrevRpcError(
        Code.INTERNAL,
        f"response to an optimistic call started with a frame of type {frame_type}, "
        "not an ANSWER accepting it",
    )


def _decode[T: Message](message_type: type[T], payload: bytes) -> T:
    try:
        return message_type.from_binary(payload)
    except Exception as error:
        raise TrevRpcError(Code.INTERNAL, f"failed to decode response message: {error}") from error


async def unary_call[Req: Message, Resp: Message](
    channel: StreamOpener, method: Method[Req, Resp], request: Req, options: CallOptions
) -> Resp:
    """Sends one request and returns the response."""
    base, deadline = _prepare(method, options)
    max_frame_size = _frame_limit(channel, options)
    payload = _serialize(request, max_frame_size, channel.validator)
    metadata = CallConnectionMetadata(channel.connection_metadata)
    stream: Stream | None = None
    compression: CallCompression | None = None
    try:
        async with asyncio.timeout_at(deadline):
            stream = await channel.open_stream(
                max_frame_size, base.priority, early=_sends_early(method)
            )
            compression, full = _negotiate(channel, stream, method, base, metadata)
            frame = _request_frame(full) + compression.encode(payload)
            try:
                await stream.write(frame, end=True)
            except TrevRpcError:
                # A server that ends the call early stops the request after its STATUS, which
                # the response then reports.
                if not stream.stopped_by_peer:
                    raise
            response = _Response(method.kind, options, compression, max_frame_size, metadata)
            payload = b""
            while response.status is None:
                received = await stream.read_frame()
                if received is None:
                    raise TrevRpcError(Code.INTERNAL, "response stream ended before STATUS")
                message = response.handle(*received)
                if message is not None:
                    payload = message
            stream.detach()
            response.outcome()
            return _decode(method.response, payload)
    except TimeoutError:
        error = _deadline_exceeded()
        if stream is not None:
            stream.fail(error)
        raise error from None
    except asyncio.CancelledError:
        if stream is not None:
            stream.fail(_cancelled())
        raise
    except TrevRpcError as error:
        if stream is not None:
            stream.fail(error)
        raise
    except BaseException as error:
        wrapped = TrevRpcError.wrap(error)
        if stream is not None:
            stream.fail(wrapped)
        raise
    finally:
        if compression is not None:
            compression.close()


class _StreamingCall[Req: Message, Resp: Message]:
    """The shared state of a streaming call, whatever its kind.

    Opening the stream and writing the REQUEST start at once. While the call runs, its responses
    are read ahead into a bounded queue, so that the final status is seen even while nobody calls
    `recv()`; the queue pauses reading once it holds `_READ_AHEAD_MESSAGES` messages or
    `_READ_AHEAD_BYTES` bytes, which holds back the server through flow control.

    An optimistic call (see `CallCompression`) keeps its requests until the server answers. If the
    server refuses it, the call is replayed once on a new stream without optimism: the REQUEST,
    with the time left of the deadline, then the kept requests. Sends made meanwhile succeed, since
    the replay carries them.
    """

    def __init__(
        self,
        channel: StreamOpener,
        method: Method[Req, Resp],
        options: CallOptions,
        first: Req | None,
    ) -> None:
        loop = asyncio.get_running_loop()
        self._loop = loop
        self._channel = channel
        self._method = method
        self._options = options
        self._max_frame_size = _frame_limit(channel, options)
        self._request, self._deadline = _prepare(method, options)
        self._connection_metadata = CallConnectionMetadata(channel.connection_metadata)
        """The set current when the call started, which it keeps, through a replay too."""
        first_payload = (
            _serialize(first, self._max_frame_size, channel.validator)
            if first is not None
            else None
        )
        self._compression: CallCompression | None = None
        self._response: _Response | None = None
        self._stream: Stream | None = None
        self._error: TrevRpcError | None = None
        self._timed = bool(options.get("message_timing")) and method.kind in (
            MethodKind.SERVER_STREAMING,
            MethodKind.BIDI_STREAMING,
        )
        """Whether the call records when its response messages arrive."""
        self._queue: deque[tuple[Resp, int, bool, Arrival | None]] = deque()
        """Responses read ahead: each message, its size, whether it came in a datagram, and when it
        arrived if the call is timed."""
        self._queued_bytes = 0
        self._flow: DatagramFlow | None = None
        self._held_datagrams = 0
        self._held_datagram_bytes = 0
        self._end: TrevRpcError | Status | None = None
        """What follows the queued messages: the OK status or the call's error."""
        self._outcome: asyncio.Future[Status] = loop.create_future()
        self._outcome.add_done_callback(_retrieve)
        self._headers: asyncio.Future[Metadata] = loop.create_future()
        self._headers.add_done_callback(_retrieve)
        self._readable: asyncio.Future[None] | None = None
        self._room: asyncio.Future[None] | None = None
        self._stall_waiters: list[asyncio.Future[None]] = []
        self._settled = asyncio.Event()
        """Set once an optimistic call was accepted or refused, or the call ended."""
        self._replaying: asyncio.Future[None] | None = None
        self._replay_task: asyncio.Task[None] | None = None
        self._generation = 0
        """Counts replays: a write to an older generation's stream was replayed."""
        self._deadline_timer = (
            loop.call_at(self._deadline, self._fail, _deadline_exceeded())
            if self._deadline
            else None
        )
        self._upload_ended = first is not None
        self._send_lock = asyncio.Lock()
        kind = method.kind
        updating = kind in (MethodKind.CLIENT_STREAMING, MethodKind.BIDI_STREAMING) or (
            kind is MethodKind.SERVER_STREAMING and bool(options.get("priority_updates"))
        )
        self._updates = PriorityUpdates(updating)
        """The call's priority updates: always for streamed requests, until the caller closes
        them, and for a server-streaming call with the `priority_updates` option."""
        self._held = updating and kind is MethodKind.SERVER_STREAMING
        """Whether the call holds its request FIN back for priority updates until the response
        ends."""
        self._priority = self._request.priority
        """The call's latest priority, which the streams it opens from now on send by."""
        self._write_lock = asyncio.Lock()
        """Held by whoever writes the request stream: the REQUEST, a send, the end of the requests,
        a replay or a priority update. Each takes the pending update first, so updates go out in
        order with the requests."""
        self._flush_task: asyncio.Task[None] | None = None
        """Writes a pending priority update while nobody else writes the request stream."""
        self._pump_task: asyncio.Task[None] | None = None
        self._started = loop.create_task(self._start(first_payload))
        # Its failure is the call's, which every operation reports.
        self._started.add_done_callback(_retrieve)

    async def _start(self, first: bytes | None) -> Stream:
        opened = self._priority
        try:
            stream = await self._channel.open_stream(
                self._max_frame_size, opened, early=_sends_early(self._method, self._held)
            )
        except TrevRpcError as error:
            self._fail(error)
            raise
        if self._error is not None:
            stream.fail(self._error)
            raise self._error
        self._take_stream(stream, opened)
        if self._timed:
            stream.record_arrivals()
        flow = self._open_flow(stream)
        compression, self._request = _negotiate(
            self._channel,
            stream,
            self._method,
            self._request,
            self._connection_metadata,
            flow,
        )
        self._compression = compression
        if compression.settled:
            self._settled.set()
        self._response = _Response(
            self._method.kind,
            self._options,
            compression,
            self._max_frame_size,
            self._connection_metadata,
        )
        frame = _request_frame(self._request)
        if first is not None:
            # Only server-streaming calls have a first request, and they are never optimistic.
            frame += compression.encode(first)
        try:
            async with self._write_lock:
                # A priority change made before goes right after the REQUEST and its message.
                self._updates.opened()
                frame += self._updates.take()
                await stream.write(frame, end=first is not None and not self._held)
        except TrevRpcError as error:
            self._fail(self._upload_error(error))
            raise
        self._pump_task = self._loop.create_task(self._pump(stream))
        return stream

    def _open_flow(self, stream: Stream) -> DatagramFlow | None:
        """A flow, when the schema marks a streamed direction droppable or unreliable and the
        connection has datagrams or message streams. Responses are accepted as datagrams and on
        message streams whenever they stream, and requests are sent on message streams once the
        server's ANSWER accepts them (see `MessageStreamSender`)."""
        method = self._method
        requests = method.kind in (MethodKind.CLIENT_STREAMING, MethodKind.BIDI_STREAMING)
        responses = method.kind in (MethodKind.SERVER_STREAMING, MethodKind.BIDI_STREAMING)
        streamed = (Delivery.DROPPABLE, Delivery.UNRELIABLE)
        send_streams = requests and method.request_delivery in streamed
        if not (send_streams or (responses and method.response_delivery in streamed)):
            return None
        connection = stream.connection
        flow = DatagramFlow(
            connection,
            send=requests and method.request_delivery is Delivery.UNRELIABLE,
            receive=responses,
            decode=self._decode_message,
            deliver=self._deliver_datagrams,
            timed=self._timed,
        )
        flow_id = connection.open_flow(flow)
        if flow_id is None:
            return None
        flow.id = flow_id
        if connection.message_streams:
            if send_streams:
                flow.messages = MessageStreamSender(connection, self._priority)
            if responses:
                flow.streams = MessageStreamIntake(
                    connection,
                    max_frame_size=self._max_frame_size,
                    deliver=self._deliver_stream_message,
                    has_room=self._has_room,
                    fail=self._fail,
                    timed=self._timed,
                )
        self._flow = flow
        return flow

    def _decode_message(self, frame_type: int, payload: bytes) -> bytes:
        compression = self._compression
        assert compression is not None
        return compression.decode(frame_type, payload, self._max_frame_size)

    def _has_room(self) -> bool:
        """Whether the read-ahead queue takes another message."""
        return len(self._queue) < _READ_AHEAD_MESSAGES and self._queued_bytes < _READ_AHEAD_BYTES

    def _deliver_stream_message(
        self, frame_type: int, payload: bytes, arrival: Arrival | None
    ) -> None:
        """Queues the message of a message stream, behind the messages that arrived before it.
        Raises a `TrevRpcError` for one the call cannot accept."""
        if self._end is not None or self._error is not None:
            return
        data = self._decode_message(frame_type, payload)
        message = _decode(self._method.response, data)
        self._queue.append((message, len(data), False, arrival))
        self._queued_bytes += len(data)
        self._wake_reader()

    def _deliver_datagrams(self, payloads: list[bytes], arrivals: list[Arrival] | None) -> None:
        """Queues datagram messages with the stream's, in arrival order, while the call holds
        fewer than `HELD_MESSAGES` and `HELD_BYTES` of them; the rest are dropped."""
        if self._end is not None or self._error is not None:
            return
        for index, payload in enumerate(payloads):
            size = len(payload)
            if size > self._max_frame_size or (
                self._held_datagrams
                and (
                    self._held_datagrams >= HELD_MESSAGES
                    or self._held_datagram_bytes + size > HELD_BYTES
                )
            ):
                continue
            try:
                message = _decode(self._method.response, payload)
            except TrevRpcError as error:
                self._fail(error)
                return
            self._queue.append((message, size, True, arrivals[index] if arrivals else None))
            self._queued_bytes += size
            self._held_datagrams += 1
            self._held_datagram_bytes += size
        self._wake_reader()

    async def _stream_ready(self) -> Stream:
        try:
            await asyncio.shield(self._started)
        except TrevRpcError:
            raise self._error or _cancelled() from None
        replaying = self._replaying
        if replaying is not None:
            await asyncio.shield(replaying)
        stream = self._stream
        assert stream is not None
        return stream

    async def _pump(self, stream: Stream) -> None:
        compression = self._compression
        assert compression is not None
        try:
            while True:
                received = await stream.read_frame()
                if received is None:
                    raise TrevRpcError(Code.INTERNAL, "response stream ended before STATUS")
                if not compression.settled:
                    if _refused(*received):
                        stream = await self._replay(stream)
                        continue
                    self._settle()
                    _check_optimistic_answer(*received)
                response = self._response
                assert response is not None
                payload = response.handle(*received)
                # Before anything reads the stream again.
                arrival = stream.frame_arrival() if self._timed and payload is not None else None
                if self._headers.done() is False and response.headers is not None:
                    self._headers.set_result(response.headers)
                flow = self._flow
                if flow is not None:
                    if received[0] == FrameType.ANSWER:
                        answer = response.answer
                        if (
                            flow.messages is not None
                            and answer is not None
                            and answer.message_streams
                        ):
                            flow.messages.enable()
                    else:
                        # Datagram messages and message streams are delivered once the response's
                        # HEADERS were read.
                        flow.open()
                if payload is not None:
                    message = _decode(self._method.response, payload)
                    while (
                        self._queue
                        and (
                            len(self._queue) >= _READ_AHEAD_MESSAGES
                            or self._queued_bytes >= _READ_AHEAD_BYTES
                        )
                        and self._error is None
                    ):
                        for waiter in self._stall_waiters:
                            if not waiter.done():
                                waiter.set_result(None)
                        self._room = self._loop.create_future()
                        try:
                            await self._room
                        finally:
                            self._room = None
                    if self._error is not None:
                        return
                    self._queue.append((message, len(payload), False, arrival))
                    self._queued_bytes += len(payload)
                    self._wake_reader()
                if response.status is not None:
                    if self._held:
                        # The response ended, and with it the priority updates. The server stops
                        # the request side after its STATUS, so the FIN may find it stopped, which
                        # is no error.
                        self._updates.end()
                        stream.end_send()
                    break
            if self._flow is not None:
                # The responses end once the datagrams DATAGRAM_COUNT announced arrived, or after
                # a short wait for them, and the message streams STREAM_COUNT announced were
                # counted, however long that takes; later ones are dropped.
                await self._flow.await_count(response.datagram_count)
                if self._flow.streams is not None:
                    await self._flow.streams.await_streams(response.stream_count)
                self._flow.close()
                if self._error is not None:
                    return
            stream.detach()
            try:
                status = response.outcome()
            except TrevRpcError as error:
                self._finish(error)
            else:
                self._finish(status)
        except TrevRpcError as error:
            self._fail(error)
        except Exception as error:
            self._fail(TrevRpcError.wrap(error))

    def _settle(self) -> None:
        compression = self._compression
        if compression is not None:
            compression.settle()
        self._settled.set()

    async def _replay(self, refused: Stream) -> Stream:
        """Replays a refused optimistic call on a new stream of the same connection, once: the
        REQUEST without optimism, with the time left of the deadline, then the kept requests and
        the end of the request stream if it ended. Writes waiting on the refused stream fail, and
        their sends succeed once the replay is written.

        The replay is written beside the response reader, which returns the new stream at once: a
        server that echoes, and stops reading requests while its responses are not read, would
        otherwise stall the write until the deadline. A call never moves between connections, so
        one whose connection ended meanwhile fails with `UNAVAILABLE`."""
        compression = self._compression
        assert compression is not None
        replaying = self._loop.create_future()
        replaying.add_done_callback(_retrieve)
        self._replaying = replaying
        self._generation += 1
        kept = compression.refused()
        self._settled.set()
        refused.fail(_cancelled())
        opened = self._priority
        try:
            stream = await self._channel.open_stream(self._max_frame_size, opened)
            if self._error is not None:
                stream.fail(self._error)
                raise self._error
            if stream.compression is not compression.connection:
                error = TrevRpcError(
                    Code.UNAVAILABLE,
                    "transport unavailable: "
                    "the connection ended before a refused call was replayed",
                )
                stream.fail(error)
                raise error
            self._take_stream(stream, opened)
            # The call's set again: a reference only while it is still the channel's current
            # one, since the server may have dropped a set replaced since the first REQUEST.
            # The replay's REQUEST carries the latest priority, so a change still pending, or lost
            # with the refused stream, needs no update of its own.
            request = replace(
                self._request,
                stream_compression=StreamCompression.ENABLED,
                connection_metadata=self._connection_metadata.prepare(
                    stream.connection.connection_metadata
                ),
                priority=self._priority,
            )
            self._updates.drop()
            if self._deadline is not None:
                remaining = self._deadline - self._loop.time()
                request = replace(request, timeout_nanos=max(1, math.ceil(remaining * 1e9)))
            if self._timed:
                stream.record_arrivals()
            self._request = request
            self._response = _Response(
                self._method.kind,
                self._options,
                compression,
                self._max_frame_size,
                self._connection_metadata,
            )
            frame = _request_frame(request) + b"".join(compression.encode_message(p) for p in kept)
        except BaseException as error:
            self._replayed(replaying, self._error or _call_error(error))
            raise
        self._replay_task = self._loop.create_task(self._write_replay(stream, frame, replaying))
        return stream

    def _take_stream(self, stream: Stream, opened: RpcPriority | None) -> None:
        """Makes `stream`, opened with priority `opened`, the call's. A priority change made
        while it opened found no stream to reschedule, so the stream takes it now."""
        self._stream = stream
        if self._priority is not None and self._priority != opened:
            stream.prioritize(self._priority)

    async def _write_replay(
        self, stream: Stream, frame: bytes, replaying: asyncio.Future[None]
    ) -> None:
        try:
            async with self._write_lock:
                # A priority change made since the REQUEST was built goes right after it and
                # the kept requests; if the requests ended meanwhile, the updates end with them.
                frame += self._updates.take()
                if self._upload_ended:
                    self._updates.end()
                await stream.write(frame, end=self._upload_ended)
        except BaseException as error:
            if isinstance(error, asyncio.CancelledError):
                failure = self._error or _cancelled()
                self._replayed(replaying, failure)
                self._fail(failure)
                raise
            if self._error is None and self._end is None and stream.stopped_by_peer:
                # The server stops reading requests after writing its status.
                await self._outcome_or_stall()
            if self._error is None and (self._end is not None or stream.stopped_by_peer):
                # The server ended the call, or stopped reading its requests: the responses
                # report how the call ended, after the ones already queued.
                self._replayed(replaying, self._upload_error(_call_error(error)))
                return
            failure = self._error or _call_error(error)
            self._replayed(replaying, failure)
            self._fail(failure)
            return
        self._replayed(replaying, None)

    def _replayed(self, replaying: asyncio.Future[None], error: TrevRpcError | None) -> None:
        """Ends a replay, waking the sends that wait for it."""
        if self._replaying is replaying:
            self._replaying = None
        if replaying.done():
            return
        if error is None:
            replaying.set_result(None)
        else:
            replaying.set_exception(error)

    def _finish(self, end: TrevRpcError | Status) -> None:
        """Ends the call with its final status, after the queued messages."""
        if self._error is not None or self._end is not None:
            return
        self._end = end
        self._updates.end()
        self._cancel_timer()
        self._release()
        if isinstance(end, Status):
            self._outcome.set_result(end)
            upload_error = _upload_after_ok()
        else:
            self._outcome.set_exception(end)
            upload_error = end
        if not self._headers.done():
            self._headers.set_exception(upload_error)
        stream = self._stream
        if stream is not None and (not stream.send_done or self._replaying is not None):
            # A replay still being written is abandoned too: nobody needs its requests now.
            stream.reset_send(upload_error, abandon=True)
        self._wake_reader()

    def _fail(self, error: TrevRpcError) -> None:
        """Ends the call with `error`: the queued messages are dropped, and the stream is reset and
        stopped."""
        if self._error is not None:
            return
        self._error = error
        self._updates.end()
        self._cancel_timer()
        self._release()
        if self._replaying is not None:
            self._replayed(self._replaying, error)
        self._queue.clear()
        self._queued_bytes = 0
        if self._end is None:
            self._end = error
            self._outcome.set_exception(error)
        if not self._headers.done():
            self._headers.set_exception(error)
        if self._stream is not None:
            self._stream.fail(error)
        self._wake_reader()
        if self._room is not None and not self._room.done():
            self._room.set_result(None)

    def _release(self) -> None:
        """Gives back what the call holds of the stream compression budget, and wakes sends
        waiting for room."""
        if self._compression is not None:
            self._compression.close()
        if self._flow is not None:
            self._flow.close()
        self._settled.set()

    def _cancel_timer(self) -> None:
        if self._deadline_timer is not None:
            self._deadline_timer.cancel()
            self._deadline_timer = None

    def _wake_reader(self) -> None:
        if self._readable is not None and not self._readable.done():
            self._readable.set_result(None)

    async def _outcome_or_stall(self) -> None:
        """Waits for the call's outcome after the server stopped the request stream, which it does
        after writing its STATUS. Reading ahead may be paused behind messages nobody received, and
        waiting for them would never end when the caller is the one to receive them, so the wait
        ends there too and `send()` raises `CANCELLED`; `send_all()` returns instead, leaving the
        status to the responses. The deadline ends the wait at the latest."""
        if self._end is not None or self._error is not None or self._room is not None:
            return
        stall = self._loop.create_future()
        self._stall_waiters.append(stall)
        try:
            await asyncio.wait((self._outcome, stall), return_when=asyncio.FIRST_COMPLETED)
        finally:
            self._stall_waiters.remove(stall)
            stall.cancel()

    def _upload_error(self, error: TrevRpcError) -> TrevRpcError:
        """What a failed write reports: the call's outcome once it has one."""
        if self._error is not None:
            return self._error
        if isinstance(self._end, TrevRpcError):
            return self._end
        if isinstance(self._end, Status):
            return _upload_after_ok()
        return error

    # Responses

    async def recv(self) -> Resp | None:
        """The next response message, or `None` after the final OK status."""
        received = await self._take()
        return None if received is None else received[0]

    async def recv_timed(self) -> tuple[Resp, MessageTiming | None] | None:
        """The next response message and when it arrived, or `None` after the final OK status. The
        timing is `None` unless the call has the `message_timing` option."""
        received = await self._take()
        return None if received is None else (received[0], timing(received[3]))

    async def _take(self) -> tuple[Resp, int, bool, Arrival | None] | None:
        """The next queued response, or `None` after the final OK status."""
        while True:
            if self._queue:
                received = self._queue.popleft()
                size = received[1]
                self._queued_bytes -= size
                if received[2]:
                    self._held_datagrams -= 1
                    self._held_datagram_bytes -= size
                self._take_room()
                return received
            end = self._end
            if end is not None:
                if isinstance(end, TrevRpcError):
                    raise end
                return None
            self._readable = self._loop.create_future()
            try:
                await self._readable
            finally:
                self._readable = None

    def _take_room(self) -> None:
        if self._room is not None and not self._room.done():
            self._room.set_result(None)
        flow = self._flow
        if flow is not None and flow.streams is not None:
            # Streams whose messages waited for room.
            flow.streams.drain()

    async def headers(self) -> Metadata:
        """The response headers, empty when the server sent none, once they, the first message or
        the final status arrived."""
        return await asyncio.shield(self._headers)

    async def status(self) -> Status:
        """The final OK status, once it arrived; raises the call's error otherwise."""
        return await asyncio.shield(self._outcome)

    # Requests

    async def send(self, request: Req, options: MessageOptions = UNTAGGED) -> None:
        """Sends one request message, waiting while the transport is not ready for more. `options`
        tag it for `supersede_requests` and may give it an urgency of its own, and matter only if
        it goes on a message stream."""
        flow = self._flow
        messages = flow.messages if flow is not None else None
        if messages is None:
            await self._send(request, options, None)
            return
        # From here on a supersede can drop the message, also while it waits for the send lock.
        pending = messages.register(options)
        try:
            await self._send(request, options, pending)
        finally:
            messages.release(pending)

    async def _send(
        self, request: Req, options: MessageOptions, pending: PendingMessage | None
    ) -> None:
        async with self._send_lock:
            if self._upload_ended:
                raise self._upload_error(
                    TrevRpcError(Code.FAILED_PRECONDITION, "the request stream is closed")
                )
            payload = _serialize(request, self._max_frame_size, self._channel.validator)
            while True:
                stream = await self._stream_ready()
                if self._end is not None or self._error is not None:
                    raise self._upload_error(_cancelled())
                compression = self._compression
                assert compression is not None
                if not compression.settled and not compression.keep(payload):
                    # No room to keep it for a replay: wait for the server's answer.
                    await self._settled.wait()
                    continue
                generation = self._generation
                kept = not compression.settled
                frame = compression.encode(payload)
                flow = self._flow
                if flow is not None:
                    if flow.send(frame):
                        return
                    messages = flow.messages
                    if messages is not None and messages.enabled:
                        # A call that had no flow when `send()` began has nothing to supersede
                        # this message yet, and its flow has no pending messages to mark.
                        pending = pending or PendingMessage(options)
                        await self._send_message_stream(messages, flow.id, frame, pending)
                        return
                try:
                    async with self._write_lock:
                        # A priority change made before goes out ahead of this request, unless
                        # the call was replayed since the stream was fetched: the write fails
                        # then, and the change stays pending for the replay's stream.
                        update = self._updates.take() if self._generation == generation else b""
                        await stream.write(update + frame)
                except TrevRpcError as error:
                    if kept and stream.stopped_by_peer:
                        # A server that refuses the call may also stop its request stream, and
                        # the STOP_SENDING can arrive before the refusal: whether the replay
                        # carries this request is known once the call is accepted or refused.
                        await self._settled.wait()
                    if self._generation != generation:
                        # The refused call's stream: the replay carries this request.
                        await self._stream_ready()
                        return
                    if stream.stopped_by_peer:
                        await self._outcome_or_stall()
                    raise self._upload_error(error) from None
                return

    async def _send_message_stream(
        self, messages: MessageStreamSender, flow_id: int, frame: bytes, pending: PendingMessage
    ) -> None:
        """Sends a request on a message stream of its own, waiting while the call has as many
        open as it may or the server has granted no stream credit; never falls back to the call's
        stream. The wait ends with the call, and a `supersede_requests` that selects the message
        meanwhile drops it, as does a `before_group` that raised the group floor past it before
        (`try_send` checks it on every try)."""
        while True:
            if self._end is not None or self._error is not None:
                raise self._upload_error(_cancelled())
            if pending.dropped:
                return
            if messages.try_send(flow_id, frame, pending.options):
                return
            await messages.wait()

    def supersede_requests(self, filters: tuple[SupersedeFilter, ...] = ()) -> None:
        """Abandons the request messages sent on message streams that are still being written,
        those `filters` select; see `ClientStreamingCall.supersede_requests`."""
        flow = self._flow
        if flow is not None and flow.messages is not None:
            flow.messages.supersede(filters)

    async def send_all(self, requests: Iterable[Req] | AsyncIterable[Req]) -> None:
        """Sends every message of `requests`, then closes the request stream. If the server ended
        the call first, the rest is not sent and this returns; the responses report how it
        ended."""
        try:
            if isinstance(requests, AsyncIterable):
                async for request in requests:
                    if self._end is not None:
                        return
                    await self.send(request)
            else:
                for request in requests:
                    if self._end is not None:
                        return
                    await self.send(request)
        except TrevRpcError:
            # The server ended the call, or stopped reading the requests, which it does after
            # writing its status: the responses report how the call ended, even when that status
            # is still queued behind responses nobody has received.
            stream = self._stream
            if self._error is None and (
                self._end is not None or (stream is not None and stream.stopped_by_peer)
            ):
                return
            raise
        except BaseException as error:
            if not isinstance(error, asyncio.CancelledError):
                self._fail(TrevRpcError.wrap(error))
            raise
        await self.close_send()

    async def close_send(self) -> None:
        """Closes the request stream while the responses stay readable."""
        # Later priority changes do nothing; one made before still goes out ahead of the end.
        self._updates.close()
        async with self._send_lock:
            if self._upload_ended:
                return
            self._upload_ended = True
            try:
                stream = await self._stream_ready()
            except TrevRpcError:
                return
            if self._end is not None or self._error is not None or stream.send_done:
                return
            generation = self._generation
            count = self._flow.end_send() if self._flow is not None else b""
            try:
                async with self._write_lock:
                    if self._generation == generation:
                        # The updates end before the DATAGRAM_COUNT and STREAM_COUNT.
                        frame = self._updates.take() + count
                        self._updates.end()
                        await stream.write(frame, end=True)
            except TrevRpcError:
                pass
            if self._generation != generation:
                # The call was replayed since the stream was fetched: the replay ends the new
                # stream's requests, with the change still pending, if any.
                with contextlib.suppress(TrevRpcError):
                    await self._stream_ready()

    # Priority updates

    def set_priority(self, priority: Priority) -> None:
        """Changes the call's priority while it runs; see `ResponseStream.set_priority`."""
        wire = _wire_priority(priority)
        if self._end is not None or self._error is not None or not self._updates.set(wire):
            return
        self._priority = wire
        stream = self._stream
        if stream is not None:
            stream.prioritize(wire)
        flow = self._flow
        if flow is not None and flow.messages is not None:
            flow.messages.prioritize(wire)
        if self._flush_task is None and self._updates.writable:
            self._flush_task = self._loop.create_task(self._flush())
            self._flush_task.add_done_callback(_retrieve)

    async def _flush(self) -> None:
        """Writes the pending priority update once nobody else writes the request stream, unless
        whoever does took it first, and again for changes made while it wrote."""
        try:
            while self._updates.writable:
                stream = await self._stream_ready()
                generation = self._generation
                try:
                    async with self._write_lock:
                        # A change is taken only for the current stream: on a replayed call's,
                        # it stays pending for the replay's stream.
                        frame = self._updates.take() if self._generation == generation else b""
                        if frame:
                            await stream.write(frame)
                except TrevRpcError:
                    if self._generation != generation:
                        # A refused call's stream: the replay's REQUEST carries the latest
                        # priority, and later changes go after it.
                        continue
                    # The call failed, or the server stopped the request side as it ended the
                    # call, which the call reports: nothing more can be written.
                    self._updates.end()
                    return
        except TrevRpcError:
            # The call failed before its stream was ready.
            pass
        finally:
            self._flush_task = None

    # Cancellation

    async def aclose(self) -> None:
        """Cancels the call unless it already finished."""
        self.cancel()

    def cancel(self) -> None:
        """Cancels the call unless it already finished."""
        if self._end is None:
            self._fail(_cancelled())
        elif self._stream is not None and not self._stream.send_done:
            self._stream.reset_send(_cancelled())


def _upload_after_ok() -> TrevRpcError:
    return TrevRpcError(Code.CANCELLED, "the call ended before the request stream did")


def _cancel_dropped(call: _StreamingCall[Any, Any] | None) -> None:
    """Cancels a call whose wrapper was garbage-collected: its tasks keep the call itself alive,
    and nobody can read its responses or end its requests any more."""
    if call is not None:
        # The event loop may already be closed.
        with contextlib.suppress(RuntimeError):
            call.cancel()


def _retrieve[T](future: asyncio.Future[T]) -> None:
    if not future.cancelled():
        future.exception()


class ResponseStream[Resp: Message]:
    """The responses of a server-streaming call: iterate with `async for`.

    Iteration ends after the final OK status and raises a `TrevRpcError` for any other outcome.
    Use the stream as an `async with` block, or call `aclose()`, to cancel it when leaving early.
    """

    def __init__(self, call: _StreamingCall[Any, Resp]) -> None:
        self._call = call

    def __del__(self) -> None:
        _cancel_dropped(getattr(self, "_call", None))

    async def recv(self) -> Resp | None:
        """The next response message, or `None` after the final OK status."""
        return await self._call.recv()

    async def recv_timed(self) -> tuple[Resp, MessageTiming | None] | None:
        """The next response message with when it arrived (see `MessageTiming`), or `None` after
        the final OK status. The timing is `None` unless the call was started with
        `message_timing=True`."""
        return await self._call.recv_timed()

    async def timed(self) -> AsyncIterator[tuple[Resp, MessageTiming | None]]:
        """Iterates over the responses with when each arrived, like `recv_timed()`, and ends after
        the final OK status or raises a `TrevRpcError` for any other outcome."""
        while (received := await self._call.recv_timed()) is not None:
            yield received

    async def headers(self) -> Metadata:
        """The response headers, empty when the server sent none."""
        return await self._call.headers()

    async def status(self) -> Status:
        """The final OK status; raises the call's error otherwise."""
        return await self._call.status()

    def set_priority(self, priority: Priority) -> None:
        """Changes the call's priority while it runs, with the meaning of the `priority` call
        option: the client sends what it still sends of the call by it at once, its message streams
        included except those of messages with an urgency of their own, and it tells the server
        with a priority update, which reprioritizes the responses the server has not sent yet. The
        latest change wins, the server handler's included. Changes made while the request stream
        waits on flow control go out as one, the latest, once it is free. It never waits on the
        network. Priority is advisory, and a server may ignore the change.

        It needs the `priority_updates` call option, which holds the call's request side open for
        the changes until the response ends; without it, and once the call ended, it does nothing.
        A priority whose urgency is not a non-negative integer, or whose incremental is not a
        bool, raises `INVALID_ARGUMENT`."""
        self._call.set_priority(priority)

    async def aclose(self) -> None:
        """Cancels the call unless it already finished."""
        await self._call.aclose()

    def __aiter__(self) -> AsyncIterator[Resp]:
        return self

    async def __anext__(self) -> Resp:
        message = await self._call.recv()
        if message is None:
            raise StopAsyncIteration
        return message

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()


class ClientStreamingCall[Req: Message, Resp: Message]:
    """A client-streaming call: `send()` requests, then `close_and_recv()` the response."""

    def __init__(self, call: _StreamingCall[Req, Resp]) -> None:
        self._call = call

    def __del__(self) -> None:
        _cancel_dropped(getattr(self, "_call", None))

    async def send(
        self, request: Req, *, group: int = 0, layer: int = 0, urgency: int | None = None
    ) -> None:
        """Sends one request message, waiting while the transport is not ready for more.

        `group` and `layer` tag the message for `supersede_requests`, which can then abandon it
        by its tag while it is unfinished, or, with `before_group`, once its group is below one
        that was superseded; see `MessageOptions`. `urgency` (0, the most urgent, to 7, with the
        meaning of a call `Priority`'s; larger counts as 7) gives the message's own stream an
        urgency instead of the call's, which a later `set_priority()` does not change. They matter
        only to a message that goes on a message stream, and raise `ValueError` out of range.

        Raises as soon as the server ended the call: with its error if the status is not OK, and
        with `CANCELLED` if it is (`close_and_recv()` returns the response)."""
        await self._call.send(request, message_options(group, layer, urgency))

    async def send_all(self, requests: Iterable[Req] | AsyncIterable[Req]) -> None:
        """Sends every message of `requests`, then closes the request stream."""
        await self._call.send_all(requests)

    def supersede_requests(self, *filters: SupersedeFilter) -> None:
        """Abandons the request messages that the runtime is still sending on message streams,
        because newer ones make them worthless, such as a fresh snapshot of state or a newer video
        frame. Call it before sending the newer message.

        It resets (code 1) every message stream of the requests whose end has not gone out in a
        packet yet, which the server then drops, and drops the messages `send()` still holds back
        for a stream, which wait for the server's stream credit or for one of the call's 16 open
        streams. The streams it resets are left out of the STREAM_COUNT that ends the requests,
        so the server never waits for them. A stream whose end has gone out is never reset: the
        server may have read it, and QUIC keeps retransmitting what of it is lost.

        With no filter it abandons every such message. Given `before_group(g)` and `from_layer(l)`
        filters, which select the messages sent with a `group` below `g` and with a `layer` of
        `l` or higher, it abandons only the messages that any of them selects, and the others go
        on: `before_group(g)` right before a new group's first message drops what is left of
        the older groups, and `from_layer(l)` sheds the messages fewer others depend on. A
        message is tagged by the `group` and `layer` arguments of `send()`, and an untagged one
        is group 0 and layer 0. Tags stay with the sender: the server only sees the streams that
        were reset.

        It affects the messages already handed to `send()`, and later ones are sent as usual,
        except that `before_group(g)` lasts: every message of a group below `g` that the runtime
        takes for a message stream afterwards is dropped too, and its `send()` succeeds as if it
        went out. A later `before_group` of a lower group does not lower that, and `from_layer`
        and a supersede without filters do not set it. A call that supersedes by group should
        therefore tag every message: an untagged one is group 0, which any `before_group` above 0
        drops. It does nothing where the call has no message streams: on a method whose requests are
        neither `DROPPABLE` nor `UNRELIABLE`, over QMux, or before the server's ANSWER accepted
        them, and for a request that travels as a datagram or on the call's stream, which ignore
        their tags."""
        self._call.supersede_requests(filters)

    async def close_and_recv(self) -> Resp:
        """Closes the request stream and returns the response."""
        await self._call.close_send()
        message = await self._call.recv()
        if message is None:
            raise TrevRpcError(Code.INTERNAL, "OK status without a response message")
        await self._call.status()
        return message

    def set_priority(self, priority: Priority) -> None:
        """Changes the call's priority while it runs, as `ResponseStream.set_priority` does, until
        the request stream is closed: the change goes to the server on the request stream, after
        the requests sent before it and ahead of those sent after it. It does nothing once
        `close_and_recv()` or `send_all()` closed the requests, or the call ended."""
        self._call.set_priority(priority)

    async def headers(self) -> Metadata:
        """The response headers, empty when the server sent none."""
        return await self._call.headers()

    async def status(self) -> Status:
        """The final OK status; raises the call's error otherwise."""
        return await self._call.status()

    async def aclose(self) -> None:
        """Cancels the call unless it already finished."""
        await self._call.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()


class BidiStreamingCall[Req: Message, Resp: Message](ResponseStream[Resp]):
    """A bidirectional-streaming call: `send()` requests and iterate over the responses."""

    def __init__(self, call: _StreamingCall[Req, Resp]) -> None:
        super().__init__(call)
        self._bidi = call

    async def send(
        self, request: Req, *, group: int = 0, layer: int = 0, urgency: int | None = None
    ) -> None:
        """Sends one request message, waiting while the transport is not ready for more.

        `group` and `layer` tag the message for `supersede_requests`, which can then abandon it
        by its tag while it is unfinished, or, with `before_group`, once its group is below one
        that was superseded; see `MessageOptions`. `urgency` (0, the most urgent, to 7, with the
        meaning of a call `Priority`'s; larger counts as 7) gives the message's own stream an
        urgency instead of the call's, which a later `set_priority()` does not change. They matter
        only to a message that goes on a message stream, and raise `ValueError` out of range.

        Raises as soon as the server ended the call: with its error if the status is not OK, and
        with `CANCELLED` if it is (the responses then end after those the server sent)."""
        await self._bidi.send(request, message_options(group, layer, urgency))

    async def send_all(self, requests: Iterable[Req] | AsyncIterable[Req]) -> None:
        """Sends every message of `requests`, then closes the request stream."""
        await self._bidi.send_all(requests)

    def supersede_requests(self, *filters: SupersedeFilter) -> None:
        """Abandons the request messages that the runtime is still sending on message streams,
        because newer ones make them worthless, such as a fresh snapshot of state or a newer video
        frame. Call it before sending the newer message.

        It resets (code 1) every message stream of the requests whose end has not gone out in a
        packet yet, which the server then drops, and drops the messages `send()` still holds back
        for a stream, which wait for the server's stream credit or for one of the call's 16 open
        streams. The streams it resets are left out of the STREAM_COUNT that ends the requests,
        so the server never waits for them. A stream whose end has gone out is never reset: the
        server may have read it, and QUIC keeps retransmitting what of it is lost.

        With no filter it abandons every such message. Given `before_group(g)` and `from_layer(l)`
        filters, which select the messages sent with a `group` below `g` and with a `layer` of
        `l` or higher, it abandons only the messages that any of them selects, and the others go
        on: `before_group(g)` right before a new group's first message drops what is left of
        the older groups, and `from_layer(l)` sheds the messages fewer others depend on. A
        message is tagged by the `group` and `layer` arguments of `send()`, and an untagged one
        is group 0 and layer 0. Tags stay with the sender: the server only sees the streams that
        were reset.

        It affects the messages already handed to `send()`, and later ones are sent as usual,
        except that `before_group(g)` lasts: every message of a group below `g` that the runtime
        takes for a message stream afterwards is dropped too, and its `send()` succeeds as if it
        went out. A later `before_group` of a lower group does not lower that, and `from_layer`
        and a supersede without filters do not set it. A call that supersedes by group should
        therefore tag every message: an untagged one is group 0, which any `before_group` above 0
        drops. It does nothing where the call has no message streams: on a method whose requests are
        neither `DROPPABLE` nor `UNRELIABLE`, over QMux, or before the server's ANSWER accepted
        them, and for a request that travels as a datagram or on the call's stream, which ignore
        their tags."""
        self._bidi.supersede_requests(filters)

    @override
    def set_priority(self, priority: Priority) -> None:
        """Changes the call's priority while it runs, as `ResponseStream.set_priority` does, but
        without the `priority_updates` option, until the request stream is closed: the change goes
        to the server on the request stream, after the requests sent before it and ahead of those
        sent after it. It does nothing once `close_send()` or `send_all()` closed the requests, or
        the call ended."""
        self._bidi.set_priority(priority)

    async def close_send(self) -> None:
        """Closes the request stream while the responses stay readable."""
        await self._bidi.close_send()
