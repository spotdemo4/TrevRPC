"""Message streams on a call: each message of a droppable direction, and each message of an
unreliable direction that does not fit a datagram, travels on a unidirectional stream of its own.
See [Message Streams](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#message-streams).

The client sends the messages of a client-streaming or bidirectional call's requests
(`MessageStreamSender`) and receives the messages of a server-streaming or bidirectional call's
responses (`MessageStreamIntake`). A call's flow (see `DatagramFlow`) owns both, and its connection
(`QuicTransport`) opens the streams and routes the incoming ones by flow ID.

Both bound a call to `MESSAGE_STREAM_LIMIT` streams at a time, like the Go and Rust runtimes.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Protocol

from ._arrival import Arrival, ArrivalLog
from ._frames import FrameType, encode_frame
from ._message_options import (
    UNTAGGED,
    MessageOptions,
    SupersedeFilter,
    supersede_group_floor,
    supersede_selects,
)
from ._message_stream import (
    IgnoredStream,
    InvalidMessageStream,
    MessageStreamReader,
    OverLimitMessageStream,
    ReceivedMessageStream,
    encode_message_stream,
)
from ._send_rank import message_priority
from ._status import Code, TrevRpcError
from ._varint import encode_varint
from ._wire import RpcPriority

MESSAGE_STREAM_LIMIT = 16
"""How many message streams a call has open in a direction at once, and how many it reads at once.
A sender with more waits; a receiver reading fewer than its peer's sender opens could stall."""


class MessageStreamWriter(Protocol):
    """What a call's sender needs of its connection."""

    def write_message_stream(
        self,
        data: bytes,
        on_sent: Callable[[int], None],
        on_stopped: Callable[[int], None],
        priority: RpcPriority | None = None,
    ) -> int | None:
        """Opens a unidirectional stream that sends by `priority` (urgency 3, incremental, for
        `None`) and writes `data` and its end on it, and returns its ID; `None` when the peer has
        granted no stream credit. `on_sent` is called with the ID once the end has gone out in a
        packet, or `on_stopped` instead if the peer stopped the stream (STOP_SENDING) before: the
        connection resets it, and its message is dropped."""
        ...

    def prioritize_message_stream(self, stream_id: int, priority: RpcPriority) -> None:
        """Sends what a stream `write_message_stream` opened still holds by `priority`."""
        ...

    def reset_message_stream(self, stream_id: int) -> bool:
        """Resets a stream `write_message_stream` opened with the cancel code, unless its end has
        gone out already, and returns whether it did. A stream whose end has gone out has called
        `on_sent` by now."""
        ...

    def wake_on_stream_credit(self, wake: Callable[[], None]) -> None:
        """Calls `wake` once, when the peer next grants stream credit or the connection ends."""
        ...

    def cancel_wake_on_stream_credit(self, wake: Callable[[], None]) -> None:
        """Forgets a `wake_on_stream_credit` that has not been called."""
        ...


class PendingMessage:
    """A request handed to `send()` that has not gone on a message stream yet, whether it waits
    for the call's send lock, for a free stream or for the peer's stream credit. It stays with the
    sender until `send()` is done with it, so that a supersede can mark it dropped."""

    __slots__ = ("dropped", "options")

    def __init__(self, options: MessageOptions) -> None:
        self.options = options
        self.dropped = False
        """Whether a supersede that selects the message came while it was pending: it is not
        sent."""


class MessageStreamSender:
    """The message streams of one call's request direction.

    A message goes on a stream of its own, written whole with its end in one go. The stream is
    open until that end has gone out in a packet; up to `MESSAGE_STREAM_LIMIT` are open at a time,
    and a message waits for a free one, or for the peer's stream credit, instead of going on the
    call's stream. A stream whose end has gone out is out of the sender's reach: the receiver may
    have read it, so it is never reset and always counts in STREAM_COUNT.

    The sender is enabled once the server's ANSWER accepted request message streams, and closed
    once the request side ended.

    Each message has `MessageOptions`, which a supersede selects by (see `SupersedeFilter`): the
    sender keeps them for the messages that are pending and for the streams that are open, and
    resets or drops only those a supersede selects. A `before_group` filter also leaves a lasting
    group floor, the highest `g` any has been given: every message the sender takes afterwards
    whose group is below it is dropped, without a stream and without counting, and `try_send`
    reports it as sent. That reaches the messages the application held back, or that went on
    waiting in `send()`, when the supersede came.
    """

    __slots__ = (
        "_closed",
        "_connection",
        "_enabled",
        "_group_floor",
        "_open",
        "_pending",
        "_priority",
        "_waiter",
        "finished",
    )

    def __init__(
        self, connection: MessageStreamWriter, priority: RpcPriority | None = None
    ) -> None:
        self._connection = connection
        self._priority = priority
        """The call's priority, which the streams of messages without an urgency of their own
        send by."""
        self._enabled = False
        self._closed = False
        self._group_floor = 0
        """The highest group a supersede abandoned the groups below: messages of a lower group are
        dropped as the sender takes them. Never goes down."""
        self._open: dict[int, MessageOptions] = {}
        """The streams whose end has not gone out yet, oldest first, with their messages' options,
        which `supersede` resets."""
        self._pending: set[PendingMessage] = set()
        """The messages handed to `send()` that are not on a stream yet."""
        self.finished = 0
        """Streams whose end went out: part of what STREAM_COUNT reports."""
        self._waiter: asyncio.Future[None] | None = None

    @property
    def enabled(self) -> bool:
        """Whether the call may send its messages on message streams now."""
        return self._enabled and not self._closed

    def enable(self) -> None:
        """The server's ANSWER accepted request message streams."""
        self._enabled = True

    def register(self, options: MessageOptions = UNTAGGED) -> PendingMessage:
        """Takes a request that `send()` was handed, until `release`: a supersede that selects
        it before it is on a stream marks it dropped."""
        message = PendingMessage(options)
        self._pending.add(message)
        return message

    def release(self, message: PendingMessage) -> None:
        """`send()` is done with a message `register` took: it is on a stream, dropped, or went
        another way."""
        self._pending.discard(message)

    def try_send(self, flow_id: int, frame: bytes, options: MessageOptions = UNTAGGED) -> bool:
        """Sends a message frame (MESSAGE or ZSTD_MESSAGE), tagged with `options`, on a stream of
        its own, which sends by the call's priority or the message's own urgency (see
        `message_priority`); `False` while the call has `MESSAGE_STREAM_LIMIT` streams open or the
        peer has granted no credit, in which case `wait` then tries again. A message of a group
        below the group floor is dropped instead, which reports `True` as if it went out: its
        stream is never opened and it counts nowhere. The floor is checked on every try, so a
        message that waited for a stream or credit is dropped when a supersede came meanwhile."""
        if options.group < self._group_floor:
            return True
        if len(self._open) >= MESSAGE_STREAM_LIMIT:
            return False
        stream_id = self._connection.write_message_stream(
            encode_message_stream(flow_id, frame),
            self._sent,
            self._stopped,
            message_priority(self._priority, options.urgency),
        )
        if stream_id is None:
            return False
        self._open[stream_id] = options
        return True

    def prioritize(self, priority: RpcPriority) -> None:
        """The call's priority changed: the streams opened from now on send by it, and so does
        what the open streams of messages without an urgency of their own still hold."""
        self._priority = priority
        for stream_id, options in self._open.items():
            if options.urgency is None:
                self._connection.prioritize_message_stream(stream_id, priority)

    async def wait(self) -> None:
        """Waits until a stream may be free or the peer may have granted credit, or the sender
        was superseded or closed: the caller checks again, and whether its message was dropped."""
        waiter = self._waiter = asyncio.get_running_loop().create_future()
        self._connection.wake_on_stream_credit(self._wake)
        try:
            await waiter
        finally:
            self._waiter = None
            # A wait that ended for another reason, a free slot or the call's end, must not leave
            # the sender referenced by the connection until its next grant.
            self._connection.cancel_wake_on_stream_credit(self._wake)

    def _wake(self) -> None:
        if self._waiter is not None and not self._waiter.done():
            self._waiter.set_result(None)

    def _stopped(self, stream_id: int) -> None:
        """The server stopped a stream before its end went out: its message is dropped, and it
        counts neither as open nor in STREAM_COUNT, which only has streams the server can read."""
        if stream_id in self._open:
            del self._open[stream_id]
            self._wake()

    def _sent(self, stream_id: int) -> None:
        if stream_id in self._open:
            del self._open[stream_id]
            self.finished += 1
            self._wake()

    def supersede(self, filters: Sequence[SupersedeFilter] = ()) -> None:
        """Resets the streams whose end has not gone out, and drops the messages that wait for a
        stream, when `filters` select them: any filter that selects a message does, and no filter
        selects all; see `ClientStreamingCall.supersede_requests`. A `before_group` filter also
        raises the group floor, which only ever goes up; other filters leave it. Does nothing
        without message streams, and after the request side ended."""
        if not self.enabled:
            return
        self._group_floor = max(self._group_floor, supersede_group_floor(filters))
        for message in self._pending:
            if supersede_selects(filters, message.options):
                message.dropped = True
        self._reset_open(filters)
        self._wake()

    def _reset_open(self, filters: Sequence[SupersedeFilter] = ()) -> None:
        for stream_id, options in tuple(self._open.items()):
            if not supersede_selects(filters, options):
                continue
            # A stream whose end went out meanwhile reports it through `_sent` instead.
            if self._connection.reset_message_stream(stream_id):
                del self._open[stream_id]

    def end(self) -> bytes:
        """Ends the direction normally: the STREAM_COUNT to write before the request's end, if
        any stream was ended and not abandoned. Streams still open count: their ends are on
        their way, and nothing resets them now."""
        self._closed = True
        self._wake()
        count = self.finished + len(self._open)
        return encode_frame(FrameType.STREAM_COUNT, encode_varint(count)) if count else b""

    def abandon(self) -> None:
        """The call is over: resets the streams whose end has not gone out, and sends no more."""
        self._closed = True
        self._reset_open()
        self._wake()


class UniStreamControl(Protocol):
    """What a call's intake needs of its connection."""

    def stop_uni_stream(self, stream_id: int) -> None:
        """Stops a received stream (STOP_SENDING, code 1) unless it ended, ignores what still
        arrives on it, and lets the peer open another."""
        ...

    def release_uni_stream(self, stream_id: int) -> None:
        """Lets the peer open another stream for one the call is done with. The connection holds
        that credit back for each stream until then, so that streams the call has not taken yet
        stay bounded."""
        ...

    def consume_uni_stream(self, stream_id: int) -> None:
        """Lets the peer send more on a stream: what arrived of it was read. The stream's window
        is a frame and its header, so a stream whose unknown frames the call skips would stop at
        it otherwise. A stream the call has not started reading, because it reads as many as it
        may, keeps its window, which bounds what the intake holds of it."""
        ...

    def arrival_time(self) -> float:
        """When the read whose data is being handled returned, on the event loop's clock."""
        ...


@dataclass(slots=True)
class _Parked:
    """A stream of a call that already reads `MESSAGE_STREAM_LIMIT`: what arrived of it waits."""

    data: bytearray
    end: bool
    arrivals: ArrivalLog | None
    """The reads that brought `data`, when the call times its messages: its reader takes them over,
    so that waiting for a place does not change when the message arrived."""


class MessageStreamIntake:
    """The message streams of one call's response direction, which the connection hands over by
    stream ID: the data of each stream as it arrives, and its reset.

    Each stream is read by its own `MessageStreamReader`, so a stream that is slow does not hold up
    another. At most `MESSAGE_STREAM_LIMIT` streams are read, or complete and waiting to be
    delivered, at a time; what arrives on others waits as received, which the stream's flow
    control bounds, and the connection does not let the peer open more streams in their place.

    A completed stream's message is delivered to the call, in the order the streams completed,
    once the call has read the response's HEADERS (`open`) and `has_room` says its queue has room;
    otherwise the stream waits, and `drain` delivers it when the call takes a message. A delivered
    stream counts toward the response's STREAM_COUNT (see `await_streams`). A stream that breaks
    the protocol fails the call; one that is reset is dropped silently.

    A `timed` intake stamps the reads that bring each stream's bytes, and hands the arrival of each
    message's frame to `deliver`.
    """

    __slots__ = (
        "_connection",
        "_counted",
        "_deliver",
        "_ended",
        "_error",
        "_fail",
        "_has_room",
        "_max_frame_size",
        "_open",
        "_parked",
        "_ready",
        "_streams",
        "_timed",
        "_waiter",
    )

    def __init__(
        self,
        connection: UniStreamControl,
        *,
        max_frame_size: int,
        deliver: Callable[[int, bytes, Arrival | None], None],
        has_room: Callable[[], bool],
        fail: Callable[[TrevRpcError], None],
        timed: bool = False,
    ) -> None:
        self._connection = connection
        self._max_frame_size = max_frame_size
        self._deliver = deliver
        """Takes a message's frame type, payload and arrival (`None` unless the intake is timed);
        raises a `TrevRpcError` for one the call cannot accept, which fails the call."""
        self._timed = timed
        self._has_room = has_room
        self._fail = fail
        self._streams: dict[int, MessageStreamReader] = {}
        self._parked: dict[int, _Parked] = {}
        self._ready: deque[tuple[int, int, bytes, Arrival | None]] = deque()
        """Completed streams, by ID, frame type, payload and arrival, waiting to be delivered."""
        self._counted = 0
        self._open = False
        self._ended = False
        self._error: TrevRpcError | None = None
        """Why the direction ended, when the connection did."""
        self._waiter: asyncio.Future[None] | None = None

    @property
    def counted(self) -> int:
        """The message streams of the direction counted so far: those read to their end and
        delivered."""
        return self._counted

    def accepts(self) -> bool:
        """Whether the direction still takes message streams."""
        return not self._ended

    def open(self) -> None:
        """The call read the response's HEADERS, or its first other frame: completed streams are
        delivered, and later ones as they complete."""
        if not self._open:
            self._open = True
            self.drain()

    def on_data(self, stream_id: int, data: bytes, end: bool) -> None:
        """Takes what arrived of a stream, starting with its type and flow ID, and whether it
        ended."""
        reader = self._streams.get(stream_id)
        if reader is None:
            parked = self._parked.get(stream_id)
            if parked is not None:
                parked.data += data
                parked.end = parked.end or end
                self._record(parked.arrivals, len(data))
                return
            arrivals = ArrivalLog() if self._timed else None
            self._record(arrivals, len(data))
            if len(self._streams) + len(self._ready) >= MESSAGE_STREAM_LIMIT:
                self._parked[stream_id] = _Parked(bytearray(data), end, arrivals)
                return
            reader = self._streams[stream_id] = MessageStreamReader(
                self._max_frame_size, arrivals=arrivals
            )
        else:
            self._record(reader.arrivals, len(data))
        self._read(stream_id, reader, data, end)
        self.drain()

    def _record(self, arrivals: ArrivalLog | None, size: int) -> None:
        if arrivals is not None:
            arrivals.add(size, self._connection.arrival_time())

    def on_reset(self, stream_id: int) -> None:
        """A stream was reset by the peer: it is dropped, and the call goes on."""
        if self._streams.pop(stream_id, None) is None and self._parked.pop(stream_id, None) is None:
            return
        self._connection.release_uni_stream(stream_id)
        self.drain()

    def _read(self, stream_id: int, reader: MessageStreamReader, data: bytes, end: bool) -> None:
        result = reader.feed(data) if data else None
        if result is None and end:
            result = reader.finish()
        if result is None:
            self._connection.consume_uni_stream(stream_id)
            return
        del self._streams[stream_id]
        match result:
            case ReceivedMessageStream(frame_type=frame_type, payload=payload, arrival=arrival):
                self._ready.append((stream_id, frame_type, payload, arrival))
            case InvalidMessageStream(reason=reason):
                self._connection.stop_uni_stream(stream_id)
                self._fail(TrevRpcError(Code.INTERNAL, f"invalid message stream: {reason}"))
            case OverLimitMessageStream(reason=reason):
                self._connection.stop_uni_stream(stream_id)
                self._fail(TrevRpcError(Code.RESOURCE_EXHAUSTED, reason))
            case IgnoredStream():
                self._connection.stop_uni_stream(stream_id)

    def drain(self) -> None:
        """Delivers the messages of completed streams while the call has room, and starts reading
        streams that waited for a place."""
        ready = self._ready
        while not self._ended:
            if ready and self._open and self._has_room():
                stream_id, frame_type, payload, arrival = ready.popleft()
                self._connection.release_uni_stream(stream_id)
                try:
                    self._deliver(frame_type, payload, arrival)
                except TrevRpcError as error:
                    self._fail(error)
                    return
                self._counted += 1
            elif self._parked and len(self._streams) + len(ready) < MESSAGE_STREAM_LIMIT:
                stream_id = next(iter(self._parked))
                parked = self._parked.pop(stream_id)
                reader = self._streams[stream_id] = MessageStreamReader(
                    self._max_frame_size, arrivals=parked.arrivals
                )
                self._read(stream_id, reader, bytes(parked.data), parked.end)
            else:
                break
        self._wake()

    async def await_streams(self, count: int) -> None:
        """Waits until the call counted `count` message streams, with no time limit: each is
        reliable. The call ending, failing or being cancelled ends the wait early, returning. The
        connection ending first raises its error, also for a wait that starts afterwards: the
        streams still missing will never come, and the responses are not complete."""
        while self._counted < count and not self._ended:
            waiter = self._waiter = asyncio.get_running_loop().create_future()
            try:
                await waiter
            finally:
                self._waiter = None
        if self._counted < count and self._error is not None:
            raise self._error

    def _wake(self) -> None:
        if self._waiter is not None and not self._waiter.done():
            self._waiter.set_result(None)

    def end(self, error: TrevRpcError | None = None) -> None:
        """Ends the direction: streams still being read are stopped, completed ones that were not
        delivered are dropped, and later streams are stopped as they arrive. `error` is the
        connection's, when it ended: `await_streams` raises it."""
        if self._ended:
            return
        self._ended = True
        self._error = error
        for stream_id in (*self._streams, *self._parked):
            self._connection.stop_uni_stream(stream_id)
        for stream_id, _, _, _ in self._ready:
            self._connection.release_uni_stream(stream_id)
        self._streams.clear()
        self._parked.clear()
        self._ready.clear()
        self._wake()
