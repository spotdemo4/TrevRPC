"""Flows: the datagrams and message streams of a call, on native QUIC.

A call gets a flow when its schema marks a streamed direction droppable or unreliable and its
connection has datagrams or unidirectional streams. The flow's ID is the first thing in each of its
datagrams, then TrevRPC frames to the end of the datagram, and follows the type of each of its
message streams (see `_message_flow`). The client sends the message of an unreliable request
direction as a datagram when it fits and the connection takes it, otherwise on a message stream
once the server's ANSWER accepted them, and on the call's stream when neither works; the messages
of a droppable request direction go on message streams, or on the stream. It accepts the server's
datagram messages and message streams on a call whose responses stream. A direction that sent
datagrams ends with DATAGRAM_COUNT, so the receiver can wait a little for those still on their way,
and one that ended message streams with STREAM_COUNT.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from typing import Protocol

from ._arrival import Arrival, datagram_arrival
from ._frames import FrameType, encode_frame
from ._message_flow import MessageStreamIntake, MessageStreamSender
from ._varint import decode_varint, encode_varint

MAX_DATAGRAM_FRAME_SIZE = 65535
"""The largest DATAGRAM frame the client accepts, which it advertises (RFC 9221)."""

SEND_QUEUE = 32
"""Datagrams the connection may hold unsent. A message that finds the queue full goes on the
stream, whose flow control then paces the sender."""

HELD_MESSAGES = 128
HELD_BYTES = 64 * 1024
"""The datagram messages a call holds before the caller takes them; more are dropped, since
datagrams cannot be paced."""

COUNT_WAIT = 0.01
"""How long a call whose responses ended waits for the datagrams DATAGRAM_COUNT announced."""


class DatagramConnection(Protocol):
    """What a flow needs of its connection."""

    def send_datagram(self, data: bytes) -> bool:
        """Sends a datagram; `False` when it does not fit, the queue is full, or the connection
        cannot send datagrams."""
        ...

    def close_flow(self, flow_id: int) -> None: ...

    def arrival_time(self) -> float:
        """When the read whose datagrams are being handled returned, on the event loop's clock."""
        ...


class DatagramReceiver(Protocol):
    """What a connection needs of a registered flow."""

    @property
    def streams(self) -> MessageStreamIntake | None:
        """The call's message stream intake, `None` for a call that takes none."""
        ...

    def on_datagram(self, payload: bytes) -> None:
        """Takes a datagram of the flow, after its flow ID. It must never block."""
        ...


_CONTEXT_MESSAGES = (
    FrameType.ZSTD_STREAM_MESSAGE,
    FrameType.FIELD_MESSAGE,
    FrameType.ZSTD_FIELD_MESSAGE,
)
"""The frames that decode against the call's earlier messages, which a datagram cannot carry."""


def datagram_frames(payload: bytes | memoryview) -> list[tuple[int, bytes, int]] | None:
    """The MESSAGE and ZSTD_MESSAGE frames of a datagram's payload, after its flow ID, as their
    type, payload and size on the wire (header included), or `None` for one to drop whole: frames
    that do not exactly fill it, or a ZSTD_STREAM_MESSAGE, FIELD_MESSAGE or ZSTD_FIELD_MESSAGE.
    Other frame types are skipped."""
    frames: list[tuple[int, bytes, int]] = []
    pos = 0
    end = len(payload)
    while pos < end:
        decoded = decode_varint(payload, pos)
        if decoded is None:
            return None
        start = pos
        frame_type, pos = decoded
        decoded = decode_varint(payload, pos)
        if decoded is None or decoded[0] > end - decoded[1]:
            return None
        length, pos = decoded
        if frame_type in _CONTEXT_MESSAGES:
            return None
        if frame_type in (FrameType.MESSAGE, FrameType.ZSTD_MESSAGE):
            frames.append((frame_type, bytes(payload[pos : pos + length]), pos + length - start))
        pos += length
    return frames


class DatagramFlow:
    """One call's flow: its datagrams, and the message streams of `messages` (requests) and
    `streams` (responses), when it has them.

    Datagram messages that arrive before the call has read the response's HEADERS (or its first
    other frame) are held, within `HELD_MESSAGES` and `HELD_BYTES`, then delivered in arrival order.
    Every datagram of the flow counts toward DATAGRAM_COUNT, including those dropped whole.
    """

    __slots__ = (
        "_closed",
        "_connection",
        "_decode",
        "_deliver",
        "_held",
        "_held_arrivals",
        "_held_bytes",
        "_open",
        "_timed",
        "_waiter",
        "id",
        "messages",
        "received",
        "receiving",
        "sending",
        "sent",
        "streams",
    )

    def __init__(
        self,
        connection: DatagramConnection,
        *,
        send: bool,
        receive: bool,
        decode: Callable[[int, bytes], bytes],
        deliver: Callable[[list[bytes], list[Arrival] | None], None],
        timed: bool = False,
    ) -> None:
        self._connection = connection
        self.id = 0
        """Set once the connection registered the flow."""
        self.sending = send
        """Whether the call sends its requests as datagrams: its schema marks them unreliable,
        and the request stream has not ended."""
        self.receiving = receive
        """Whether the responses stream, so that their datagram messages are accepted."""
        self._decode = decode
        """A message frame's payload, decompressed; raises for one to drop."""
        self._deliver = deliver
        """Takes the decompressed messages of a datagram, or those held, and their arrivals when the
        flow is `timed`."""
        self._timed = timed
        """Whether the call times its messages, which the flow then stamps as they arrive."""
        self.sent = 0
        """Datagrams the connection accepted, which DATAGRAM_COUNT reports."""
        self.received = 0
        self._open = False
        self._closed = False
        self._held: list[bytes] = []
        self._held_bytes = 0
        self._held_arrivals: list[Arrival] = []
        """The arrivals of the held messages, when the flow is timed."""
        self._waiter: asyncio.Future[None] | None = None
        self.messages: MessageStreamSender | None = None
        """Sends the requests on message streams, once the server's ANSWER accepted them."""
        self.streams: MessageStreamIntake | None = None
        """Receives the responses' message streams."""

    # Requests

    def send(self, frame: bytes) -> bool:
        """Sends a message frame as a datagram; `False` when it must go on the stream instead."""
        if not self.sending:
            return False
        if not self._connection.send_datagram(encode_varint(self.id) + frame):
            return False
        self.sent += 1
        return True

    def end_send(self) -> bytes:
        """Ends the request direction normally: the DATAGRAM_COUNT, then the STREAM_COUNT, to
        write before its end, for the datagrams and message streams it sent."""
        self.sending = False
        count = (
            encode_frame(FrameType.DATAGRAM_COUNT, encode_varint(self.sent)) if self.sent else b""
        )
        if self.messages is not None:
            count += self.messages.end()
        return count

    # Responses

    def on_datagram(self, payload: bytes) -> None:
        if not self.receiving or self._closed:
            return
        self.received += 1
        self._wake()
        frames = datagram_frames(payload)
        if frames is None:
            return
        try:
            messages = [self._decode(frame_type, data) for frame_type, data, _ in frames]
        except Exception:
            # A message that cannot be decompressed drops its datagram whole.
            return
        arrivals = None
        if self._timed:
            # Messages of a datagram arrive at once.
            at = self._connection.arrival_time()
            arrivals = [datagram_arrival(at, size) for _, _, size in frames]
        if self._open:
            self._deliver(messages, arrivals)
            return
        for index, message in enumerate(messages):
            if self._held and (
                len(self._held) >= HELD_MESSAGES or self._held_bytes + len(message) > HELD_BYTES
            ):
                return
            self._held.append(message)
            self._held_bytes += len(message)
            if arrivals is not None:
                self._held_arrivals.append(arrivals[index])

    def open(self) -> None:
        """The call read the response's HEADERS, or its first other frame: held messages and
        completed message streams are delivered, and later ones as they arrive."""
        if self._open:
            return
        self._open = True
        held, arrivals = self._held, self._held_arrivals
        self._held = []
        self._held_arrivals = []
        self._held_bytes = 0
        if held:
            self._deliver(held, arrivals if self._timed else None)
        if self.streams is not None:
            self.streams.open()

    async def await_count(self, count: int) -> None:
        """Waits until `count` datagrams have arrived, at most `COUNT_WAIT`, or the flow closes."""
        if self.received >= count or self._closed:
            return
        self._waiter = asyncio.get_running_loop().create_future()
        try:
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(COUNT_WAIT):
                    while self.received < count and not self._closed:
                        await self._waiter
                        self._waiter = asyncio.get_running_loop().create_future()
        finally:
            self._waiter = None

    def _wake(self) -> None:
        if self._waiter is not None and not self._waiter.done():
            self._waiter.set_result(None)

    def close(self) -> None:
        """Ends the flow: no more datagrams or message streams are sent, the request message
        streams not yet sent are reset, the response message streams still being read are stopped,
        and later datagrams and streams are dropped."""
        if self._closed:
            return
        self._closed = True
        self.sending = False
        self._held = []
        self._held_arrivals = []
        self._held_bytes = 0
        if self.messages is not None:
            self.messages.abandon()
        if self.streams is not None:
            self.streams.end()
        self._connection.close_flow(self.id)
        self._wake()
