"""The message stream format: a unidirectional stream that carries one message of a call's flow.

A message stream is the stream type (varint 0), the flow ID (varint) and TrevRPC frames to FIN,
which are exactly one MESSAGE or ZSTD_MESSAGE frame and any unknown frames. See
[Message Streams](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#message-streams).

A stream's cost counts toward the call's cumulative limit, which the reader checks as it reads.

This module only codes the format. `MessageStreamReader` takes a stream's bytes as they arrive, and
the transport runs one per received unidirectional stream (see `_message_flow`).
"""

from __future__ import annotations

from dataclasses import dataclass

from ._arrival import Arrival, ArrivalLog
from ._frames import DEFAULT_MAX_FRAME_SIZE, KNOWN_TYPES, FrameType
from ._varint import decode_varint, encode_varint

MESSAGE_STREAM_TYPE = 0x00
"""The type of a message stream, the first varint of a unidirectional stream."""


@dataclass(frozen=True, slots=True)
class ReceivedMessageStream:
    """A complete message stream: the flow it belongs to and its message frame, which is a
    MESSAGE or a ZSTD_MESSAGE."""

    flow: int
    frame_type: int
    payload: bytes
    charged: int
    """What the stream cost against the call's cumulative limit: each unknown frame's header and
    payload, and a MESSAGE's payload. A ZSTD_MESSAGE is charged nothing, since it is returned
    compressed: whoever decompresses it charges its decompressed size."""
    arrival: Arrival | None = None
    """When the message's frame arrived, if the reader recorded arrivals; the stream's type and
    flow ID are not part of it."""


@dataclass(frozen=True, slots=True)
class InvalidMessageStream:
    """A message stream that is a protocol error, which fails its call."""

    reason: str


@dataclass(frozen=True, slots=True)
class OverLimitMessageStream:
    """A message stream with a frame over the frame size limit, or that costs more than the call's
    cumulative limit has left. It fails its call with `ResourceExhausted`."""

    reason: str


@dataclass(frozen=True, slots=True)
class IgnoredStream:
    """A unidirectional stream that is not a message stream, ends before its flow ID, or names
    flow 0. It belongs to no call, and its receiver stops it."""


type MessageStreamResult = (
    ReceivedMessageStream | InvalidMessageStream | OverLimitMessageStream | IgnoredStream
)


def encode_message_stream(flow: int, frame: bytes | bytearray | memoryview) -> bytes:
    """The bytes of a message stream, from the stream type to FIN: `frame` is the message's
    complete, encoded MESSAGE or ZSTD_MESSAGE frame."""
    return b"".join((encode_varint(MESSAGE_STREAM_TYPE), encode_varint(flow), frame))


def message_stream_flow(head: bytes | bytearray | memoryview) -> int | IgnoredStream | None:
    """The flow a unidirectional stream belongs to, from the first bytes it received: the flow ID
    of a message stream, `IgnoredStream` for a stream that is not one for any call (another type,
    or flow 0), and `None` while the stream's type and flow ID have not arrived in full."""
    decoded = decode_varint(head, 0)
    if decoded is None:
        return None
    stream_type, pos = decoded
    if stream_type != MESSAGE_STREAM_TYPE:
        return IgnoredStream()
    decoded = decode_varint(head, pos)
    if decoded is None:
        return None
    return decoded[0] or IgnoredStream()


class MessageStreamReader:
    """Reads one unidirectional stream that arrives in pieces.

    `feed` takes the stream's bytes and returns its result as soon as that is known, and `finish`
    takes the end of the stream. The reader buffers at most the message frame, whose declared
    length is checked against `max_frame_size` and `budget` as soon as its header is read, before
    its payload is buffered. Unknown frames are skipped as they arrive, never buffered.

    `budget` is what remains of the call's cumulative limit, in bytes, or `None` for no limit. The
    stream charges it each unknown frame's header and payload and its message's size, which the
    result reports as `charged`, so the call can deduct it from the limit. A ZSTD_MESSAGE is
    returned still compressed and is not charged; its decompressor charges the decompressed size.
    A stream that charges
    more than the budget is `OverLimitMessageStream`.

    `arrivals` is the log of the reads that brought the stream's bytes, from its first byte, when
    the call times its messages: the caller adds each read to it before it feeds the bytes (a
    log may hold reads that were fed before the reader existed), and the result reports the
    message frame's arrival.
    """

    __slots__ = (
        "_arrival",
        "_base",
        "_budget",
        "_buffer",
        "_charged",
        "_flow",
        "_head",
        "_max_frame_size",
        "_message",
        "_pos",
        "_result",
        "_skip",
        "_start",
        "_want",
        "arrivals",
    )

    def __init__(
        self,
        max_frame_size: int = DEFAULT_MAX_FRAME_SIZE,
        budget: int | None = None,
        arrivals: ArrivalLog | None = None,
    ) -> None:
        self._max_frame_size = max_frame_size
        self._budget = budget
        self.arrivals = arrivals
        self._base = 0
        """The stream offset of the first byte of `_buffer`."""
        self._start = 0
        """The stream offset of the message frame being read."""
        self._arrival: Arrival | None = None
        self._head = bytearray()
        """The bytes of the stream type and the flow ID received so far."""
        self._flow: int | None = None
        self._buffer = bytearray()
        """The bytes of the frame being read, from `_pos`."""
        self._pos = 0
        self._skip = 0
        """The payload bytes of an unknown frame still to skip."""
        self._want: tuple[int, int] | None = None
        """The type and length of the message frame whose payload `_buffer` is collecting."""
        self._charged = 0
        self._message: tuple[int, bytes] | None = None
        self._result: MessageStreamResult | None = None

    @property
    def flow(self) -> int | None:
        """The flow ID, once the stream's type and flow ID arrived and it is a message stream."""
        return self._flow

    @property
    def result(self) -> MessageStreamResult | None:
        """The stream's result once known: every result but a received stream is known before
        FIN."""
        return self._result

    def feed(self, data: bytes | bytearray | memoryview) -> MessageStreamResult | None:
        """Takes received bytes. Returns a result other than `ReceivedMessageStream` once the
        bytes so far decide it, and `None` while the stream could still be a message stream. Bytes
        after a result are dropped."""
        if self._result is not None:
            return self._result
        if self._flow is None:
            self._head += data
            decoded = decode_varint(self._head, 0)
            if decoded is None:
                return None
            stream_type, pos = decoded
            if stream_type != MESSAGE_STREAM_TYPE:
                return self._decide(IgnoredStream())
            decoded = decode_varint(self._head, pos)
            if decoded is None:
                return None
            flow, pos = decoded
            if flow == 0:
                return self._decide(IgnoredStream())
            self._flow = flow
            data = memoryview(self._head)[pos:]
            self._buffer += data
            self._base = pos
            self._head = bytearray()
        else:
            self._buffer += data
        result = self._scan()
        if result is None and self._pos:
            del self._buffer[: self._pos]
            self._base += self._pos
            self._pos = 0
        return result

    def finish(self) -> MessageStreamResult:
        """Takes the end of the stream (FIN) and returns its result."""
        if self._result is not None:
            return self._result
        if self._flow is None:
            return self._decide(IgnoredStream())
        if self._want is not None or self._skip or self._buffer:
            return self._decide(InvalidMessageStream("truncated frame"))
        if self._message is None:
            return self._decide(InvalidMessageStream("no message"))
        return self._decide(
            ReceivedMessageStream(self._flow, *self._message, self._charged, self._arrival)
        )

    def _scan(self) -> MessageStreamResult | None:
        """Reads the frames in the buffer, charging each as soon as its header is read."""
        buffer = self._buffer
        while True:
            if self._skip:
                skipped = min(self._skip, len(buffer) - self._pos)
                self._pos += skipped
                self._skip -= skipped
                if self._skip:
                    return None
            if self._want is not None:
                frame_type, length = self._want
                if len(buffer) - self._pos < length:
                    return None
                end = self._pos + length
                self._message = (frame_type, bytes(buffer[self._pos : end]))
                if self.arrivals is not None:
                    self._arrival = self.arrivals.frame(self._start, self._base + end)
                self._pos = end
                self._want = None
            header = decode_varint(buffer, self._pos)
            if header is None:
                return None
            frame_type, pos = header
            header = decode_varint(buffer, pos)
            if header is None:
                return None
            length, pos = header
            if length > self._max_frame_size:
                return self._decide(
                    OverLimitMessageStream(
                        f"frame of {length} bytes exceeds the {self._max_frame_size}-byte limit"
                    )
                )
            if frame_type in (FrameType.MESSAGE, FrameType.ZSTD_MESSAGE):
                if self._message is not None:
                    return self._decide(InvalidMessageStream("more than one message"))
                # A ZSTD_MESSAGE is returned compressed, so it costs nothing here: whoever
                # decompresses it charges its decompressed size.
                cost = length if frame_type == FrameType.MESSAGE else 0
                self._want = (frame_type, length)
                self._start = self._base + self._pos
            elif frame_type in KNOWN_TYPES:
                return self._decide(InvalidMessageStream(f"frame of type {frame_type}"))
            else:
                cost = pos - self._pos + length
                self._skip = length
            self._charged += cost
            if self._budget is not None and self._charged > self._budget:
                return self._decide(
                    OverLimitMessageStream(f"stream exceeds the {self._budget}-byte limit")
                )
            self._pos = pos

    def _decide(self, result: MessageStreamResult) -> MessageStreamResult:
        self._result = result
        self._head = bytearray()
        self._buffer = bytearray()
        self._pos = 0
        self._message = None
        return result


def decode_message_stream(
    data: bytes | bytearray | memoryview,
    max_frame_size: int = DEFAULT_MAX_FRAME_SIZE,
    budget: int | None = None,
) -> MessageStreamResult:
    """Decodes a whole received unidirectional stream, from its type to FIN."""
    reader = MessageStreamReader(max_frame_size, budget)
    result = reader.feed(data)
    return reader.finish() if result is None else result


__all__ = [
    "MESSAGE_STREAM_TYPE",
    "IgnoredStream",
    "InvalidMessageStream",
    "MessageStreamReader",
    "MessageStreamResult",
    "OverLimitMessageStream",
    "ReceivedMessageStream",
    "decode_message_stream",
    "encode_message_stream",
    "message_stream_flow",
]
