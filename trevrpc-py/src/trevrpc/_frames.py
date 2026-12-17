"""TrevRPC frames: a QUIC varint type, a QUIC varint length, and a payload."""

from __future__ import annotations

from enum import IntEnum

from ._status import Code, TrevRpcError
from ._varint import decode_varint, encode_varint
from ._wire import RpcPriority


class FrameType(IntEnum):
    MESSAGE = 0x00
    REQUEST = 0x01
    HEADERS = 0x02
    STATUS = 0x03
    ZSTD_MESSAGE = 0x04
    ZSTD_STREAM_MESSAGE = 0x05
    ANSWER = 0x06
    DATAGRAM_COUNT = 0x07
    STREAM_COUNT = 0x08
    PRIORITY_UPDATE = 0x09
    FIELD_MESSAGE = 0x0A
    ZSTD_FIELD_MESSAGE = 0x0B


KNOWN_TYPES = frozenset(FrameType)

DEFAULT_MAX_FRAME_SIZE = 4 * 1024 * 1024
"""The default limit on a frame's payload, in bytes."""

MAX_FRAME_HEADER_SIZE = 16
"""Two 8-byte varints: a stream receive window of the frame size plus this always fits a frame."""

MAX_CONNECTION_WINDOW = 16 * 1024 * 1024
"""The largest connection receive window derived from stream windows."""

CLIENT_RECEIVE_STREAMS = 64
"""How many streams' windows a client's connection receive window holds, as far as
`MAX_CONNECTION_WINDOW` allows.

One stream must not be able to take all of the connection's credit. A stream that may hold a whole
frame unread otherwise fills the connection window by itself, and then every other response on the
connection waits for credit: some QUIC stacks, Quinn among them, admit a write against the
connection's credit before they apply stream priorities, so a server writing a bulk response keeps
winning the credit each MAX_DATA frame brings, and the other calls' responses wait for as long as it
runs."""


def client_connection_window(max_frame_size: int) -> int:
    """The connection receive window of a client whose largest frame is `max_frame_size`: room for
    `CLIENT_RECEIVE_STREAMS` stream windows, at most `MAX_CONNECTION_WINDOW`, and never less than
    one stream window."""
    stream_window = max_frame_size + MAX_FRAME_HEADER_SIZE
    return max(stream_window, min(MAX_CONNECTION_WINDOW, stream_window * CLIENT_RECEIVE_STREAMS))


def encode_frame(frame_type: int, payload: bytes | bytearray | memoryview) -> bytes:
    """Encodes a frame with minimal varints."""
    return b"".join((encode_varint(frame_type), encode_varint(len(payload)), payload))


def encode_priority_update_frame(priority: RpcPriority) -> bytes:
    """Encodes a PRIORITY_UPDATE frame, which changes a running call's priority."""
    return encode_frame(FrameType.PRIORITY_UPDATE, priority.encode())


class FrameReader:
    """Reads frames from a byte stream that arrives in pieces.

    Frames of unknown type are skipped. A declared length over the limit fails with
    `ResourceExhausted` before the payload is buffered, whatever the frame's type.
    """

    __slots__ = ("_buffer", "_max_frame_size", "_need", "_pos", "consumed", "frame_size")

    def __init__(self, max_frame_size: int = DEFAULT_MAX_FRAME_SIZE) -> None:
        self._buffer = bytearray()
        self._pos = 0
        self._need = 1
        """The buffer length `next` last found missing to read a frame."""
        self._max_frame_size = max_frame_size
        self.consumed = 0
        """Every byte read as part of a frame so far, skipped frames included."""
        self.frame_size = 0
        """The size of the frame `next` returned last, header included: it spans the stream
        offsets `consumed - frame_size` up to `consumed`."""

    @property
    def buffered(self) -> int:
        """The bytes received but not yet read as part of a frame."""
        return len(self._buffer) - self._pos

    @property
    def ready(self) -> bool:
        """Whether `next` may read a frame: `False` only while the bytes it last found missing
        have not all arrived. A reader woken for every piece of a frame spread over many
        datagrams would look for it each time."""
        return len(self._buffer) >= self._need

    def feed(self, data: bytes | bytearray | memoryview) -> None:
        """Appends received bytes."""
        pos = self._pos
        if pos and pos * 2 >= len(self._buffer):
            del self._buffer[:pos]
            self._pos = 0
            self._need -= pos
        self._buffer += data

    def next(self) -> tuple[int, bytes] | None:
        """Returns the next known frame's type and payload, or `None` until more bytes arrive."""
        buffer = self._buffer
        while True:
            start = self._pos
            header = decode_varint(buffer, start)
            if header is None:
                self._need = len(buffer) + 1
                return None
            frame_type, pos = header
            header = decode_varint(buffer, pos)
            if header is None:
                self._need = len(buffer) + 1
                return None
            length, pos = header
            if length > self._max_frame_size:
                raise TrevRpcError(
                    Code.RESOURCE_EXHAUSTED,
                    f"frame of {length} bytes exceeds the {self._max_frame_size}-byte limit",
                )
            end = pos + length
            if end > len(buffer):
                self._need = end
                return None
            self._pos = end
            self.consumed += end - start
            if frame_type in KNOWN_TYPES:
                self.frame_size = end - start
                # One copy: slicing the bytearray itself would copy twice.
                with memoryview(buffer) as view:
                    return frame_type, view[pos:end].tobytes()
