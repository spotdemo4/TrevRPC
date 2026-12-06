"""When the messages of a call arrived: what `ResponseStream.recv_timed()` returns with each one.

A call that opts in with `message_timing=True` stamps the reads of the transport that bring bytes
of its streams, and a message's timing is resolved from those stamps once its frame is parsed. A
call that does not opt in stamps nothing.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class MessageTiming:
    """Says when a received response message arrived, and how many bytes it took on the wire.
    `ResponseStream.recv_timed()` returns it with each message of a call started with
    `message_timing=True`, and `None` for the others.

    The times are seconds on the event loop's clock (`loop.time()`, which is monotonic): they are
    taken when the runtime read the bytes from the transport, and only their differences, and
    differences to other times of the same clock, mean anything. A message that arrived as a
    datagram arrived at once, so its two times are equal. The bytes of a call's stream are stamped
    as they arrive, whether or not the caller is receiving, so a caller that falls behind does not
    squeeze the times together, until the call's read-ahead and the stream's flow control hold
    back the sender; messages on message streams and datagrams are stamped as they arrive too.
    Over QMux a read is a QMux record, and over native QUIC the datagrams one read of the socket
    returned.

    To estimate how fast the network delivers, divide `later_bytes` by the time from
    `first_byte_at` to `last_byte_at`: the bytes of the first read may have waited in a buffer, so
    they say nothing about how long they took to arrive. A message that arrived in one read has no
    later bytes, and gives no estimate.
    """

    first_byte_at: float
    """When the read that brought the first byte of the message's frame returned."""
    last_byte_at: float
    """When the read that brought the last byte of the message's frame returned."""
    wire_size: int
    """The size of the message's frame as it arrived, header included, and compressed if the
    message was. The prefix of a message stream and the flow ID of a datagram are not part of
    it."""
    later_bytes: int
    """How many of the `wire_size` bytes arrived after the read that brought the first byte."""


type Arrival = tuple[float, float, int, int]
"""The compact form of a `MessageTiming` (its fields in order) that travels with a received
message until the caller takes it."""


def datagram_arrival(at: float, wire_size: int) -> Arrival:
    """The arrival of a message frame of `wire_size` bytes in a datagram that arrived at `at`."""
    return (at, at, wire_size, 0)


def timing(arrival: Arrival | None) -> MessageTiming | None:
    """The `MessageTiming` of an arrival, `None` for a message that recorded nothing."""
    return None if arrival is None else MessageTiming(*arrival)


class ArrivalLog:
    """When the reads that brought the bytes of one stream returned, for a parser that reads the
    stream lazily and may be behind: each read is its end offset in the stream and its time, and
    reads of the same batch (same time) are one.

    `frame` resolves a frame from its offsets and forgets the reads before it, so frames must be
    resolved in stream order.
    """

    __slots__ = ("_reads", "received")

    def __init__(self) -> None:
        self._reads: deque[tuple[int, float]] = deque()
        self.received = 0
        """The bytes of the stream recorded so far."""

    def add(self, size: int, at: float) -> None:
        """Records a read of `size` bytes that returned at `at`."""
        if not size:
            return
        self.received += size
        reads = self._reads
        if reads and reads[-1][1] == at:
            reads[-1] = (self.received, at)
        else:
            reads.append((self.received, at))

    def frame(self, start: int, end: int) -> Arrival:
        """The arrival of the frame that spans the stream offsets `start` up to `end`, which the
        recorded reads cover."""
        reads = self._reads
        while reads[0][0] <= start:
            reads.popleft()
        first_end, first_at = reads[0]
        last_at = first_at
        if first_end < end:
            for read_end, read_at in reads:
                last_at = read_at
                if read_end >= end:
                    break
        return (first_at, last_at, end - start, max(0, end - first_end))
