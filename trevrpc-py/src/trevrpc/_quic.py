"""Native QUIC: one aioquic connection per channel, driven from a UDP socket of its own.

aioquic's own asyncio streams neither pause writers nor hold back the peer, so this module drives
`QuicConnection` itself and keeps every stream's memory bounded:

- Writes wait until the stream's unsent bytes drop below `_SEND_LOW_WATER`, so a peer that stops
  reading blocks the writer at its own flow-control credit plus one frame.
- Stream receive credit follows what the call has read. `_CreditConnection` keeps aioquic from
  counting data it delivered as consumed until the call's frame reader takes it, so a slow reader
  holds the peer at the stream's window. Connection credit is returned as data arrives: a frame
  can only be read whole, so holding it for frames still arriving on many streams at once would
  stall every one of them once their parts fill the connection window. Unread bytes are bounded
  per call, by one frame and its header, not per connection: open calls x (`max_frame_size` +
  `MAX_FRAME_HEADER_SIZE`), where the server's stream limit caps the open calls (aioquic's
  default is 128, so 512 MiB at the default 4 MiB frame size). A connection-wide cap would have to
  hold back credit that some call is waiting for, which is the stall above.
- Message streams, the unidirectional streams the server opens, are routed to their call by the
  flow ID that follows their type (see `_message_flow`). aioquic gives the server 128 of them at a
  time, each with a window of one frame and its header, the same as the other streams, and returns
  that credit as each stream ends. `_CreditConnection` holds the credit of a stream back until its
  call has taken its message, so the streams a call has not taken are bounded as well. Streams the
  client opens for its own message streams are opened only with the server's credit, since aioquic
  would otherwise queue their data without limit until the server grants more.
"""

from __future__ import annotations

import asyncio
import socket
import ssl
from collections import deque
from typing import TYPE_CHECKING, Any, Literal, cast, override

from aioquic import tls
from aioquic.quic import events
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import (
    MAX_STREAM_DATA_FRAME_CAPACITY,
    QuicConnection,
    stream_is_client_initiated,
)
from aioquic.quic.exceptions import ConnectionStateError, DatagramFrameCapacityError
from aioquic.quic.packet import QuicFrameType, QuicPacketType
from aioquic.quic.packet_builder import QuicDeliveryState, QuicPacketBuilderStop
from aioquic.quic.recovery import QuicPacketPacer

from ._compression import ConnectionCompression
from ._connection_metadata import ConnectionMetadataState
from ._connection_stats import ConnectionStats, quic_stats
from ._datagram import MAX_DATAGRAM_FRAME_SIZE, SEND_QUEUE, DatagramReceiver
from ._frames import MAX_FRAME_HEADER_SIZE
from ._message_flow import MessageStreamIntake
from ._message_stream import IgnoredStream, message_stream_flow
from ._send_rank import DEFAULT_RANK, SendRank, SendRanks
from ._status import Code, TrevRpcError
from ._stream import CANCEL_CODE, Stream
from ._varint import decode_varint
from ._wire import RpcPriority

if TYPE_CHECKING:
    from collections.abc import Callable

    from aioquic._buffer import Buffer
    from aioquic.quic.connection import QuicNetworkPath, QuicReceiveContext
    from aioquic.quic.packet_builder import QuicPacketBuilder
    from aioquic.quic.recovery import QuicPacketSpace
    from aioquic.quic.stream import QuicStream

ALPN = "trevrpc/1"
"""The ALPN of native TrevRPC over QUIC, wire version 1."""

_SEND_LOW_WATER = 64 * 1024
"""A write returns once at most this many of the stream's bytes are still unsent."""

_CONNECTION_WINDOW = 16 * 1024 * 1024
"""The initial connection receive window, which aioquic grows while data is read quickly."""

_RECEIVE_BATCH = 64
"""The most datagrams read from the socket before the connection handles them and sends."""

_MAX_UDP_PAYLOAD = 65535
"""The largest UDP payload."""

_RECEIVE_BUFFER = 4 * 1024 * 1024
"""The socket receive buffer asked for, which holds datagrams while the loop is busy; the kernel
caps it at `net.core.rmem_max`."""


_MAX_STREAM_FRAME_OVERHEAD = 3 + 2 * 8
"""The most a STREAM frame takes besides its data, as aioquic writes it: its type, a two-byte
length, and varints of the stream ID and the offset."""

_TIMER_GRANULARITY = 0.001
"""How late the event loop's timers may fire: epoll waits in whole milliseconds."""


class _Pacer(QuicPacketPacer):
    """aioquic's pacer, with bursts of at least two timer ticks of sending.

    aioquic bursts at most 16 packets, but the event loop wakes the connection up to a millisecond
    late, so the pacer would hold the connection to about 16 packets per millisecond. Like quic-go,
    which never paces in steps under a millisecond, this lets a burst cover two milliseconds at
    the pacing rate; the congestion window still bounds what is in flight.
    """

    @override
    def update_rate(self, congestion_window: int, smoothed_rtt: float) -> None:
        super().update_rate(congestion_window, smoothed_rtt)
        self.bucket_max = max(self.bucket_max, 2 * _TIMER_GRANULARITY)


def _grow_receive_buffer(sock: socket.socket) -> None:
    try:
        if sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF) < _RECEIVE_BUFFER:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, _RECEIVE_BUFFER)
    except OSError:
        pass


_DEFAULT_KEY = (DEFAULT_RANK.urgency, DEFAULT_RANK.incremental)
"""The level of the streams without a priority."""


def _order(entry: tuple[int, QuicStream]) -> int:
    return entry[0]


class _CreditConnection(QuicConnection):
    """A `QuicConnection` whose stream receive credit follows what the application has read.

    aioquic counts stream data as consumed once it hands it over in a `StreamDataReceived`
    event, and grows windows from that. Here every byte delivered is held until `release` gives it
    back, and a stream's window stays at its initial size, which `stream_window` sets to one frame
    and its header, the most a call buffers. The connection's credit is aioquic's own.

    aioquic 1.9 walks every stream twice for every packet it builds, once for credit and once for
    data, which costs O(streams) per packet. `_write_application` replaces its packet loop, so
    that only a stream that released bytes or lost a MAX_STREAM_DATA frame is looked at for
    credit, and only the streams with something to send are walked for data, until the packet is
    full.

    aioquic has no stream priorities either: its walk serves every stream in turn. The streams
    given a priority (`prioritize`) send by their `SendRank`, as over QMux: a more urgent stream
    first, and at one urgency the non-incremental ones one at a time, then the incremental ones,
    which take turns of a frame each, as in aioquic. Streams without a priority rank as urgency 3,
    incremental, so that without any priorities the order is aioquic's.

    This relies on aioquic 1.9's private methods and state (`_write_application` and what it
    calls, `_write_stream_limits`, `_on_max_stream_data_delivery`, `_streams_queue` and the
    recovery's `_pacer`), which the version bounds in pyproject.toml pin, and `test_quic` checks.
    """

    def __init__(
        self,
        *,
        configuration: QuicConfiguration,
        stream_window: int,
        session_ticket_handler: Callable[[tls.SessionTicket], None] | None = None,
    ) -> None:
        super().__init__(configuration=configuration, session_ticket_handler=session_ticket_handler)
        self._loss._pacer = _Pacer(max_datagram_size=self._max_datagram_size)
        self._held: dict[int, int] = {}
        self._credit_due: set[int] = set()
        """Streams whose credit may need a MAX_STREAM_DATA frame."""
        self._pinned: set[int] = set()
        """The server's unidirectional streams that a call has not taken yet: aioquic's credit for
        a stream that ended is held back until `unpin`."""
        self.on_uni_credit: Callable[[], None] | None = None
        """Called when the server raises the number of unidirectional streams this side may open."""
        self.on_uni_stop: Callable[[int], None] | None = None
        """Called with the ID of a unidirectional stream this side opened when the server stops it
        (STOP_SENDING), after aioquic reset it."""
        self._stream_window = stream_window
        self._half_window = stream_window // 2
        self._ranks: dict[int, SendRank] = {}
        """The ranks of the streams given a priority other than the default, until aioquic
        discards them."""
        self._send_ranks = SendRanks()

    def hold(self, stream_id: int, size: int) -> None:
        """Counts `size` delivered bytes of a stream as not yet read."""
        self._held[stream_id] = self._held.get(stream_id, 0) + size

    def release(self, stream_id: int, size: int) -> None:
        """Counts `size` held bytes of a stream as read."""
        held = self._held.get(stream_id, 0) - size
        if held:
            self._held[stream_id] = held
        else:
            self._held.pop(stream_id, None)
        if stream_id in self._streams:
            self._credit_due.add(stream_id)

    def forget(self, stream_id: int) -> None:
        """Counts every held byte of a stream as read, for a stream nobody will read again."""
        self._held.pop(stream_id, None)
        self._credit_due.discard(stream_id)

    def pin(self, stream_id: int) -> None:
        """Holds back the credit for a unidirectional stream of the server's until `unpin`, once
        it has ended."""
        self._pinned.add(stream_id)

    def unpin(self, stream_id: int) -> None:
        """Lets aioquic return the credit for the stream when it has ended."""
        self._pinned.discard(stream_id)

    def consumed(self, stream_id: int) -> None:
        """Counts the data delivered on a stream so far as consumed: aioquic would, on delivery,
        but this class holds credit back until told otherwise. For a stream whose frames the
        call skips as they arrive, which would otherwise stop at its first window."""
        if stream_id in self._streams:
            self._credit_due.add(stream_id)

    def prioritize(self, stream_id: int, priority: RpcPriority | None) -> None:
        """Sends the stream by `priority` (urgency 3, incremental, for `None`) from the next
        packet on. A stream that is not incremental goes after those of its urgency given their
        priority before. Opening a stream sets it even without a priority, since aioquic hands an
        ID out again until a stream with it exists: whatever rank was left under the ID never
        carries over to the stream."""
        if priority is None:
            self._ranks.pop(stream_id, None)
            return
        rank = self._send_ranks.rank(priority)
        if rank == DEFAULT_RANK:
            self._ranks.pop(stream_id, None)
        else:
            self._ranks[stream_id] = rank

    def has_uni_credit(self) -> bool:
        """Whether the server's limit lets this side open another unidirectional stream. aioquic
        accepts a stream past the limit and holds its data until the server raises it."""
        return self.get_next_available_stream_id(is_unidirectional=True) // 4 < (
            self._remote_max_streams_uni
        )

    @override
    def _handle_max_streams_uni_frame(
        self, context: QuicReceiveContext, frame_type: int, buf: Buffer
    ) -> None:
        before = self._remote_max_streams_uni
        super()._handle_max_streams_uni_frame(context, frame_type, buf)
        if self.on_uni_credit is not None and self._remote_max_streams_uni > before:
            self.on_uni_credit()

    @override
    def _handle_stop_sending_frame(
        self, context: QuicReceiveContext, frame_type: int, buf: Buffer
    ) -> None:
        # aioquic answers a STOP_SENDING with a RESET_STREAM, which drops what of the stream is
        # unsent, but reports it only for a stream whose sending part is not ended yet. A message
        # stream is written with its end, so it is never reported, and would stay open until
        # the reset was acknowledged, and then count as sent.
        position = buf.tell()
        stream_id = buf.pull_uint_var()
        buf.seek(position)
        super()._handle_stop_sending_frame(context, frame_type, buf)
        if stream_id & 3 == 2 and self.on_uni_stop is not None:
            self.on_uni_stop(stream_id)

    def unsent(self, stream_id: int) -> int:
        """The stream's bytes written but not sent yet, or 0 for a stream aioquic forgot."""
        stream = self._streams.get(stream_id)
        if stream is None:
            return 0
        sender = stream.sender
        return sender._buffer_stop - sender.highest_offset

    def _write_credit(self, builder: QuicPacketBuilder, space: QuicPacketSpace) -> None:
        """Writes the MAX_STREAM_DATA frames that the streams in `_credit_due` need."""
        streams = self._streams
        for stream_id in tuple(self._credit_due):
            stream = streams.get(stream_id)
            if stream is None:
                self._credit_due.discard(stream_id)
            else:
                self._write_stream_limits(builder, space, stream)

    @override
    def _write_stream_limits(
        self, builder: QuicPacketBuilder, space: QuicPacketSpace, stream: QuicStream
    ) -> None:
        # aioquic's, with the window fixed and the bytes the stream holds unread not consumed.
        stream_id = cast("int", stream.stream_id)
        receiver = stream.receiver
        limit = stream.max_stream_data_local
        if receiver.final_size is not None or not limit:
            # The peer needs no more credit (RFC 9000 section 13.3).
            self._credit_due.discard(stream_id)
            return
        consumed = receiver.starting_offset() - self._held.get(stream_id, 0)
        if limit - consumed <= self._half_window:
            limit = stream.max_stream_data_local = consumed + self._stream_window
        if stream.max_stream_data_local_sent == limit:
            self._credit_due.discard(stream_id)
            return
        buf = builder.start_frame(
            QuicFrameType.MAX_STREAM_DATA,
            capacity=MAX_STREAM_DATA_FRAME_CAPACITY,
            handler=self._on_max_stream_data_delivery,
            handler_args=(stream,),
        )
        buf.push_uint_var(stream_id)
        buf.push_uint_var(limit)
        stream.max_stream_data_local_sent = limit
        self._credit_due.discard(stream_id)

    @override
    def _on_max_stream_data_delivery(self, delivery: QuicDeliveryState, stream: QuicStream) -> None:
        super()._on_max_stream_data_delivery(delivery, stream)
        if delivery != QuicDeliveryState.ACKED and stream.stream_id is not None:
            # Lost: `_write_credit` sends it again.
            self._credit_due.add(stream.stream_id)

    def _ready_streams(self) -> deque[QuicStream]:
        """Discards the finished streams, as aioquic does on its walk, and returns the ones with
        something to send, in aioquic's service order. `_streams_queue` keeps the rest of its
        order."""
        ready: deque[QuicStream] = deque()
        discarded: set[QuicStream] = set()
        queue = self._streams_queue
        for stream in queue:
            sender = stream.sender
            receiver = stream.receiver
            # `stream.is_finished`, without the property calls.
            if receiver.is_finished and sender.is_finished and stream.stream_id not in self._pinned:
                self._logger.debug("Stream %d discarded", stream.stream_id)
                stream_id = cast("int", stream.stream_id)
                self._streams.pop(stream_id)
                if stream_is_client_initiated(stream_id) != self._is_client:
                    # Let the peer open a new stream for each one that closes (RFC 9000 section
                    # 4.6).
                    self._stream_limit(stream_id).value += 1
                self._ranks.pop(stream_id, None)
                discarded.add(stream)
                continue
            if not (
                stream.is_blocked
                or (
                    sender.buffer_is_empty
                    and not sender.reset_pending
                    and not receiver.stop_pending
                )
            ):
                ready.append(stream)
        if discarded:
            self._streams_queue = [stream for stream in queue if stream not in discarded]
        return ready

    def _levels(self, ready: deque[QuicStream]) -> deque[tuple[deque[QuicStream], bool]]:
        """The streams of `ready` by rank, most urgent first, each level with whether its streams
        are incremental: per urgency, the non-incremental streams by order, then the incremental
        ones in `ready`'s order."""
        ranks = self._ranks
        if not ranks or not ready:
            return deque(((ready, True),))
        # By urgency, and at one urgency the non-incremental streams (False) first.
        buckets: dict[tuple[int, bool], list[tuple[int, QuicStream]]] = {}
        for stream in ready:
            rank = ranks.get(cast("int", stream.stream_id), DEFAULT_RANK)
            key = (rank.urgency, rank.incremental)
            bucket: list[tuple[int, QuicStream]] | None = buckets.get(key)
            if bucket is None:
                bucket = []
                buckets[key] = bucket
            bucket.append((rank.order, stream))
        if len(buckets) == 1 and _DEFAULT_KEY in buckets:
            return deque(((ready, True),))
        levels: deque[tuple[deque[QuicStream], bool]] = deque()
        for key in sorted(buckets):
            bucket = buckets[key]
            incremental = key[1]
            if not incremental:
                # Incremental streams all have order 0, and keep `ready`'s order.
                bucket.sort(key=_order)
            levels.append((deque(stream for _, stream in bucket), incremental))
        return levels

    def _write_streams(
        self,
        builder: QuicPacketBuilder,
        space: QuicPacketSpace,
        levels: deque[tuple[deque[QuicStream], bool]],
        served: list[QuicStream],
    ) -> None:
        """aioquic's walk over the streams for one packet, level by level from the most urgent
        (see `_levels`), ending when the packet is full. In an incremental level, a stream that
        writes data moves to the back, as in aioquic; in another, it keeps the front until it has
        nothing it may send. A stream that writes no data while the packet has room has nothing it
        may send until the peer acknowledges or grants more, so it leaves its level for the rest
        of the call, and a level that has none left gives way to the next. Each frame of new data
        appends its stream to `served`."""
        while levels:
            ready, incremental = levels[0]
            if self._write_level(builder, space, ready, incremental, served):
                return
            levels.popleft()

    def _write_level(
        self,
        builder: QuicPacketBuilder,
        space: QuicPacketSpace,
        ready: deque[QuicStream],
        incremental: bool,
        served: list[QuicStream],
    ) -> bool:
        """Writes the streams of one level of `_write_streams`; returns whether the packet is
        full."""
        # A stream leaves the front of `ready` only once its frames are written: a frame that does
        # not fit ends the whole call with QuicPacketBuilderStop.
        while ready:
            if builder.remaining_flight_space <= _MAX_STREAM_FRAME_OVERHEAD:
                return True
            stream = ready[0]
            sender = stream.sender
            if stream.receiver.stop_pending:
                self._write_stop_sending_frame(builder=builder, stream=stream)
            if sender.reset_pending:
                # RESET_STREAM or RESET_STREAM_AT
                self._write_reset_stream_frame(builder=builder, stream=stream)
            if sender.buffer_is_empty:
                ready.popleft()
                continue
            remaining = builder.remaining_flight_space
            # STREAM, which after a RESET_STREAM_AT only carries data up to the reliable size.
            # The reset may be waiting for the credit this data makes the peer grant.
            used = self._write_stream_frame(
                builder=builder,
                space=space,
                stream=stream,
                max_offset=min(
                    sender.highest_offset + self._remote_max_data - self._remote_max_data_used,
                    stream.max_stream_data_remote,
                ),
            )
            self._remote_max_data_used += used
            if used:
                # Only new data counts, as in aioquic: a stream that only resends lost data or its
                # end keeps its place.
                served.append(stream)
            if builder.remaining_flight_space == remaining:
                ready.popleft()
            elif incremental:
                ready.popleft()
                ready.append(stream)
        return False

    @override
    def _write_application(
        self, builder: QuicPacketBuilder, network_path: QuicNetworkPath, now: float
    ) -> None:
        # aioquic 1.9's, except for the streams: see `_write_credit` and `_write_streams`.
        crypto_stream: QuicStream | None = None
        if self._cryptos[tls.Epoch.ONE_RTT].send.is_valid():
            crypto = self._cryptos[tls.Epoch.ONE_RTT]
            crypto_stream = self._crypto_streams[tls.Epoch.ONE_RTT]
            packet_type = QuicPacketType.ONE_RTT
        elif self._cryptos[tls.Epoch.ZERO_RTT].send.is_valid():
            crypto = self._cryptos[tls.Epoch.ZERO_RTT]
            packet_type = QuicPacketType.ZERO_RTT
        else:
            return
        space = self._spaces[tls.Epoch.ONE_RTT]
        pacer = self._loss._pacer

        # Building packets gives no stream more to send, so the streams that have something are
        # found once. Discarding finished ones here lets the first packet raise MAX_STREAMS.
        levels = self._levels(self._ready_streams())
        served: list[QuicStream] = []
        try:
            while True:
                # apply pacing, except if we have ACKs to send
                if space.ack_at is None or space.ack_at >= now:
                    # None when the packet may go now, which aioquic leaves out of the annotation.
                    self._pacing_at = cast("float | None", pacer.next_send_time(now=now))
                    if self._pacing_at is not None:
                        break
                builder.start_packet(packet_type, crypto)

                # ACK, which a server sends for 0-RTT packets before the handshake completes (RFC
                # 9000 section 13.2.1), but not in 0-RTT packets.
                if (
                    packet_type == QuicPacketType.ONE_RTT
                    and space.ack_at is not None
                    and space.ack_at <= now
                ):
                    self._write_ack_frame(builder=builder, space=space, now=now)

                if self._handshake_complete:
                    self._write_control_frames(builder, network_path, space, now)

                # stream-level limits
                if self._credit_due:
                    self._write_credit(builder, space)

                # PING (user-request)
                if self._ping_pending:
                    self._write_ping_frame(builder, self._ping_pending)
                    self._ping_pending.clear()

                # PING (probe)
                if self._probe_pending:
                    self._write_ping_frame(builder, comment="probe")
                    self._probe_pending = False

                # CRYPTO
                if crypto_stream is not None and not crypto_stream.sender.buffer_is_empty:
                    self._write_crypto_frame(builder=builder, space=space, stream=crypto_stream)

                # DATAGRAM
                while self._datagrams_pending:
                    try:
                        self._write_datagram_frame(
                            builder=builder,
                            data=self._datagrams_pending[0],
                            frame_type=QuicFrameType.DATAGRAM_WITH_LENGTH,
                        )
                        self._datagrams_pending.popleft()
                    except QuicPacketBuilderStop:
                        break

                self._write_streams(builder, space, levels, served)

                if builder.packet_is_empty:
                    break
                pacer.update_after_send(now=now)
        finally:
            # The order aioquic's walk over every stream gives: the streams that sent no new data
            # keep their places, including one held back by flow control, and the ones that did
            # follow them, in the order they were last served. Most calls on a receiving client
            # send none.
            if served:
                # The streams served, the most recently served first, once each.
                latest = dict.fromkeys(reversed(served))
                queue = [stream for stream in self._streams_queue if stream not in latest]
                queue.extend(reversed(latest))
                self._streams_queue = queue

    def _write_control_frames(
        self,
        builder: QuicPacketBuilder,
        network_path: QuicNetworkPath,
        space: QuicPacketSpace,
        now: float,
    ) -> None:
        """aioquic 1.9's connection-level frames, which follow the ACK in each 1-RTT packet once
        the handshake completed."""
        # PATH_CHALLENGE, while the active path is not validated, which only happens on a server
        # whose client migrated (RFC 9000 section 9.3).
        if not (network_path.is_validated or network_path.local_challenge_sent):
            self._write_path_challenge_frame(builder=builder, network_path=network_path)

            # RFC 9000 section 8.2.4 recommends abandoning path validation after three times the
            # larger of the current PTO and the PTO of a new path, which uses the initial RTT.
            if network_path.validation_deadline is None:
                network_path.validation_deadline = now + 3 * max(
                    self._loss.get_probe_timeout(),
                    2 * self._configuration.initial_rtt,
                )

        # HANDSHAKE_DONE
        if self._handshake_done_pending:
            self._write_handshake_done_frame(builder=builder)
            self._handshake_done_pending = False

        # PATH RESPONSE
        while len(network_path.remote_challenges) > 0:
            self._write_path_response_frame(
                builder=builder, challenge=network_path.remote_challenges[0]
            )
            network_path.remote_challenges.popleft()

        # NEW_CONNECTION_ID
        for connection_id in self._host_cids:
            if not connection_id.was_sent:
                self._write_new_connection_id_frame(builder=builder, connection_id=connection_id)

        # RETIRE_CONNECTION_ID
        for sequence_number in self._retire_connection_ids[:]:
            self._write_retire_connection_id_frame(builder=builder, sequence_number=sequence_number)
            self._retire_connection_ids.pop(0)

        # STREAMS_BLOCKED
        if self._streams_blocked_pending:
            if self._streams_blocked_bidi:
                self._write_streams_blocked_frame(
                    builder=builder,
                    frame_type=QuicFrameType.STREAMS_BLOCKED_BIDI,
                    limit=self._remote_max_streams_bidi,
                )
            if self._streams_blocked_uni:
                self._write_streams_blocked_frame(
                    builder=builder,
                    frame_type=QuicFrameType.STREAMS_BLOCKED_UNI,
                    limit=self._remote_max_streams_uni,
                )
            self._streams_blocked_pending = False

        # MAX_DATA and MAX_STREAMS
        self._write_connection_limits(builder=builder, space=space)


class _UniStream:
    """A unidirectional stream of the server's, until its flow ID has arrived and a call's intake
    has it: the start of the stream, which holds its type and flow ID."""

    __slots__ = ("head", "intake")

    def __init__(self) -> None:
        self.head = bytearray()
        self.intake: MessageStreamIntake | None = None


class QuicTransport:
    """A client QUIC connection and its streams, on a connected UDP socket of its own."""

    kind: Literal["quic"] = "quic"
    message_streams = True

    def __init__(
        self,
        configuration: QuicConfiguration,
        sock: socket.socket,
        address: tuple[str, int],
        *,
        max_frame_size: int,
        session_ticket_handler: Callable[[tls.SessionTicket], None] | None = None,
    ) -> None:
        loop = asyncio.get_running_loop()
        self._loop = loop
        self.max_frame_size = max_frame_size
        self._quic = _CreditConnection(
            configuration=configuration,
            stream_window=configuration.max_stream_data,
            session_ticket_handler=session_ticket_handler,
        )
        self._sock: socket.socket | None = sock
        self._address = address
        self._send_queue: deque[bytes] = deque()
        self._streams: dict[int, Stream] = {}
        self._handshake: asyncio.Future[None] = loop.create_future()
        self.early = False
        """Whether the connection sends early data: it resumed a session that allows it, and was
        handed out before its handshake completed."""
        self._timer: asyncio.TimerHandle | None = None
        self._timer_at: float | None = None
        self._transmit_scheduled = False
        self._blocked: set[Stream] = set()
        self._closed_locally = False
        self.compression = ConnectionCompression()
        self.connection_metadata = ConnectionMetadataState()
        self._flows: dict[int, DatagramReceiver] = {}
        self._next_flow = 1
        self._uni: dict[int, _UniStream] = {}
        """The server's unidirectional streams that have not ended."""
        self._stopped_uni: set[int] = set()
        """The ones this side stopped, whose data is ignored until they end."""
        self._unsent_streams: dict[int, tuple[Callable[[int], None], Callable[[int], None]]] = {}
        """The message streams this side opened that have not gone out entirely, with what to call
        when they have and when the server stops one first."""
        self._credit_wakeups: set[Callable[[], None]] = set()
        self._quic.on_uni_credit = self._on_uni_credit
        self._quic.on_uni_stop = self._on_uni_stop
        self.datagrams_received = 0
        """DATAGRAM frames the connection received, for diagnostics."""
        self.bytes_sent = 0
        """UDP payload bytes the connection sent, for diagnostics and benchmarks."""
        self.bytes_received = 0
        """UDP payload bytes the connection received, for diagnostics and benchmarks."""
        self._arrival_at: float | None = None
        """When the latest read of the socket returned, once a timed call asked."""
        self.error: TrevRpcError | None = None
        """Why the connection ended, once it has."""
        self.closed: asyncio.Future[None] = loop.create_future()

    @classmethod
    async def connect(
        cls,
        host: str,
        port: int,
        *,
        server_name: str,
        cafile: str | None,
        cadata: bytes | None,
        verify: bool,
        max_frame_size: int,
        idle_timeout: float,
        session_ticket: tls.SessionTicket | None = None,
        session_ticket_handler: Callable[[tls.SessionTicket], None] | None = None,
        early_data: bool = False,
        handshake_timeout: float | None = None,
    ) -> QuicTransport:
        """Opens a connection and waits for its handshake. With `session_ticket` it resumes that
        session, and `session_ticket_handler` gets the session tickets the server sends for later
        connections. With `early_data` too, and a ticket that allows 0-RTT early data, it returns
        before the handshake completes: the calls marked for early data go out at once, and the
        others wait for the handshake (see `open_stream`). A handshake that has not completed
        within `handshake_timeout` then fails the connection, as the caller's own bound on the
        connection attempt no longer covers it."""
        loop = asyncio.get_running_loop()
        configuration = QuicConfiguration(
            is_client=True,
            alpn_protocols=[ALPN],
            server_name=server_name,
            max_stream_data=max_frame_size + MAX_FRAME_HEADER_SIZE,
            max_data=max(_CONNECTION_WINDOW, max_frame_size + MAX_FRAME_HEADER_SIZE),
            idle_timeout=idle_timeout,
            max_datagram_frame_size=MAX_DATAGRAM_FRAME_SIZE,
            session_ticket=session_ticket,
        )
        if verify:
            configuration.verify_mode = ssl.CERT_REQUIRED
            if cafile is not None or cadata is not None:
                configuration.load_verify_locations(cafile=cafile, cadata=cadata)
        else:
            configuration.verify_mode = ssl.CERT_NONE
        try:
            infos = await loop.getaddrinfo(host, port, type=socket.SOCK_DGRAM)
        except OSError as error:
            raise TrevRpcError(
                Code.UNAVAILABLE, f"transport unavailable: resolving {host}: {error}"
            ) from error
        if not infos:
            raise TrevRpcError(Code.UNAVAILABLE, f"transport unavailable: no address for {host}")
        family, _, _, _, sockaddr = infos[0]
        address = cast("tuple[str, int]", sockaddr[:2])
        sock = socket.socket(family, socket.SOCK_DGRAM)
        try:
            sock.setblocking(False)
            _grow_receive_buffer(sock)
            sock.connect(sockaddr)
            protocol = cls(
                configuration,
                sock,
                address,
                max_frame_size=max_frame_size,
                session_ticket_handler=session_ticket_handler,
            )
        except BaseException:
            sock.close()
            raise
        try:
            loop.add_reader(sock.fileno(), protocol._read_ready)
        except NotImplementedError:
            sock.close()
            raise TrevRpcError(
                Code.UNAVAILABLE,
                "transport unavailable: native QUIC needs an event loop that watches sockets, "
                "such as asyncio's selector event loop",
            ) from None
        try:
            await protocol.handshake(
                address, early_data=early_data, handshake_timeout=handshake_timeout
            )
        except BaseException:
            protocol.close()
            raise
        return protocol

    async def handshake(
        self, address: Any, *, early_data: bool = False, handshake_timeout: float | None = None
    ) -> None:
        """Starts the handshake and waits for it to complete, unless `early_data` lets the
        connection send early data, which it can once it resumed a session that allows it. The
        handshake of such a connection must then complete within `handshake_timeout`, or the
        connection fails: a server that no longer answers over UDP, or that moved, would
        otherwise leave it open until its idle timeout, with every call on it waiting."""
        self._quic.connect(address, now=self._loop.time())
        self._transmit()
        if early_data and self._quic._cryptos[tls.Epoch.ZERO_RTT].send.is_valid():
            self.early = True
            if handshake_timeout is not None:
                timer = self._loop.call_later(
                    handshake_timeout, self._handshake_timed_out, handshake_timeout
                )
                self._handshake.add_done_callback(lambda _: timer.cancel())
            return
        await asyncio.shield(self._handshake)

    def _handshake_timed_out(self, timeout: float) -> None:
        if self._handshake.done():
            return
        self._quic.close(reason_phrase="handshake timed out")
        self._transmit()
        self._terminated(
            TrevRpcError(
                Code.UNAVAILABLE,
                f"transport unavailable: the QUIC handshake did not complete within {timeout:g}s",
            )
        )

    # The socket

    def _read_ready(self) -> None:
        """Reads every datagram that is ready, up to `_RECEIVE_BATCH`, before handling the events
        they raise and sending once: building packets walks every stream, so doing it once per
        received datagram would cost O(streams) per packet."""
        sock = self._sock
        if sock is None:
            return
        quic = self._quic
        loop = self._loop
        address = self._address
        received = 0
        self._arrival_at = None
        for _ in range(_RECEIVE_BATCH):
            try:
                data = sock.recv(_MAX_UDP_PAYLOAD)
            except BlockingIOError, InterruptedError:
                break
            except OSError:
                # ICMP errors, such as an unreachable port, are left to QUIC's own timeouts: a
                # later datagram may still get through.
                continue
            received += len(data)
            quic.receive_datagram(data, address, now=loop.time())
        if received:
            self.bytes_received += received
            self._process_events()
            self._transmit()

    def arrival_time(self) -> float:
        """When the read of the socket whose datagrams are being handled returned, which is read
        from the clock once per read, and only for the calls that time their messages."""
        at = self._arrival_at
        if at is None:
            at = self._arrival_at = self._loop.time()
        return at

    def _send(self, data: bytes) -> None:
        if self._send_queue:
            self._send_queue.append(data)
            return
        sock = self._sock
        assert sock is not None
        try:
            sock.send(data)
        except BlockingIOError, InterruptedError:
            self._send_queue.append(data)
            self._loop.add_writer(sock.fileno(), self._write_ready)
        except OSError:
            # Like a lost packet, which QUIC recovers from.
            pass

    def _write_ready(self) -> None:
        sock = self._sock
        if sock is None:
            return
        queue = self._send_queue
        while queue:
            try:
                sock.send(queue[0])
            except BlockingIOError, InterruptedError:
                return
            except OSError:
                pass
            queue.popleft()
        self._loop.remove_writer(sock.fileno())

    def _close_socket(self) -> None:
        sock, self._sock = self._sock, None
        if sock is None:
            return
        self._send_queue.clear()
        self._loop.remove_reader(sock.fileno())
        self._loop.remove_writer(sock.fileno())
        sock.close()

    # Connection

    @property
    def is_open(self) -> bool:
        return self.error is None

    def connection_stats(self) -> ConnectionStats:
        """A snapshot of the connection's stats, as the client sees them."""
        return quic_stats(self._quic)

    def close(self) -> None:
        """Closes the connection; its calls fail with `CANCELLED`."""
        if self.error is not None:
            return
        self._closed_locally = True
        self._quic.close(reason_phrase="closed")
        self._transmit()
        # The CONNECTION_CLOSE is sent, so the calls are over whether or not it arrives.
        self._terminated(TrevRpcError(Code.CANCELLED, "transport closed locally"))

    async def open_stream(
        self,
        max_frame_size: int,
        priority: RpcPriority | None = None,
        *,
        early: bool = False,
    ) -> Stream:
        """Opens a bidirectional stream; it reaches the peer with its first write. aioquic holds
        streams past the peer's stream limit until it grants more. The stream sends by
        `priority`, its call's, or as urgency 3, incremental, without one.

        On a connection that sends early data, a stream opens at once only for a call that may go
        as early data (`early`): aioquic sends whatever is written before the handshake completes
        as 0-RTT, which anyone on the path can replay, so every other call waits for the
        handshake. When the server rejects 0-RTT, aioquic sends the early data again on the same
        streams once the handshake completes, so a call goes out once either way."""
        if self.error is not None:
            raise self.error
        if not early and not self._handshake.done():
            await asyncio.shield(self._handshake)
            if self.error is not None:
                raise self.error
        stream_id = self._quic.get_next_available_stream_id()
        self._quic.prioritize(stream_id, priority)
        stream = Stream(self, stream_id, max_frame_size)
        self._streams[stream_id] = stream
        return stream

    # Datagrams and message streams

    def open_flow(self, receiver: DatagramReceiver) -> int | None:
        """Registers a flow. A server that accepts no datagrams still takes message streams, which
        the call finds out from its ANSWER. IDs count up from 1 and are never reused on the
        connection."""
        if self.error is not None:
            return None
        flow_id = self._next_flow
        self._next_flow += 1
        self._flows[flow_id] = receiver
        return flow_id

    def close_flow(self, flow_id: int) -> None:
        self._flows.pop(flow_id, None)

    def send_datagram(self, data: bytes) -> bool:
        if self.error is not None:
            return False
        if len(self._quic._datagrams_pending) >= SEND_QUEUE:
            return False
        try:
            self._quic.send_datagram_frame(data)
        except DatagramFrameCapacityError, ConnectionStateError:
            return False
        self.transmit_soon()
        return True

    def write_message_stream(
        self,
        data: bytes,
        on_sent: Callable[[int], None],
        on_stopped: Callable[[int], None],
        priority: RpcPriority | None = None,
    ) -> int | None:
        if self.error is not None:
            raise self.error
        quic = self._quic
        if not quic.has_uni_credit():
            return None
        stream_id = quic.get_next_available_stream_id(is_unidirectional=True)
        quic.prioritize(stream_id, priority)
        quic.send_stream_data(stream_id, data, end_stream=True)
        self._unsent_streams[stream_id] = (on_sent, on_stopped)
        self.transmit_soon()
        return stream_id

    def prioritize_message_stream(self, stream_id: int, priority: RpcPriority) -> None:
        if stream_id in self._unsent_streams and self.error is None:
            self._quic.prioritize(stream_id, priority)

    def reset_message_stream(self, stream_id: int) -> bool:
        callbacks = self._unsent_streams.pop(stream_id, None)
        if callbacks is None:
            return False
        if self.error is not None:
            return True
        if self._quic.unsent(stream_id) == 0:
            # The end went out since the last look: the receiver may have read it.
            callbacks[0](stream_id)
            return False
        self._quic.reset_stream(stream_id, CANCEL_CODE)
        self.transmit_soon()
        return True

    def wake_on_stream_credit(self, wake: Callable[[], None]) -> None:
        self._credit_wakeups.add(wake)

    def cancel_wake_on_stream_credit(self, wake: Callable[[], None]) -> None:
        self._credit_wakeups.discard(wake)

    def _on_uni_stop(self, stream_id: int) -> None:
        """The server stopped a stream of this side's, which aioquic reset: if its end had not gone
        out, the message is dropped and the stream is not counted. One whose end went out is
        counted, since the server may have read it."""
        callbacks = self._unsent_streams.pop(stream_id, None)
        if callbacks is None:
            return
        # The reset keeps the unsent bytes in aioquic's count, so this still tells.
        callbacks[0 if self._quic.unsent(stream_id) == 0 else 1](stream_id)

    def _on_uni_credit(self) -> None:
        wakeups, self._credit_wakeups = self._credit_wakeups, set()
        for wake in wakeups:
            wake()

    def _on_uni_data(self, stream_id: int, data: bytes, end: bool) -> None:
        """Takes data of a unidirectional stream of the server's: its start names the flow, which
        decides what call gets the stream. A stream that belongs to no call is stopped."""
        if stream_id in self._stopped_uni:
            if end:
                self._stopped_uni.discard(stream_id)
            return
        state = self._uni.get(stream_id)
        if state is None:
            state = self._uni[stream_id] = _UniStream()
            self._quic.pin(stream_id)
        intake = state.intake
        if intake is None:
            head = state.head
            head += data
            flow = message_stream_flow(head)
            if flow is None:
                if end:
                    # Ended before its flow ID: it belongs to no call.
                    self._forget_uni(stream_id)
                return
            receiver = None if isinstance(flow, IgnoredStream) else self._flows.get(flow)
            intake = receiver.streams if receiver is not None else None
            if intake is None or not intake.accepts():
                # An unknown type (grease included), flow 0, an unknown or ended flow, a direction
                # that takes no message streams.
                if end:
                    self._forget_uni(stream_id)
                else:
                    self.stop_uni_stream(stream_id)
                return
            state.intake = intake
            data = bytes(head)
            state.head = bytearray()
        if end:
            del self._uni[stream_id]
        intake.on_data(stream_id, data, end)

    def _on_uni_reset(self, stream_id: int) -> None:
        self._stopped_uni.discard(stream_id)
        state = self._uni.pop(stream_id, None)
        if state is not None and state.intake is not None:
            state.intake.on_reset(stream_id)
        else:
            self._forget_uni(stream_id)

    def _forget_uni(self, stream_id: int) -> None:
        self._uni.pop(stream_id, None)
        self.release_uni_stream(stream_id)

    def stop_uni_stream(self, stream_id: int) -> None:
        if self._uni.pop(stream_id, None) is not None and self.error is None:
            self._stopped_uni.add(stream_id)
            self._quic.stop_stream(stream_id, CANCEL_CODE)
        self.release_uni_stream(stream_id)

    def release_uni_stream(self, stream_id: int) -> None:
        self._quic.unpin(stream_id)
        self.transmit_soon()

    def consume_uni_stream(self, stream_id: int) -> None:
        self._quic.consumed(stream_id)
        self.transmit_soon()

    def _process_events(self) -> None:
        quic = self._quic
        while (event := quic.next_event()) is not None:
            match event:
                case events.StreamDataReceived(stream_id=stream_id, data=data, end_stream=end) if (
                    stream_id & 2
                ):
                    self._on_uni_data(stream_id, data, end)
                case events.StreamReset(stream_id=stream_id) if stream_id & 2:
                    self._on_uni_reset(stream_id)
                case events.StreamDataReceived(stream_id=stream_id, data=data, end_stream=end):
                    stream = self._streams.get(stream_id)
                    if stream is None:
                        # A stream this side gave up on: its data is never read.
                        continue
                    if data:
                        quic.hold(stream_id, len(data))
                    stream.on_data(data, end)
                case events.StreamReset(stream_id=stream_id, error_code=code):
                    stream = self._streams.get(stream_id)
                    if stream is not None:
                        stream.on_reset(code)
                case events.StopSendingReceived(stream_id=stream_id, error_code=code):
                    stream = self._streams.get(stream_id)
                    if stream is not None:
                        stream.on_stop_sending(code)
                case events.DatagramFrameReceived(data=data):
                    self.datagrams_received += 1
                    decoded = decode_varint(data, 0)
                    if decoded is not None and decoded[0] != 0:
                        receiver = self._flows.get(decoded[0])
                        if receiver is not None:
                            receiver.on_datagram(data[decoded[1] :])
                case events.HandshakeCompleted(early_data_accepted=accepted):
                    if self.early and not accepted:
                        self._resend_early_data()
                    if not self._handshake.done():
                        self._handshake.set_result(None)
                case events.ConnectionTerminated(error_code=code, reason_phrase=reason):
                    if self._closed_locally:
                        error = TrevRpcError(Code.CANCELLED, "transport closed locally")
                    else:
                        detail = reason or f"error code {code}"
                        error = TrevRpcError(
                            Code.UNAVAILABLE, f"transport unavailable: connection closed: {detail}"
                        )
                    self._terminated(error)
                case _:
                    pass

    def _resend_early_data(self) -> None:
        """Sends the stream data of the 0-RTT packets again at once, now that the server rejected
        them. aioquic would too, but only once loss detection declared them lost, about a probe
        timeout after the handshake is confirmed, and as a loss that cuts the congestion window:
        the server never processed them, which is no sign of congestion.

        The server may have lowered the limits the session ticket remembered, such as how many
        streams this side may open, since it issued the ticket: aioquic sends the data again
        regardless, and a server that enforces the lower limits closes the connection."""
        quic = self._quic
        space = quic._spaces[tls.Epoch.ONE_RTT]
        early = tuple(
            packet
            for packet in space.sent_packets.values()
            if packet.packet_type == QuicPacketType.ZERO_RTT
        )
        if early:
            quic._loss._on_packets_lost(
                congestion_event=False, now=self._loop.time(), packets=early, space=space
            )

    def _terminated(self, error: TrevRpcError) -> None:
        if self.error is not None:
            return
        self.error = error
        if not self._handshake.done():
            self._handshake.set_exception(error)
            # Retrieved by connect(), which may itself have been cancelled.
            self._handshake.exception()
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        streams = list(self._streams.values())
        self._streams.clear()
        self._blocked.clear()
        flows = list(self._flows.values())
        self._flows.clear()
        self._uni.clear()
        self._stopped_uni.clear()
        self._unsent_streams.clear()
        self._on_uni_credit()
        for flow in flows:
            # A call that waits for message streams of a response that ended will not get them.
            if flow.streams is not None:
                flow.streams.end(error)
        for stream in streams:
            stream.on_connection_error(error)
        self._close_socket()
        if not self.closed.done():
            self.closed.set_result(None)

    def transmit_soon(self) -> None:
        """Sends what the connection has queued once the current callbacks are done, so that
        writes made together share packets."""
        if not self._transmit_scheduled and self.error is None:
            self._transmit_scheduled = True
            self._loop.call_soon(self._transmit)

    def _transmit(self) -> None:
        self._transmit_scheduled = False
        if self._sock is None or self.error is not None:
            return
        now = self._loop.time()
        for data, _ in self._quic.datagrams_to_send(now=now):
            self.bytes_sent += len(data)
            self._send(data)
        if self._unsent_streams:
            quic = self._quic
            for stream_id in [i for i in self._unsent_streams if quic.unsent(i) == 0]:
                self._unsent_streams.pop(stream_id)[0](stream_id)
        if self._blocked:
            for stream in list(self._blocked):
                if self._quic.unsent(stream.id) <= _SEND_LOW_WATER:
                    self._blocked.discard(stream)
                    stream.on_drained()
        self._schedule_timer()

    def _schedule_timer(self) -> None:
        timer_at = self._quic.get_timer()
        if timer_at == self._timer_at and self._timer is not None:
            return
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        self._timer_at = timer_at
        if timer_at is not None:
            self._timer = self._loop.call_at(timer_at, self._on_timer)

    def _on_timer(self) -> None:
        self._timer = None
        self._timer_at = None
        self._quic.handle_timer(now=self._loop.time())
        self._process_events()
        self._transmit()

    # Called by streams

    def write(self, stream: Stream, data: bytes, end: bool) -> bool:
        """Queues data on a stream; returns whether the stream has room for more."""
        self._quic.send_stream_data(stream.id, data, end_stream=end)
        self.transmit_soon()
        if self._quic.unsent(stream.id) <= _SEND_LOW_WATER:
            return True
        self._blocked.add(stream)
        return False

    def prioritize(self, stream: Stream, priority: RpcPriority) -> None:
        if stream.id in self._streams and self.error is None:
            # The connection was woken when the data was queued; the new place counts from its
            # next packet.
            self._quic.prioritize(stream.id, priority)

    def release(self, stream: Stream, size: int) -> None:
        self._quic.release(stream.id, size)
        self.transmit_soon()

    def reset_send(self, stream: Stream) -> None:
        """Resets the stream's send side with the cancel code."""
        if stream.id not in self._streams or self.error is not None:
            return
        self._blocked.discard(stream)
        self._quic.reset_stream(stream.id, CANCEL_CODE)
        self.transmit_soon()

    def abort(self, stream: Stream, *, reset: bool, stop: bool) -> None:
        """Resets the stream's send side and stops its receive side with the cancel code, and
        forgets it."""
        if self._streams.pop(stream.id, None) is None or self.error is not None:
            return
        self._blocked.discard(stream)
        if reset:
            self._quic.reset_stream(stream.id, CANCEL_CODE)
        if stop:
            self._quic.stop_stream(stream.id, CANCEL_CODE)
        self._quic.forget(stream.id)
        self.transmit_soon()

    def finished(self, stream: Stream) -> None:
        """Forgets a stream whose both sides ended."""
        self._streams.pop(stream.id, None)
        self._blocked.discard(stream)
        self._quic.forget(stream.id)
