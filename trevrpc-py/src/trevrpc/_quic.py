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
from ._datagram import MAX_DATAGRAM_FRAME_SIZE, SEND_QUEUE, DatagramReceiver
from ._frames import MAX_FRAME_HEADER_SIZE
from ._status import Code, TrevRpcError
from ._stream import CANCEL_CODE, Stream
from ._varint import decode_varint
from ._wire import RpcPriority

if TYPE_CHECKING:
    from aioquic.quic.connection import QuicNetworkPath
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

    This relies on aioquic 1.9's private methods and state (`_write_application` and what it
    calls, `_write_stream_limits`, `_on_max_stream_data_delivery`, `_streams_queue` and the
    recovery's `_pacer`), which the version bounds in pyproject.toml pin, and `test_quic` checks.
    """

    def __init__(self, *, configuration: QuicConfiguration, stream_window: int) -> None:
        super().__init__(configuration=configuration)
        self._loss._pacer = _Pacer(max_datagram_size=self._max_datagram_size)  # pyright: ignore[reportPrivateUsage]
        self._held: dict[int, int] = {}
        self._credit_due: set[int] = set()
        """Streams whose credit may need a MAX_STREAM_DATA frame."""
        self._stream_window = stream_window
        self._half_window = stream_window // 2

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

    def unsent(self, stream_id: int) -> int:
        """The stream's bytes written but not sent yet, or 0 for a stream aioquic forgot."""
        stream = self._streams.get(stream_id)
        if stream is None:
            return 0
        sender = stream.sender
        return sender._buffer_stop - sender.highest_offset  # pyright: ignore[reportPrivateUsage]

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
        something to send, in aioquic's service order. `_streams_queue` keeps every other stream
        in front of them, in its order."""
        ready: deque[QuicStream] = deque()
        idle: list[QuicStream] = []
        for stream in self._streams_queue:
            sender = stream.sender
            receiver = stream.receiver
            # `stream.is_finished`, without the property calls.
            if receiver.is_finished and sender.is_finished:
                self._logger.debug("Stream %d discarded", stream.stream_id)
                stream_id = cast("int", stream.stream_id)
                self._streams.pop(stream_id)
                if stream_is_client_initiated(stream_id) != self._is_client:
                    # Let the peer open a new stream for each one that closes (RFC 9000 section
                    # 4.6).
                    self._stream_limit(stream_id).value += 1
                continue
            if stream.is_blocked or (
                sender.buffer_is_empty and not sender.reset_pending and not receiver.stop_pending
            ):
                idle.append(stream)
            else:
                ready.append(stream)
        self._streams_queue = idle
        return ready

    def _write_streams(
        self,
        builder: QuicPacketBuilder,
        space: QuicPacketSpace,
        ready: deque[QuicStream],
        waiting: list[QuicStream],
    ) -> None:
        """aioquic's walk over the streams for one packet, from the front of `ready`, ending when
        the packet is full. A stream that writes data moves to the back of `ready`, as in aioquic.
        One that writes none while the packet has room has nothing it may send until the peer
        acknowledges or grants more, so it moves to `waiting` for the rest of the call."""
        # A stream leaves the front of `ready` only once its frames are written: a frame that does
        # not fit ends the whole call with QuicPacketBuilderStop.
        while ready:
            if builder.remaining_flight_space <= _MAX_STREAM_FRAME_OVERHEAD:
                return
            stream = ready[0]
            sender = stream.sender
            if stream.receiver.stop_pending:
                self._write_stop_sending_frame(builder=builder, stream=stream)
            if sender.reset_pending:
                # RESET_STREAM or RESET_STREAM_AT
                self._write_reset_stream_frame(builder=builder, stream=stream)
            if sender.buffer_is_empty:
                waiting.append(ready.popleft())
                continue
            remaining = builder.remaining_flight_space
            # STREAM, which after a RESET_STREAM_AT only carries data up to the reliable size.
            # The reset may be waiting for the credit this data makes the peer grant.
            self._remote_max_data_used += self._write_stream_frame(
                builder=builder,
                space=space,
                stream=stream,
                max_offset=min(
                    sender.highest_offset + self._remote_max_data - self._remote_max_data_used,
                    stream.max_stream_data_remote,
                ),
            )
            ready.popleft()
            if builder.remaining_flight_space == remaining:
                waiting.append(stream)
            else:
                ready.append(stream)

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
        pacer = self._loss._pacer  # pyright: ignore[reportPrivateUsage]

        # Building packets gives no stream more to send, so the streams that have something are
        # found once. Discarding finished ones here lets the first packet raise MAX_STREAMS.
        ready = self._ready_streams()
        waiting: list[QuicStream] = []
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

                self._write_streams(builder, space, ready, waiting)

                if builder.packet_is_empty:
                    break
                pacer.update_after_send(now=now)
        finally:
            # Behind the streams with nothing to send: the ones that had something, those still
            # holding data last, in the order they would be served next.
            self._streams_queue.extend(waiting)
            self._streams_queue.extend(ready)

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


class QuicTransport:
    """A client QUIC connection and its streams, on a connected UDP socket of its own."""

    kind: Literal["quic"] = "quic"

    def __init__(
        self,
        configuration: QuicConfiguration,
        sock: socket.socket,
        address: tuple[str, int],
        *,
        max_frame_size: int,
    ) -> None:
        loop = asyncio.get_running_loop()
        self._loop = loop
        self.max_frame_size = max_frame_size
        self._quic = _CreditConnection(
            configuration=configuration, stream_window=configuration.max_stream_data
        )
        self._sock: socket.socket | None = sock
        self._address = address
        self._send_queue: deque[bytes] = deque()
        self._streams: dict[int, Stream] = {}
        self._handshake: asyncio.Future[None] = loop.create_future()
        self._timer: asyncio.TimerHandle | None = None
        self._timer_at: float | None = None
        self._transmit_scheduled = False
        self._blocked: set[Stream] = set()
        self._closed_locally = False
        self.compression = ConnectionCompression()
        self.connection_metadata = ConnectionMetadataState()
        self._flows: dict[int, DatagramReceiver] = {}
        self._next_flow = 1
        self.datagrams_received = 0
        """DATAGRAM frames the connection received, for diagnostics."""
        self.bytes_sent = 0
        """UDP payload bytes the connection sent, for diagnostics and benchmarks."""
        self.bytes_received = 0
        """UDP payload bytes the connection received, for diagnostics and benchmarks."""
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
    ) -> QuicTransport:
        """Opens a connection and waits for its handshake."""
        loop = asyncio.get_running_loop()
        configuration = QuicConfiguration(
            is_client=True,
            alpn_protocols=[ALPN],
            server_name=server_name,
            max_stream_data=max_frame_size + MAX_FRAME_HEADER_SIZE,
            max_data=max(_CONNECTION_WINDOW, max_frame_size + MAX_FRAME_HEADER_SIZE),
            idle_timeout=idle_timeout,
            max_datagram_frame_size=MAX_DATAGRAM_FRAME_SIZE,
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
            protocol = cls(configuration, sock, address, max_frame_size=max_frame_size)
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
            await protocol.handshake(address)
        except BaseException:
            protocol.close()
            raise
        return protocol

    async def handshake(self, address: Any) -> None:
        self._quic.connect(address, now=self._loop.time())
        self._transmit()
        await asyncio.shield(self._handshake)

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
    ) -> Stream:
        """Opens a bidirectional stream; it reaches the peer with its first write. aioquic holds
        streams past the peer's stream limit until it grants more. It has no stream priorities, so
        `priority` reaches only the server, in the call's REQUEST."""
        if self.error is not None:
            raise self.error
        stream_id = self._quic.get_next_available_stream_id()
        stream = Stream(self, stream_id, max_frame_size)
        self._streams[stream_id] = stream
        return stream

    # Datagrams

    def open_flow(self, receiver: DatagramReceiver) -> int | None:
        """Registers a datagram flow, when the server accepts datagrams. IDs count up from 1 and
        are never reused on the connection."""
        if self.error is not None or self._quic.get_datagram_frame_capacity() is None:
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
        if len(self._quic._datagrams_pending) >= SEND_QUEUE:  # pyright: ignore[reportPrivateUsage]
            return False
        try:
            self._quic.send_datagram_frame(data)
        except DatagramFrameCapacityError, ConnectionStateError:
            return False
        self.transmit_soon()
        return True

    def _process_events(self) -> None:
        quic = self._quic
        while (event := quic.next_event()) is not None:
            match event:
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
                case events.HandshakeCompleted():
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
        self._flows.clear()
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
