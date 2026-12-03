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

from aioquic.quic import events
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import MAX_STREAM_DATA_FRAME_CAPACITY, QuicConnection
from aioquic.quic.exceptions import ConnectionStateError, DatagramFrameCapacityError
from aioquic.quic.packet import QuicFrameType
from aioquic.quic.packet_builder import QuicDeliveryState
from aioquic.quic.recovery import QuicPacketPacer

from ._compression import ConnectionCompression
from ._connection_metadata import ConnectionMetadataState
from ._datagram import MAX_DATAGRAM_FRAME_SIZE, SEND_QUEUE, DatagramReceiver
from ._frames import MAX_FRAME_HEADER_SIZE
from ._status import Code, TrevRpcError
from ._stream import CANCEL_CODE, Stream
from ._varint import decode_varint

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


class _PacketFull(Exception):
    """Ends aioquic's walk over the streams for a packet that has no room left for stream data."""


class _CreditConnection(QuicConnection):
    """A `QuicConnection` whose stream receive credit follows what the application has read.

    aioquic counts stream data as consumed once it hands it over in a `StreamDataReceived`
    event, and grows windows from that. Here every byte delivered is held until `release` gives it
    back, and a stream's window stays at its initial size, which `stream_window` sets to one frame
    and its header, the most a call buffers. The connection's credit is aioquic's own.

    aioquic builds every packet by walking all streams, which this keeps cheap: only a stream that
    released bytes or lost a MAX_STREAM_DATA frame is looked at for credit, and the walk over the
    streams with data to send ends once the packet is full.

    This relies on aioquic 1.9's private methods and state (`_write_application`,
    `_write_stream_limits`, `_write_stream_frame`, `_on_max_stream_data_delivery` and the recovery's
    `_pacer`), which the version bounds in pyproject.toml pin, and `test_quic` checks.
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

    @override
    def _write_stream_limits(
        self, builder: QuicPacketBuilder, space: QuicPacketSpace, stream: QuicStream
    ) -> None:
        # aioquic's, with the window fixed and the bytes the stream holds unread not consumed.
        # aioquic calls this for every stream in every packet it builds.
        stream_id = stream.stream_id
        if stream_id not in self._credit_due:
            return
        receiver = stream.receiver
        limit = stream.max_stream_data_local
        if receiver.final_size is not None or not limit:
            # The peer needs no more credit (RFC 9000 section 13.3).
            self._credit_due.discard(stream_id)  # pyright: ignore[reportArgumentType]
            return
        consumed = receiver.starting_offset() - self._held.get(stream_id, 0)  # pyright: ignore[reportArgumentType]
        if limit - consumed <= self._half_window:
            limit = stream.max_stream_data_local = consumed + self._stream_window
        if stream.max_stream_data_local_sent == limit:
            self._credit_due.discard(stream_id)  # pyright: ignore[reportArgumentType]
            return
        buf = builder.start_frame(
            QuicFrameType.MAX_STREAM_DATA,
            capacity=MAX_STREAM_DATA_FRAME_CAPACITY,
            handler=self._on_max_stream_data_delivery,
            handler_args=(stream,),
        )
        buf.push_uint_var(stream_id)  # pyright: ignore[reportArgumentType]
        buf.push_uint_var(limit)
        stream.max_stream_data_local_sent = limit
        self._credit_due.discard(stream_id)  # pyright: ignore[reportArgumentType]

    @override
    def _on_max_stream_data_delivery(self, delivery: QuicDeliveryState, stream: QuicStream) -> None:
        super()._on_max_stream_data_delivery(delivery, stream)
        if delivery != QuicDeliveryState.ACKED and stream.stream_id is not None:
            # Lost: aioquic sends it again from `_write_stream_limits`.
            self._credit_due.add(stream.stream_id)

    @override
    def _write_stream_frame(
        self,
        builder: QuicPacketBuilder,
        space: QuicPacketSpace,
        stream: QuicStream,
        max_offset: int,
    ) -> int:
        # aioquic offers each packet to every stream with data to send, even once the packet is
        # full: end the walk instead, and let `_write_application` start the next packet.
        if builder.remaining_flight_space <= _MAX_STREAM_FRAME_OVERHEAD:
            if not builder.packet_is_empty:
                raise _PacketFull
            return 0
        return super()._write_stream_frame(builder, space, stream, max_offset)

    @override
    def _write_application(
        self, builder: QuicPacketBuilder, network_path: QuicNetworkPath, now: float
    ) -> None:
        while True:
            try:
                super()._write_application(builder, network_path, now)
            except _PacketFull:
                # What aioquic does after each packet it fills, before it starts the next one.
                self._loss._pacer.update_after_send(now=now)  # pyright: ignore[reportPrivateUsage]
                continue
            return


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

    async def open_stream(self, max_frame_size: int) -> Stream:
        """Opens a bidirectional stream; it reaches the peer with its first write. aioquic holds
        streams past the peer's stream limit until it grants more."""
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
