"""Calls over native QUIC against the test server in server.py."""

from __future__ import annotations

import asyncio
import gc
import socket
import ssl
import tempfile
import unittest
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Unpack, override
from unittest import mock

import trevrpc
from aioquic._buffer import Buffer
from aioquic.quic import events
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import QuicConnection
from aioquic.quic.packet import QuicFrameType, QuicStreamFrame
from aioquic.quic.packet_builder import QuicDeliveryState
from aioquic.quic.recovery import QuicPacketPacer
from aioquic.quic.stream import QuicStream
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Code, Method, MethodKind, TrevRpcError
from trevrpc._quic import _RECEIVE_BATCH, ALPN, QuicTransport, _CreditConnection, _Pacer
from trevrpc._stream import Stream
from trevrpc._wire import RpcPriority

from .server import FLOOD_MESSAGE, HANG_GUARD, WAIT, TestServer, _certificate, start_server


def _method(name: str, kind: MethodKind) -> Method[StringValue, StringValue]:
    return Method(f"/test.Echo/{name}", kind, StringValue, StringValue)


UNARY = _method("Unary", MethodKind.UNARY)
SERVER_STREAM = _method("ServerStream", MethodKind.SERVER_STREAMING)
CLIENT_STREAM = _method("ClientStream", MethodKind.CLIENT_STREAMING)
BIDI = _method("Bidi", MethodKind.BIDI_STREAMING)
STOP_FIRST = _method("StopFirst", MethodKind.BIDI_STREAMING)
FLOOD_FAIL = _method("FloodFail", MethodKind.BIDI_STREAMING)
RESET = _method("Reset", MethodKind.UNARY)
TRUNCATE = _method("Truncate", MethodKind.UNARY)
DROP = _method("Drop", MethodKind.UNARY)
FLOOD = _method("Flood", MethodKind.SERVER_STREAMING)
HANG = _method("Hang", MethodKind.UNARY)
HANG_STREAM = _method("Hang", MethodKind.BIDI_STREAMING)


def s(value: str) -> StringValue:
    return StringValue(value=value)


class QuicTest(unittest.IsolatedAsyncioTestCase):
    """Runs over native QUIC; the `QMux` subclasses run the same tests over QMux over TLS."""

    server: TestServer
    channel: trevrpc.Channel
    transport: trevrpc.TransportPolicy = "quic"

    @override
    async def asyncSetUp(self) -> None:
        self.server = await self.start_server()
        self.channel = self.new_channel()

    def new_channel(self, **options: Unpack[trevrpc.ChannelOptions]) -> trevrpc.Channel:
        port = self.server.port if self.transport == "quic" else self.server.tcp_port
        settings: trevrpc.ChannelOptions = {
            "ca": self.server.ca,
            "server_name": "localhost",
            "transport": self.transport,
        }
        settings.update(options)
        return trevrpc.Channel(f"127.0.0.1:{port}", **settings)

    async def start_server(self) -> TestServer:
        return await start_server()

    @override
    async def asyncTearDown(self) -> None:
        await self.channel.close()
        self.server.close()

    async def expect_status(
        self, call: Awaitable[object], code: Code, timeout: float = WAIT
    ) -> TrevRpcError:
        with self.assertRaises(TrevRpcError) as caught:
            await asyncio.wait_for(call, timeout)
        self.assertEqual(caught.exception.code, code, caught.exception)
        return caught.exception

    def send_when_stopped(
        self, call: trevrpc.BidiStreamingCall[StringValue, StringValue]
    ) -> tuple[list[asyncio.Task[None]], mock._patch[object]]:
        """Patches streams to send on `call` the moment the server's STOP_SENDING arrives, before
        the call reads anything that came with it."""
        sends: list[asyncio.Task[None]] = []
        on_stop_sending = Stream.on_stop_sending

        def stopped(stream: Stream, code: int) -> None:
            on_stop_sending(stream, code)
            sends.append(asyncio.create_task(call.send(s("late")), eager_start=True))

        return sends, mock.patch.object(Stream, "on_stop_sending", stopped)


class CallTest(QuicTest):
    async def test_unary(self) -> None:
        reply = await self.channel.unary(UNARY, s("hello"), metadata={"suffix": "!"})
        self.assertEqual(reply.value, "hello!")
        self.assertEqual(self.server.calls[0].metadata, {"suffix": b"!"})

    async def test_unary_headers_and_trailers(self) -> None:
        headers: list[trevrpc.Metadata] = []
        trailers: list[trevrpc.Metadata] = []
        reply = await self.channel.unary(
            UNARY,
            s("headers"),
            on_response_headers=headers.append,
            on_response_metadata=trailers.append,
        )
        self.assertEqual(reply.value, "headers")
        self.assertEqual(headers, [{"h": b"1"}])
        self.assertEqual(trailers, [{"t": b"2"}])

    async def test_unary_error(self) -> None:
        error = await self.expect_status(
            self.channel.unary(UNARY, s("fail:5:missing")), Code.NOT_FOUND
        )
        self.assertEqual(error.message, "missing")

    async def test_unary_large(self) -> None:
        reply = await self.channel.unary(UNARY, s("x" * 1024 * 1024))
        self.assertEqual(len(reply.value), 1024 * 1024)

    async def test_concurrent_unary_calls_share_the_connection(self) -> None:
        replies = await asyncio.gather(*(self.channel.unary(UNARY, s(str(i))) for i in range(50)))
        self.assertEqual([r.value for r in replies], [str(i) for i in range(50)])
        self.assertEqual(len(self.server.connections), 1)

    async def test_server_stream(self) -> None:
        async with self.channel.server_stream(SERVER_STREAM, s("3")) as stream:
            self.assertEqual(await stream.headers(), {})
            values = [reply.value async for reply in stream]
            self.assertEqual((await stream.status()).code, Code.OK)
        self.assertEqual(values, ["0", "1", "2"])

    async def test_client_stream(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM)
        for value in "abc":
            await call.send(s(value))
        reply = await call.close_and_recv()
        self.assertEqual(reply.value, "abc")

    async def test_client_stream_send_all(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM)
        await call.send_all(s(v) for v in "xyz")
        self.assertEqual((await call.close_and_recv()).value, "xyz")

    async def test_bidi(self) -> None:
        async with self.channel.bidi_stream(BIDI) as call:
            for value in "123":
                await call.send(s(value))
                reply = await call.recv()
                assert reply is not None
                self.assertEqual(reply.value, value)
            await call.close_send()
            self.assertIsNone(await call.recv())

    async def test_bidi_error(self) -> None:
        call = self.channel.bidi_stream(BIDI)
        await call.send(s("1"))
        self.assertEqual((await call.recv() or s("")).value, "1")
        await call.send(s("fail:10:abort"))
        await self.expect_status(call.recv(), Code.ABORTED)
        # Once the server ended the call, sends report its outcome.
        await self.expect_status(call.send(s("2")), Code.ABORTED)


class FailureTest(QuicTest):
    async def test_send_racing_the_status_reports_it(self) -> None:
        """The server's STATUS and STOP_SENDING arrive in one packet: a send that runs before the
        call has read the STATUS reports the server's status, not the stopped stream."""
        call = self.channel.bidi_stream(BIDI)
        sends, patch = self.send_when_stopped(call)
        with patch:
            await call.send(s("fail:10:abort"))
            await self.server.changed.wait_until(lambda: bool(sends))
        await self.expect_status(sends[0], Code.ABORTED)
        await self.expect_status(call.recv(), Code.ABORTED)

    async def test_peer_stop_before_the_status(self) -> None:
        """The server stops the request stream, then fails the call: a send between the two
        waits for the status."""
        call = self.channel.bidi_stream(STOP_FIRST)
        sends, patch = self.send_when_stopped(call)
        with patch:
            await call.send(s("first"))
            await self.server.changed.wait_until(lambda: bool(sends))
        error = await self.expect_status(sends[0], Code.FAILED_PRECONDITION)
        self.assertEqual(error.message, "stopped")

    async def test_send_all_leaves_a_status_behind_unread_responses_to_them(self) -> None:
        """The server's status and STOP_SENDING come after more responses than the call reads
        ahead: `send_all()` stops sending and returns, and the responses end with the status."""
        call = self.channel.bidi_stream(FLOOD_FAIL)
        stopped = asyncio.Event()
        on_stop_sending = Stream.on_stop_sending

        def stop(stream: Stream, code: int) -> None:
            on_stop_sending(stream, code)
            stopped.set()

        async def requests() -> AsyncIterator[StringValue]:
            yield s("first")
            await stopped.wait()
            for _ in range(3):
                yield s("after")

        with mock.patch.object(Stream, "on_stop_sending", stop):
            await asyncio.wait_for(call.send_all(requests()), WAIT)
        responses: list[str] = []

        async def read() -> None:
            async for response in call:
                responses.append(response.value)

        await self.expect_status(read(), Code.ABORTED)
        self.assertEqual(responses, [str(i) for i in range(40)])

    async def test_peer_reset_is_cancelled(self) -> None:
        await self.expect_status(self.channel.unary(RESET, s("")), Code.CANCELLED)

    async def test_stream_ending_before_status_is_internal(self) -> None:
        await self.expect_status(self.channel.unary(TRUNCATE, s("")), Code.INTERNAL)

    async def test_connection_lost_mid_call_is_unavailable(self) -> None:
        await self.expect_status(self.channel.unary(DROP, s("")), Code.UNAVAILABLE)
        # The channel reconnects for the next call.
        self.assertEqual((await self.channel.unary(UNARY, s("again"))).value, "again")

    async def test_unary_deadline(self) -> None:
        # Connect first, so the deadline covers only the call: its request then reaches the
        # server however long the loop stalls, while a dial could outlast the deadline.
        await self.channel.unary(UNARY, s("connect"))
        await self.expect_status(
            self.channel.unary(HANG, s(""), timeout=0.2), Code.DEADLINE_EXCEEDED, HANG_GUARD
        )
        call = await self.server.call(1)
        self.assertGreater(call.timeout_nanos, 0)
        await self.server.ended(call)
        # The request was all sent and acknowledged, so only the response is stopped.
        self.assertEqual(call.stop_code, 1)

    async def test_streaming_deadline(self) -> None:
        call = self.channel.bidi_stream(HANG_STREAM, timeout=0.2)
        await self.expect_status(call.recv(), Code.DEADLINE_EXCEEDED, HANG_GUARD)

    async def test_cancelling_a_unary_call_stops_its_stream(self) -> None:
        task = asyncio.create_task(self.channel.unary(HANG, s("")))
        call = await self.server.call()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await self.server.ended(call)
        self.assertEqual(call.stop_code, 1)

    async def test_aclose_cancels_a_stream(self) -> None:
        stream = self.channel.bidi_stream(HANG_STREAM)
        await stream.send(s("x"))
        call = await self.server.call()
        await stream.aclose()
        await self.expect_status(stream.recv(), Code.CANCELLED)
        await self.server.ended(call)
        self.assertEqual(call.reset_code, 1)

    async def test_dropping_a_call_cancels_it(self) -> None:
        stream = self.channel.bidi_stream(HANG_STREAM)
        await stream.send(s("x"))
        call = await self.server.call()
        del stream
        gc.collect()
        await self.server.ended(call)
        self.assertEqual(call.reset_code, 1)

    async def test_frame_limit_above_the_channels_is_rejected(self) -> None:
        limit = self.channel.max_frame_size + 1
        await self.expect_status(
            self.channel.unary(UNARY, s("x"), max_frame_size=limit), Code.INVALID_ARGUMENT
        )
        with self.assertRaises(TrevRpcError) as caught:
            self.channel.bidi_stream(BIDI, max_frame_size=limit)
        self.assertEqual(caught.exception.code, Code.INVALID_ARGUMENT)

    async def test_frame_limit_below_the_channels_applies(self) -> None:
        await self.expect_status(
            self.channel.unary(UNARY, s("x" * 300), max_frame_size=200), Code.RESOURCE_EXHAUSTED
        )

    async def test_unreachable_server_is_unavailable(self) -> None:
        channel = trevrpc.Channel(
            "127.0.0.1:1", ca=self.server.ca, transport=self.transport, connect_timeout=0.5
        )
        await self.expect_status(channel.unary(UNARY, s("x")), Code.UNAVAILABLE, HANG_GUARD)

    async def test_untrusted_certificate_is_unavailable(self) -> None:
        port = self.server.port if self.transport == "quic" else self.server.tcp_port
        channel = trevrpc.Channel(f"127.0.0.1:{port}", transport=self.transport, connect_timeout=2)
        await self.expect_status(channel.unary(UNARY, s("x")), Code.UNAVAILABLE, HANG_GUARD)

    async def test_reconnects_after_the_connection_closes(self) -> None:
        await self.channel.unary(UNARY, s("a"))
        connection = self.channel._connection
        assert connection is not None
        self.server.connections[0].close()
        await asyncio.wait_for(connection.closed, WAIT)
        reply = await self.channel.unary(UNARY, s("b"))
        self.assertEqual(reply.value, "b")
        self.assertEqual(len(self.server.connections), 2)

    async def test_closed_channel_cancels_calls(self) -> None:
        task = asyncio.create_task(self.channel.unary(HANG, s("")))
        await self.server.call()
        await self.channel.close()
        await self.expect_status(task, Code.CANCELLED)


class FlowControlTest(QuicTest):
    async def test_a_slow_reader_holds_back_the_server(self) -> None:
        async with self.channel.server_stream(FLOOD, s("")) as stream:
            self.assertIsNotNone(await stream.recv())
            # Stop reading: the server is held at the read-ahead queue plus the stream window.
            call = await self.server.call()
            protocol = self.server.connections[0]
            limit = 1024 * 1024 + 2 * FLOOD_MESSAGE + trevrpc.DEFAULT_MAX_FRAME_SIZE + 64
            # Over 5 MiB has to pass first, which a loaded machine can take well over WAIT to
            # move: wait as long as it moves, and stop once it passes the limit.
            await self.server.changed.wait_while_progressing(
                lambda: call.blocked_at is not None or protocol.sent(call.stream_id) >= limit,
                lambda: protocol.sent(call.stream_id),
            )
            sent = call.blocked_at
            self.assertIsNotNone(sent, f"the server sent {protocol.sent(call.stream_id)} bytes")
            assert sent is not None
            self.assertLess(sent, limit)
            # Reading again releases it.
            for _ in range(64):
                await stream.recv()
            await self.server.changed.wait_until(lambda: protocol.sent(call.stream_id) > sent)

    async def test_frames_arriving_together_on_many_streams_all_arrive(self) -> None:
        """Responses that pass the connection window together all arrive: the parts of frames
        still arriving hold back only their own streams, never the whole connection."""
        frame = 64 * 1024
        value = "x" * (frame * 3 // 4)
        # The connection window down to one frame, which is what QMux has anyway.
        with mock.patch("trevrpc._quic._CONNECTION_WINDOW", frame):
            channel = self.new_channel(max_frame_size=frame)
            calls = asyncio.gather(*(channel.unary(UNARY, s(value)) for _ in range(16)))
            calls.add_done_callback(lambda _: self.server.changed.notify())
            try:
                # 1.5 MiB moves through both ends in this one process, which a loaded machine can
                # take well over WAIT to do: wait as long as it moves.
                await self.server.changed.wait_while_progressing(
                    calls.done, lambda: sum(c.moved() for c in self.server.connections)
                )
                replies = calls.result()
            finally:
                calls.cancel()
                await channel.close()
        self.assertEqual([len(r.value) for r in replies], [len(value)] * 16)


class StreamLimitTest(QuicTest):
    @override
    async def start_server(self) -> TestServer:
        return await start_server(max_streams=4)

    async def test_calls_wait_for_stream_credit(self) -> None:
        """More concurrent calls than the server allows streams wait for credit instead of
        breaking the connection."""
        replies = await asyncio.wait_for(
            asyncio.gather(*(self.channel.unary(UNARY, s(str(i))) for i in range(40))), WAIT
        )
        self.assertEqual([r.value for r in replies], [str(i) for i in range(40)])
        self.assertEqual(len(self.server.connections), 1)


class ByteCountTest(QuicTest):
    async def test_the_connection_counts_the_udp_payload_it_sends_and_receives(self) -> None:
        await self.channel.unary(UNARY, s("hello"))
        connection = self.channel._connection
        assert isinstance(connection, QuicTransport)
        sent, received = connection.bytes_sent, connection.bytes_received
        # At least the client's 1200-byte Initial and the server's handshake.
        self.assertGreaterEqual(sent, 1200)
        self.assertGreater(received, 0)

        large = "x" * 100_000
        reply = await self.channel.unary(UNARY, s(large))
        self.assertEqual(large, reply.value)
        self.assertGreater(connection.bytes_sent - sent, len(large))
        self.assertGreater(connection.bytes_received - received, len(large))


class QMuxCallTest(CallTest):
    transport = "tcp"


class QMuxFailureTest(FailureTest):
    transport = "tcp"


class QMuxFlowControlTest(FlowControlTest):
    transport = "tcp"


class QMuxStreamLimitTest(StreamLimitTest):
    transport = "tcp"


class RaceTest(QuicTest):
    """The `auto` policy: QUIC, with QMux over TLS racing it after the fallback delay."""

    def racing_channel(
        self, udp_port: int, **options: Unpack[trevrpc.ChannelOptions]
    ) -> trevrpc.Channel:
        settings: trevrpc.ChannelOptions = {
            "ca": self.server.ca,
            "server_name": "localhost",
            "transport": "auto",
            "tcp_address": f"127.0.0.1:{self.server.tcp_port}",
        }
        settings.update(options)
        return trevrpc.Channel(f"127.0.0.1:{udp_port}", **settings)

    async def test_quic_wins_when_it_connects(self) -> None:
        channel = self.racing_channel(self.server.port)
        self.addAsyncCleanup(channel.close)
        self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a")
        self.assertEqual(channel.transport, "quic")

    async def test_falls_back_when_udp_is_blocked(self) -> None:
        # Nothing answers this UDP port, so QUIC never connects.
        channel = self.racing_channel(self.unused_udp_port(), fallback_delay=0.05)
        self.addAsyncCleanup(channel.close)
        self.assertEqual((await channel.unary(UNARY, s("a"))).value, "a")
        self.assertEqual(channel.transport, "qmux")

    async def test_reconnects_over_qmux_until_the_reprobe_interval(self) -> None:
        channel = self.racing_channel(
            self.unused_udp_port(), fallback_delay=0.05, reprobe_interval=60
        )
        self.addAsyncCleanup(channel.close)
        await channel.unary(UNARY, s("a"))
        connection = channel._connection
        assert connection is not None
        self.server.connections[-1].close()
        await asyncio.wait_for(connection.closed, WAIT)
        # QUIC would take a fallback delay to give up on; the reconnect skips it.
        with mock.patch.object(channel, "_dial_quic", side_effect=AssertionError("raced QUIC")):
            self.assertEqual((await channel.unary(UNARY, s("b"))).value, "b")
        self.assertEqual(channel.transport, "qmux")

    async def test_both_failing_is_unavailable(self) -> None:
        channel = trevrpc.Channel(
            "127.0.0.1:1", ca=self.server.ca, transport="auto", connect_timeout=0.5
        )
        error = await self.expect_status(channel.unary(UNARY, s("x")), Code.UNAVAILABLE, HANG_GUARD)
        self.assertIn(";", error.message)

    @staticmethod
    def unused_udp_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]


class _FakeBuilder:
    """Collects the frames `_write_credit` writes."""

    def __init__(self) -> None:
        self.frames: list[tuple[int, int, int]] = []
        self.quic_logger_frames: list[object] = []
        self._buffers: list[tuple[int, Buffer]] = []

    def start_frame(
        self, frame_type: int, capacity: int, handler: object, handler_args: object
    ) -> Buffer:
        del handler, handler_args
        buffer = Buffer(capacity=capacity)
        self._buffers.append((frame_type, buffer))
        return buffer

    def take(self) -> list[tuple[int, int, int]]:
        """Each frame's type, stream ID and limit, since the last call."""
        frames: list[tuple[int, int, int]] = []
        for frame_type, buffer in self._buffers:
            buffer.seek(0)
            frames.append((frame_type, buffer.pull_uint_var(), buffer.pull_uint_var()))
        self._buffers.clear()
        return frames


class CreditConnectionTest(unittest.TestCase):
    """`_CreditConnection` looks at a stream for credit only when its reader released bytes or a
    MAX_STREAM_DATA frame was lost."""

    @override
    def setUp(self) -> None:
        self.quic = _CreditConnection(
            configuration=QuicConfiguration(is_client=True, max_stream_data=1000),
            stream_window=1000,
        )
        self.stream = self.quic._get_or_create_stream_for_send(0)
        self.builder = _FakeBuilder()

    def deliver(self, size: int) -> None:
        receiver = self.stream.receiver
        receiver.handle_frame(QuicStreamFrame(data=b"x" * size, offset=receiver.starting_offset()))
        self.quic.hold(0, size)

    def write_limits(self) -> list[tuple[int, int, int]]:
        self.quic._write_credit(self.builder, mock.Mock())  # pyrefly: ignore[bad-argument-type]
        return self.builder.take()

    def test_held_bytes_raise_no_credit_until_released(self) -> None:
        self.deliver(800)
        self.assertEqual(self.write_limits(), [])
        self.quic.release(0, 800)
        self.assertEqual(self.write_limits(), [(QuicFrameType.MAX_STREAM_DATA, 0, 1800)])
        self.assertEqual(self.write_limits(), [])

    def test_a_release_leaving_over_half_the_window_raises_nothing(self) -> None:
        self.deliver(400)
        self.quic.release(0, 400)
        self.assertEqual(self.write_limits(), [])

    def test_a_lost_limit_is_sent_again(self) -> None:
        self.deliver(800)
        self.quic.release(0, 800)
        self.assertEqual(self.write_limits(), [(QuicFrameType.MAX_STREAM_DATA, 0, 1800)])
        self.quic._on_max_stream_data_delivery(QuicDeliveryState.LOST, self.stream)
        self.assertEqual(self.write_limits(), [(QuicFrameType.MAX_STREAM_DATA, 0, 1800)])
        self.quic._on_max_stream_data_delivery(QuicDeliveryState.ACKED, self.stream)
        self.assertEqual(self.write_limits(), [])

    def test_a_forgotten_stream_is_not_looked_at(self) -> None:
        self.deliver(800)
        self.quic.release(0, 800)
        self.quic.forget(0)
        self.assertEqual(self.write_limits(), [])


_CLIENT = ("127.0.0.1", 50000)
_SERVER = ("127.0.0.1", 4433)


class PacketWalkTest(unittest.TestCase):
    """`_CreditConnection` builds packets from the streams with something to send, ending the walk
    over them at a full packet, against an aioquic server in memory."""

    server_max_stream_data = QuicConfiguration.max_stream_data

    @override
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        cert, key = _certificate(Path(directory.name))
        server_configuration = QuicConfiguration(
            is_client=False, alpn_protocols=[ALPN], max_stream_data=self.server_max_stream_data
        )
        server_configuration.load_cert_chain(str(cert), str(key))
        client_configuration = QuicConfiguration(
            is_client=True, alpn_protocols=[ALPN], server_name="localhost"
        )
        client_configuration.verify_mode = ssl.CERT_NONE
        self.client = _CreditConnection(
            configuration=client_configuration,
            stream_window=client_configuration.max_stream_data,
        )
        self.server = QuicConnection(
            configuration=server_configuration,
            original_destination_connection_id=self.client.original_destination_connection_id,
        )
        self.now = 0.0
        self.sent = 0
        self.received: dict[int, bytearray] = {}
        self.arrivals: list[int] = []
        """The stream of each piece of data the server received, in order."""
        self.ended: set[int] = set()
        self.resets: set[int] = set()
        self.client.connect(_SERVER, now=self.now)
        self.exchange(lambda: self.client._handshake_confirmed)

    def exchange(self, done: Callable[[], bool]) -> None:
        """Moves datagrams both ways, 10 ms apart, until `done()`."""
        for _ in range(500):
            if done():
                return
            for data, _ in self.client.datagrams_to_send(now=self.now):
                self.sent += 1
                self.server.receive_datagram(data, _CLIENT, now=self.now)
            for data, _ in self.server.datagrams_to_send(now=self.now):
                self.client.receive_datagram(data, _SERVER, now=self.now)
            while (event := self.server.next_event()) is not None:
                if isinstance(event, events.StreamDataReceived):
                    self.received.setdefault(event.stream_id, bytearray()).extend(event.data)
                    if event.data:
                        self.arrivals.append(event.stream_id)
                    if event.end_stream:
                        self.ended.add(event.stream_id)
                elif isinstance(event, events.StreamReset):
                    self.resets.add(event.stream_id)
            while self.client.next_event() is not None:
                pass
            self.now += 0.01
            for connection in (self.client, self.server):
                timer = connection.get_timer()
                if timer is not None and timer <= self.now:
                    connection.handle_timer(now=self.now)
        self.fail("the exchange did not finish")

    def test_streams_sharing_packets_all_arrive_and_full_packets_end_the_walk(self) -> None:
        sent: dict[int, bytes] = {}
        for index in range(16):
            stream_id = self.client.get_next_available_stream_id()
            sent[stream_id] = bytes([index]) * 5000
            self.client.send_stream_data(stream_id, sent[stream_id], end_stream=True)
        original = _CreditConnection._write_stream_frame
        self.sent = 0
        with mock.patch.object(
            _CreditConnection, "_write_stream_frame", autospec=True, side_effect=original
        ) as walk:
            self.exchange(lambda: self.ended == set(sent))
        self.assertEqual({k: bytes(v) for k, v in self.received.items()}, sent)
        # aioquic alone offers every packet to each stream with data left, here 1,163 times for 70
        # datagrams. Ending the walk at a full packet visits about two streams per packet, plus
        # one scan of every stream when the congestion window leaves no room for a packet.
        self.assertLess(walk.call_count, 4 * self.sent)

    def open_idle_streams(self, count: int) -> list[int]:
        """Opens streams that sent a little and are left open with nothing more to send."""
        stream_ids: list[int] = []
        for _ in range(count):
            stream_id = self.client.get_next_available_stream_id()
            self.client.send_stream_data(stream_id, b"idle")
            stream_ids.append(stream_id)
        self.exchange(lambda: all(len(self.received.get(i, b"")) == 4 for i in stream_ids))
        return stream_ids

    def test_streams_with_nothing_to_send_are_not_walked_for_each_packet(self) -> None:
        self.open_idle_streams(32)
        stream_id = self.client.get_next_available_stream_id()
        self.client.send_stream_data(stream_id, b"x" * 100_000, end_stream=True)
        self.assertEqual(len(self.client._streams_queue), 33)
        visits = 0
        original = _CreditConnection._ready_streams

        def ready_streams(connection: _CreditConnection) -> deque[QuicStream]:
            nonlocal visits
            visits += len(connection._streams_queue)
            return original(connection)

        self.sent = 0
        with (
            mock.patch.object(_CreditConnection, "_ready_streams", ready_streams),
            mock.patch.object(_CreditConnection, "_write_stream_limits", autospec=True) as limits,
        ):
            self.exchange(lambda: stream_id in self.ended)
        self.assertEqual(bytes(self.received[stream_id]), b"x" * 100_000)
        # aioquic looks at all 33 streams for every packet it builds, here 3,465 times for 89
        # datagrams. Once per stream and call is 561, and no stream held bytes for credit.
        self.assertLess(visits, 10 * self.sent)
        limits.assert_not_called()

    def test_a_reset_of_a_stream_with_nothing_to_send_is_sent(self) -> None:
        idle = self.open_idle_streams(4)
        self.client.reset_stream(idle[2], 1)
        self.exchange(lambda: idle[2] in self.resets)
        self.assertEqual(self.resets, {idle[2]})

    def test_a_stream_held_back_by_connection_credit_keeps_its_turn(self) -> None:
        # A has data queued and no connection credit left, and B is idle, as when every call
        # uploading at once used up the server's window and another call starts sending.
        a, b = self.open_idle_streams(2)
        client = self.client
        stream_a, stream_b = client._streams[a], client._streams[b]
        client._remote_max_data = client._remote_max_data_used
        client.send_stream_data(a, b"a" * 10_000)
        client.datagrams_to_send(now=self.now)
        sent: list[tuple[int, int]] = []
        for _ in range(6):
            # A transmit that can send no stream data, like one with only an ACK, then one with
            # 500 bytes of new connection credit, after B is given 500 bytes too. Nothing goes to
            # the server: the test grants the credit itself.
            client.datagrams_to_send(now=self.now)
            client.send_stream_data(b, b"b" * 500)
            client._remote_max_data += 500
            before = stream_a.sender.highest_offset, stream_b.sender.highest_offset
            client.datagrams_to_send(now=self.now)
            sent.append(
                (
                    stream_a.sender.highest_offset - before[0],
                    stream_b.sender.highest_offset - before[1],
                )
            )
        # aioquic's order: A keeps its place in front of B while it can send nothing, so the two
        # take turns. Putting A behind the idle B instead gave B the credit every time.
        self.assertEqual(sent, [(500, 0), (0, 500)] * 3)

    def test_the_next_transmit_starts_after_the_stream_served_last(self) -> None:
        stream_ids = self.open_idle_streams(3)
        client = self.client
        streams = [client._streams[i] for i in stream_ids]
        client._remote_max_data = client._remote_max_data_used
        for stream_id in stream_ids:
            client.send_stream_data(stream_id, b"x" * 10_000)

        def transmit(credit: int) -> list[int]:
            client._remote_max_data += credit
            before = [stream.sender.highest_offset for stream in streams]
            client.datagrams_to_send(now=self.now)
            return [s.sender.highest_offset - b for s, b in zip(streams, before, strict=True)]

        # A full packet for each of A, B and C in turn, and the rest for A again.
        first = transmit(4000)
        self.assertEqual(sum(first), 4000)
        self.assertGreater(first[0], first[1])
        self.assertGreater(first[1], 0)
        self.assertGreater(first[2], 0)
        # B was served longest ago, so it goes first, as in aioquic: starting again from the
        # stream served first would give A every other turn.
        self.assertEqual(transmit(500), [0, 500, 0])

    def send_prioritized(self, priorities: list[RpcPriority | None], size: int) -> list[int]:
        """Opens a stream for each priority, `None` for none, writes `size` bytes and its end on
        each, all before anything is sent, and returns the streams' IDs once all arrived."""
        stream_ids: list[int] = []
        for priority in priorities:
            stream_id = self.client.get_next_available_stream_id()
            if priority is not None:
                self.client.prioritize(stream_id, priority)
            self.client.send_stream_data(stream_id, b"x" * size, end_stream=True)
            stream_ids.append(stream_id)
        self.exchange(lambda: self.ended == set(stream_ids))
        return stream_ids

    def span(self, stream_id: int) -> tuple[int, int]:
        """Where the stream's first and last data are among what the server received."""
        first = self.arrivals.index(stream_id)
        return first, len(self.arrivals) - 1 - self.arrivals[::-1].index(stream_id)

    def test_streams_send_by_priority(self) -> None:
        # Each stream fits the smallest stream window here, so only the order holds any back.
        background, first, second, urgent = self.send_prioritized(
            [RpcPriority(6, True), None, None, RpcPriority(3, False)], 2500
        )
        # The non-incremental stream of urgency 3 goes whole ahead of the incremental ones, which
        # take turns, and the less urgent stream goes last.
        self.assertLess(self.span(urgent)[1], min(self.span(first)[0], self.span(second)[0]))
        self.assertLess(self.span(first)[0], self.span(second)[0])
        self.assertLess(self.span(second)[0], self.span(first)[1])
        self.assertGreater(self.span(background)[0], max(self.span(first)[1], self.span(second)[1]))

    def test_non_incremental_streams_go_one_at_a_time_in_the_order_given_their_priority(
        self,
    ) -> None:
        client = self.client
        later = client.get_next_available_stream_id()
        client.send_stream_data(later, b"l" * 2500, end_stream=True)
        earlier = client.get_next_available_stream_id()
        client.prioritize(earlier, RpcPriority(2, False))
        client.send_stream_data(earlier, b"e" * 2500, end_stream=True)
        # Prioritized after `earlier`, though opened before it.
        client.prioritize(later, RpcPriority(2, False))
        self.exchange(lambda: self.ended == {later, earlier})
        self.assertLess(self.span(earlier)[1], self.span(later)[0])

    def test_a_stream_given_the_default_priority_takes_turns_again(self) -> None:
        stream_id = self.client.get_next_available_stream_id()
        self.client.prioritize(stream_id, RpcPriority(0, False))
        self.client.prioritize(stream_id, RpcPriority(3, True))
        self.assertEqual(self.client._ranks, {})


class SmallWindowPacketWalkTest(PacketWalkTest):
    """The same, with a server whose stream windows hold streams back mid-packet."""

    server_max_stream_data = 3000

    def test_streams_held_back_by_their_windows_all_arrive(self) -> None:
        sent: dict[int, bytes] = {}
        for index in range(8):
            stream_id = self.client.get_next_available_stream_id()
            sent[stream_id] = bytes([index]) * 20_000
            self.client.send_stream_data(stream_id, sent[stream_id], end_stream=True)
        self.exchange(lambda: self.ended == set(sent))
        self.assertEqual({k: bytes(v) for k, v in self.received.items()}, sent)

    def test_a_cancel_of_a_stream_held_back_by_its_window_is_sent(self) -> None:
        # A server that never reads: it grants no stream credit.
        server_credit = mock.patch.object(self.server, "_write_stream_limits")
        server_credit.start()
        self.addCleanup(server_credit.stop)
        stream_id = self.client.get_next_available_stream_id()
        self.client.send_stream_data(stream_id, b"x" * 50_000)
        stream = self.client._streams[stream_id]
        self.exchange(lambda: stream.sender.highest_offset == stream.max_stream_data_remote)
        # Held back by flow control, not by the peer's stream limit, which `is_blocked` means.
        self.assertFalse(stream.is_blocked)
        self.client.reset_stream(stream_id, 1)
        self.client.stop_stream(stream_id, 1)
        self.exchange(lambda: stream_id in self.resets)


class PacerTest(unittest.TestCase):
    def test_the_connection_paces_with_it(self) -> None:
        quic = _CreditConnection(
            configuration=QuicConfiguration(is_client=True), stream_window=1000
        )
        self.assertIsInstance(quic._loss._pacer, _Pacer)

    def test_bursts_cover_two_timer_ticks(self) -> None:
        """At 1 GB/s, aioquic's 16-packet bursts would last 19 microseconds, far under the
        millisecond the event loop may oversleep."""
        pacer = _Pacer(max_datagram_size=1200)
        pacer.update_rate(congestion_window=1_000_000, smoothed_rtt=0.001)
        self.assertGreaterEqual(pacer.bucket_max, 0.002)

    def test_slow_rates_keep_aioquics_bursts(self) -> None:
        pacer, plain = _Pacer(max_datagram_size=1200), QuicPacketPacer(max_datagram_size=1200)
        for each in (pacer, plain):
            each.update_rate(congestion_window=12_000, smoothed_rtt=1.0)
        self.assertEqual(pacer.bucket_max, plain.bucket_max)


class SocketTest(unittest.IsolatedAsyncioTestCase):
    """The connection's UDP socket: datagrams read in batches, sends queued while it is full."""

    @override
    async def asyncSetUp(self) -> None:
        self.peer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.peer.bind(("127.0.0.1", 0))
        self.addCleanup(self.peer.close)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setblocking(False)
        sock.connect(self.peer.getsockname())
        self.peer.connect(sock.getsockname())
        self.transport = QuicTransport(
            QuicConfiguration(is_client=True), sock, self.peer.getsockname(), max_frame_size=1024
        )
        self.addCleanup(self.transport._close_socket)

    def test_ready_datagrams_are_handled_before_one_send(self) -> None:
        transport = self.transport
        for index in range(_RECEIVE_BATCH + 3):
            self.peer.send(bytes([index % 256]) * 10)
        with (
            mock.patch.object(transport._quic, "receive_datagram") as receive,
            mock.patch.object(transport, "_process_events") as process,
            mock.patch.object(transport, "_transmit") as transmit,
        ):
            transport._read_ready()
            self.assertEqual(receive.call_count, _RECEIVE_BATCH)
            self.assertEqual((process.call_count, transmit.call_count), (1, 1))
            transport._read_ready()
            self.assertEqual(receive.call_count, _RECEIVE_BATCH + 3)
            self.assertEqual((process.call_count, transmit.call_count), (2, 2))
            # Nothing ready: nothing to handle or send.
            transport._read_ready()
            self.assertEqual((process.call_count, transmit.call_count), (2, 2))
        self.assertEqual(transport.bytes_received, 10 * (_RECEIVE_BATCH + 3))

    async def test_sends_wait_in_order_while_the_socket_is_full(self) -> None:
        transport = self.transport
        sock = transport._sock
        assert sock is not None
        full = mock.Mock()
        full.fileno.return_value = sock.fileno()
        full.send.side_effect = BlockingIOError
        transport._sock = full
        transport._send(b"one")
        transport._send(b"two")
        # The second send queues behind the first instead of trying the socket.
        self.assertEqual(full.send.call_count, 1)
        # The socket has room again: the writer callback flushes the queue.
        transport._sock = sock
        loop = asyncio.get_running_loop()
        self.peer.setblocking(False)
        for expected in (b"one", b"two"):
            self.assertEqual(await asyncio.wait_for(loop.sock_recv(self.peer, 16), WAIT), expected)
        transport._send(b"three")
        self.assertEqual(await asyncio.wait_for(loop.sock_recv(self.peer, 16), WAIT), b"three")

    async def test_an_event_loop_that_cannot_watch_sockets_is_unavailable(self) -> None:
        loop = asyncio.get_running_loop()
        with (
            mock.patch.object(loop, "add_reader", side_effect=NotImplementedError),
            self.assertRaises(TrevRpcError) as caught,
        ):
            await QuicTransport.connect(
                "127.0.0.1",
                self.peer.getsockname()[1],
                server_name="localhost",
                cafile=None,
                cadata=None,
                verify=False,
                max_frame_size=1024,
                idle_timeout=1,
            )
        self.assertEqual(caught.exception.code, Code.UNAVAILABLE)
        self.assertIn("event loop", caught.exception.message)


if __name__ == "__main__":
    unittest.main()
