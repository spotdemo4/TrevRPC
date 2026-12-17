"""QMux against testdata/qmux-golden-vectors.txt, and the session's protocol checks against a raw
peer that writes records by hand."""

from __future__ import annotations

import asyncio
import dataclasses
import os
import signal
import socket
import sys
import unittest
from pathlib import Path
from unittest import mock

import trevrpc
from trevrpc import Code, TrevRpcError
from trevrpc._qmux import (
    APPLICATION_CLOSE,
    CONNECTION_CLOSE,
    NOT_SENT_LOWAT,
    PING,
    PING_RESPONSE,
    RECORD_SIZE,
    ErrorCode,
    Frame,
    Parameters,
    QMuxError,
    QMuxSession,
    _bound_unacknowledged,
    _SendQueue,
    _StreamState,
    application_close_frame,
    client_parameters,
    max_data_frame,
    max_stream_data_frame,
    max_streams_bidi_frame,
    parse_frames,
    ping_frame,
    record,
    reset_stream_frame,
    stop_sending_frame,
    stream_frame,
    transport_close_frame,
)
from trevrpc._varint import decode_varint, encode_varint
from trevrpc._wire import RpcPriority

from .server import WAIT, start_server


def _golden() -> dict[str, bytes]:
    path = os.environ.get("TREVRPC_QMUX_GOLDEN") or str(
        Path(__file__).resolve().parents[2] / "testdata" / "qmux-golden-vectors.txt"
    )
    vectors: dict[str, bytes] = {}
    for line in Path(path).read_text().splitlines():
        if line and not line.startswith("#"):
            name, _, value = line.partition("=")
            vectors[name.strip()] = bytes.fromhex(value.strip())
    return vectors


GOLDEN = _golden()

SERVER_PARAMETERS = Parameters(
    max_idle_timeout=30000,
    initial_max_data=16777216,
    initial_max_stream_data_bidi_remote=4194308,
    initial_max_streams_bidi=65,
    max_record_size=65536,
)
CLIENT_PARAMETERS = Parameters(
    initial_max_data=4194308, initial_max_stream_data_bidi_local=4194308, max_record_size=65536
)


class GoldenTest(unittest.TestCase):
    def test_varints(self) -> None:
        for name, value in (
            ("varint.1byte", 37),
            ("varint.2byte", 15293),
            ("varint.4byte", 494878333),
            ("varint.8byte", 151288809941952652),
        ):
            self.assertEqual(encode_varint(value).hex(), GOLDEN[name].hex(), name)
            self.assertEqual(decode_varint(GOLDEN[name], 0), (value, len(GOLDEN[name])), name)

    def test_frames_encode_and_decode(self) -> None:
        encoded = {
            "frame.stream.fin": stream_frame(0, 0, b"hi", True),
            "frame.stream.offset": stream_frame(4, 16, b"hi", False),
            "frame.reset_stream": reset_stream_frame(0, 1, 5),
            "frame.stop_sending": stop_sending_frame(0, 1),
            "frame.max_data": max_data_frame(65),
            "frame.max_stream_data": max_stream_data_frame(4, 1028),
            "frame.max_streams_bidi": max_streams_bidi_frame(65),
            "frame.application_close": application_close_frame(0, "bye"),
            "frame.transport_close": transport_close_frame(ErrorCode.PROTOCOL_VIOLATION, 0x08, ""),
            "frame.ping": ping_frame(PING, 1),
            "frame.ping_response": ping_frame(PING_RESPONSE, 1),
            "params.server": SERVER_PARAMETERS.encode(),
            "params.client": CLIENT_PARAMETERS.encode(),
        }
        for name, data in encoded.items():
            self.assertEqual(data.hex(), GOLDEN[name].hex(), name)
            self.assertEqual(len(list(parse_frames(GOLDEN[name]))), 1, name)
        stream = next(parse_frames(GOLDEN["frame.stream.offset"]))
        self.assertEqual(
            (stream.stream_id, stream.offset, stream.data, stream.fin), (4, 16, b"hi", False)
        )
        close = next(parse_frames(GOLDEN["frame.transport_close"]))
        self.assertEqual((close.type, close.code, close.frame_type), (CONNECTION_CLOSE, 0x0A, 0x08))

    def test_parameters_decode(self) -> None:
        for name, expected in (
            ("params.server", SERVER_PARAMETERS),
            ("params.client", CLIENT_PARAMETERS),
        ):
            frame = next(parse_frames(GOLDEN[name]))
            self.assertEqual(Parameters.decode(frame.data), expected, name)

    def test_records_and_messages(self) -> None:
        frames = stream_frame(0, 0, b"hi", True) + max_data_frame(65)
        self.assertEqual(frames.hex(), GOLDEN["message.stream_and_max_data"].hex())
        self.assertEqual(record(frames).hex(), GOLDEN["record.stream_and_max_data"].hex())

    def test_invalid_frames_are_rejected_with_their_error(self) -> None:
        codes = {
            "frame_encoding": ErrorCode.FRAME_ENCODING_ERROR,
            "protocol_violation": ErrorCode.PROTOCOL_VIOLATION,
            "transport_parameter": ErrorCode.TRANSPORT_PARAMETER_ERROR,
        }
        names = [name for name in GOLDEN if name.startswith("invalid.")]
        self.assertTrue(names)
        for name in names:
            expected = codes[name.split(".")[1]]

            def decode(data: bytes) -> None:
                for frame in parse_frames(data):
                    if frame.type == 0x3F5153300D0A0D0A:
                        Parameters.decode(frame.data)
                    elif frame.type in (0x30, 0x31):
                        # The session refuses DATAGRAM frames, as it advertises none.
                        raise QMuxError(ErrorCode.PROTOCOL_VIOLATION, frame.type, "datagram")

            with self.assertRaises(QMuxError, msg=name) as caught:
                decode(GOLDEN[name])
            self.assertEqual(caught.exception.code, expected, name)


class ClientParametersTest(unittest.TestCase):
    def test_the_connection_window_holds_many_frames_up_to_16_mib(self) -> None:
        # The default 4 MiB frames: four of them fill the bound.
        default = client_parameters(4 * 1024 * 1024, 30)
        self.assertEqual(default.initial_max_stream_data_bidi_local, 4 * 1024 * 1024 + 16)
        self.assertEqual(default.initial_max_data, 16 * 1024 * 1024)
        self.assertEqual(default.max_idle_timeout, 30000)
        self.assertEqual(default.initial_max_streams_bidi, 0)
        # Small frames: 64 of them.
        small = client_parameters(1024, 30)
        self.assertEqual(small.initial_max_stream_data_bidi_local, 1040)
        self.assertEqual(small.initial_max_data, 64 * 1040)
        # A frame larger than the bound still fits.
        large = client_parameters(32 * 1024 * 1024, 30)
        self.assertEqual(large.initial_max_data, 32 * 1024 * 1024 + 16)


class RawPeer:
    """The server side of a plain TCP connection, which tests drive record by record against a
    client session."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer

    def send(self, *frames: bytes) -> None:
        self.writer.write(record(b"".join(frames)))

    async def receive(self) -> list[tuple[int, Frame]]:
        """The frames of the next record, as (type, frame)."""
        first = await self.reader.readexactly(1)
        length = 1 << (first[0] >> 6)
        header = first + await self.reader.readexactly(length - 1)
        size, _ = decode_varint(header, 0) or (0, 0)
        data = await self.reader.readexactly(size)
        return [(frame.type, frame) for frame in parse_frames(data)]

    async def receive_until(self, frame_type: int) -> Frame:
        async with asyncio.timeout(WAIT):
            while True:
                for received_type, frame in await self.receive():
                    if received_type == frame_type:
                        return frame


class SessionTest(unittest.IsolatedAsyncioTestCase):
    async def start(
        self, parameters: Parameters = SERVER_PARAMETERS, *, idle_timeout: int = 0
    ) -> tuple[QMuxSession, RawPeer]:
        accepted: asyncio.Future[RawPeer] = asyncio.get_running_loop().create_future()

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            accepted.set_result(RawPeer(reader, writer))

        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        self.addAsyncCleanup(self.stop, server)
        port = server.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        local = Parameters(
            max_idle_timeout=idle_timeout,
            initial_max_data=1024,
            initial_max_stream_data_bidi_local=1024,
            max_record_size=RECORD_SIZE,
        )
        session = QMuxSession(reader, writer, client=True, parameters=local, max_frame_size=1000)
        self.addCleanup(session.close)
        peer = await asyncio.wait_for(accepted, WAIT)
        first = await peer.receive()
        self.assertEqual(first[0][0], 0x3F5153300D0A0D0A)
        peer.send(parameters.encode())
        await asyncio.wait_for(asyncio.shield(session._handshake), WAIT)
        return session, peer

    @staticmethod
    async def stop(server: asyncio.Server) -> None:
        server.close()

    async def expect_closed(self, session: QMuxSession, peer: RawPeer, code: ErrorCode) -> None:
        close = await peer.receive_until(CONNECTION_CLOSE)
        self.assertEqual(close.code, code)
        await asyncio.wait_for(session.closed, WAIT)
        assert session.error is not None
        self.assertEqual(session.error.code, Code.UNAVAILABLE)

    @unittest.skipUnless(sys.platform == "linux", "reads TCP_NOTSENT_LOWAT back on Linux")
    async def test_limits_the_bytes_the_socket_holds_unsent(self) -> None:
        session, _ = await self.start()
        sock = session._writer.get_extra_info("socket")
        self.assertEqual(
            NOT_SENT_LOWAT, sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NOTSENT_LOWAT)
        )

    @unittest.skipUnless(sys.platform == "linux", "relies on Linux's TCP_USER_TIMEOUT")
    async def test_a_server_that_takes_no_more_data_ends_the_session_after_the_user_timeout(
        self,
    ) -> None:
        # A server whose receive window stays shut: the kernel answers the client's window probes,
        # but none of its data is acknowledged. Without the bound, a session whose call keeps
        # writing lasts as long as the server's connection does, its idle timer restarted by every
        # record the socket takes; with it, the kernel gives up after the user timeout, as it does
        # for a server that vanished.
        accepted: asyncio.Future[RawPeer] = asyncio.get_running_loop().create_future()

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            accepted.set_result(RawPeer(reader, writer))

        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        listener.bind(("127.0.0.1", 0))
        server = await asyncio.start_server(serve, sock=listener)
        self.addAsyncCleanup(self.stop, server)
        reader, writer = await asyncio.open_connection("127.0.0.1", listener.getsockname()[1])
        _bound_unacknowledged(writer, 0.5)
        session = QMuxSession(
            reader, writer, client=True, parameters=CLIENT_PARAMETERS, max_frame_size=1000
        )
        self.addCleanup(session.close)
        peer = await asyncio.wait_for(accepted, WAIT)
        await peer.receive()
        # No idle timeout, which would end the session too.
        peer.send(dataclasses.replace(SERVER_PARAMETERS, max_idle_timeout=0).encode())
        await asyncio.wait_for(asyncio.shield(session._handshake), WAIT)
        stream = await session.open_stream(1000)
        sending = asyncio.create_task(stream.write(b"x" * (4 << 20)))
        self.addCleanup(sending.cancel)
        await asyncio.wait_for(asyncio.shield(session.closed), WAIT)
        assert session.error is not None
        self.assertEqual(session.error.code, Code.UNAVAILABLE)

    async def test_first_frame_must_be_the_parameters(self) -> None:
        accepted: asyncio.Future[RawPeer] = asyncio.get_running_loop().create_future()

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            accepted.set_result(RawPeer(reader, writer))

        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        self.addAsyncCleanup(self.stop, server)
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", server.sockets[0].getsockname()[1]
        )
        session = QMuxSession(
            reader, writer, client=True, parameters=CLIENT_PARAMETERS, max_frame_size=1000
        )
        peer = await asyncio.wait_for(accepted, WAIT)
        peer.send(max_data_frame(65))
        await self.expect_closed(session, peer, ErrorCode.PROTOCOL_VIOLATION)

    async def test_refuses_streams_the_server_opens(self) -> None:
        session, peer = await self.start()
        peer.send(stream_frame(1, 0, b"x", False))
        await self.expect_closed(session, peer, ErrorCode.STREAM_LIMIT_ERROR)

    async def test_refuses_data_beyond_the_stream_window(self) -> None:
        session, peer = await self.start()
        stream = await session.open_stream(1000)
        await stream.write(b"request")
        peer.send(stream_frame(0, 0, b"x" * 1025, False))
        await self.expect_closed(session, peer, ErrorCode.FLOW_CONTROL_ERROR)

    async def test_refuses_datagrams(self) -> None:
        session, peer = await self.start()
        peer.send(GOLDEN["invalid.protocol_violation.datagram"])
        await self.expect_closed(session, peer, ErrorCode.PROTOCOL_VIOLATION)

    async def test_refuses_oversized_records(self) -> None:
        session, peer = await self.start()
        peer.writer.write(encode_varint(RECORD_SIZE + 1))
        await self.expect_closed(session, peer, ErrorCode.FRAME_ENCODING_ERROR)

    async def test_answers_pings_and_refuses_repeated_sequences(self) -> None:
        session, peer = await self.start()
        peer.send(ping_frame(PING, 0))
        response = await peer.receive_until(PING_RESPONSE)
        self.assertEqual(response.sequence, 0)
        peer.send(ping_frame(PING, 0))
        await self.expect_closed(session, peer, ErrorCode.PROTOCOL_VIOLATION)

    async def test_streams_wait_for_the_stream_limit(self) -> None:
        session, peer = await self.start(
            Parameters(
                initial_max_data=1 << 20,
                initial_max_stream_data_bidi_remote=1 << 20,
                initial_max_streams_bidi=1,
                max_record_size=RECORD_SIZE,
            )
        )
        first = await session.open_stream(1000)
        self.assertEqual(first.id, 0)
        # Runs until it waits for credit.
        second = asyncio.create_task(session.open_stream(1000), eager_start=True)
        self.assertFalse(second.done())
        self.assertEqual(len(session._open_waiters), 1)
        peer.send(max_streams_bidi_frame(2))
        self.assertEqual((await asyncio.wait_for(second, WAIT)).id, 4)

    async def test_credit_follows_what_the_stream_reads(self) -> None:
        session, peer = await self.start()
        stream = await session.open_stream(1000)
        await stream.write(b"request")
        # A MESSAGE frame of 603 bytes: more than half the 1024-byte window.
        peer.send(stream_frame(0, 0, bytes((0, 0x42, 0x58)) + b"x" * 600, False))
        frame = await stream.read_frame()
        assert frame is not None
        credit = await peer.receive_until(0x11)  # MAX_STREAM_DATA
        self.assertEqual(credit.maximum, 603 + 1024)

    def fake_clock(self, session: QMuxSession) -> list[float]:
        """Replaces the session's idle clock; tests advance `clock[0]` and run its timer."""
        clock = [session._now()]
        session._now = lambda: clock[0]
        return clock

    async def test_idle_timeout(self) -> None:
        session, _ = await self.start(idle_timeout=10_000)
        clock = self.fake_clock(session)
        clock[0] += 9.9
        session._on_timer()
        self.assertIsNone(session.error)
        clock[0] += 0.1
        session._on_timer()
        assert session.error is not None
        self.assertIn("idle", session.error.message)

    async def test_a_session_that_only_sends_stays_open(self) -> None:
        """Every record sent restarts the idle timer (draft-02 section 7.1), so a session that
        keeps sending stays open while its peer sends nothing back."""
        session, peer = await self.start(idle_timeout=10_000)
        clock = self.fake_clock(session)
        stream = await session.open_stream(1000)
        clock[0] += 7.5
        await stream.write(b"x")
        await peer.receive_until(0x0A)  # STREAM with a length
        # 15 s after the peer was last heard from, 7.5 s after the last record sent.
        clock[0] += 7.5
        session._on_timer()
        self.assertIsNone(session.error)
        clock[0] += 2.5
        session._on_timer()
        self.assertIsNotNone(session.error)

    async def test_waits_for_connection_credit_without_spinning(self) -> None:
        """A stream with data and stream credit, but no connection credit, waits for MAX_DATA:
        the peer, on the same event loop, gets to run and grant it."""
        session, peer = await self.start(
            Parameters(
                initial_max_data=1000,
                initial_max_stream_data_bidi_remote=1 << 20,
                initial_max_streams_bidi=4,
                max_record_size=RECORD_SIZE,
            )
        )
        stream = await session.open_stream(1000)

        # A writer that spins starves the event loop, whose own timeouts then never fire: a
        # SIGALRM interrupts it instead, so the test fails rather than hangs.
        def spun(signum: int, frame: object) -> None:
            raise TimeoutError("the writer spun without yielding")

        previous = signal.signal(signal.SIGALRM, spun)
        signal.setitimer(signal.ITIMER_REAL, WAIT)
        self.addCleanup(signal.signal, signal.SIGALRM, previous)
        self.addCleanup(signal.setitimer, signal.ITIMER_REAL, 0)
        await stream.write(b"y" * 5000, end=True)

        async def receive(total: int) -> bool:
            received = 0
            fin = False
            while received < total:
                for frame_type, frame in await peer.receive():
                    if 0x08 <= frame_type <= 0x0F:
                        received += len(frame.data)
                        fin = frame.fin
            self.assertEqual(received, total)
            return fin

        self.assertFalse(await asyncio.wait_for(receive(1000), WAIT))
        peer.send(max_data_frame(5000))
        self.assertTrue(await asyncio.wait_for(receive(4000), WAIT))

    async def test_streams_send_by_priority(self) -> None:
        """Writes queued together go out by their streams' priority: the non-incremental stream
        whole, then the two incremental ones of urgency 3 in turns of 16 KiB, then the least
        urgent."""
        session, peer = await self.start(
            Parameters(
                initial_max_data=1 << 20,
                initial_max_stream_data_bidi_remote=1 << 20,
                initial_max_streams_bidi=4,
                max_record_size=RECORD_SIZE,
            )
        )
        background = await session.open_stream(1000, RpcPriority(6, True))
        first = await session.open_stream(1000)
        second = await session.open_stream(1000)
        urgent = await session.open_stream(1000, RpcPriority(3, False))
        # Each write returns without yielding, so all four are queued before the writer runs;
        # 40,000 bytes are three turns of an incremental stream.
        for stream in (background, first, second, urgent):
            await stream.write(b"x" * 40_000, end=True)

        async def senders() -> list[int]:
            order: list[int] = []
            fins = 0
            while fins < 4:
                for frame_type, frame in await peer.receive():
                    if 0x08 <= frame_type <= 0x0F:
                        if frame.data and order[-1:] != [frame.stream_id]:
                            order.append(frame.stream_id)
                        fins += frame.fin
            return order

        self.assertEqual(await asyncio.wait_for(senders(), WAIT), [12, 4, 8, 4, 8, 4, 8, 0])

    async def test_close_aborts_a_writer_the_peer_holds_up(self) -> None:
        """A peer that stops reading holds the writer in drain(): close() still ends the
        connection, after its grace period."""
        session, _ = await self.start()
        writer = session._writer
        parked = asyncio.Event()

        async def stuck() -> None:
            parked.set()
            await asyncio.get_running_loop().create_future()

        writer.drain = stuck  # pyrefly: ignore[method-assign]
        stream = await session.open_stream(1000)
        await stream.write(b"x")
        await asyncio.wait_for(parked.wait(), WAIT)
        session._close_grace = 0.05
        session.close()
        task = session._writer_task
        await asyncio.wait({task}, timeout=WAIT)
        self.assertTrue(task.done())
        self.assertTrue(writer.transport.is_closing())

    async def test_idle_timeout_aborts_a_connection_the_peer_holds_up(self) -> None:
        """A peer that stops reading leaves data buffered, which closing the transport waits to
        send forever: the idle timeout aborts the connection after the grace period."""
        session, _ = await self.start(idle_timeout=10_000)
        clock = self.fake_clock(session)
        transport = session._writer.transport
        aborted = asyncio.Event()
        abort = transport.abort

        def spy() -> None:
            aborted.set()
            abort()

        with (
            mock.patch.object(transport, "get_write_buffer_size", return_value=RECORD_SIZE),
            mock.patch.object(transport, "close"),
            mock.patch.object(transport, "abort", spy),
        ):
            session._close_grace = 0.05
            clock[0] += 10
            session._on_timer()
            self.assertIsNotNone(session.error)
            await asyncio.wait_for(aborted.wait(), WAIT)

    async def test_a_clean_close_disarms_the_abort(self) -> None:
        session, peer = await self.start()
        session._close_grace = 0.05
        session.close()
        await peer.receive_until(APPLICATION_CLOSE)
        peer.writer.close()
        await session.closed
        await asyncio.wait_for(session._writer_task, WAIT)
        closed = session._closed_task
        assert closed is not None
        await asyncio.wait_for(closed, WAIT)
        timer = session._abort_timer
        self.assertTrue(timer is None or timer.cancelled())

    async def test_close_sends_an_application_close(self) -> None:
        session, peer = await self.start()
        session.close()
        close = await peer.receive_until(APPLICATION_CLOSE)
        self.assertEqual(close.code, 0)
        with self.assertRaises(TrevRpcError) as caught:
            await session.open_stream(1000)
        self.assertEqual(caught.exception.code, Code.CANCELLED)


class TcpUserTimeoutTest(unittest.IsolatedAsyncioTestCase):
    """The TCP_USER_TIMEOUT a channel's QMux over TLS connection gets, against the test server."""

    async def user_timeout(self, **timeouts: float) -> int:
        """The TCP_USER_TIMEOUT, in milliseconds, of the connection of a channel with `timeouts`,
        its `idle_timeout` and `tcp_user_timeout`."""
        server = await start_server()
        self.addCleanup(server.close)
        options = trevrpc.ChannelOptions(ca=server.ca, server_name="localhost", transport="tcp")
        if "idle_timeout" in timeouts:
            options["idle_timeout"] = timeouts["idle_timeout"]
        if "tcp_user_timeout" in timeouts:
            options["tcp_user_timeout"] = timeouts["tcp_user_timeout"]
        channel = trevrpc.Channel(f"127.0.0.1:{server.tcp_port}", **options)
        self.addAsyncCleanup(channel.close)
        await channel.connect()
        session = channel._connection
        assert isinstance(session, QMuxSession)
        sock = session._writer.get_extra_info("socket")
        return sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT)

    @unittest.skipUnless(sys.platform == "linux", "reads TCP_USER_TIMEOUT back on Linux")
    async def test_the_idle_timeout_by_default(self) -> None:
        self.assertEqual(await self.user_timeout(), 30000)
        self.assertEqual(await self.user_timeout(idle_timeout=5), 5000)

    @unittest.skipUnless(sys.platform == "linux", "reads TCP_USER_TIMEOUT back on Linux")
    async def test_an_explicit_value(self) -> None:
        self.assertEqual(await self.user_timeout(tcp_user_timeout=7.5), 7500)
        self.assertEqual(await self.user_timeout(tcp_user_timeout=0.0001), 1)

    @unittest.skipUnless(sys.platform == "linux", "reads TCP_USER_TIMEOUT back on Linux")
    async def test_zero_leaves_it_to_the_kernel(self) -> None:
        self.assertEqual(await self.user_timeout(tcp_user_timeout=0), 0)
        self.assertEqual(await self.user_timeout(idle_timeout=0), 0)

    def test_refuses_what_is_not_a_number_of_seconds(self) -> None:
        for timeout in (-1.0, float("inf"), float("nan")):
            with self.assertRaises(TrevRpcError) as caught:
                trevrpc.Channel("127.0.0.1:1", tcp_user_timeout=timeout)
            self.assertEqual(caught.exception.code, Code.INVALID_ARGUMENT)
            self.assertIn("tcp_user_timeout", caught.exception.message)

    def test_an_idle_timeout_it_follows_is_not_checked_as_one(self) -> None:
        # The idle timeout has never been refused here, and a negative one leaves the user timeout
        # to the kernel.
        trevrpc.Channel("127.0.0.1:1", idle_timeout=-1.0)


class SendQueueTest(unittest.TestCase):
    """The order `_SendQueue` keeps streams in."""

    @staticmethod
    def state(stream_id: int) -> _StreamState:
        return _StreamState(mock.Mock(id=stream_id), send_max=0, recv_max=0)

    def test_streams_queue_by_urgency_and_order(self) -> None:
        queue = _SendQueue()
        low = self.state(0)
        default = self.state(4)
        first = self.state(8)
        second = self.state(12)
        queue.prioritize(low, RpcPriority(7, True))
        queue.prioritize(second, RpcPriority(3, False))
        queue.prioritize(first, RpcPriority(3, False))
        # Pushed out of order: non-incremental streams still go by the order they were given
        # their priority, and every stream is queued once however often it is pushed.
        for state in (low, first, default, second, default):
            queue.push(state)
        self.assertEqual([state.stream.id for state in queue.queued()], [12, 8, 4, 0])
        self.assertTrue(all(state.ready for state in (low, default, first, second)))
        queue.prioritize(self.state(16), RpcPriority(9, False))
        self.assertEqual(queue.sequential[7], [])
        queue.clear()
        self.assertEqual(list(queue.queued()), [])

    def test_urgencies_above_seven_count_as_seven(self) -> None:
        queue = _SendQueue()
        state = self.state(0)
        queue.prioritize(state, RpcPriority(12, True))
        self.assertEqual((state.rank.urgency, state.rank.incremental), (7, True))


if __name__ == "__main__":
    unittest.main()
