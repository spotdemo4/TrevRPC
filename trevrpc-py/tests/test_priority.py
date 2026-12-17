"""Call priority: the `priority` call option and method default, the REQUEST field that carries
them over native QUIC and QMux, the priority a stream sends by on either, the defaults
protoc-gen-trevrpc-py generates, and the priority updates of `set_priority()` as the server sees
them."""

from __future__ import annotations

import asyncio
import unittest

import trevrpc
from protobuf.wkt import StringValue
from trevrpc import Code, Method, MethodKind, Priority, TrevRpcError
from trevrpc._frames import FrameType
from trevrpc._qmux import QMuxSession
from trevrpc._quic import QuicTransport
from trevrpc._send_rank import DEFAULT_RANK
from trevrpc._wire import RpcPriority

from .gen import prioritized_trevrpc
from .server import WAIT, ServerCall, _status_frame
from .test_quic import BIDI, CLIENT_STREAM, SERVER_STREAM, UNARY, QuicTest, _method, s

SCRIPTED_STREAM = _method("Scripted", MethodKind.SERVER_STREAMING)
HANG_SERVER_STREAM = _method("Hang", MethodKind.SERVER_STREAMING)
REQUEST, MESSAGE, PRIORITY_UPDATE = FrameType.REQUEST, FrameType.MESSAGE, FrameType.PRIORITY_UPDATE


def _stream_rank(connection: object, stream_id: int) -> tuple[int, bool]:
    """The urgency and incremental flag a stream of the connection sends by."""
    if isinstance(connection, QMuxSession):
        rank = connection._states[stream_id].rank
    else:
        assert isinstance(connection, QuicTransport)
        rank = connection._quic._ranks.get(stream_id, DEFAULT_RANK)
    return (rank.urgency, rank.incremental)


def _with_priority(
    method: Method[StringValue, StringValue], priority: Priority | None
) -> Method[StringValue, StringValue]:
    return Method(method.path, method.kind, method.request, method.response, priority=priority)


class GeneratedTest(unittest.TestCase):
    def test_methods_carry_their_schema_priority(self) -> None:
        self.assertEqual(prioritized_trevrpc.PRIORITIZED_BACKGROUND.priority, Priority(6, False))
        self.assertEqual(prioritized_trevrpc.PRIORITIZED_INCREMENTAL.priority, Priority(3, True))
        self.assertIsNone(prioritized_trevrpc.PRIORITIZED_UNMARKED.priority)
        self.assertEqual(
            prioritized_trevrpc.PRIORITIZED_INCREMENTAL.kind, MethodKind.BIDI_STREAMING
        )


class PriorityTest(QuicTest):
    async def test_the_request_carries_the_call_priority_over_the_method_default(self) -> None:
        background = _with_priority(UNARY, Priority(6))
        await self.channel.unary(background, s("a"))
        await self.channel.unary(background, s("b"), priority=Priority(0, incremental=True))
        await self.channel.unary(UNARY, s("c"))
        await self.channel.unary(UNARY, s("d"), priority=Priority(12))
        self.assertEqual(
            [call.priority for call in self.server.calls],
            [(6, False), (0, True), None, (7, False)],
        )

    async def test_an_invalid_priority_fails_the_call_before_it_opens(self) -> None:
        for priority in (Priority(-1), Priority(1.5), Priority(1, incremental=1)):  # pyrefly: ignore[bad-argument-type]
            await self.expect_status(
                self.channel.unary(UNARY, s("x"), priority=priority), Code.INVALID_ARGUMENT
            )
        self.assertEqual(self.server.calls, [])

    async def test_a_streaming_call_carries_its_priority(self) -> None:
        call = self.channel.bidi_stream(BIDI, priority=Priority(2))
        await call.send(s("x"))
        reply = await call.recv()
        assert reply is not None
        self.assertEqual(reply.value, "x")
        # The stream sends by the call's priority.
        self.assertEqual(_stream_rank(await self.channel._connected(), 0), (2, False))
        await call.close_send()
        self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))
        self.assertEqual(self.server.calls[0].priority, (2, False))


class QuicRankTest(QuicTest):
    async def test_opening_a_stream_replaces_a_rank_left_under_its_id(self) -> None:
        # aioquic hands an ID out again until a stream with it exists, so a rank can be left
        # under the ID the next stream gets.
        connection = await self.channel._connected()
        assert isinstance(connection, QuicTransport)
        quic = connection._quic
        stale = quic._send_ranks.rank(RpcPriority(0, False))
        quic._ranks[quic.get_next_available_stream_id()] = stale
        stream = await connection.open_stream(1 << 16)
        self.assertEqual(_stream_rank(connection, stream.id), (3, True))
        quic._ranks[quic.get_next_available_stream_id(is_unidirectional=True)] = stale
        stream_id = connection.write_message_stream(b"", lambda _: None, lambda _: None)
        assert stream_id is not None
        self.assertEqual(_stream_rank(connection, stream_id), (3, True))
        stream.fail(TrevRpcError(Code.CANCELLED, "done"))


class PriorityUpdateTest(QuicTest):
    async def stream_state(self) -> tuple[int, bool]:
        """The priority the call's stream sends by."""
        return _stream_rank(await self.channel._connected(), 0)

    async def test_a_bidi_call_sends_its_changes_in_order_with_its_requests(self) -> None:
        call = self.channel.bidi_stream(BIDI)
        # Before the REQUEST went out: right after it.
        call.set_priority(Priority(1))
        await call.send(s("a"))
        self.assertEqual(await asyncio.wait_for(call.recv(), WAIT), s("a"))
        call.set_priority(Priority(5, incremental=True))
        # The latest change wins, and goes out ahead of the request sent after it.
        call.set_priority(Priority(6))
        self.assertEqual(await self.stream_state(), (6, False))
        await call.send(s("b"))
        self.assertEqual(await asyncio.wait_for(call.recv(), WAIT), s("b"))
        await call.close_send()
        call.set_priority(Priority(0))
        self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))
        server_call = self.server.calls[0]
        self.assertEqual(
            server_call.request_log, [REQUEST, PRIORITY_UPDATE, MESSAGE, PRIORITY_UPDATE, MESSAGE]
        )
        self.assertEqual(server_call.priority_updates, [(1, False), (6, False)])

    async def test_a_client_streaming_call_sends_a_change_made_before_its_close(self) -> None:
        call = self.channel.client_stream(CLIENT_STREAM)
        await call.send(s("a"))
        call.set_priority(Priority(2, incremental=True))
        await call.send(s("b"))
        call.set_priority(Priority(4))
        self.assertEqual(await asyncio.wait_for(call.close_and_recv(), WAIT), s("ab"))
        call.set_priority(Priority(0))
        server_call = self.server.calls[0]
        self.assertEqual(
            server_call.request_log, [REQUEST, MESSAGE, PRIORITY_UPDATE, MESSAGE, PRIORITY_UPDATE]
        )
        self.assertEqual(server_call.priority_updates, [(2, True), (4, False)])
        self.assertTrue(server_call.requests_ended)

    async def test_a_server_streaming_call_without_the_option_ends_its_requests_at_once(
        self,
    ) -> None:
        stream = self.channel.server_stream(SERVER_STREAM, s("2"))
        stream.set_priority(Priority(1))
        self.assertEqual([m.value async for m in stream], ["0", "1"])
        stream.set_priority(Priority(0))
        server_call = self.server.calls[0]
        await self.server.changed.wait_until(lambda: server_call.requests_ended)
        self.assertEqual(server_call.request_log, [REQUEST, MESSAGE])
        self.assertEqual(server_call.priority_updates, [])
        self.assertIsNone(server_call.reset_code)

    async def test_a_server_streaming_call_holds_its_end_for_changes(self) -> None:
        held: list[bool] = []

        async def script(call: ServerCall) -> None:
            call.send(call.message("first"))
            await self.server.changed.wait_until(lambda: bool(call.priority_updates))
            held.append(not call.requests_ended)
            call.send(call.message("second") + _status_frame(), end=True)

        self.server.script = script
        stream = self.channel.server_stream(SCRIPTED_STREAM, s("go"), priority_updates=True)
        self.assertEqual(await asyncio.wait_for(stream.recv(), WAIT), s("first"))
        stream.set_priority(Priority(0, incremental=True))
        self.assertEqual(await self.stream_state(), (0, True))
        self.assertEqual(await asyncio.wait_for(stream.recv(), WAIT), s("second"))
        self.assertIsNone(await asyncio.wait_for(stream.recv(), WAIT))
        stream.set_priority(Priority(7))
        server_call = self.server.calls[0]
        # The FIN follows the STATUS.
        await self.server.changed.wait_until(lambda: server_call.requests_ended)
        self.assertEqual(held, [True])
        self.assertEqual(server_call.request_log, [REQUEST, MESSAGE, PRIORITY_UPDATE])
        self.assertEqual(server_call.priority_updates, [(0, True)])
        self.assertIsNone(server_call.reset_code)

    async def test_a_cancelled_server_streaming_call_resets_its_held_request_side(self) -> None:
        stream = self.channel.server_stream(HANG_SERVER_STREAM, s("x"), priority_updates=True)
        server_call = await self.server.call()
        await self.server.changed.wait_until(lambda: MESSAGE in server_call.request_log)
        self.assertFalse(server_call.requests_ended)
        await stream.aclose()
        await self.server.ended(server_call)
        await self.server.changed.wait_until(lambda: server_call.reset_code is not None)
        self.assertEqual(server_call.reset_code, 1)
        self.assertFalse(server_call.requests_ended)

    async def test_an_invalid_priority_raises(self) -> None:
        call = self.channel.bidi_stream(BIDI)
        for priority in (Priority(-1), Priority(1, incremental=1)):  # pyrefly: ignore[bad-argument-type]
            with self.assertRaises(trevrpc.TrevRpcError) as caught:
                call.set_priority(priority)
            self.assertEqual(caught.exception.code, Code.INVALID_ARGUMENT)
        await call.aclose()


class QMuxPriorityUpdateTest(PriorityUpdateTest):
    transport = "tcp"


class QMuxPriorityTest(PriorityTest):
    transport = "tcp"


del QuicTest
