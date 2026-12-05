# pyright: reportPrivateUsage=false
"""Call priority: the `priority` call option and method default, the REQUEST field that carries
them over native QUIC and QMux, the priority a QMux stream sends by, and the defaults
protoc-gen-trevrpc-py generates."""

from __future__ import annotations

import asyncio
import unittest

from protobuf.wkt import StringValue
from trevrpc import Code, Method, MethodKind, Priority
from trevrpc._qmux import QMuxSession

from .gen import prioritized_trevrpc
from .server import WAIT
from .test_quic import BIDI, UNARY, QuicTest, s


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
        for priority in (Priority(-1), Priority(1.5), Priority(1, incremental=1)):  # pyright: ignore[reportArgumentType]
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
        connection = await self.channel._connected()
        if isinstance(connection, QMuxSession):
            # The QMux stream sends by the call's priority; aioquic has none to give.
            state = connection._states[0]
            self.assertEqual((state.urgency, state.incremental), (2, False))
        await call.close_send()
        self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))
        self.assertEqual(self.server.calls[0].priority, (2, False))


class QMuxPriorityTest(PriorityTest):
    transport = "tcp"


del QuicTest
