"""0-RTT early data over native QUIC, against the test server in server.py: a channel that resumes
a session sends the calls of methods that take early data before its handshake completes, holds
every other call until it has, and gets the calls the server rejected sent again, once."""

from __future__ import annotations

import asyncio
import unittest
from collections import Counter
from typing import Unpack, override

import trevrpc
from aioquic import tls
from aioquic.quic.packet import QuicPacketType
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Method, MethodKind
from trevrpc._quic import QuicTransport

from .server import WAIT, TestServer, start_server

EARLY = Method("/test.Echo/Unary", MethodKind.UNARY, StringValue, StringValue, early_data=True)
"""A unary method that takes early data, served by the test server's echo."""
EARLY_STREAM = Method(
    "/test.Echo/ServerStream",
    MethodKind.SERVER_STREAMING,
    StringValue,
    StringValue,
    early_data=True,
)
OTHER = Method("/test.Echo/Unary", MethodKind.UNARY, StringValue, StringValue)
"""The same method, by a schema that does not let it go early."""


def s(value: str) -> StringValue:
    return StringValue(value=value)


class Relay(asyncio.DatagramProtocol):
    """Forwards the datagrams between one QUIC client and a server. It holds back the server's
    datagrams that carry Handshake or 1-RTT packets until `release`, so that the client's
    handshake cannot complete before, and sets `zero_rtt` once the client sent a 0-RTT packet."""

    def __init__(self, server: tuple[str, int]) -> None:
        self._server = server
        self._client: tuple[str, int] | None = None
        self._front: asyncio.DatagramTransport | None = None
        self._back: asyncio.DatagramTransport | None = None
        self._held: list[bytes] | None = []
        self.zero_rtt = asyncio.Event()

    @classmethod
    async def start(cls, server_port: int) -> Relay:
        loop = asyncio.get_running_loop()
        relay = cls(("127.0.0.1", server_port))
        front, _ = await loop.create_datagram_endpoint(lambda: relay, local_addr=("127.0.0.1", 0))
        back, _ = await loop.create_datagram_endpoint(
            lambda: _Back(relay), remote_addr=relay._server
        )
        relay._front = front
        relay._back = back
        return relay

    @property
    def port(self) -> int:
        assert self._front is not None
        return self._front.get_extra_info("sockname")[1]

    @override
    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self._client = addr
        if _ZERO_RTT in _packet_types(data):
            self.zero_rtt.set()
        assert self._back is not None
        self._back.sendto(data)

    def from_server(self, data: bytes) -> None:
        if self._held is not None and _packet_types(data) & {_HANDSHAKE, _ONE_RTT}:
            self._held.append(data)
            return
        self._to_client(data)

    def _to_client(self, data: bytes) -> None:
        if self._client is not None and self._front is not None:
            self._front.sendto(data, self._client)

    def release(self) -> None:
        """Forwards the datagrams held back so far, and every later one at once."""
        held, self._held = self._held or [], None
        for data in held:
            self._to_client(data)

    def close(self) -> None:
        for transport in (self._front, self._back):
            if transport is not None:
                transport.close()


class _Back(asyncio.DatagramProtocol):
    def __init__(self, relay: Relay) -> None:
        self._relay = relay

    @override
    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self._relay.from_server(data)


_INITIAL, _ZERO_RTT, _HANDSHAKE = 0, 1, 2
_ONE_RTT = 4
"""The packet types of QUIC version 1's long headers, and a short header's, which is 1-RTT."""


def _packet_types(datagram: bytes) -> set[int]:
    """The types of the packets a datagram carries. It reads the long headers of QUIC version 1
    to find coalesced packets; a short header packet is the last."""
    types: set[int] = set()
    while datagram.strip(b"\0"):
        first = datagram[0]
        if first & 0x80 == 0:
            types.add(_ONE_RTT)
            break
        packet_type = (first >> 4) & 0x3
        types.add(packet_type)
        i = 5
        for _ in range(2):  # the destination, then the source connection ID
            if i >= len(datagram):
                return types
            i += 1 + datagram[i]
        if packet_type == _INITIAL:  # its token
            token, n = _varint(datagram, i)
            i += n + token
        length, n = _varint(datagram, i)
        datagram = datagram[i + n + length :]
    return types


def _varint(data: bytes, i: int) -> tuple[int, int]:
    if i >= len(data):
        return 0, len(data)
    size = 1 << (data[i] >> 6)
    value = data[i] & 0x3F
    for byte in data[i + 1 : i + size]:
        value = (value << 8) | byte
    return value, size


class EarlyDataTest(unittest.IsolatedAsyncioTestCase):
    server: TestServer

    async def start(self, *, early_data: bool = True) -> None:
        self.server = await start_server(session_tickets=True, early_data=early_data)
        self.addCleanup(self.server.close)

    def channel(self, port: int, **options: Unpack[trevrpc.ChannelOptions]) -> trevrpc.Channel:
        settings: trevrpc.ChannelOptions = {
            "ca": self.server.ca,
            "server_name": "localhost",
            "transport": "quic",
            "early_data": True,
        }
        settings.update(options)
        channel = trevrpc.Channel(f"127.0.0.1:{port}", **settings)
        self.addAsyncCleanup(channel.close)
        return channel

    async def session(self) -> tls.SessionTicket:
        """Connects once, and returns the session ticket the server sent for the next connection."""
        channel = self.channel(self.server.port)
        received: asyncio.Future[tls.SessionTicket] = asyncio.get_running_loop().create_future()

        def keep(ticket: tls.SessionTicket) -> None:
            if not received.done():
                received.set_result(ticket)

        channel._keep_session_ticket = keep  # type: ignore[method-assign]
        self.assertEqual((await channel.unary(EARLY, s("prime"))).value, "prime")
        # The ticket follows the handshake.
        ticket = await asyncio.wait_for(received, WAIT)
        await channel.close()
        return ticket

    def resumed(self, port: int, ticket: tls.SessionTicket) -> trevrpc.Channel:
        channel = self.channel(port)
        channel._session_ticket = ticket
        return channel

    def methods(self) -> Counter[str]:
        return Counter(call.method for call in self.server.calls)

    async def test_only_calls_that_take_early_data_go_before_the_handshake(self) -> None:
        await self.start()
        ticket = await self.session()
        relay = await Relay.start(self.server.port)
        self.addCleanup(relay.close)
        channel = self.resumed(relay.port, ticket)
        await channel.connect()
        transport = channel._connection
        assert isinstance(transport, QuicTransport)
        self.assertTrue(transport.early, "the resumed connection sends no early data")
        before = len(self.server.calls)

        early = asyncio.create_task(channel.unary(EARLY, s("early")))
        other = asyncio.create_task(channel.unary(OTHER, s("other")))
        # The server gets the early call while the relay holds back its handshake, so the client
        # cannot have completed its own: the other call has not even opened a stream.
        await self.server.changed.wait_until(lambda: len(self.server.calls) > before)
        self.assertEqual(len(transport._streams), 1)
        self.assertFalse(other.done())
        self.assertEqual(len(self.server.calls), before + 1)

        relay.release()
        self.assertEqual((await asyncio.wait_for(early, WAIT)).value, "early")
        self.assertEqual((await asyncio.wait_for(other, WAIT)).value, "other")
        self.assertEqual(len(self.server.calls), before + 2)

    async def test_a_server_streaming_call_goes_early(self) -> None:
        await self.start()
        ticket = await self.session()
        relay = await Relay.start(self.server.port)
        self.addCleanup(relay.close)
        channel = self.resumed(relay.port, ticket)
        before = len(self.server.calls)

        async def watch() -> list[str]:
            async with channel.server_stream(EARLY_STREAM, s("2")) as call:
                return [message.value async for message in call]

        task = asyncio.create_task(watch())
        await self.server.changed.wait_until(lambda: len(self.server.calls) > before)
        self.assertEqual(self.server.calls[-1].method, EARLY_STREAM.path)
        relay.release()
        self.assertTrue(await asyncio.wait_for(task, WAIT))

    async def test_calls_the_server_rejected_are_sent_again_once(self) -> None:
        await self.start(early_data=False)
        ticket = await self.session()
        relay = await Relay.start(self.server.port)
        self.addCleanup(relay.close)
        channel = self.resumed(relay.port, ticket)
        await channel.connect()
        transport = channel._connection
        assert isinstance(transport, QuicTransport)
        self.assertTrue(transport.early, "the resumed connection sends no early data")
        quic = transport._quic
        space = quic._spaces[tls.Epoch.ONE_RTT]

        def early_packets() -> list[object]:
            return [
                p for p in space.sent_packets.values() if p.packet_type == QuicPacketType.ZERO_RTT
            ]

        before = self.methods()
        calls = asyncio.gather(*(channel.unary(EARLY, s(str(i))) for i in range(4)))
        # The calls go out as 0-RTT while the relay holds back the server's handshake.
        await asyncio.wait_for(relay.zero_rtt.wait(), WAIT)
        relay.release()
        replies = await asyncio.wait_for(calls, WAIT)
        self.assertEqual([reply.value for reply in replies], ["0", "1", "2", "3"])
        self.assertEqual(self.methods()[EARLY.path] - before[EARLY.path], 4)
        self.assertFalse(early_packets())
        # Sent again as soon as the server rejected them, and not as a loss that cut the window.
        self.assertIsNone(quic._loss._cc.ssthresh)

    async def test_a_handshake_that_does_not_complete_fails_the_connection(self) -> None:
        await self.start()
        ticket = await self.session()
        relay = await Relay.start(self.server.port)
        self.addCleanup(relay.close)
        # A server that no longer answers: its handshake flight never reaches the client.
        channel = self.resumed(relay.port, ticket)
        channel._connect_timeout = 0.2
        await channel.connect()
        transport = channel._connection
        assert isinstance(transport, QuicTransport)
        self.assertTrue(transport.early, "the resumed connection sends no early data")

        with self.assertRaises(trevrpc.TrevRpcError) as caught:
            await asyncio.wait_for(channel.unary(EARLY, s("lost")), WAIT)
        self.assertEqual(caught.exception.code, trevrpc.Code.UNAVAILABLE)
        self.assertIn("handshake did not complete", str(caught.exception))
        self.assertFalse(transport.is_open)

        # The next connection starts afresh, without the session it could not resume.
        relay.release()
        self.assertEqual((await asyncio.wait_for(channel.unary(EARLY, s("x")), WAIT)).value, "x")
        transport = channel._connection
        assert isinstance(transport, QuicTransport)
        self.assertFalse(transport.early)

    async def test_without_early_data_a_resumed_connection_waits_for_its_handshake(self) -> None:
        await self.start()
        ticket = await self.session()
        channel = self.resumed(self.server.port, ticket)
        channel._early_data = False
        await channel.connect()
        transport = channel._connection
        assert isinstance(transport, QuicTransport)
        self.assertFalse(transport.early)
        self.assertTrue(transport._handshake.done())
        self.assertEqual((await channel.unary(EARLY, s("x"))).value, "x")
