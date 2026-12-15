"""The stats of a channel's connection against the test server over loopback: aioquic's RTTs and
congestion window over QUIC, and TCP_INFO over QMux over TLS, where the platform has it. The
`QMux` subclass runs the same tests over QMux over TLS."""

from __future__ import annotations

import asyncio
import struct
import sys
import unittest
from typing import override

import trevrpc
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import ConnectionStats, Method, MethodKind
from trevrpc._connection_stats import parse_tcp_info

from .server import WAIT, TestServer, start_server

UNARY = Method("/test.Echo/Unary", MethodKind.UNARY, StringValue, StringValue)

REQUEST_SIZE = 64 << 10
"""How big a request the tests send, so that the counts of what the channel sent grow."""


class ConnectionStatsTest(unittest.IsolatedAsyncioTestCase):
    server: TestServer
    channel: trevrpc.Channel
    transport: trevrpc.TransportPolicy = "quic"

    @override
    async def asyncSetUp(self) -> None:
        self.server = await start_server()
        self.addCleanup(self.server.close)
        port = self.server.port if self.transport == "quic" else self.server.tcp_port
        self.channel = trevrpc.Channel(
            f"127.0.0.1:{port}",
            ca=self.server.ca,
            server_name="localhost",
            transport=self.transport,
        )
        self.addAsyncCleanup(self.channel.close)

    def check_fields(self, stats: ConnectionStats) -> None:
        """Checks that `stats`, read on a loopback connection, has the fields its transport
        reports and no others."""
        quic = stats.transport == "quic"
        self.assertEqual(stats.transport, "qmux" if self.transport == "tcp" else "quic")
        tcp_info = not quic and sys.platform == "linux"
        rtts = {
            "smoothed_rtt": stats.smoothed_rtt,
            "min_rtt": stats.min_rtt,
            "rtt_variation": stats.rtt_variation,
        }
        if quic:
            rtts["latest_rtt"] = stats.latest_rtt
        else:
            # TCP_INFO has no latest RTT sample.
            self.assertIsNone(stats.latest_rtt)
        for name, rtt in rtts.items():
            with self.subTest(name):
                self.assertEqual(rtt is not None, quic or tcp_info)
                self.assertGreaterEqual(rtt or 0, 0)
        self.assertEqual(stats.congestion_window is not None, quic or tcp_info)
        self.assertNotEqual(stats.congestion_window, 0)
        # aioquic counts neither what it sent nor what it lost.
        counts = (stats.bytes_sent, stats.packets_sent, stats.bytes_lost, stats.packets_lost)
        for count in counts:
            self.assertEqual(count is not None, tcp_info)
        if tcp_info:
            # TCP_INFO's lost counts are the kernel's retransmissions, which are not always 0 even
            # on loopback: on a loaded machine, a tail loss probe can resend a segment whose ACK
            # was merely late. The sent counts include them and the first transmissions, so a lost
            # count is below its sent count, and a lost count read from a sent count would not be;
            # and bytes resent were resent in a segment.
            bytes_sent, bytes_lost = stats.bytes_sent, stats.bytes_lost
            packets_sent, packets_lost = stats.packets_sent, stats.packets_lost
            assert bytes_sent is not None and bytes_lost is not None
            assert packets_sent is not None and packets_lost is not None
            self.assertLess(bytes_lost, bytes_sent)
            self.assertLess(packets_lost, packets_sent)
            self.assertTrue(bytes_lost == 0 or packets_lost > 0)

    async def test_the_stats_of_the_connection_grow_as_it_sends(self) -> None:
        self.assertIsNone(self.channel.connection_stats())
        await self.channel.connect()
        first = self.channel.connection_stats()
        assert first is not None
        # The server answers once it has the whole request, so the channel has sent it by the
        # time the call returns.
        request = StringValue(value="x" * REQUEST_SIZE)
        await asyncio.wait_for(self.channel.unary(UNARY, request), WAIT)
        second = self.channel.connection_stats()
        assert second is not None
        self.check_fields(first)
        self.check_fields(second)
        if first.bytes_sent is not None and second.bytes_sent is not None:
            self.assertGreaterEqual(second.bytes_sent, first.bytes_sent + REQUEST_SIZE)
        if first.packets_sent is not None and second.packets_sent is not None:
            self.assertGreater(second.packets_sent, first.packets_sent)

        await self.channel.close()
        self.assertIsNone(self.channel.connection_stats())


class QMux(ConnectionStatsTest):
    transport = "tcp"


def tcp_info(length: int) -> bytes:
    """A `struct tcp_info` of `length` bytes whose fields read hold the values below."""
    info = bytearray(232)
    for offset, fmt, value in (
        (16, "=I", 1448),
        (68, "=I", 250),
        (72, "=I", 125),
        (80, "=I", 10),
        (100, "=I", 3),
        (136, "=I", 42),
        (148, "=I", 90),
        (200, "=Q", 65536),
        (208, "=Q", 4344),
    ):
        struct.pack_into(fmt, info, offset, value)
    return bytes(info[:length])


class ParseTcpInfoTest(unittest.TestCase):
    def test_every_field_of_a_kernel_that_has_them(self) -> None:
        self.assertEqual(
            parse_tcp_info(tcp_info(216)),
            ConnectionStats(
                "qmux",
                smoothed_rtt=250e-6,
                min_rtt=90e-6,
                rtt_variation=125e-6,
                congestion_window=14480,
                bytes_sent=65536,
                packets_sent=42,
                bytes_lost=4344,
                packets_lost=3,
            ),
        )

    def test_what_an_older_kernels_shorter_struct_has(self) -> None:
        # Linux 4.2 to 4.5: segments out, but no minimum RTT or bytes.
        self.assertEqual(
            parse_tcp_info(tcp_info(144)),
            ConnectionStats(
                "qmux",
                smoothed_rtt=250e-6,
                rtt_variation=125e-6,
                congestion_window=14480,
                packets_sent=42,
                packets_lost=3,
            ),
        )

    def test_nothing_from_nothing(self) -> None:
        self.assertEqual(parse_tcp_info(b""), ConnectionStats("qmux"))
