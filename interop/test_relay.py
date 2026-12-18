"""Unit tests for the early-data relay. Run with `python3 -I -m unittest discover -s interop`."""

import queue
import socket
import threading
import time
import unittest
from typing import cast, override

import relay

# A hold that never ends during a test: an answer it holds back never arrives, so a wait for an
# answer that the relay must not hold, bounded by TIMEOUT, cannot pass by outlasting it.
LONG_HOLD = 600.0
# How long a wait for an answer that must come at once may take, however loaded the machine.
TIMEOUT = 30.0
# How long a held answer must stay away. It cannot arrive sooner under load, so a slow machine
# can only make the check miss a broken hold, never fail a working one.
QUIET = 1.0
# A hold that ends, for the tests that need it over; they check only that it lasted that long.
SHORT_HOLD = 0.2


def long_header(packet_type: int, dcid: bytes, scid: bytes, version: int = 1) -> bytes:
    """The start of a QUIC long header packet, with some payload."""
    first = 0xC0 | packet_type << 4
    header = bytes([first]) + version.to_bytes(4, "big")
    return header + bytes([len(dcid)]) + dcid + bytes([len(scid)]) + scid + b"\0payload"


def short_header(dcid: bytes) -> bytes:
    return bytes([0x40]) + dcid + b"payload"


class LongHeaderTest(unittest.TestCase):
    def test_reads_the_type_and_connection_ids_of_version_1(self) -> None:
        datagram = long_header(relay.INITIAL, b"client-chosen", b"source")

        self.assertEqual((0, b"client-chosen", b"source"), relay.long_header_ids(datagram))
        self.assertEqual((2, b"d", b""), relay.long_header_ids(long_header(2, b"d", b"")))

    def test_ignores_short_headers_other_versions_and_truncated_packets(self) -> None:
        for datagram in [
            short_header(b"12345678"),
            long_header(relay.INITIAL, b"d", b"s", version=0x6B3343CF),
            long_header(relay.INITIAL, b"12345678", b"s")[:9],
            b"",
        ]:
            with self.subTest(datagram=datagram):
                self.assertIsNone(relay.long_header_ids(datagram))


class FakeServer:
    """A UDP server that answers each datagram at once with a long header packet whose source
    connection ID is SCID, and puts each datagram it receives on `received`."""

    def __init__(self, scid: bytes) -> None:
        self.socket: socket.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(("127.0.0.1", 0))
        self.scid: bytes = scid
        self.received: queue.Queue[bytes] = queue.Queue()
        self._thread: threading.Thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    @property
    def address(self) -> tuple[str, int]:
        return cast(tuple[str, int], self.socket.getsockname())

    def _serve(self) -> None:
        while True:
            try:
                datagram, sender = self.socket.recvfrom(relay.DATAGRAM_LIMIT)
            except OSError:
                return
            self.received.put(datagram)
            _ = self.socket.sendto(long_header(relay.INITIAL, b"to-client", self.scid), sender)

    def close(self) -> None:
        self.socket.close()


class EarlyDataRelayTest(unittest.TestCase):
    server: FakeServer
    client: socket.socket

    @override
    def setUp(self) -> None:
        self.server = FakeServer(b"server-chosen")
        self.addCleanup(self.server.close)
        self.client = self.new_client()

    def new_client(self) -> socket.socket:
        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(client.close)
        return client

    def start_relay(self, hold: float) -> relay.EarlyDataRelay:
        started = relay.EarlyDataRelay(self.server.address, hold=hold)
        self.addCleanup(started.stop)
        return started

    def send(self, through: relay.EarlyDataRelay, datagram: bytes, client: socket.socket) -> None:
        _ = client.sendto(datagram, ("127.0.0.1", through.port))

    def exchange(
        self, through: relay.EarlyDataRelay, datagram: bytes, client: socket.socket | None = None
    ) -> None:
        """Sends DATAGRAM and waits for the server's answer, which the relay must not hold."""
        client = client or self.client
        self.send(through, datagram, client)
        client.settimeout(TIMEOUT)
        _ = client.recv(relay.DATAGRAM_LIMIT)
        self.assertEqual(datagram, self.server.received.get(timeout=TIMEOUT))

    def expect_held(
        self, through: relay.EarlyDataRelay, datagram: bytes, client: socket.socket | None = None
    ) -> None:
        """Sends DATAGRAM, checks that the server got it, and that its answer stays away."""
        client = client or self.client
        self.send(through, datagram, client)
        self.assertEqual(datagram, self.server.received.get(timeout=TIMEOUT))
        client.settimeout(QUIET)
        with self.assertRaises(TimeoutError):
            _ = client.recv(relay.DATAGRAM_LIMIT)

    def test_holds_the_server_back_from_a_new_connection(self) -> None:
        self.expect_held(self.start_relay(LONG_HOLD), long_header(relay.INITIAL, b"first", b"c"))

    def test_lets_the_server_through_once_the_hold_is_over(self) -> None:
        started = time.monotonic()
        self.exchange(self.start_relay(SHORT_HOLD), long_header(relay.INITIAL, b"first", b"c"))
        self.assertGreaterEqual(time.monotonic() - started, SHORT_HOLD)

    def test_holds_only_new_connections(self) -> None:
        through = self.start_relay(SHORT_HOLD)
        self.exchange(through, long_header(relay.INITIAL, b"first", b"c"))
        # From now on a new connection would never be let through.
        through.hold = LONG_HOLD
        # The connection's later datagrams pass at once, including its later Initials, which go
        # to the connection ID the server chose.
        self.exchange(through, short_header(b"server-chosen"))
        self.exchange(through, long_header(relay.INITIAL, b"server-chosen", b"c"))
        # A new connection from the same address is held back.
        self.expect_held(through, long_header(relay.INITIAL, b"second", b"c"))

    def test_forwards_client_datagrams_during_a_hold(self) -> None:
        through = self.start_relay(LONG_HOLD)
        sent = [long_header(relay.INITIAL, b"first", b"c"), long_header(1, b"first", b"c")]
        for datagram in sent:
            self.send(through, datagram, self.client)
        self.assertEqual(sent, [self.server.received.get(timeout=TIMEOUT) for _ in sent])

    def test_keeps_each_client_apart(self) -> None:
        through = self.start_relay(SHORT_HOLD)
        self.exchange(through, long_header(relay.INITIAL, b"first", b"c"))
        through.hold = LONG_HOLD
        # Another client's new connection is held back without holding back this one's.
        self.expect_held(through, long_header(relay.INITIAL, b"other", b"c"), self.new_client())
        self.exchange(through, short_header(b"server-chosen"))


if __name__ == "__main__":
    _ = unittest.main()
