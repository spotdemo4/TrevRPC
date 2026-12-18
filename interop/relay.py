"""The UDP relay of the early-data interop scenario.

On loopback a QUIC client receives the server's first flight a fraction of a millisecond after
sending its own, which is too soon for a client that resumes a session to put a call in 0-RTT
packets: once it holds the server's flight it completes the handshake and sends the call in 1-RTT
packets, and the scenario would not see early data. The relay sits in front of the server's QUIC
port and holds back the server's datagrams to each new connection for a while, so that every
call the client makes in that time goes out as 0-RTT early data, and the server runs it before
the handshake completes, which it reports to the client (see interop/README.md).
"""

from __future__ import annotations

import contextlib
import heapq
import selectors
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import cast

# How long the relay holds back the server's datagrams to a new connection, counted from the
# client's first Initial packet. Shorter than the first probe timeout of the clients' QUIC stacks,
# so that they do not give up on the server, and long enough for a client to make its call.
EARLY_HOLD = 0.25
# Bigger than any UDP datagram.
DATAGRAM_LIMIT = 65536
# The QUIC version 1 long header packet type of Initial packets.
INITIAL = 0


def long_header_ids(datagram: bytes) -> tuple[int, bytes, bytes] | None:
    """The packet type, destination connection ID and source connection ID of the first packet of
    a QUIC version 1 datagram, or None when it does not start with a long header."""
    if len(datagram) < 7 or not datagram[0] & 0x80:
        return None
    if int.from_bytes(datagram[1:5], "big") != 1:
        return None
    packet_type = (datagram[0] >> 4) & 0x3
    index = 5
    dcid_length = datagram[index]
    dcid = datagram[index + 1 : index + 1 + dcid_length]
    index += 1 + dcid_length
    if len(datagram) <= index:
        return None
    scid_length = datagram[index]
    scid = datagram[index + 1 : index + 1 + scid_length]
    if len(dcid) != dcid_length or len(scid) != scid_length:
        return None
    return packet_type, dcid, scid


@dataclass
class _Client:
    """A client address of the relay, the socket that relays its datagrams to the server, and
    until when the server's datagrams to it wait."""

    address: tuple[str, int]
    upstream: socket.socket
    held_until: float = 0.0
    # The server's datagrams waiting for held_until, in order.
    held: list[bytes] = field(default_factory=list)


class EarlyDataRelay:
    """Relays the QUIC datagrams of any number of clients to a server at `upstream`, each client
    from a socket of its own, and holds back the server's datagrams to a client for `hold` seconds
    after a new connection's first Initial packet.

    A client Initial packet starts a new connection when its destination connection ID is one the
    relay has neither seen from a client nor seen the server choose: a client sends its first
    Initials to an ID it chose, and the rest to the one the server chose. The server's datagrams
    to an address keep their order, so a connection that already holds keys loses nothing but
    time when another starts from the same address."""

    def __init__(self, upstream: tuple[str, int], hold: float = EARLY_HOLD) -> None:
        self.upstream: tuple[str, int] = upstream
        self.hold: float = hold
        self._socket: socket.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.setblocking(False)
        self._selector: selectors.DefaultSelector = selectors.DefaultSelector()
        _ = self._selector.register(self._socket, selectors.EVENT_READ, None)
        self._clients: dict[tuple[str, int], _Client] = {}
        self._connection_ids: set[bytes] = set()
        # The clients with held datagrams, by when they are due.
        self._due: list[tuple[float, tuple[str, int]]] = []
        self._wake_reader: socket.socket
        self._wake_writer: socket.socket
        self._wake_reader, self._wake_writer = socket.socketpair()
        self._wake_reader.setblocking(False)
        _ = self._selector.register(self._wake_reader, selectors.EVENT_READ, None)
        self._stopping: bool = False
        self._thread: threading.Thread = threading.Thread(
            target=self._run, name="early-data-relay", daemon=True
        )
        self._thread.start()

    @property
    def port(self) -> int:
        """The UDP port clients send to."""
        return cast(tuple[str, int], self._socket.getsockname())[1]

    def stop(self) -> None:
        """Stops relaying and closes every socket."""
        self._stopping = True
        _ = self._wake_writer.send(b"\0")
        self._thread.join()
        for client in self._clients.values():
            client.upstream.close()
        self._selector.close()
        self._socket.close()
        self._wake_reader.close()
        self._wake_writer.close()

    def _run(self) -> None:
        while not self._stopping:
            timeout = max(0.0, self._due[0][0] - time.monotonic()) if self._due else None
            for key, _ in self._selector.select(timeout):
                if key.fileobj is self._wake_reader:
                    _ = self._wake_reader.recv(DATAGRAM_LIMIT)
                elif key.fileobj is self._socket:
                    self._from_client()
                else:
                    self._from_server(cast(_Client, key.data))
            self._release_due()

    def _from_client(self) -> None:
        try:
            datagram, sender = self._socket.recvfrom(DATAGRAM_LIMIT)
        except OSError:
            return
        address = cast(tuple[str, int], sender)
        client = self._clients.get(address)
        if client is None:
            upstream = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            upstream.connect(self.upstream)
            upstream.setblocking(False)
            client = _Client(address, upstream)
            self._clients[address] = client
            _ = self._selector.register(upstream, selectors.EVENT_READ, client)
        ids = long_header_ids(datagram)
        if ids is not None and ids[0] == INITIAL and ids[1] not in self._connection_ids:
            self._connection_ids.add(ids[1])
            client.held_until = time.monotonic() + self.hold
            heapq.heappush(self._due, (client.held_until, address))
        # UDP may drop any datagram anyway.
        with contextlib.suppress(OSError):
            _ = client.upstream.send(datagram)

    def _from_server(self, client: _Client) -> None:
        try:
            datagram = client.upstream.recv(DATAGRAM_LIMIT)
        except OSError:
            return
        if (ids := long_header_ids(datagram)) is not None:
            # The server's connection ID, which the client's later Initials go to.
            self._connection_ids.add(ids[2])
        if client.held or time.monotonic() < client.held_until:
            client.held.append(datagram)
            return
        self._send(client, datagram)

    def _release_due(self) -> None:
        now = time.monotonic()
        while self._due and self._due[0][0] <= now:
            _, address = heapq.heappop(self._due)
            client = self._clients[address]
            if now < client.held_until:
                continue  # a later connection from the address holds them longer
            held = client.held
            client.held = list[bytes]()
            for datagram in held:
                self._send(client, datagram)

    def _send(self, client: _Client, datagram: bytes) -> None:
        with contextlib.suppress(OSError):
            _ = self._socket.sendto(datagram, client.address)
