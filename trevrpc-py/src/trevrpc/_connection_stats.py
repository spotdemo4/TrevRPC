"""What a channel can learn about its connection: its round-trip time, congestion window and
loss, as `Channel.connection_stats()` reads them."""

from __future__ import annotations

import socket
import struct
import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Protocol

if TYPE_CHECKING:
    from aioquic.quic.connection import QuicConnection


class _Socket(Protocol):
    """A socket, or the `TransportSocket` view of one an asyncio transport gives."""

    def getsockopt(self, level: int, option: int, buflen: int, /) -> bytes: ...


@dataclass(frozen=True, slots=True)
class ConnectionStats:
    """A snapshot of what the transport knows about a channel's connection, as the client sees
    it. Every TrevRPC runtime reports the same fields (see the wiki's Connection Stats section).
    Durations are in seconds, and a field the transport does not know is `None`.

    Over native QUIC they come from aioquic, which has the RTTs and the congestion window but no
    counts of what was sent or lost; its latest RTT sample is never under a millisecond. Over QMux
    over TLS they come from the kernel's `TCP_INFO` on Linux, which has every field but the latest
    RTT; elsewhere, and once the socket has closed, only the transport is known.
    """

    transport: Literal["quic", "qmux"]
    """The transport of the connection, the same as `Channel.transport`."""
    smoothed_rtt: float | None = None
    """The smoothed round-trip time (RFC 9002, Section 5.3; on TCP, the kernel's srtt)."""
    min_rtt: float | None = None
    """The smallest round-trip time seen on the connection's path."""
    latest_rtt: float | None = None
    """The most recent round-trip time sample."""
    rtt_variation: float | None = None
    """The variation of the round-trip time samples (RFC 9002's rttvar; on TCP, the kernel's
    rttvar)."""
    congestion_window: int | None = None
    """The client's congestion window toward the server, in bytes: how much it may have in
    flight."""
    bytes_sent: int | None = None
    """The bytes the client sent on the connection, retransmissions included: TCP payload
    bytes."""
    packets_sent: int | None = None
    """The TCP segments the client sent, lost ones included."""
    bytes_lost: int | None = None
    """The bytes sent that were declared lost: on TCP, the bytes retransmitted, which also counts
    spurious retransmissions."""
    packets_lost: int | None = None
    """The packets sent that were declared lost: on TCP, the segments retransmitted, which also
    counts spurious retransmissions."""


def quic_stats(connection: QuicConnection) -> ConnectionStats:
    """Reads the stats of a client's QUIC connection from aioquic's loss recovery.

    aioquic has no public API for them, so this reads `_loss`, its `QuicPacketRecovery`, and that
    object's RTT estimates, which the version bounds in pyproject.toml pin and
    `test_connection_stats` checks. The RTTs are known once the first sample, which the handshake
    takes, is in. aioquic assigns some of them from values pyright cannot type, hence the `float`
    calls.
    """
    recovery = connection._loss  # pyright: ignore[reportPrivateUsage]
    window = recovery.congestion_window
    if not recovery._rtt_initialized:  # pyright: ignore[reportPrivateUsage]
        return ConnectionStats("quic", congestion_window=window)
    return ConnectionStats(
        "quic",
        smoothed_rtt=float(recovery._rtt_smoothed),  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownArgumentType]
        min_rtt=float(recovery._rtt_min),  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownArgumentType]
        latest_rtt=float(recovery._rtt_latest),  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownArgumentType]
        rtt_variation=float(recovery._rtt_variance),  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownArgumentType]
        congestion_window=window,
    )


_TCP_INFO_LEN = 216
"""The length of `struct tcp_info` up to `tcpi_bytes_retrans`, the last field read (Linux 4.19).
An older kernel returns less, and the fields past what it returned are unknown."""

# Offsets of the fields read, in `struct tcp_info` of `linux/tcp.h`.
_SND_MSS = 16
_RTT = 68
_RTTVAR = 72
_SND_CWND = 80
_TOTAL_RETRANS = 100
_SEGS_OUT = 136
_MIN_RTT = 148
_BYTES_SENT = 200
_BYTES_RETRANS = 208


def tcp_stats(sock: _Socket | None) -> ConnectionStats:
    """Reads the stats of a QMux over TLS connection from the `TCP_INFO` of its socket, on Linux.
    A closed socket has no descriptor, so its read fails rather than reaching another socket."""
    if sock is None or sys.platform != "linux":
        return ConnectionStats("qmux")
    try:
        info = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, _TCP_INFO_LEN)
    except OSError:
        return ConnectionStats("qmux")
    return parse_tcp_info(info)


def parse_tcp_info(info: bytes) -> ConnectionStats:
    """The stats in the Linux `struct tcp_info` `info`, as much of it as the kernel returned."""

    def u32(offset: int) -> int | None:
        return struct.unpack_from("=I", info, offset)[0] if offset + 4 <= len(info) else None

    def u64(offset: int) -> int | None:
        return struct.unpack_from("=Q", info, offset)[0] if offset + 8 <= len(info) else None

    def seconds(offset: int) -> float | None:
        micros = u32(offset)
        return micros / 1e6 if micros is not None else None

    segments, mss = u32(_SND_CWND), u32(_SND_MSS)
    return ConnectionStats(
        "qmux",
        smoothed_rtt=seconds(_RTT),
        min_rtt=seconds(_MIN_RTT),
        rtt_variation=seconds(_RTTVAR),
        congestion_window=segments * mss if segments is not None and mss is not None else None,
        bytes_sent=u64(_BYTES_SENT),
        packets_sent=u32(_SEGS_OUT),
        bytes_lost=u64(_BYTES_RETRANS),
        packets_lost=u32(_TOTAL_RETRANS),
    )
