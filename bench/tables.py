"""The cells each table of the wiki's Benchmarks page reads, so that `--table NAME` runs only those.

A table names its options, which become the defaults of the command line (explicit flags still
win), and a filter over the cells those options span. Tables refer to the packaged servers and
clients by name: `go` and `rust` run against their own server only, `python` and `swift`, which
have no server, against the Go server, and each language's baseline clients and servers are named
after the protocol and the language, as `grpc-go`, `connect-rust` or `grpc-python` (see
`baseline_client`). Browsers are clients named after themselves, such as `chromium`, whose TrevRPC
lanes run against every TrevRPC server and whose fetch lanes run against `connect-go`. The Erlang
runtime, which the
packaged runner leaves out, is `erlang` when named on the command line, as is its baseline, and
the Android client,
which runs on a device against a `--remote` server or on an emulator the runner boots, is
`android`, with the Go server as its home server.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

# The gRPC and Connect protocols of the baselines (see baseline/README.md).
BASELINE_TRANSPORTS = ("grpc", "connect")
# Every baseline client, with the compression modes it has besides none. Erlang has no Connect
# library, and connect-swift does not build on Linux, so neither has a Connect client.
BASELINE_CLIENTS: dict[str, tuple[str, ...]] = {
    "grpc-go": ("gzip", "zstd"),
    "connect-go": ("gzip", "zstd"),
    "grpc-rust": ("gzip", "zstd"),
    "connect-rust": ("gzip", "zstd"),
    "grpc-erlang": ("gzip",),
    "grpc-python": ("gzip",),
    "connect-python": ("gzip", "zstd"),
    "grpc-swift": ("gzip",),
}


@dataclass(frozen=True)
class Cell:
    """One benchmark run's coordinates."""

    client: str
    server: str
    transport: str
    scenario: str
    # The messages' contents, the same for every cell of a run: repeat or records.
    payload: str
    compression: str
    size: int
    metadata_size: int
    # Where the metadata goes: "call" (every call) or "connection" (connection metadata).
    metadata_scope: str
    concurrency: int
    # How many channels the workers spread over; TrevRPC clients only.
    connections: int
    # Messages per second per worker, for the paced scenarios, or frames per second, for the live
    # ones; None for the others.
    rate: int | None
    # The rules of the requests, for the validation scenarios only: none, standard or cel.
    validation: str | None
    netem: str | None
    # Whether the client checks the requests too, for the validation scenarios only: off or on.
    client_validation: str | None = None


@dataclass(frozen=True)
class Table:
    description: str
    # argparse destinations and their values, applied as the command line's defaults.
    options: dict[str, object] = field(default_factory=lambda: dict[str, object]())
    keep: Callable[[Cell], bool] = lambda _cell: True

    def runs(self, cell: Cell) -> bool:
        """Whether the table runs a cell: it reads the cell, and the cell's client runs it."""
        return self.keep(cell) and runs(cell)


# The scenarios the Android client runs (trevrpc-kotlin/interop-android/bench.py): Cronet has no
# datagrams, so unreliable-paced would be paced again.
ANDROID_SCENARIOS = (
    "unary",
    "server-stream",
    "client-stream",
    "bidi",
    "paced",
    "burst-stream",
    "validation-unary",
    "validation-client-stream",
)
# The clients that check the validation scenarios' requests themselves with --client-validation on:
# every native TrevRPC client and the browsers' TrevRPC lanes.
CLIENT_VALIDATION_CLIENTS = (
    "go",
    "rust",
    "erlang",
    "python",
    "swift",
    "android",
    "chromium",
    "firefox",
)

# The clients that implement field compression, which the stream-zstd mode turns off: for every
# other client it would be the stream mode again.
FIELD_COMPRESSION_CLIENTS = ("go", "rust", "python", "erlang")


def runs(cell: Cell) -> bool:
    """Whether a client runs a cell, as it does every cell it does not refuse."""
    return not refused(cell)


def refused(cell: Cell) -> bool:
    """The cells a client refuses, which no table runs: only the clients of
    CLIENT_VALIDATION_CLIENTS check requests themselves, the baseline clients are those of
    BASELINE_CLIENTS, each compressing only with its modes, only the clients of
    FIELD_COMPRESSION_CLIENTS run stream-zstd, and the Android client runs only ANDROID_SCENARIOS,
    over one connection, with the repeat payload and without compression (see README.md)."""
    if cell.client_validation == "on" and cell.client not in CLIENT_VALIDATION_CLIENTS:
        return True
    if baseline(cell.client) is not None and (
        cell.client not in BASELINE_CLIENTS
        or (cell.compression != "none" and cell.compression not in BASELINE_CLIENTS[cell.client])
    ):
        return True
    if cell.compression == "stream-zstd" and cell.client not in FIELD_COMPRESSION_CLIENTS:
        return True
    if cell.client == "android":
        return (
            cell.scenario not in ANDROID_SCENARIOS
            or cell.payload != "repeat"
            or cell.compression != "none"
            or cell.connections != 1
        )
    return False


# The server a client runs against when its runtime has none, and likewise the baseline server a
# baseline client runs against when its language's baseline has none.
HOME_SERVERS = {"python": "go", "swift": "go", "android": "go"}


def baseline_client(transport: str, language: str) -> str:
    """The name of a language's baseline client, or server, of a protocol, as `grpc-rust`."""
    return f"{transport}-{language}"


def baseline(name: str) -> tuple[str, str] | None:
    """The protocol and the language of a baseline client or server's name, or None for another
    client."""
    transport, _, language = name.partition("-")
    return (transport, language) if transport in BASELINE_TRANSPORTS and language else None


def home_server(client: str) -> str:
    """The server a client runs against in the tables: its own runtime's, or its home server."""
    if (peer := baseline(client)) is not None:
        transport, language = peer
        return baseline_client(transport, HOME_SERVERS.get(language, language))
    return HOME_SERVERS.get(client, client)


def own_server(cell: Cell) -> bool:
    """TrevRPC clients against their own runtime's server, or for a client-only runtime, against
    its home server, and likewise the baselines."""
    return cell.server == home_server(cell.client)


def go_or_trevrpc(cell: Cell) -> bool:
    """Every cell but those of the other languages' baselines, which only the tables that compare
    each runtime with its own language's libraries run: comparison, lossy and link."""
    peer = baseline(cell.client)
    return peer is None or peer[1] == "go"


def comparison(cell: Cell) -> bool:
    return own_server(cell) and not (cell.size == 4096 and cell.concurrency == 1)


def compression(cell: Cell) -> bool:
    if not own_server(cell) or not go_or_trevrpc(cell):
        return False
    if cell.scenario == "bidi":
        # Wire bytes at every size for Go over QUIC and the baselines; throughput at 1 KiB.
        every_size = cell.client in ("go", "grpc-go", "connect-go") and cell.transport != "tcp"
        return every_size or cell.size == 1024
    if cell.size != 1024:
        return False
    if cell.scenario == "unary":
        return cell.client in ("rust", "grpc-go") and cell.transport != "tcp"
    return cell.client in ("rust", "grpc-go")


# The gRPC and Connect clients the link table runs next to Rust's: Go's, and Rust's own.
LINK_GRPC = ("grpc-go", "grpc-rust")
LINK_CONNECT = ("connect-go", "connect-rust")


def link(cell: Cell) -> bool:
    if not own_server(cell) or cell.transport == "tcp":
        return False
    if cell.scenario == "bidi":
        return cell.size == 4096 and cell.client in ("rust", *LINK_GRPC)
    return cell.client in ("rust", *LINK_GRPC) or (
        cell.client in LINK_CONNECT and cell.size == 1024
    )


def lossy(cell: Cell) -> bool:
    # Real-time traffic is small messages; 1 KiB at a fixed rate would only measure how little a
    # lossy connection carries. Paced streams run over QUIC only: over QMux, unreliable-paced is
    # already a stream.
    paced = cell.scenario.endswith("paced")
    if cell.scenario == "paced" and cell.transport != "quic":
        return False
    return own_server(cell) and (cell.size == 64) == paced


def datagrams(cell: Cell) -> bool:
    if not own_server(cell):
        return False
    if cell.scenario == "unreliable-paced":
        # Datagrams against a QMux stream at the same rates.
        return cell.concurrency == 64
    if cell.scenario == "paced":
        # And against a QUIC stream; over QMux, unreliable-paced is already a stream.
        return cell.concurrency == 64 and cell.transport == "quic"
    if cell.transport != "quic":
        return False
    return cell.scenario.startswith("unreliable-") or cell.concurrency == 1


def priority(cell: Cell) -> bool:
    """Each runtime's client against its own server: paced messages of 64 bytes at 100 a second,
    which take the next turn even under round robin, and of 64 KiB at 10 a second, which a bulk call
    of the same priority halves the bandwidth of. Erlang's paced-bulk over QUIC is left out: no
    paced echo arrives in its window next to a bulk call of the same urgency (#893)."""
    starved = cell.client == "erlang" and cell.transport == "quic" and cell.scenario == "paced-bulk"
    return own_server(cell) and (cell.size, cell.rate) in ((64, 100), (65536, 10)) and not starved


# The (size, rate) loads of the live table: 100 KiB frames at 10 a second and 16 KiB frames at 60,
# each about what one connection carries on these links, so that loss bursts rather than overload
# decide how stale a frame gets. Their cross product would also run 100 KiB at 60 a second, which
# these links cannot carry: staleness there only grows (#850).
LIVE_LOADS = ((102400, 10), (16384, 60))


def live(cell: Cell) -> bool:
    """Live frames at the two loads of LIVE_LOADS: each runtime's client over QUIC against its own
    server, and for reference Chromium over WebTransport, which has them too. The Android client
    refuses them (see `refused`)."""
    if (cell.size, cell.rate) not in LIVE_LOADS:
        return False
    if cell.client == "chromium":
        return cell.transport == "webtransport"
    return own_server(cell) and cell.transport == "quic"


# The load of the video table: 16 KiB delta frames at 60 a second, with the scenarios' 64 KiB
# keyframe a second, about what one connection carries on these links, as in LIVE_LOADS.
VIDEO_LOAD = (16384, 60)


def video(cell: Cell) -> bool:
    """Video-shaped live frames at VIDEO_LOAD, on the same cells as the live table."""
    return (cell.size, cell.rate) == VIDEO_LOAD and live(cell)


def validation(cell: Cell) -> bool:
    """Each runtime's client against its own server over QUIC, and Chromium over WebTransport
    against the Go server: what validation costs next to the transport does not depend on it."""
    if cell.client == "chromium":
        return cell.server == "go" and cell.transport == "webtransport"
    return own_server(cell) and cell.transport == "quic"


def browser(cell: Cell) -> bool:
    """Chromium's lanes, and for reference the native TrevRPC clients over QUIC and connect-go's
    client, each against its own server."""
    if cell.client == "chromium":
        return True
    return own_server(cell) and (cell.transport == "quic" or cell.client == "connect-go")


def access(cell: Cell) -> bool:
    """The cells of the lossy links, without the other languages' baselines."""
    return lossy(cell) and go_or_trevrpc(cell)


def own_server_go_or_trevrpc(cell: Cell) -> bool:
    return own_server(cell) and go_or_trevrpc(cell)


def browser_compression(cell: Cell) -> bool:
    """Chromium's TrevRPC lanes, and for reference the native TrevRPC clients over QUIC against
    their own server: bidi at every size over WebTransport and QUIC, the rest at 1 KiB."""
    if cell.client == "chromium":
        if cell.transport not in ("webtransport", "websocket"):
            return False
    elif not own_server(cell) or cell.transport != "quic":
        return False
    every_size = cell.scenario == "bidi" and cell.transport in ("webtransport", "quic")
    return every_size or cell.size == 1024


ALL_COMPRESSIONS = ["none", "gzip", "zstd", "dictionary", "stream", "stream-dictionary"]

# Loopback cells settle well inside half a second. Runs of 1 s were noisy; 5 s measured the same as
# 3 s within the runs' spread. (Before streaming messages counted as they moved, only operations
# that started and ended inside the window counted, and 2 s runs read the slowest loopback cells,
# with 80 ms calls, 5-6% low.)
LOOPBACK = {"duration": 3.0, "warmup": 0.5}

# How long the tables of impaired links measure each cell, after how much warmup: deep queues
# take seconds to fill and settle, outages every 5 s need several per window, and burst loss sends
# TCP into backoffs of seconds. In 10 s windows, outage cells swung by up to a quarter between
# runs, and TCP cells at about 3% burst loss by up to 15 times (#740).
IMPAIRED_WINDOW = {"duration": 20.0, "warmup": 3.0}

# How long the burst table measures each cell, after how much warmup: with a pause of a second, a
# worker bursts about once a second, so a 20 s window holds about 20 bursts of each worker, and the
# warmup the first burst on each stream, which opens it.
BURST_WINDOW = {"duration": 20.0, "warmup": 2.0}

# What the tables of impaired links run: few messages per call, small paced ones, and long
# windows, which loss and outages need to average out.
IMPAIRED = {
    "scenarios": ["unary", "bidi", "server-stream", "client-stream", "paced", "unreliable-paced"],
    "sizes": [64, 1024],
    "concurrency": [64],
    "messages": 10,
    # 64 workers at 25 messages of 64 bytes per second. One connection on these links carries
    # roughly 1 MB/s, and a load near that queues until every echo is late: 25 messages of
    # 1 KiB per worker lost nearly all of them, even over TCP, and 100 of 64 bytes already
    # doubled the round trips.
    "rates": [25],
    **IMPAIRED_WINDOW,
}

# Real links lose packets in bursts, not one at a time: Wi-Fi and cellular retransmit below IP, so
# their losses show up as delay, and what does get dropped goes in runs. netem's Gilbert-Elliott
# model alternates between a good state that loses nothing and a bad one, entered with
# probability p per packet and left with probability r, that loses 1-h of its packets. These
# lose about 1% (p 0.5%, r 25%, half the packets of 4-packet bad runs) and about 3% (p 1%,
# r 20%, 60% of 5-packet bad runs). The access networks below are the realistic case; these
# stress loss recovery.
GILBERT_ELLIOTT = [
    "delay 10ms loss gemodel 0.5% 25% 50% 0%",
    "delay 10ms loss gemodel 1% 20% 60% 0%",
]

# Access networks as their measurements describe them, where what users see is delay, a
# bottleneck with a deep queue, and outages, more than random loss: Wi-Fi and cellular
# retransmit below IP.
#
# Wi-Fi: one medium, so one queue for both directions, at 100 Mbit/s. Sui et al. (MobiSys 2016)
# measured Wi-Fi's share of the round trip on a campus network under its users' own traffic: 3 ms
# at the median, 20 ms at p90 and 250 ms at p99, the tail coming in episodes that last minutes.
# Small Pareto slots give the median, and episodes of large ones, 4 s of every 10 s, the tail:
# with 64 workers of 1 KiB unary calls, Go's calls took 24 ms at the median and 240-275 ms at
# p99 over the 20 ms base round trip, and 33-68 ms at p90, which falls where the episodes' share
# of the calls ends, so it swings from run to run (#741). Slots alone cannot: those that gave
# the median under load capped the tail near 30 ms, and those fitted to single packets added
# 20 ms at the median under load.
WIFI = (
    "delay 10ms rate 100mbit limit 1000 slot distribution pareto 0.2ms 1ms"
    " episode 4s every 10s slot distribution pareto 10ms 60ms"
)
ACCESS = [
    WIFI,
    # The same Wi-Fi, roaming between access points every 5 s: 60-400 ms without 802.11r
    # (Shin et al., MobiSys 2004), the longest here. Roaming drops what was in flight.
    f"{WIFI} outage 400ms every 5s",
    # LTE: a 60 ms round trip, 20 Mbit/s down and 5 up (Huang et al., SIGCOMM 2013; Ghoshal et
    # al., IMC 2023), each direction behind about a second of queue (Jiang et al., CellNet 2012),
    # and the 0.06% that TCP retransmits on it.
    "delay 30ms loss 0.05% up rate 5mbit limit 450 down rate 20mbit limit 1700",
    # The same LTE with the capacity of a phone on the road, which changes from one tenth of a
    # second to the next: Mahimahi's Verizon LTE driving trace (Winstein et al., NSDI 2013; see
    # traces.nix), from 157 s in, the 23 s whose uplink rates match the whole trace's and whose
    # downlink median is within 15% of it (5.5 against 6.4 Mbit/s); the trace's first 23 s run
    # at twice its average.
    "delay 30ms loss 0.05% trace Verizon-LTE-driving from 157s up limit 450 down limit 1700",
    # 5G NSA on the move: a 70 ms round trip, 40 Mbit/s down and 12 up (Ghoshal et al.), half a
    # second of queue, and a 170 ms handover every 5 s (167 ms on average, Hassan et al.,
    # SIGCOMM 2022), far more often than on a freeway, so that each run sees several. The
    # network forwards what the old cell held to the new one (X2/Xn data forwarding), so a
    # handover pauses the link instead of dropping packets.
    "delay 35ms up rate 12mbit limit 500 down rate 40mbit limit 1700 pause 170ms every 5s",
]

# Poor coverage: LTE at its 5th percentile, 0.5 Mbit/s down and 38 kbit/s up over a 467 ms round
# trip (#734's sources), where 64 workers complete nothing, so one and four workers. Cellular
# buffers are sized in bytes, so at these rates they hold seconds: 30 packets up are 9.5 s of
# queue, and 100 down 2.4 s. Paced messages would arrive right at their 500 ms deadline,
# and bidi round trips run as unary calls do, so neither runs.
COVERAGE = "delay 233ms up rate 38kbit limit 30 down rate 500kbit limit 100"

# The link of the priority table: a 20 ms round trip at 50 Mbit/s each way, each direction behind
# a queue of 100 packets (24 ms), short enough that a bulk call keeps a sender's queue full rather
# than the link's.
PRIORITY_LINK = "delay 10ms up rate 50mbit limit 100 down rate 50mbit limit 100"

TABLES: dict[str, Table] = {
    "comparison": Table(
        "Comparison with gRPC and Connect",
        {
            **LOOPBACK,
            "scenarios": ["unary", "server-stream", "client-stream", "bidi"],
            "sizes": [64, 4096],
            "concurrency": [1, 64],
        },
        comparison,
    ),
    "compression": Table(
        "Compression over loopback: wire bytes and throughput",
        {
            **LOOPBACK,
            "payload": "records",
            "compressions": ALL_COMPRESSIONS,
            "scenarios": ["unary", "client-stream", "bidi"],
            "sizes": [256, 1024, 4096],
            "concurrency": [64],
        },
        compression,
    ),
    "link": Table(
        "Compression over a 100 Mbit/s link with a 20 ms round trip",
        {
            "payload": "records",
            "compressions": ALL_COMPRESSIONS,
            "scenarios": ["client-stream", "bidi"],
            "sizes": [1024, 4096],
            "concurrency": [64],
            "messages": 20,
            "netem": ["delay 10ms rate 100mbit"],
        },
        link,
    ),
    "lossy": Table(
        "Lossy links",
        {
            **IMPAIRED,
            "netem": [
                "delay 10ms",
                *GILBERT_ELLIOTT,
            ],
        },
        lossy,
    ),
    "access": Table("Access networks", {**IMPAIRED, "netem": ACCESS}, access),
    "coverage": Table(
        "Poor coverage",
        {
            **IMPAIRED_WINDOW,
            "scenarios": ["unary", "server-stream", "client-stream"],
            "sizes": [1024],
            "concurrency": [1, 4],
            "messages": 10,
            "netem": [COVERAGE],
        },
        own_server_go_or_trevrpc,
    ),
    "browser": Table(
        "Browsers",
        {
            **LOOPBACK,
            "scenarios": ["unary", "server-stream", "client-stream", "bidi"],
            "sizes": [64, 4096],
            "concurrency": [1, 64],
        },
        browser,
    ),
    "browser-compression": Table(
        "Compression in browsers",
        {
            **LOOPBACK,
            "payload": "records",
            "compressions": ["none", "dictionary", "stream", "stream-dictionary"],
            "scenarios": ["unary", "client-stream", "bidi"],
            "sizes": [256, 1024, 4096],
            "concurrency": [64],
        },
        browser_compression,
    ),
    "browser-lossy": Table(
        "Browsers on a lossy link",
        {
            "scenarios": ["unary", "server-stream", "client-stream", "bidi"],
            "sizes": [1024],
            "concurrency": [64],
            "messages": 10,
            **IMPAIRED_WINDOW,
            "netem": [GILBERT_ELLIOTT[1]],
        },
        browser,
    ),
    "metadata": Table(
        "Metadata cost",
        {
            **LOOPBACK,
            "scenarios": ["unary", "bidi"],
            "sizes": [64],
            "metadata_sizes": [0, 1024],
            "metadata_scopes": ["call", "connection"],
            "concurrency": [1, 64],
        },
        own_server_go_or_trevrpc,
    ),
    "burst": Table(
        "Bursts after idle pauses",
        {
            **BURST_WINDOW,
            "scenarios": ["burst-stream"],
            "sizes": [64, 4096],
            "concurrency": [1, 64],
            "messages": 100,
            "pause": 1.0,
        },
        own_server,
    ),
    "priority": Table(
        "Call priority",
        {
            "scenarios": ["paced", "paced-bulk", "paced-background"],
            "sizes": [64, 65536],
            "concurrency": [1],
            "rates": [10, 100],
            "netem": [PRIORITY_LINK],
            **IMPAIRED_WINDOW,
        },
        priority,
    ),
    "validation": Table(
        "Request validation",
        {
            **LOOPBACK,
            "scenarios": ["validation-unary", "validation-client-stream"],
            "sizes": [64, 4096],
            "concurrency": [1, 64],
            "validations": ["none", "standard", "cel"],
            "client_validations": ["off", "on"],
        },
        validation,
    ),
    "live": Table(
        "Live frames on a lossy link",
        {
            "scenarios": ["live", "live-droppable"],
            # Live video, where each frame makes the older ones worthless: the sizes and rates
            # run as the pairs of LIVE_LOADS, not as a cross product.
            "sizes": [size for size, _ in LIVE_LOADS],
            "concurrency": [1],
            "rates": [rate for _, rate in LIVE_LOADS],
            **IMPAIRED_WINDOW,
            "netem": ["delay 10ms", *GILBERT_ELLIOTT],
        },
        live,
    ),
    "video": Table(
        "Video frames on a lossy link",
        {
            # Groups of pictures under loss: superseding older groups before each keyframe, also
            # shedding the frames nothing depends on, and also sending keyframes ahead.
            "scenarios": ["live-video", "live-video-layers", "live-video-urgent"],
            "sizes": [VIDEO_LOAD[0]],
            "concurrency": [1],
            "rates": [VIDEO_LOAD[1]],
            **IMPAIRED_WINDOW,
            "netem": ["delay 10ms", *GILBERT_ELLIOTT],
        },
        video,
    ),
    "datagrams": Table(
        "Datagram messages",
        {
            **LOOPBACK,
            "scenarios": [
                "unreliable-server-stream",
                "unreliable-client-stream",
                "paced",
                "unreliable-paced",
                "server-stream",
                "client-stream",
            ],
            "sizes": [64],
            "concurrency": [1, 64],
            # 6.4k, 64k and 640k messages per second from 64 workers.
            "rates": [100, 1000, 10000],
        },
        datagrams,
    ),
}
