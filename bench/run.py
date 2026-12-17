#!/usr/bin/env python3
"""Runs every load-benchmark client against every server over every native transport, plus each
language's gRPC and Connect baselines and the browsers' lanes; see README.md.

    run.py --server NAME=CMD... --client NAME=CMD... [--baseline LANGUAGE=CMD...]
           [--browser NAME...]
           [--table NAME]
           [--scenarios LIST] [--sizes LIST] [--metadata-sizes LIST] [--metadata-scopes LIST]
           [--concurrency LIST] [--connections LIST]
           [--payload repeat|records] [--compressions LIST]
           [--duration SECONDS] [--warmup SECONDS] [--messages N] [--rates LIST]
           [--pause SECONDS] [--validations LIST] [--client-validations LIST]
           [--repeat N] [--tolerance PERCENT]
           [--netem PROFILE...] [--out DIR]
    run.py --remote NAME=HOST:PORT --ca FILE [--server-name NAME] [--round-trip-ms MS]
           --client NAME=CMD... [--table NAME] [the matrix options above, but --netem]
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import itertools
import json
import math
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import cast

# Modules next to this script, which -I leaves off the path, then the shared harness; appended so
# they never shadow the standard library.
sys.path.append(str(Path(__file__).resolve().parent))
sys.path.append(str(Path(__file__).resolve().parents[1] / "interop"))

import netem
import payload
import tables
from harness import (
    Certificate,
    Failure,
    NamedCommand,
    RunnerError,
    Server,
    Service,
    comma_list,
    failure_details,
    failure_summary,
    generate_certificate,
    named_command,
    parse_with_defaults,
    run_with_deadline,
    server_details,
    stop_server,
)

SCENARIOS = (
    "unary",
    "server-stream",
    "client-stream",
    "bidi",
    "unreliable-server-stream",
    "unreliable-client-stream",
    "paced",
    "unreliable-paced",
    "paced-bulk",
    "paced-background",
    "burst-stream",
    "validation-unary",
    "validation-client-stream",
    "live",
    "live-droppable",
    "live-video",
    "live-video-layers",
    "live-video-urgent",
)
# The scenarios that send at a fixed rate per worker, once per rate in --rates.
PACED_SCENARIOS = ("paced", "unreliable-paced", "paced-bulk", "paced-background")
# The scenarios that read the frames a server sends at a fixed rate, once per rate in --rates. Their
# latency_us is the staleness of the newest frame, they report no wire_bytes_per_msg, and they run
# only with the repeat payload and no compression, on one machine: the client and the server must
# share a wall clock, so --remote refuses them. The baselines have no such service.
LIVE_SCENARIOS = ("live", "live-droppable", "live-video", "live-video-layers", "live-video-urgent")
# The live scenarios whose frames are video-shaped, on LiveBench.DroppableFrames: a keyframe a
# second, four times the size of the delta frames, and frames that count only once they can be
# decoded. Their clients also report keyframe_us, how long after it was due each keyframe arrived.
VIDEO_SCENARIOS = ("live-video", "live-video-layers", "live-video-urgent")
# The scenarios that run once per rate in --rates.
RATED_SCENARIOS = (*PACED_SCENARIOS, *LIVE_SCENARIOS)
# The scenarios whose workers leave their stream idle for --pause between bursts. Their
# msgs_per_sec counts only the time in bursts, which their clients report as busy_s.
BURST_SCENARIOS = ("burst-stream",)
# The paced scenarios that run a bulk call on every connection next to the workers. Their clients
# report the bulk call's responses as bulk_msgs, and a result without any fails: the run measured
# paced alone.
BULK_SCENARIOS = ("paced-bulk", "paced-background")
# The most workers a bulk scenario runs with: the bulk call takes a stream of its own on the one
# connection, and the servers allow 64 concurrent streams by default.
BULK_WORKERS = 63
# The scenarios that call ValidationBench, once per rule set in --validations. Only the TrevRPC
# clients run them, natively and in the browser.
VALIDATION_SCENARIOS = ("validation-unary", "validation-client-stream")
# The rules of the validation scenarios' request types: none, standard rules, standard and CEL.
VALIDATIONS = ("none", "standard", "cel")
# Whether the client checks the validation scenarios' requests against their rules before sending
# them, as an application with client-side validation does, on top of the server's check. The
# clients that do are tables.CLIENT_VALIDATION_CLIENTS.
CLIENT_VALIDATIONS = ("off", "on")
# The baselines' transports, each served on the port of the same name (see tables.py). They have
# no datagram messages, so they skip the unreliable-* scenarios, and no paced, burst or live client.
BASELINE_TRANSPORTS = tables.BASELINE_TRANSPORTS
# The baseline whose Connect server the browsers' fetch lanes call: the Go one, which also speaks
# gRPC-Web, serves Connect over HTTP/3 and serves the JSON API.
FETCH_BASELINE = "go"
# The TrevRPC transports, as the clients' --transport names them.
NATIVE_TRANSPORTS = ("quic", "tcp")
# The browsers' lanes, as `trevrpc-interop-browser bench --transport` names them: TrevRPC over
# WebTransport and over QMux on a WebSocket, against the TrevRPC servers, and connect-web,
# gRPC-Web and plain JSON through fetch, over HTTP/2 or HTTP/3, against the Go baseline's Connect
# server, which also serves the JSON API. Fetch cannot stream a request, so the fetch lanes run the
# unary and server-streaming scenarios only.
TREVRPC_BROWSER_TRANSPORTS = ("webtransport", "websocket")
FETCH_TRANSPORTS = ("connect-web", "connect-web-h3", "grpc-web", "json", "json-h3")
BROWSER_TRANSPORTS = (*TREVRPC_BROWSER_TRANSPORTS, *FETCH_TRANSPORTS)
ECHO_SCENARIOS = ("unary", "server-stream", "client-stream", "bidi")
BROWSER_SCENARIOS = {
    **dict.fromkeys(
        TREVRPC_BROWSER_TRANSPORTS,
        (*ECHO_SCENARIOS, *BURST_SCENARIOS, *LIVE_SCENARIOS, *VALIDATION_SCENARIOS),
    ),
    **dict.fromkeys(FETCH_TRANSPORTS, ECHO_SCENARIOS[:2]),
}
# The baseline port each fetch lane calls: Connect over HTTP/3 is on the UDP port of the number.
FETCH_PORTS = {
    "connect-web": "connect",
    "connect-web-h3": "connect_h3",
    "grpc-web": "connect",
    "json": "connect",
    "json-h3": "connect_h3",
}
# The client --android-emulator boots an emulator for. Booting takes a cold boot and two reboots
# to trust the runner's certificate, and on a busy host each took minutes (see the Android interop
# runner), then installing the client's APKs; shutting it down waits up to 30 s for the emulator.
ANDROID_CLIENT = "android"
EMULATOR_TIMEOUT = 900
EMULATOR_SHUTDOWN_TIMEOUT = 90
# Where an Android emulator reaches its host's loopback, and so the servers.
EMULATOR_HOST = "10.0.2.2"
# The command that runs a browser's lanes, from the trevrpc-js package.
BROWSER_COMMAND = ["trevrpc-interop-browser"]
BROWSERS = ("chromium", "firefox")
PAYLOADS = ("repeat", "records")
# Each compression mode, with the transports that have it; see README.md.
COMPRESSIONS = {
    "none": (*NATIVE_TRANSPORTS, *BASELINE_TRANSPORTS, *BROWSER_TRANSPORTS),
    "gzip": BASELINE_TRANSPORTS,
    "zstd": BASELINE_TRANSPORTS,
    "dictionary": (*NATIVE_TRANSPORTS, *TREVRPC_BROWSER_TRANSPORTS),
    "stream": (*NATIVE_TRANSPORTS, *TREVRPC_BROWSER_TRANSPORTS),
    "stream-zstd": NATIVE_TRANSPORTS,
    "stream-dictionary": (*NATIVE_TRANSPORTS, *TREVRPC_BROWSER_TRANSPORTS),
}
# The modes that compress with the trained dictionary.
DICTIONARY_COMPRESSIONS = ("dictionary", "stream-dictionary")
# The scenarios that compression modes other than none run: every message differs in them.
COMPRESSED_SCENARIOS = ("unary", "client-stream", "bidi")
# Room on top of warmup and duration for connecting and draining, which for a browser includes
# launching it again when it does not start in time.
DEADLINE_SLACK = 80
# How many more times a run in which no operation completed and no message moved in its
# measured window, or that did not connect, runs; see `Runner.run_once`. Keep it in step with the
# baseline smoke tests, the trevrpc-interop bench tests, the Rust self-interop tests and the
# Erlang bench tests.
RETRIES = 2
# What every bench client prints as its last line when no operation completed in its measured
# window and no message moved there, whether its calls failed or stalled: the baselines report a
# window whose every call failed as a result with no ops instead, and run_once retries both the
# same way, since on a loaded machine one slow first call can fail as well as stall.
STARVED = "no operation completed"
# What every bench client prints in its last line when it did not connect before its connect
# timeout: over a lossy link, TCP backs off for seconds when a burst hits its handshake.
UNCONNECTED = "could not connect"
COLUMNS = (
    "scenario", "size", "md", "conc", "conns", "rate", "rules", "transport", "compression",
    "client", "server", "ops/s", "msgs/s", "MB/s", "p50us", "p99us", "key_p99us", "key_lost%",
    "wire_B/msg", "lost%", "late%", "recov_ms", "spread%",
)  # fmt: skip
# Over an emulated link, an operation, or a paced message, is late when it takes longer than this
# many round trips of the link. Only the scenarios whose operation is one round trip count late
# operations: a streaming call takes as long as its messages need.
LATE_ROUND_TRIPS = 2
ROUND_TRIP_SCENARIOS = ("unary", "bidi", *PACED_SCENARIOS, "validation-unary")
# The interval of the timelines the clients report over a link with outages, in milliseconds.
TIMELINE_MS = 50
# How a run's recovery after an outage is measured from its timeline: the rate in the second
# before the outage is full throughput, and the link has recovered once the rate over a
# quarter of a second comes back to 90% of it.
RECOVERY_BASELINE = 1.0
RECOVERY_WINDOW = 0.25
RECOVERY_SHARE = 0.9


@dataclass(frozen=True)
class Matrix:
    scenarios: list[str]
    sizes: list[int]
    metadata_sizes: list[int]
    concurrency: list[int]
    duration: float
    warmup: float
    messages: int
    # The messages per second each paced worker sends, or the frames per second a live server
    # sends, one cell per rate.
    rates: tuple[int, ...] = (1000,)
    # The seconds each burst worker leaves its stream idle between bursts.
    pause: float = 1.0
    # The rules of the validation scenarios' requests, one cell per rule set.
    validations: tuple[str, ...] = ("none",)
    # Whether the client checks them too, one cell per value of CLIENT_VALIDATIONS.
    client_validations: tuple[str, ...] = ("off",)
    # Where the metadata goes, one cell per scope: "call" or "connection".
    metadata_scopes: tuple[str, ...] = ("call",)
    # How many channels the workers spread over, one cell per count.
    connections: tuple[int, ...] = (1,)
    payload: str = "repeat"
    compressions: tuple[str, ...] = ("none",)
    # The trained dictionary, when a mode needs it.
    dictionary: Path | None = None
    # How many times each cell runs at most; the median run by messages per second stands for it.
    repeat: int = 1
    # A cell stops repeating once its runs' messages per second agree within this percentage.
    tolerance: float = 0.0
    # Which of the cells the options span run; see tables.py.
    keep: Callable[[tables.Cell], bool] = lambda _cell: True

    @property
    def deadline(self) -> int:
        return int(self.duration + self.warmup + DEADLINE_SLACK)

    def cells(
        self, client: str, server: str, transport: str, netem: str | None
    ) -> list[tables.Cell]:
        """The cells this client runs against this server over the transport and netem profile:
        every combination that runs (see `runs`) and that `keep` keeps. The bulk scenarios run
        with at most BULK_WORKERS workers, and the live scenarios only with the repeat payload."""
        return [
            cell
            for scenario in self.scenarios
            if self.payload == "repeat" or scenario not in LIVE_SCENARIOS
            for compression in self.compressions
            if runs(compression, transport, scenario)
            for size in self.sizes
            for metadata in self.metadata_sizes
            for scope in self.metadata_scopes
            if scope == "call" or (metadata > 0 and transport in NATIVE_TRANSPORTS)
            for workers in self.concurrency
            if workers <= BULK_WORKERS or scenario not in BULK_SCENARIOS
            for conns in self.connections
            if conns == 1 or (transport in NATIVE_TRANSPORTS and conns <= workers)
            for rate in (self.rates if scenario in RATED_SCENARIOS else (None,))
            for validation in (self.validations if scenario in VALIDATION_SCENARIOS else (None,))
            for client_validation in (
                self.client_validations if scenario in VALIDATION_SCENARIOS else (None,)
            )
            if self.keep(
                cell := tables.Cell(
                    client=client,
                    server=server,
                    transport=transport,
                    scenario=scenario,
                    payload=self.payload,
                    compression=compression,
                    size=size,
                    metadata_size=metadata,
                    metadata_scope=scope,
                    concurrency=workers,
                    connections=conns,
                    rate=rate,
                    validation=validation,
                    netem=netem,
                    client_validation=client_validation,
                )
            )
        ]


@dataclass(frozen=True)
class Result:
    """One run's JSON result, tagged with the client and server that produced it."""

    client: str
    server: str
    scenario: str
    transport: str
    compression: str
    size: int
    metadata_size: int
    metadata_scope: str
    concurrency: int
    connections: int
    # Messages per second per worker, for the paced scenarios, or frames per second, for the live
    # ones.
    rate: float | None
    # The rules of the requests, for the validation scenarios.
    validation: str | None
    errors: float
    msgs: float
    lost: float
    ops_per_sec: float
    msgs_per_sec: float
    bytes_per_sec: float
    # None when no operation finished inside the window, only messages moved there.
    p50_us: float | None
    p99_us: float | None
    wire_bytes_per_msg: float | None
    netem: str | None
    record: dict[str, object]
    # The messages per second of every run of the cell, when it ran more than once.
    runs: tuple[float, ...] = ()
    # How many operations the window counts, and with --slow-us how many of them were late.
    ops: float = 0
    slow: float | None = None
    # The median time the run took to recover after the link's outages, in milliseconds.
    recovery_ms: float | None = None
    # Whether the client checked the requests too, for the validation scenarios.
    client_validation: str | None = None
    # The 99th percentile of how long after it was due a keyframe arrived, for the video
    # scenarios, in microseconds, counting one that never arrived at the end of its call.
    keyframe_p99_us: float | None = None
    # How many keyframes were due in the window, and how many of them never arrived, for the
    # video scenarios.
    keyframes: float | None = None
    keyframes_lost: float | None = None

    @property
    def keyframe_lost_percent(self) -> float | None:
        """The share of the keyframes due in the window that never arrived, for the video
        scenarios whose window held a keyframe."""
        if self.keyframes is None or self.keyframes_lost is None or self.keyframes <= 0:
            return None
        return self.keyframes_lost / self.keyframes * 100

    @property
    def late_percent(self) -> float | None:
        """The share of operations, or for the paced scenarios of messages, that took longer than
        --slow-us, counting a paced message that never arrived in time as late too. The live
        scenarios count staleness samples, which the result has no count of, so none."""
        if self.slow is None or self.scenario in LIVE_SCENARIOS:
            return None
        if self.scenario in PACED_SCENARIOS:
            total = self.msgs + self.lost
            return (self.slow + self.lost) / total * 100 if total else None
        return self.slow / self.ops * 100 if self.ops else None

    def row(self) -> list[str]:
        lost = self.lost / (self.lost + self.msgs) * 100 if self.lost > 0 else 0
        late = self.late_percent
        spread = (
            (max(self.runs) - min(self.runs)) / self.msgs_per_sec * 100
            if len(self.runs) > 1 and self.msgs_per_sec > 0
            else None
        )
        return [
            self.scenario,
            str(self.size),
            metadata_column(self.metadata_size, self.metadata_scope),
            str(self.concurrency),
            str(self.connections),
            "-" if self.rate is None else plain(self.rate),
            rules_column(self.validation, self.client_validation),
            self.transport,
            self.compression,
            self.client,
            self.server,
            str(math.floor(self.ops_per_sec)),
            str(math.floor(self.msgs_per_sec)),
            hundredths(self.bytes_per_sec / 1e6),
            "-" if self.p50_us is None else str(math.floor(self.p50_us)),
            "-" if self.p99_us is None else str(math.floor(self.p99_us)),
            "-" if self.keyframe_p99_us is None else str(math.floor(self.keyframe_p99_us)),
            "-" if self.keyframe_lost_percent is None else hundredths(self.keyframe_lost_percent),
            "-" if self.wire_bytes_per_msg is None else str(math.floor(self.wire_bytes_per_msg)),
            hundredths(lost),
            "-" if late is None else hundredths(late),
            "-" if self.recovery_ms is None else str(math.floor(self.recovery_ms)),
            "-" if spread is None else hundredths(spread),
        ]

    def sort_key(
        self,
    ) -> tuple[str, int, int, str, int, int, float, int, int, str, str, str, str]:
        return (
            self.scenario,
            self.size,
            self.metadata_size,
            self.metadata_scope,
            self.concurrency,
            self.connections,
            0 if self.rate is None else self.rate,
            -1 if self.validation is None else VALIDATIONS.index(self.validation),
            -1
            if self.client_validation is None
            else CLIENT_VALIDATIONS.index(self.client_validation),
            self.transport,
            self.compression,
            self.client,
            self.server,
        )


def rules_column(validation: str | None, client_validation: str | None) -> str:
    """The rule set of a validation run, marked `+client` when the client checked the requests
    too."""
    if validation is None:
        return "-"
    return f"{validation}+client" if client_validation == "on" else validation


def metadata_column(size: int, scope: str) -> str:
    """The metadata size, marked with a `c` when it is connection metadata."""
    return f"{size}c" if scope == "connection" else str(size)


def plain(value: float) -> str:
    """Formats a number without a trailing `.0`."""
    return str(int(value)) if value.is_integer() else str(value)


def hundredths(value: float) -> str:
    """Rounds down to two decimals."""
    return plain(math.floor(value * 100) / 100)


def text_field(container: dict[str, object], name: str, default: str | None = None) -> str:
    value = container.get(name, default)
    if not isinstance(value, str):
        raise ValueError(f"no valid {name!r}")
    return value


def int_field(container: dict[str, object], name: str, default: int | None = None) -> int:
    value = container.get(name, default)
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"no valid {name!r}")
    return value


def number_field(container: dict[str, object], name: str, default: float | None = None) -> float:
    value = container.get(name, default)
    if not isinstance(value, int | float) or isinstance(value, bool):
        raise ValueError(f"no valid {name!r}")
    return float(value)


def parse_result(
    client: str,
    server: str,
    line: str,
    netem: str | None = None,
    tags: Mapping[str, object] | None = None,
) -> Result:
    """Parses a client's JSON result line, raising ValueError if it is not a valid result. The
    record is tagged with the client, the server, the netem profile, if any, and `tags`."""
    value = cast(object, json.loads(line))  # JSONDecodeError is a ValueError
    if not isinstance(value, dict):
        raise ValueError("not a JSON object")
    record: dict[str, object] = {"client": client, "server": server}
    if netem is not None:
        record["netem"] = netem
    record.update(tags or {})
    record.update(cast(dict[str, object], value))
    # A client leaves latency_us out when no operation finished inside the window, which only
    # a run whose messages still moved there may report.
    scenario = text_field(record, "scenario")
    if scenario in BULK_SCENARIOS and number_field(record, "bulk_msgs", 0) <= 0:
        raise ValueError("the bulk call received no response")
    latency = record.get("latency_us")
    if "latency_us" not in record and record.get("ops") == 0:
        percentiles = None
    elif isinstance(latency, dict):
        percentiles = cast(dict[str, object], latency)
    else:
        raise ValueError("no valid 'latency_us'")
    # A video result has keyframe latencies whenever a frame counted in its window: a keyframe a
    # second arrives in a window of a second or more before the frames that depend on it. It also
    # counts the keyframes due in the window and those of them that never arrived.
    keyframes: dict[str, object] | None = None
    keyframe_counts: tuple[float, float] | None = None
    if scenario in VIDEO_SCENARIOS and number_field(record, "msgs", 0) > 0:
        keyframe = record.get("keyframe_us")
        if not isinstance(keyframe, dict):
            raise ValueError("no valid 'keyframe_us'")
        keyframes = cast(dict[str, object], keyframe)
        due, lost = number_field(record, "keyframes"), number_field(record, "keyframes_lost")
        if not 0 <= lost <= due:
            raise ValueError(f"{lost:g} of {due:g} keyframes lost")
        keyframe_counts = (due, lost)
    return Result(
        client=client,
        server=server,
        scenario=scenario,
        transport=text_field(record, "transport"),
        compression=text_field(record, "compression", "none"),
        size=int_field(record, "size"),
        metadata_size=int_field(record, "metadata_size", 0),
        metadata_scope=text_field(record, "metadata_scope", "call"),
        concurrency=int_field(record, "concurrency"),
        connections=int_field(record, "connections", 1),
        rate=None if record.get("rate") is None else number_field(record, "rate"),
        validation=None if record.get("validation") is None else validation_field(record),
        client_validation=(
            None if record.get("validation") is None else client_validation_field(record)
        ),
        errors=number_field(record, "errors"),
        msgs=number_field(record, "msgs"),
        lost=number_field(record, "lost", 0),
        ops_per_sec=number_field(record, "ops_per_sec"),
        msgs_per_sec=number_field(record, "msgs_per_sec"),
        bytes_per_sec=number_field(record, "bytes_per_sec"),
        p50_us=None if percentiles is None else number_field(percentiles, "p50"),
        p99_us=None if percentiles is None else number_field(percentiles, "p99"),
        wire_bytes_per_msg=(
            None
            if record.get("wire_bytes_per_msg") is None
            else number_field(record, "wire_bytes_per_msg")
        ),
        netem=netem,
        record=record,
        ops=number_field(record, "ops", 0),
        slow=None if record.get("slow") is None else number_field(record, "slow"),
        keyframe_p99_us=None if keyframes is None else number_field(keyframes, "p99"),
        keyframes=None if keyframe_counts is None else keyframe_counts[0],
        keyframes_lost=None if keyframe_counts is None else keyframe_counts[1],
    )


def recoveries(record: Mapping[str, object], outages: list[tuple[float, float]]) -> list[float]:
    """How long after each outage the run took to recover, in seconds, from the timeline in its
    record: from the end of the outage to the start of the first RECOVERY_WINDOW whose rate is
    RECOVERY_SHARE of the rate in the RECOVERY_BASELINE before the outage. An outage without a
    full baseline second in the window is left out, and one after which the rate never recovers
    before the next outage, or the end of the window, counts as lasting until then."""
    timeline = record.get("timeline")
    if not isinstance(timeline, dict):
        return []
    timeline = cast(dict[str, object], timeline)
    counts = timeline.get("msgs")
    if not isinstance(counts, list):
        raise ValueError("no valid 'timeline.msgs'")
    msgs = [float(count) for count in cast(list[int], counts)]
    start = number_field(timeline, "start_unix_us") / 1e6
    bucket = number_field(timeline, "bucket_ms") / 1000
    if bucket <= 0:
        raise ValueError("no valid 'timeline.bucket_ms'")
    end = start + len(msgs) * bucket
    window = max(math.ceil(RECOVERY_WINDOW / bucket - 1e-9), 1)

    def index(at: float) -> int:
        return math.ceil((at - start) / bucket - 1e-9)

    found: list[float] = []
    for number, (down, up) in enumerate(outages):
        first = index(down - RECOVERY_BASELINE)
        if first < 0 or up > end:
            continue
        before = msgs[first : math.floor((down - start) / bucket + 1e-9)]
        if not before or sum(before) == 0:
            continue
        rate = sum(before) / len(before)
        limit = min(outages[number + 1][0] if number + 1 < len(outages) else end, end)
        last = math.floor((limit - start) / bucket + 1e-9)
        recovered = limit - up
        for at in range(index(up), last - window + 1):
            if sum(msgs[at : at + window]) / window >= RECOVERY_SHARE * rate:
                recovered = max(start + at * bucket - up, 0.0)
                break
        found.append(recovered)
    return found


def with_outages(result: Result, outages: list[tuple[float, float]]) -> Result:
    """The result with its median recovery after the outages that ran, if its client reported a
    timeline; the record keeps every outage's recovery as `recoveries_ms`."""
    times = recoveries(result.record, outages)
    if not times:
        return result
    milliseconds = [round(time * 1000, 1) for time in times]
    median = sorted(milliseconds)[(len(milliseconds) - 1) // 2]
    record = {**result.record, "recovery_ms": median, "recoveries_ms": milliseconds}
    return replace(result, recovery_ms=median, record=record)


def validation_field(record: dict[str, object]) -> str:
    validation = text_field(record, "validation")
    if validation not in VALIDATIONS:
        raise ValueError(f"unknown 'validation' {validation!r}")
    return validation


def client_validation_field(record: dict[str, object]) -> str:
    """Whether the client checked the requests of a validation run: `off` when the record does
    not say, as a client without client-side validation leaves it out."""
    client_validation = text_field(record, "client_validation", "off")
    if client_validation not in CLIENT_VALIDATIONS:
        raise ValueError(f"unknown 'client_validation' {client_validation!r}")
    return client_validation


def clean(results: list[Result]) -> list[Result]:
    """The runs without failed operations, or every run when each had some: a run whose calls
    were still in flight when its window ended counts them as failed, and leaves them out of its
    latencies, so it says less about the cell than a run that completed them all."""
    return [result for result in results if result.errors == 0] or results


def agree(results: list[Result], tolerance: float) -> bool:
    """Whether two of the runs without failed operations (see `clean`) differ in messages per
    second by at most `tolerance` percent of the lower. The median of runs that include such a
    pair is one of them or between them, unless a third run lies even closer."""
    rates = sorted(result.msgs_per_sec for result in clean(results))
    return any(
        low > 0 and (high - low) / low * 100 <= tolerance for low, high in itertools.pairwise(rates)
    )


def median_run(results: list[Result]) -> Result:
    """The run with the median messages per second (the lower of the two middle ones for an even
    count) among those without failed operations, if any (see `clean`), carrying every run's
    rate in `runs` and its record, and how many runs had failed operations."""
    ordered = sorted(clean(results), key=lambda result: result.msgs_per_sec)
    median = ordered[(len(ordered) - 1) // 2]
    if len(results) == 1:
        return median
    rates = tuple(result.msgs_per_sec for result in results)
    record = {
        **median.record,
        "repeats": len(results),
        "msgs_per_sec_runs": list(rates),
        "failed_runs": sum(1 for result in results if result.errors != 0),
    }
    return replace(median, runs=rates, record=record)


def runs(compression: str, transport: str, scenario: str) -> bool:
    """Whether a cell runs: its transport has the compression mode, and the scenario shows
    something real with it (see README.md)."""
    if transport not in COMPRESSIONS[compression]:
        return False
    if transport in BASELINE_TRANSPORTS and (
        scenario.startswith("unreliable-")
        or scenario in (*PACED_SCENARIOS, *BURST_SCENARIOS, *LIVE_SCENARIOS)
    ):
        return False
    if scenario in VALIDATION_SCENARIOS and transport not in (
        *NATIVE_TRANSPORTS,
        *TREVRPC_BROWSER_TRANSPORTS,
    ):
        return False
    if transport in BROWSER_TRANSPORTS and scenario not in BROWSER_SCENARIOS[transport]:
        return False
    if compression == "none":
        return True
    return scenario in COMPRESSED_SCENARIOS


def train_dictionary(directory: Path) -> Path:
    """Trains the benchmark's dictionary from payload.py's samples with `zstd --train` in
    DIRECTORY and returns its path. The same samples always give the same dictionary."""
    samples = directory / "samples"
    samples.mkdir()
    for index, sample in enumerate(payload.training_samples()):
        _ = (samples / f"{index:04}").write_bytes(sample)
    dictionary = directory / "records.dict"
    command = ["zstd", "-q", "-f", "--train", "-r", str(samples), "-o", str(dictionary)]
    try:
        _ = subprocess.run(
            [*command, "--maxdict=8192", "--dictID=2"], check=True, capture_output=True
        )
    except FileNotFoundError as error:
        raise RunnerError("the dictionary modes need the zstd command to train it") from error
    except subprocess.CalledProcessError as error:
        raise RunnerError(f"zstd --train failed: {error.stderr.decode().strip()}") from error
    return dictionary


@dataclass(frozen=True)
class Remote:
    """A server that runs elsewhere, from `--remote NAME=HOST:PORT`: the cells run against it
    under NAME, over QUIC at HOST:PORT and over the TCP fallbacks at the same port number on TCP,
    as the Go server serves them."""

    name: str
    address: str
    host: str


def remote_server(value: str) -> Remote:
    """Parses a `NAME=HOST:PORT` argument, as an argparse type; HOST may be `[IPV6]`."""
    name, separator, address = value.partition("=")
    host, colon, port = address.rpartition(":")
    if not (separator and name and colon and host and port.isdigit() and 1 <= int(port) <= 65535):
        raise argparse.ArgumentTypeError(f"expected NAME=HOST:PORT, got {value!r}")
    return Remote(name, address, host.removeprefix("[").removesuffix("]"))


@dataclass(frozen=True)
class Attempt:
    """One run of a cell."""

    log: Path
    # The server's log_size when the run started.
    offset: int
    # What the client measured, if it printed a valid result.
    result: Result | None = None
    # Why the run failed, if it did.
    reason: str | None = None
    # What went wrong, when it is worth running again: no operation completed in the measured
    # window, or the client did not connect.
    retry: str | None = None


class Runner:
    """Runs the matrix for each client and server, collecting results and failures."""

    matrix: Matrix
    out: Path
    results: list[Result]
    failures: list[Failure]
    # The server the cells run against, whose log a failed cell repeats.
    server: Server | None
    # The emulated link, with --netem.
    link: netem.Link | None
    # A real link's round trip in seconds, measured beforehand, with --remote.
    round_trip: float | None
    # What every record carries besides its result, such as the remote server's address.
    tags: dict[str, object]
    # The environment each client runs with on top of the runner's, by name: the Android
    # client's emulator's.
    client_env: dict[str, dict[str, str]]

    def __init__(
        self,
        matrix: Matrix,
        out: Path,
        link: netem.Link | None = None,
        round_trip: float | None = None,
        tags: dict[str, object] | None = None,
    ) -> None:
        self.matrix = matrix
        self.out = out
        self.results = []
        self.failures = []
        self.server = None
        self.link = link
        self.round_trip = round_trip
        self.tags = tags or {}
        self.client_env = {}

    def run_matrix(
        self,
        client: str,
        server: str,
        command: list[str],
        transport: str,
        flags: list[str],
        netem: str | None,
    ) -> None:
        """Runs `COMMAND bench FLAGS...` with every scenario, compression mode, size, metadata
        size, and concurrency that runs on the transport, over a link with the `netem` profile
        applied, if any."""
        m = self.matrix
        profile = "" if netem is None else "-" + re.sub(r"[^A-Za-z0-9.]+", "_", netem)
        for cell in m.cells(client, server, transport, netem):
            mode = ["--payload", cell.payload, "--compression", cell.compression]
            if cell.compression in DICTIONARY_COMPRESSIONS and m.dictionary is not None:
                mode += ["--dictionary", str(m.dictionary)]
            if cell.rate is not None:
                mode += ["--rate", str(cell.rate)]
            if cell.scenario in BURST_SCENARIOS:
                mode += ["--pause", plain(m.pause)]
            if cell.validation is not None:
                mode += ["--validation", cell.validation]
            # Passed only when on, so that the clients without client-side validation, which
            # refuse the flag, run every other cell.
            if cell.client_validation == "on":
                mode += ["--client-validation", "on"]
            if cell.metadata_scope != "call":
                mode += ["--metadata-scope", cell.metadata_scope]
            if cell.connections != 1:
                mode += ["--connections", str(cell.connections)]
            mode += link_flags(netem, cell.scenario, self.round_trip)
            suffix = "" if cell.compression == "none" else f"-{cell.compression}"
            rate = "" if cell.rate is None else f"-r{cell.rate}"
            validation = "" if cell.validation is None else f"-{cell.validation}"
            if cell.client_validation == "on":
                validation += "-client"
            name = (
                f"{client}-{transport}-to-{server}-{cell.scenario}{validation}{suffix}-{cell.size}"
                f"-md{metadata_column(cell.metadata_size, cell.metadata_scope)}"
                f"-c{cell.concurrency}{'' if cell.connections == 1 else f'x{cell.connections}'}"
                f"{rate}{profile}"
            )
            self.run_one(
                name,
                client,
                server,
                netem,
                [
                    *command, "bench", *flags, "--transport", transport,
                    "--scenario", cell.scenario, "--size", str(cell.size),
                    "--metadata-size", str(cell.metadata_size),
                    "--concurrency", str(cell.concurrency),
                    "--duration", plain(m.duration), "--warmup", plain(m.warmup),
                    "--messages", str(m.messages), *mode,
                ],
            )  # fmt: skip

    def run_one(
        self, cell: str, client: str, server: str, netem: str | None, command: list[str]
    ) -> None:
        """Runs the cell up to `matrix.repeat` times, stopping once two runs agree within
        `matrix.tolerance` (see `agree`), and records its median run."""
        results: list[Result] = []
        repeat = self.matrix.repeat
        for index in range(repeat):
            name = cell if repeat == 1 else f"{cell}-r{index + 1}"
            result = self.run_once(name, client, server, netem, command)
            if result is None:
                return
            results.append(result)
            if agree(results, self.matrix.tolerance):
                break
        result = median_run(results)
        self.results.append(result)
        with (self.out / "results.jsonl").open("a", encoding="utf-8") as jsonl:
            _ = jsonl.write(json.dumps(result.record, separators=(",", ":")) + "\n")

    def run_once(
        self, cell: str, client: str, server: str, netem: str | None, command: list[str]
    ) -> Result | None:
        """Runs the cell, logging to CELL.log, and returns its result, or None after recording
        why it failed.

        A run that completed no operation in its measured window, failed or not, or whose client
        did not connect, runs again up to RETRIES times, logging to CELL-retryN.log. The check
        keeps its windows to a fifth of a second, so on a machine saturated by other builds a
        worker may not finish a single call inside one, and over a lossy link one burst can hold
        a TCP handshake past the client's connect timeout; neither says anything about the code
        under test, and the measured window only starts once the client has connected. Every
        other failure is recorded at once, and a cell that fails either way on every attempt
        still fails."""
        retries: list[str] = []
        while True:
            name = cell if not retries else f"{cell}-retry{len(retries)}"
            attempt = self.attempt(name, client, server, netem, command)
            if attempt.retry is None or len(retries) == RETRIES:
                break
            # The reason stays in the output even when a retry passes.
            print(
                f"retrying: {name} {attempt.retry}: {attempt.reason}",
                file=sys.stderr,
                flush=True,
            )
            retries.append(attempt.retry)
        if attempt.reason is not None:
            reason = attempt.reason
            if retries:
                what = " or ".join(dict.fromkeys(retries))
                reason += f", after {len(retries)} earlier run(s) {what}"
            self.fail(cell, reason, attempt.log, attempt.offset)
        return attempt.result

    def attempt(
        self, name: str, client: str, server: str, netem: str | None, command: list[str]
    ) -> Attempt:
        """Runs the cell once, logging to NAME.log, and says how it went."""
        log = self.out / f"{name}.log"
        offset = 0 if self.server is None else self.server.log_size()
        with log.open("w", encoding="utf-8") as stderr, self.outages(netem) as outages:
            completed = run_with_deadline(
                command,
                self.matrix.deadline,
                stdout=subprocess.PIPE,
                stderr=stderr,
                env={**os.environ, **self.client_env.get(client, {})},
            )
        line = completed.stdout.strip()
        if completed.returncode is None:
            reason = f"timed out after {self.matrix.deadline}s (see {log})"
            return Attempt(log, offset, None, reason)
        if completed.returncode != 0:
            reason = f"exited {completed.returncode} (see {log})"
            lines = log.read_text(encoding="utf-8", errors="replace").split("\n")
            last = next((line.strip() for line in reversed(lines) if line.strip()), "")
            if STARVED in last:
                return Attempt(log, offset, None, f"{reason}: {last}", "completed no operation")
            if UNCONNECTED in last:
                return Attempt(log, offset, None, f"{reason}: {last}", "did not connect")
            return Attempt(log, offset, None, reason)
        try:
            result = with_outages(parse_result(client, server, line, netem, self.tags), outages)
        except ValueError as error:
            return Attempt(log, offset, None, f"printed an invalid result ({error}): {line}")
        if result.errors != 0:
            retry = "completed no operation" if result.record.get("ops") == 0 else None
            return Attempt(log, offset, result, f"reported errors: {line}", retry)
        return Attempt(log, offset, result)

    def outages(
        self, profile: str | None
    ) -> contextlib.AbstractContextManager[list[tuple[float, float]]]:
        """Builds the profile's link anew and runs its outages and other changes while a client
        does; the block gets the outages as they end, as (start, end) by the wall clock."""
        if self.link is None or profile is None:
            return contextlib.nullcontext([])
        return self.link.impairments(
            profile, self.matrix.warmup + self.matrix.duration, self.matrix.deadline
        )

    def fail(self, cell: str, reason: str, log: Path, offset: int) -> None:
        """Reports the failure now and keeps it, with the end of the cell's log and what the
        server logged after OFFSET, for the closing summary, which survives a log cut to its
        last lines, as CI and Nix print them."""
        print(f"failed: {cell} {reason}", file=sys.stderr, flush=True)
        text = log.read_text(encoding="utf-8", errors="replace")
        details = [reason, *failure_details(text)]
        if self.server is not None:
            details += server_details(self.server, offset)
        self.failures.append(Failure(cell, details))

    def stop(self, service: Service, timeout: float | None = None) -> None:
        """Stops a server, or the Android client's emulator, keeping its failure if it did not
        exit cleanly."""
        self.server = None
        if (failure := stop_server(service, timeout)) is not None:
            self.failures.append(failure)


def link_flags(profile: str | None, scenario: str, round_trip: float | None = None) -> list[str]:
    """The client flags a link asks for: the threshold of a late operation, twice the link's
    round trip, for the scenarios whose operation is one round trip, and timelines when it has
    outages or pauses. The round trip is the emulated profile's, or else `round_trip`, a real
    link's in seconds, measured beforehand; a real link has no outages that the runner knows of."""
    flags: list[str] = []
    if profile is not None:
        round_trip = netem.round_trip(profile)
    if round_trip is not None and scenario in ROUND_TRIP_SCENARIOS:
        flags += ["--slow-us", str(round(LATE_ROUND_TRIPS * round_trip * 1e6))]
    if profile is not None and netem.parse(profile).interrupted:
        flags += ["--timeline-ms", str(TIMELINE_MS)]
    return flags


def native_transports(server: Server, client: str, tls: list[str]) -> list[tuple[str, list[str]]]:
    """The flags that point a client at the server over each native transport. A TrevRPC client
    needs the native QUIC and QMux ports, and a server that leaves one out fails the run. The
    Android client calls over HTTP/3 for quic and HTTP/2 for tcp, so it gets those ports, which
    only the Go server is sure to serve on the native ones, and skips the transport whose port the
    server does not report."""
    if client != ANDROID_CLIENT:
        native = f"127.0.0.1:{server.port('native')}"
        qmux = f"127.0.0.1:{server.port('qmux')}"
        return [
            ("quic", ["--addr", native, *tls]),
            ("tcp", ["--addr", native, "--tcp-addr", qmux, *tls]),
        ]
    http3, http2 = (
        None if server.missing(name) else f"127.0.0.1:{server.port(name)}"
        for name in ("http3", "http2")
    )
    found: list[tuple[str, list[str]]] = []
    for transport, port, address in (("quic", "http3", http3), ("tcp", "http2", http2)):
        if address is None:
            print(
                f"skipping {client} over {transport} against {server.name}: the server does not "
                f"serve {port}",
                file=sys.stderr,
                flush=True,
            )
            continue
        # The client requires --addr even over tcp, where it calls --tcp-addr only.
        flags = [
            "--addr",
            http3 or address,
            *(["--tcp-addr", address] if transport == "tcp" else []),
        ]
        found.append((transport, [*flags, *tls]))
    return found


def baseline_runs(
    language: str, server: Server, baselines: list[NamedCommand]
) -> list[tuple[str, str, list[str], str]]:
    """The client, server and transport names and the client's command of every baseline run
    against LANGUAGE's baseline server: its own client's, and those of the languages without a
    server whose home it is (see tables.HOME_SERVERS), over each protocol the server serves."""
    return [
        (
            tables.baseline_client(transport, client.name),
            tables.baseline_client(transport, language),
            client.command,
            transport,
        )
        for client in baselines
        if tables.HOME_SERVERS.get(client.name, client.name) == language
        for transport in BASELINE_TRANSPORTS
        if transport in server.ports
    ]


def browser_lanes(server: Server, cert_hash: str) -> dict[str, list[str]]:
    """The flags that point each of a browser's TrevRPC lanes at the server, for the lanes whose
    transport it serves; the others are skipped. --url is the WebTransport URL, which the browser
    bench requires even for the WebSocket lane, so a server without WebTransport gets an https
    URL on its TCP port in its place. --ws-url goes only to a server that serves WebSocket."""
    served = [lane for lane in TREVRPC_BROWSER_TRANSPORTS if not server.missing(lane)]
    if not served:
        return {}
    flags = ["--url", f"https://127.0.0.1:{server.port(served[0])}/trevrpc"]
    if "websocket" in served:
        flags += ["--ws-url", f"wss://127.0.0.1:{server.port('websocket')}/trevrpc"]
    flags += ["--cert-hash", cert_hash]
    return {lane: flags for lane in served}


def summary(results: list[Result]) -> str:
    """One table per netem profile, in the order they ran, with one row per run, grouped by
    scenario so transports and runtimes line up."""
    profiles: dict[str | None, list[Result]] = {}
    for result in results:
        profiles.setdefault(result.netem, []).append(result)
    return "\n".join(
        ("" if profile is None else f"netem {profile}\n") + table(group)
        for profile, group in profiles.items()
    )


def table(results: list[Result]) -> str:
    """The rows in columns 16 characters wide, the first 26, each widened to keep a space after
    its longest value, such as `stream-dictionary`."""
    rows = [list(COLUMNS), *(r.row() for r in sorted(results, key=Result.sort_key))]
    widths = [
        max(26 if index == 0 else 16, *(len(row[index]) + 1 for row in rows))
        for index in range(len(rows[0]))
    ]
    return "".join(
        "".join(f"{column:<{width}}" for column, width in zip(row, widths, strict=True)) + "\n"
        for row in rows
    )


def int_list(value: str) -> list[int]:
    try:
        return [int(item) for item in comma_list(value)]
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"expected comma-separated integers: {value!r}") from error


def positive_int_list(value: str) -> list[int]:
    return [positive_int(item) for item in comma_list(value)]


def positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"expected a positive integer: {value!r}") from error
    if parsed < 1:
        raise argparse.ArgumentTypeError(f"expected a positive integer: {value!r}")
    return parsed


def percent(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"expected a percentage: {value!r}") from error
    if not math.isfinite(parsed) or parsed < 0:
        raise argparse.ArgumentTypeError(f"expected a non-negative percentage: {value!r}")
    return parsed


def milliseconds(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"expected milliseconds: {value!r}") from error
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError(f"expected positive milliseconds: {value!r}")
    return parsed


def seconds(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"expected seconds: {value!r}") from error
    if not math.isfinite(parsed) or parsed < 0:
        raise argparse.ArgumentTypeError(f"expected non-negative seconds: {value!r}")
    return parsed


# The longest --pause: a day, far longer than any window, as every bench client takes it.
MAX_PAUSE = 86400.0


def pause_seconds(value: str) -> float:
    parsed = seconds(value)
    if parsed > MAX_PAUSE:
        raise argparse.ArgumentTypeError(f"expected at most {MAX_PAUSE:g} seconds: {value!r}")
    return parsed


def parse_args(argv: list[str]) -> argparse.Namespace:
    # A table's options become the defaults, so that explicit flags still win.
    table_parser = argparse.ArgumentParser(add_help=False)
    _ = table_parser.add_argument("--table", choices=tables.TABLES)
    table_name = cast(str | None, table_parser.parse_known_args(argv)[0].table)
    parser = argparse.ArgumentParser(
        prog="trevrpc-bench",
        description="Runs every load-benchmark client against every server, plus each language's "
        "gRPC and Connect baselines. Without --server, --client, or --baseline, the packaged "
        "runner uses the packaged ones.",
    )
    _ = parser.add_argument(
        "--server", type=named_command, action="append", default=[], metavar="NAME=CMD"
    )
    _ = parser.add_argument(
        "--client", type=named_command, action="append", default=[], metavar="NAME=CMD"
    )
    _ = parser.add_argument(
        "--baseline",
        type=named_command,
        action="append",
        default=[],
        metavar="LANGUAGE=CMD",
        help="a language's gRPC and Connect baseline (see baseline/README.md): its clients run "
        "against its own server, or for a language without one, as Python's, against the Go "
        "baseline's",
    )
    _ = parser.add_argument(
        "--browser",
        choices=BROWSERS,
        action="append",
        default=[],
        help="a browser whose lanes run: TrevRPC against every server, and connect-web, "
        "gRPC-Web and plain JSON against the Go baseline's Connect server, through "
        "trevrpc-interop-browser",
    )
    _ = parser.add_argument(
        "--android-emulator",
        action="store_true",
        help=f"boot an Android emulator for the client named {ANDROID_CLIENT}, with its command, "
        "inside the namespace of --netem if any, so that it runs over the emulated link",
    )
    _ = parser.add_argument(
        "--remote",
        type=remote_server,
        metavar="NAME=HOST:PORT",
        help="run the clients against a server that already runs elsewhere, over the real "
        "network, instead of starting --server: QUIC at HOST:PORT and its TCP fallbacks at the "
        "same port on TCP, as the Go server serves them; NAME is the server's name in the "
        "results and tables, such as go",
    )
    _ = parser.add_argument(
        "--ca",
        type=Path,
        metavar="FILE",
        help="with --remote, a CA bundle that holds the issuer of the server's certificate, "
        "such as the system's",
    )
    _ = parser.add_argument(
        "--server-name",
        metavar="NAME",
        help="with --remote, the name the server's certificate is for (default: HOST)",
    )
    _ = parser.add_argument(
        "--round-trip-ms",
        type=milliseconds,
        metavar="MS",
        help="with --remote, the idle round trip to the server, measured beforehand: the "
        "scenarios whose operation is one round trip count operations that take longer than "
        "twice it as late, as over an emulated link",
    )
    _ = parser.add_argument("--scenarios", type=comma_list, default=list(SCENARIOS))
    _ = parser.add_argument("--sizes", type=int_list, default=[64])
    _ = parser.add_argument("--metadata-sizes", type=int_list, default=[0])
    _ = parser.add_argument(
        "--metadata-scopes",
        type=comma_list,
        default=["call"],
        metavar="LIST",
        help="where the metadata goes, one cell per scope: call (every call) or connection "
        "(TrevRPC's connection metadata, which the baselines do not run)",
    )
    _ = parser.add_argument("--concurrency", type=int_list, default=[1, 64])
    _ = parser.add_argument(
        "--connections",
        type=positive_int_list,
        default=[1],
        metavar="LIST",
        help="how many channels the workers spread over, one cell per count; counts above 1 "
        "run on the TrevRPC transports only, and only with at least that many workers",
    )
    _ = parser.add_argument("--duration", type=seconds, default=5.0)
    _ = parser.add_argument("--warmup", type=seconds, default=1.0)
    _ = parser.add_argument("--messages", type=int, default=100)
    _ = parser.add_argument(
        "--rates",
        type=positive_int_list,
        default=[1000],
        metavar="LIST",
        help="messages per second each paced worker sends, or frames per second the server sends "
        "each live worker, one cell per rate",
    )
    _ = parser.add_argument(
        "--pause",
        type=pause_seconds,
        default=1.0,
        metavar="SECONDS",
        help="seconds each burst-stream worker leaves its stream idle between bursts",
    )
    _ = parser.add_argument(
        "--validations",
        type=comma_list,
        default=["none"],
        metavar="LIST",
        help="rules of the validation scenarios' requests, one cell per rule set, from "
        + ", ".join(VALIDATIONS),
    )
    _ = parser.add_argument(
        "--client-validations",
        type=comma_list,
        default=["off"],
        metavar="LIST",
        help="whether the client checks the validation scenarios' requests too, one cell per "
        + "value, from "
        + ", ".join(CLIENT_VALIDATIONS)
        + "; only the Android client runs on",
    )
    _ = parser.add_argument(
        "--repeat",
        type=positive_int,
        default=1,
        metavar="N",
        help="run each cell up to N times and report the run with the median messages per second",
    )
    _ = parser.add_argument(
        "--tolerance",
        type=percent,
        default=0.0,
        metavar="PERCENT",
        help="with --repeat, stop repeating a cell once two runs agree within this percentage",
    )
    _ = parser.add_argument(
        "--table",
        choices=tables.TABLES,
        help="run only the cells one table of the wiki's Benchmarks page reads: "
        + "; ".join(f"{name} ({table.description})" for name, table in tables.TABLES.items()),
    )
    _ = parser.add_argument(
        "--payload",
        choices=PAYLOADS,
        default="repeat",
        help="what each request message holds: the letter x repeated, or realistic records",
    )
    _ = parser.add_argument(
        "--compressions",
        type=comma_list,
        default=["none"],
        metavar="LIST",
        help=f"compression modes to run, from {', '.join(COMPRESSIONS)}",
    )
    _ = parser.add_argument(
        "--netem",
        type=netem.profile,
        action="append",
        default=[],
        metavar="PROFILE",
        help="run the matrix once per profile over a link emulated with these netem arguments, "
        "such as 'delay 10ms loss 1%%', inside a network namespace (Linux)",
    )
    _ = parser.add_argument(
        "--out", type=Path, help="where results go (default: a new trevrpc-bench.* in $TMPDIR)"
    )
    options = dict(tables.TABLES[table_name].options) if table_name is not None else {}
    # --netem appends, so a table's profiles apply only when the command line names none.
    table_netem = cast(list[str], options.pop("netem", []))
    parser.set_defaults(**options)
    args = parse_with_defaults(parser, argv, ("server", "client", "baseline", "browser", "remote"))
    if args.android_emulator and not any(client.name == ANDROID_CLIENT for client in args.client):
        parser.error(f"--android-emulator needs --client {ANDROID_CLIENT}=CMD")
    if args.remote is not None:
        if args.android_emulator:
            parser.error("--android-emulator runs against the servers the runner starts")
        check_remote(parser, args)
    else:
        if args.ca is not None or args.server_name is not None or args.round_trip_ms is not None:
            parser.error("--ca, --server-name and --round-trip-ms go with --remote")
        if not args.netem:
            args.netem = table_netem
        if (not args.server or not (args.client or args.browser)) and not args.baseline:
            parser.error("need at least one --server and one --client or --browser, or --baseline")
        languages = {baseline.name for baseline in args.baseline}
        for language in sorted(languages):
            home = tables.HOME_SERVERS.get(language, language)
            if home not in languages:
                parser.error(
                    f"--baseline {language} runs against --baseline {home}, which is missing"
                )
    if unknown := set(args.metadata_scopes) - {"call", "connection"}:
        parser.error(f"unknown metadata scopes: {', '.join(sorted(unknown))}")
    if unknown := set(args.validations) - set(VALIDATIONS):
        parser.error(f"unknown validations: {', '.join(sorted(unknown))}")
    if unknown := set(args.client_validations) - set(CLIENT_VALIDATIONS):
        parser.error(f"unknown client validations: {', '.join(sorted(unknown))}")
    if unknown := set(args.compressions) - set(COMPRESSIONS):
        parser.error(f"unknown compression modes: {', '.join(sorted(unknown))}")
    if args.payload == "repeat" and set(args.compressions) != {"none"}:
        parser.error("compression modes other than none need --payload records")
    return args


def check_remote(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Exits with a usage error unless the options make a run against a --remote server: it
    replaces the servers the runner starts, runs over the real network, and the server holds no
    dictionary the runner trained."""
    if args.server or args.baseline or args.browser:
        parser.error("--remote replaces --server, --baseline and --browser")
    if args.netem:
        parser.error("--remote runs over the real network, without --netem")
    if not args.client:
        parser.error("--remote needs at least one --client")
    if args.ca is None:
        parser.error("--remote needs --ca")
    if dictionary := set(args.compressions) & set(DICTIONARY_COMPRESSIONS):
        parser.error(f"--remote runs no dictionary modes: {', '.join(sorted(dictionary))}")
    # The default scenarios include the live ones, which a remote run leaves out; naming them is
    # an error.
    if args.scenarios == list(SCENARIOS):
        args.scenarios = [scenario for scenario in args.scenarios if scenario not in LIVE_SCENARIOS]
    elif live := set(args.scenarios) & set(LIVE_SCENARIOS):
        parser.error(
            f"--remote runs no live scenarios, which need the client and the server to share a "
            f"clock: {', '.join(sorted(live))}"
        )


def build_matrix(args: argparse.Namespace, dictionary: Path | None = None) -> Matrix:
    return Matrix(
        scenarios=args.scenarios,
        sizes=args.sizes,
        metadata_sizes=args.metadata_sizes,
        concurrency=args.concurrency,
        duration=args.duration,
        warmup=args.warmup,
        messages=args.messages,
        rates=tuple(args.rates),
        pause=args.pause,
        validations=tuple(args.validations),
        client_validations=tuple(args.client_validations),
        metadata_scopes=tuple(args.metadata_scopes),
        connections=tuple(args.connections),
        repeat=args.repeat,
        tolerance=args.tolerance,
        keep=tables.TABLES[args.table].runs if args.table else tables.runs,
        payload=args.payload,
        compressions=tuple(args.compressions),
        dictionary=dictionary,
    )


class AndroidEmulator(Service):
    """The Android client's emulator: `CMD emulator --ca CERT --work-dir DIR --output DIR`, from
    the client's own command, boots an emulator inside the runner's namespace that trusts the
    runner's certificate, installs the client's APKs, prints `{"env": {NAME: VALUE, ...}}`, and
    runs until its stdin reaches EOF. The client runs with that environment, which tells it which
    emulator to use and at which address the emulator reaches the servers. Its stderr lands in
    OUT/emulator-android.log, and the emulator's own logs in OUT/android-emulator."""

    env: dict[str, str]

    def __init__(self, command: list[str], certificate: Certificate, work: Path, out: Path):
        output = out / "android-emulator"
        output.mkdir(exist_ok=True)
        argv = [
            *command, "emulator", "--ca", str(certificate.ca),
            "--work-dir", str(work / "android-emulator"), "--output", str(output),
        ]  # fmt: skip
        super().__init__(
            "emulator", ANDROID_CLIENT, argv, out / "emulator-android.log", EMULATOR_TIMEOUT
        )
        try:
            self.env = emulator_env(self.line)
        except BaseException:
            _ = self.stop(EMULATOR_SHUTDOWN_TIMEOUT)
            raise


def emulator_env(line: str) -> dict[str, str]:
    """The environment in the emulator's line, `{"env": {NAME: VALUE, ...}}`."""
    try:
        value = cast(object, json.loads(line))
    except json.JSONDecodeError as error:
        raise RunnerError(f"the Android emulator's line is not JSON: {line!r}") from error
    env = cast(dict[str, object], value).get("env") if isinstance(value, dict) else None
    if not isinstance(env, dict) or not all(
        isinstance(name, str) and isinstance(setting, str)
        for name, setting in cast(dict[object, object], env).items()
    ):
        raise RunnerError(f"the Android emulator's line has no environment of strings: {line!r}")
    return cast(dict[str, str], env)


def start_emulator(
    clients: list[NamedCommand], certificate: Certificate, work: Path, out: Path
) -> AndroidEmulator:
    """Boots the emulator of the client named ANDROID_CLIENT, with its command."""
    android = next(client for client in clients if client.name == ANDROID_CLIENT)
    print("booting the Android client's emulator", file=sys.stderr, flush=True)
    return AndroidEmulator(android.command, certificate, work, out)


def execute_remote(args: argparse.Namespace, out: Path) -> Runner:
    """Runs every client over every native transport against the --remote server. Each record
    carries the server's address as `remote`, and with --round-trip-ms that too."""
    remote: Remote = args.remote
    clients: list[NamedCommand] = args.client
    round_trip_ms: float | None = args.round_trip_ms
    tags: dict[str, object] = {"remote": remote.address}
    if round_trip_ms is not None:
        tags["round_trip_ms"] = round_trip_ms
    round_trip = None if round_trip_ms is None else round_trip_ms / 1000
    runner = Runner(build_matrix(args), out, round_trip=round_trip, tags=tags)
    _ = (out / "results.jsonl").write_text("", encoding="utf-8")
    tls = ["--ca", str(args.ca), "--server-name", args.server_name or remote.host]
    transports = {
        "quic": ["--addr", remote.address, *tls],
        "tcp": ["--addr", remote.address, "--tcp-addr", remote.address, *tls],
    }
    for client in clients:
        for transport, flags in transports.items():
            runner.run_matrix(client.name, remote.name, client.command, transport, flags, None)
    return runner


def execute(args: argparse.Namespace, work: Path, out: Path) -> Runner:
    if args.remote is not None:
        return execute_remote(args, out)
    servers: list[NamedCommand] = args.server
    clients: list[NamedCommand] = args.client
    baselines: list[NamedCommand] = args.baseline
    browsers: list[str] = args.browser
    compressions: tuple[str, ...] = tuple(args.compressions)
    # Servers hold the trained dictionary only when a mode uses it, so zstd is needed only then.
    dictionary = (
        train_dictionary(work)
        if servers and set(compressions) & set(DICTIONARY_COMPRESSIONS)
        else None
    )
    link = netem.Link() if args.netem else None
    runner = Runner(build_matrix(args, dictionary), out, link)
    profiles: list[str | None] = [*args.netem] or [None]
    if link is not None:
        link.configure(args.netem)
    # The Android client's emulator reaches the servers at its alias for the host.
    certificate = generate_certificate(work, (EMULATOR_HOST,) if args.android_emulator else ())
    _ = (out / "results.jsonl").write_text("", encoding="utf-8")
    tls = ["--ca", str(certificate.ca), "--server-name", "localhost"]
    # WebTransport trusts the certificate by its hash; fetch over HTTP/3 by its public key.
    cert_hash = hashlib.sha256(certificate.der()).hexdigest()

    emulator = start_emulator(clients, certificate, work, out) if args.android_emulator else None
    if emulator is not None:
        runner.client_env[ANDROID_CLIENT] = emulator.env
    try:
        server_arguments = [] if dictionary is None else ["--dictionary", str(dictionary)]
        for spec in servers:
            server = Server(spec.name, spec.command, certificate, out, server_arguments)
            runner.server = server
            try:
                if link is not None:
                    link.serve(server.ports.values())
                for profile in profiles:
                    for client in clients:
                        for transport, flags in native_transports(server, client.name, tls):
                            runner.run_matrix(
                                client.name, spec.name, client.command, transport, flags, profile
                            )
                    lanes = browser_lanes(server, cert_hash)
                    for browser in browsers:
                        for transport in TREVRPC_BROWSER_TRANSPORTS:
                            if transport not in lanes:
                                print(
                                    f"skipping {browser} over {transport} against {spec.name}: "
                                    f"the server does not serve {transport}",
                                    file=sys.stderr,
                                    flush=True,
                                )
                                continue
                            runner.run_matrix(
                                browser,
                                spec.name,
                                BROWSER_COMMAND,
                                transport,
                                ["--browser", browser, *lanes[transport]],
                                profile,
                            )
            finally:
                runner.stop(server)

        for spec in baselines:
            if spec.name in tables.HOME_SERVERS:
                continue  # A client only, which runs against its home baseline's server.
            server = Server(f"baseline-{spec.name}", spec.command, certificate, out)
            runner.server = server
            try:
                if link is not None:
                    link.serve(server.ports.values())
                for profile in profiles:
                    for client, server_name, command, transport in baseline_runs(
                        spec.name, server, baselines
                    ):
                        address = f"127.0.0.1:{server.port(transport)}"
                        runner.run_matrix(
                            client,
                            server_name,
                            command,
                            transport,
                            ["--addr", address, *tls],
                            profile,
                        )
                    if spec.name != FETCH_BASELINE:
                        continue
                    for browser in browsers:
                        for transport in FETCH_TRANSPORTS:
                            url = f"https://127.0.0.1:{server.port(FETCH_PORTS[transport])}"
                            runner.run_matrix(
                                browser,
                                tables.baseline_client("connect", FETCH_BASELINE),
                                BROWSER_COMMAND,
                                transport,
                                [
                                    "--browser",
                                    browser,
                                    "--url",
                                    url,
                                    "--cert",
                                    str(certificate.cert),
                                ],
                                profile,
                            )
            finally:
                runner.stop(server)
    finally:
        if emulator is not None:
            runner.stop(emulator, EMULATOR_SHUTDOWN_TIMEOUT)
    return runner


def main(argv: list[str]) -> int:
    # parse_args consumes the package wrapper's defaults from the environment, and a runner
    # re-executed in a namespace needs them again.
    environment = dict(os.environ)
    args = parse_args(argv)
    if args.netem and not netem.inside_namespace():
        try:
            netem.enter_namespace(Path(__file__).resolve(), argv, environment)
        except RunnerError as error:
            print(f"trevrpc-bench: {error}", file=sys.stderr)
            return 1
    # Results outlive the run, unlike the scratch directory.
    out: Path = args.out or Path(tempfile.mkdtemp(prefix="trevrpc-bench."))
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="trevrpc-bench-work.") as work:
        try:
            runner = execute(args, Path(work), out)
        except RunnerError as error:
            print(f"trevrpc-bench: {error}", file=sys.stderr)
            return 1
    table = summary(runner.results)
    _ = sys.stdout.write(table)
    _ = sys.stdout.flush()
    _ = (out / "summary.txt").write_text(table, encoding="utf-8")
    if runner.failures:
        print(failure_summary(runner.failures), file=sys.stderr)
        return 1
    print(f"all benchmark runs passed; results in {out / 'results.jsonl'}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
