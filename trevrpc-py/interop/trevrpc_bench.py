"""The Python load-benchmark client: the `bench` subcommand of bench/README.md.

    trevrpc_interop.py bench --addr <host:port> [--tcp-addr <host:port>] --ca <cert.pem>
                             [--server-name localhost] --transport quic|tcp --scenario <name>
                             [--size BYTES] [--concurrency N] [--connections N]
                             [--duration SECONDS] [--warmup SECONDS] [--messages N] [--rate N]
                             [--pause SECONDS]
                             [--metadata-size BYTES] [--metadata-scope call|connection]
                             [--payload repeat|records] [--compression MODE] [--dictionary FILE]
                             [--validation none|standard|cel] [--client-validation off|on]
                             [--slow-us MICROSECONDS] [--timeline-ms MILLISECONDS]

Every worker is a task on one event loop, and the channels' connections run on it too, so the
numbers measure one Python thread. It prints one JSON line and exits 0, or prints why it failed as
the last line of stderr and exits 1: `could not connect: ...` when a channel did not connect, and
`no operation completed in the ...` when no operation finished inside the window and no message
moved there.
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import contextlib
import json
import math
import sys
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, Protocol

import trevrpc
from gen.compressed_trevrpc import CompressedEchoClient
from gen.interop_pb import EchoRequest, EchoResponse
from gen.interop_trevrpc import EchoClient
from gen.live_bench_pb import Frame, LiveRequest, LiveShed
from gen.live_bench_trevrpc import LiveBenchClient
from gen.unreliable_trevrpc import UnreliableEchoClient
from gen.validation_bench_pb import BenchRequest, CelBenchRequest, StandardBenchRequest
from gen.validation_bench_trevrpc import (
    VALIDATION_BENCH_CEL_CLIENT_STREAM,
    VALIDATION_BENCH_CEL_UNARY,
    VALIDATION_BENCH_CLIENT_STREAM,
    VALIDATION_BENCH_STANDARD_CLIENT_STREAM,
    VALIDATION_BENCH_STANDARD_UNARY,
    VALIDATION_BENCH_UNARY,
)
from trevrpc import TrevRpcError

# The message types the benchmark's dictionary compresses.
DICTIONARY_MESSAGE_TYPES = ("trevrpc.interop.v1.EchoRequest", "trevrpc.interop.v1.EchoResponse")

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
# The scenarios each compression mode runs; None is every scenario. The stream modes call
# CompressedEcho, whose streaming methods allow stream compression and whose Unary allows
# compression without a dictionary. They also field-compress with servers that take it, except
# stream-zstd, which stream-compresses with zstd alone.
COMPRESSIONS: dict[str, tuple[str, ...] | None] = {
    "none": None,
    "dictionary": ("unary", "client-stream", "bidi"),
    "stream": ("unary", "client-stream", "bidi"),
    "stream-zstd": ("unary", "client-stream", "bidi"),
    "stream-dictionary": ("unary", "client-stream", "bidi"),
}
PACED_SCENARIOS = ("paced", "unreliable-paced", "paced-bulk", "paced-background")
# The priority of the bulk call that runs on every channel next to the paced workers, by scenario:
# paced-bulk leaves it at the default, which the paced calls have too.
BULK_PRIORITIES: dict[str, trevrpc.Priority | None] = {
    "paced-bulk": None,
    "paced-background": trevrpc.Priority(urgency=7, incremental=True),
}
# The bulk call: a server stream of 16 KiB responses, more than any run receives, so that the
# server always has response data queued.
BULK_MESSAGE_SIZE = 16 * 1024
BULK_MESSAGES = 1 << 20
BURST_SCENARIO = "burst-stream"
VALIDATION_SCENARIOS = ("validation-unary", "validation-client-stream")
# The live scenarios whose frames are video-shaped: groups of pictures of a keyframe and delta
# frames of two layers, which count once they can be decoded.
VIDEO_SCENARIOS = ("live-video", "live-video-layers", "live-video-urgent")
LIVE_SCENARIOS = ("live", "live-droppable", *VIDEO_SCENARIOS)
# How many times as large as a delta frame (--size) a keyframe of the video scenarios is.
LIVE_KEYFRAME_SCALE = 4
# The largest frame a server sends, and so the largest keyframe the video scenarios may ask for.
LIVE_MAX_SIZE = 4 << 20
# The interval of the staleness samples of the live scenarios, in microseconds: one per millisecond
# of the measured window.
LIVE_SAMPLE_US = 1000
# How long a live call stays open past the end of the window, so that the frames due at its end can
# still arrive.
LIVE_DRAIN = 0.5

# How long operations still running when the window ends get to finish before they are cancelled.
GRACE = 10.0
# How long a channel may take to connect.
CONNECT_TIMEOUT = 10.0
# The longest --pause: a day, far longer than any window, as every bench client takes it.
MAX_PAUSE = 86400.0
# How long a worker pauses after a failed operation, so a dead connection is not a busy loop.
ERROR_BACKOFF = 0.001
# How long after its send a paced message's echo may arrive and still count as delivered.
PACED_DEADLINE = 0.5
# The request metadata key of --metadata-size, and the largest value TrevRPC metadata allows.
PAD_KEY = "bench-pad"
MAX_METADATA_SIZE = 8 * 1024
# What the server's trailing metadata says it received, for unreliable-client-stream.
RECEIVED_KEY = "interop-received"


# The ValidationBench methods of each --validation: unary, then client-streaming. Each takes its
# own request type, which has BenchRequest's encoding and the rules of the rule set, so a channel
# that checks requests checks them against those rules.
VALIDATION_METHODS = {
    "none": (VALIDATION_BENCH_UNARY, VALIDATION_BENCH_CLIENT_STREAM),
    "standard": (VALIDATION_BENCH_STANDARD_UNARY, VALIDATION_BENCH_STANDARD_CLIENT_STREAM),
    "cel": (VALIDATION_BENCH_CEL_UNARY, VALIDATION_BENCH_CEL_CLIENT_STREAM),
}


def bench_request[R: BenchRequest | StandardBenchRequest | CelBenchRequest](
    request_type: type[R], message: str
) -> R:
    """The request the validation scenarios send, of the rule set's `request_type`: values that
    keep every rule of StandardBenchRequest and CelBenchRequest, as the Go and Rust clients send,
    around the payload."""
    return request_type(
        request_id="0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20",
        email="alice@example.com",
        region="eu-west-1",
        quantity=3,
        tags=["checkout", "mobile", "beta"],
        start_ms=1_790_000_000_000,
        end_ms=1_790_000_060_000,
        message=message,
    )


# The records payload, as bench/payload.py generates it byte for byte.

RECORDS_WORKER_SEED = 0x9E3779B97F4A7C15
_MASK = (1 << 64) - 1
_SERVICES = ("checkout", "cart", "payments", "inventory", "search", "auth", "gateway", "notifier")
_REGIONS = ("us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1")
_METHODS = ("GET", "POST", "PUT", "DELETE")
_ROUTES = (
    "/api/v1/orders",
    "/api/v1/orders/{id}",
    "/api/v1/cart",
    "/api/v1/users/{id}",
    "/api/v1/search",
    "/healthz",
)
_STATUSES = (200, 200, 200, 200, 200, 201, 204, 400, 404, 500)
_HEX = "0123456789abcdef"
_BASE_TIMESTAMP_MS = 1_790_000_000_000


class Payload(Protocol):
    def next(self) -> str: ...


@dataclass
class RepeatPayload:
    """The letter x, `size` times, in every request."""

    message: str

    def next(self) -> str:
        return self.message


@dataclass
class RecordsPayload:
    """New log records for every request, cut to `size` bytes."""

    state: int
    size: int
    count: int = 0

    def _step(self) -> int:
        x = self.state
        x ^= (x << 13) & _MASK
        x ^= x >> 7
        x ^= (x << 17) & _MASK
        self.state = x
        return x

    def _between(self, low: int, high: int) -> int:
        return low + self._step() % (high - low + 1)

    def _record(self) -> str:
        timestamp = _BASE_TIMESTAMP_MS + self.count * 13 + self._between(0, 12)
        self.count += 1
        service = _SERVICES[self._step() % len(_SERVICES)]
        region = _REGIONS[self._step() % len(_REGIONS)]
        method = _METHODS[self._step() % len(_METHODS)]
        route = _ROUTES[self._step() % len(_ROUTES)]
        status = _STATUSES[self._step() % len(_STATUSES)]
        latency = self._between(1, 2000)
        trace = "".join(_HEX[self._step() % 16] for _ in range(32))
        user = self._between(1, 1_000_000)
        return (
            f'{{"ts":{timestamp},"service":"{service}","region":"{region}",'
            f'"method":"{method}","route":"{route}","status":{status},'
            f'"latency_ms":{latency},"trace":"{trace}","user":{user}}}\n'
        )

    def next(self) -> str:
        parts: list[str] = []
        length = 0
        while length < self.size:
            record = self._record()
            parts.append(record)
            length += len(record)
        return "".join(parts)[: self.size]


def new_payload(kind: str, size: int, worker: int) -> Payload:
    if kind == "records":
        return RecordsPayload((RECORDS_WORKER_SEED + worker) & _MASK, size)
    return RepeatPayload("x" * size)


# Measuring


@dataclass
class Timeline:
    """The messages delivered in each `bucket_us`-microsecond interval of the measured window,
    counted when they moved, or when a paced echo arrived in time."""

    start: float
    bucket_us: int
    msgs: list[int]

    @classmethod
    def of(cls, start: float, duration: float, bucket_ms: int) -> Timeline:
        # In whole microseconds, so that float error puts no instant in the wrong bucket.
        buckets = math.ceil(round(duration * 1e6) / (bucket_ms * 1000))
        return cls(start, bucket_ms * 1000, [0] * buckets)

    def add(self, at: float, messages: int) -> None:
        index = round((at - self.start) * 1e6) // self.bucket_us
        if 0 <= index < len(self.msgs):
            self.msgs[index] += messages


@dataclass
class Worker:
    """What one worker measured."""

    latencies: list[float] = field(default_factory=list[float])
    """Seconds: an operation's latency, a paced message's round trip, or for the live scenarios the
    newest frame's staleness at each millisecond of the window."""
    keyframes: list[float] = field(default_factory=list[float])
    """Seconds: how long after it was due each keyframe of a video scenario, due inside the window,
    arrived, or for one that never did, how long until the end of its call (see
    `keyframe_latencies`)."""
    keyframes_lost: int = 0
    """The keyframes of `keyframes` that never arrived."""
    messages: int = 0
    lost: int = 0
    errors: int = 0
    operations: int = 0
    """The bursts of burst-stream that finished inside the window, whose latencies are one per
    echo."""
    busy: float = 0.0
    """Seconds the successful bursts of burst-stream spent inside the window."""
    delivered: int = 0
    """Messages that moved, or paced echoes that arrived in time, in the window or not, for the
    wire sampler to read at the same instants as the bytes."""
    timeline: Timeline | None = None
    """The timeline the workers share, with --timeline-ms."""

    def count(self, times: list[float], start: float, end: float) -> None:
        """Counts the messages that moved at `times` inside the window [start, end)."""
        for at in times:
            if start <= at < end:
                self.messages += 1
                if self.timeline is not None:
                    self.timeline.add(at, 1)


@dataclass
class WireSampler:
    """Samples the wire bytes and the messages delivered at the start and the end of the window,
    so the bytes are divided by the messages of the same interval. Whoever first sees a boundary
    pass takes its sample: the main task when its timer fires, or a worker about to start an
    operation or send a paced message, since a busy event loop delays timers."""

    total: Callable[[], int]
    workers: list[Worker]
    start: float
    end: float
    at: list[tuple[int, int] | None] = field(default_factory=lambda: [None, None])
    # Called whenever a worker or the main task looks at the time, so that the byte counter sees
    # every connection a channel has had, even one that came and went between the samples.
    track: Callable[[], None] = lambda: None

    def observe(self, now: float) -> None:
        self.track()
        if now < self.start:
            return
        if self.at[0] is None:
            self.at[0] = self._snapshot()
        if now >= self.end and self.at[1] is None:
            self.at[1] = self._snapshot()

    def _snapshot(self) -> tuple[int, int]:
        return self.total(), sum(worker.delivered for worker in self.workers)

    def per_message(self, windowed: int) -> float | None:
        first, last = self.at
        if first is None or last is None:
            return None
        messages = last[1] - first[1] or windowed
        return (last[0] - first[0]) / messages if messages else None


class WireCounter:
    """The UDP payload bytes the channels' QUIC connections sent and received. A channel replaces
    its connection when it reconnects, starting the new one's counters at zero, so the counter
    keeps every connection it has seen, by identity, and adds up the bytes of them all."""

    def __init__(self, channels: list[Any]) -> None:
        self._channels = channels
        self._connections: dict[int, object] = {}

    def track(self) -> None:
        """Notes the channels' current connections."""
        for channel in self._channels:
            connection = channel._connection
            if connection is not None:
                self._connections.setdefault(id(connection), connection)

    def total(self) -> int:
        self.track()
        return sum(
            getattr(connection, "bytes_sent", 0) + getattr(connection, "bytes_received", 0)
            for connection in self._connections.values()
        )


@dataclass(frozen=True)
class Config:
    scenario: str
    size: int
    concurrency: int
    connections: int
    messages: int
    rate: float
    duration: float
    warmup: float
    metadata_size: int
    metadata_scope: str
    payload: str
    compression: str
    validation: str
    client_validation: str = "off"
    slow_us: int = 0
    timeline_ms: int = 0
    pause: float = 1.0
    """Seconds a burst-stream worker leaves its stream idle between bursts."""

    @property
    def live(self) -> bool:
        return self.scenario in LIVE_SCENARIOS

    @property
    def video(self) -> bool:
        return self.scenario in VIDEO_SCENARIOS

    @property
    def mean_frame_size(self) -> float:
        """The mean payload of a message: --size, but for the video scenarios, whose keyframes are
        larger, the mean over a group of pictures."""
        if not self.video:
            return float(self.size)
        gop = live_video_gop(self.rate)
        return self.size * (gop - 1 + LIVE_KEYFRAME_SCALE) / gop

    @property
    def burst(self) -> bool:
        return self.scenario == BURST_SCENARIO

    @property
    def stream_compressed(self) -> bool:
        return self.compression in ("stream", "stream-zstd", "stream-dictionary")

    def call_options(self) -> dict[str, Any]:
        """The options every call carries: the bench-pad entry, unless it is connection
        metadata."""
        if self.metadata_size == 0 or self.metadata_scope == "connection":
            return {}
        return {"metadata": {PAD_KEY: "x" * self.metadata_size}}


@dataclass(frozen=True)
class Clients:
    channel: trevrpc.Channel
    echo: EchoClient
    unreliable: UnreliableEchoClient
    compressed: CompressedEchoClient
    live: LiveBenchClient


class Moments:
    """When each message of a worker's running operation moved: a stream's response when it was
    received, a request when it was sent. An operation that carries one message, or learns how
    many it delivered only when it ends, notes none, and its messages move when it finishes."""

    __slots__ = ("_now", "_worker", "times")

    def __init__(self, now: Callable[[], float], worker: Worker) -> None:
        self._now = now
        self._worker = worker
        self.times: list[float] = []

    def moved(self) -> None:
        # Delivered before the time is read, so that a message that moves in the window is
        # delivered before the end sample.
        self._worker.delivered += 1
        self.times.append(self._now())


class Operation(Protocol):
    async def run(self, moments: Moments) -> int:
        """Performs one operation and returns the messages it carried, noting in `moments` when
        each moved if it carried them one by one."""
        ...

    async def close(self) -> None: ...


class BenchError(Exception):
    pass


def _check_size(message: str, got: str) -> None:
    if len(got) != len(message):
        raise BenchError(f"response has {len(got)} bytes, want {len(message)}")


@dataclass
class UnaryOperation:
    call: Callable[..., Awaitable[EchoResponse]]
    request: Callable[[str], Any]
    options: dict[str, Any]
    payload: Payload

    async def run(self, moments: Moments) -> int:
        message = self.payload.next()
        response = await self.call(self.request(message), **self.options)
        _check_size(message, response.message)
        return 1

    async def close(self) -> None:
        pass


@dataclass
class ServerStreamOperation:
    echo: EchoClient
    options: dict[str, Any]
    payload: Payload
    count: int

    async def run(self, moments: Moments) -> int:
        message = self.payload.next()
        received = 0
        async with self.echo.server_stream(
            EchoRequest(message=message, count=self.count), **self.options
        ) as stream:
            async for response in stream:
                _check_size(message, response.message)
                received += 1
                moments.moved()
        if received != self.count:
            raise BenchError(f"received {received} responses, want {self.count}")
        return received

    async def close(self) -> None:
        pass


@dataclass
class ClientStreamOperation:
    start: Callable[..., trevrpc.ClientStreamingCall[Any, EchoResponse]]
    request: Callable[[str], Any]
    options: dict[str, Any]
    payload: Payload
    count: int

    async def run(self, moments: Moments) -> int:
        sent = 0
        async with self.start(**self.options) as call:
            for _ in range(self.count):
                message = self.payload.next()
                sent += len(message)
                await call.send(self.request(message))
                moments.moved()
            response = await call.close_and_recv()
        if response.index != self.count or len(response.message) != sent:
            raise BenchError(
                f"response covers {response.index} messages and {len(response.message)} bytes, "
                f"want {self.count} and {sent}"
            )
        return self.count

    async def close(self) -> None:
        pass


@dataclass
class BidiOperation:
    """One round trip on a stream kept open across operations, opened again after a failure."""

    start: Callable[..., trevrpc.BidiStreamingCall[EchoRequest, EchoResponse]]
    options: dict[str, Any]
    payload: Payload
    call: trevrpc.BidiStreamingCall[EchoRequest, EchoResponse] | None = None

    async def run(self, moments: Moments) -> int:
        if self.call is None:
            self.call = self.start(**self.options)
        message = self.payload.next()
        try:
            await self.call.send(EchoRequest(message=message))
            response = await self.call.recv()
            if response is None:
                raise BenchError("the stream ended before the echo")
            _check_size(message, response.message)
        except BaseException:
            await self.close()
            raise
        return 1

    async def close(self) -> None:
        call, self.call = self.call, None
        if call is not None:
            await call.aclose()


@dataclass
class UnreliableServerStreamOperation:
    """Asks for `count` responses, which may travel as datagrams, and reads those that arrive
    until the status."""

    client: UnreliableEchoClient
    options: dict[str, Any]
    message: str
    count: int
    missing: int = 0

    async def run(self, moments: Moments) -> int:
        received = 0
        async with self.client.bidi(**self.options) as call:
            await call.send(EchoRequest(message=self.message, count=self.count))
            await call.close_send()
            while (response := await call.recv()) is not None:
                _check_size(self.message, response.message)
                received += 1
                moments.moved()
        if received > self.count:
            raise BenchError(f"received {received} responses, want at most {self.count}")
        self.missing = self.count - received
        return received

    def lost(self) -> int:
        return self.missing

    async def close(self) -> None:
        pass


@dataclass
class UnreliableClientStreamOperation:
    """Sends `count` requests that ask for no response, which may travel as datagrams, and reads
    from the status how many the server received."""

    client: UnreliableEchoClient
    options: dict[str, Any]
    message: str
    count: int
    missing: int = 0

    async def run(self, moments: Moments) -> int:
        async with self.client.bidi(**self.options) as call:
            request = EchoRequest(message=self.message)
            for _ in range(self.count):
                await call.send(request)
            await call.close_send()
            if await call.recv() is not None:
                raise BenchError("a response to requests that ask for none")
            status = await call.status()
        value = status.metadata.get(RECEIVED_KEY)
        if value is None or not value.isdigit():
            raise BenchError(f"trailing metadata {RECEIVED_KEY} = {value!r}, want a count")
        received = int(value)
        if received > self.count:
            raise BenchError(f"server received {received} requests, want at most {self.count}")
        self.missing = self.count - received
        return received

    def lost(self) -> int:
        return self.missing

    async def close(self) -> None:
        pass


class Workload(Protocol):
    async def work(self, worker: Worker, start: float, end: float) -> None: ...


@dataclass(frozen=True)
class Clock:
    """Where a workload reads the time and waits: the event loop's clock, or a test's."""

    now: Callable[[], float]
    sleep: Callable[[float], Awaitable[None]]


def loop_clock() -> Clock:
    return Clock(asyncio.get_running_loop().time, asyncio.sleep)


@dataclass
class OperationLoop:
    """Runs its operation back to back until the end of the window. An operation counts when it
    finishes inside the window, whenever it started; the messages of one that succeeds count
    when they moved inside it, whenever it finished."""

    operation: Operation
    sampler: WireSampler | None
    clock: Clock | None = None

    async def work(self, worker: Worker, start: float, end: float) -> None:
        clock = self.clock or loop_clock()
        operation = self.operation
        moments = Moments(clock.now, worker)
        try:
            while True:
                began = clock.now()
                if self.sampler is not None:
                    self.sampler.observe(began)
                if began >= end:
                    return
                moments.times.clear()
                try:
                    messages = await operation.run(moments)
                except TrevRpcError, BenchError:
                    if start <= clock.now() < end:
                        worker.errors += 1
                    await clock.sleep(ERROR_BACKOFF)
                    continue
                if not moments.times:
                    # Before finished is read, so that an operation that ends in the window is
                    # delivered before the end sample.
                    worker.delivered += messages
                finished = clock.now()
                if start <= finished < end:
                    worker.latencies.append(finished - began)
                    lost = getattr(operation, "lost", None)
                    if lost is not None:
                        worker.lost += lost()
                if moments.times:
                    worker.count(moments.times, start, end)
                elif start <= finished < end:
                    worker.messages += messages
                    if worker.timeline is not None:
                        worker.timeline.add(finished, messages)
        finally:
            await operation.close()


def paced_message(sequence: int, payload: str) -> str:
    """The number in decimal and a space in place of the start of the payload."""
    prefix = f"{sequence} "
    return prefix if len(payload) <= len(prefix) else prefix + payload[len(prefix) :]


def paced_sequence(message: str) -> int | None:
    digits, space, _ = message.partition(" ")
    return int(digits) if space and digits.isdigit() else None


@dataclass
class PacedWorkload:
    """Keeps one Bidi stream open and sends a request asking for one echo every `interval`,
    reading the echoes as they arrive. Each message scheduled inside the window is one operation:
    delivered, with the time from its send to its echo, if the echo arrives within
    PACED_DEADLINE of the send, and lost otherwise."""

    start_call: Callable[..., trevrpc.BidiStreamingCall[EchoRequest, EchoResponse]]
    options: dict[str, Any]
    payload: Payload
    interval: float
    sampler: WireSampler | None
    clock: Clock | None = None

    async def work(self, worker: Worker, start: float, end: float) -> None:
        clock = self.clock or loop_clock()
        base = clock.now()
        # Sending goes on past the window, so the echoes of its last messages arrive under the
        # same load.
        total = int((end + PACED_DEADLINE - base) / self.interval) + 1
        sent: list[float | None] = [None] * total
        rtts: list[float | None] = [None] * total
        next_message = 0
        try:
            while next_message < total:
                try:
                    next_message = await self._stream(clock, worker, base, sent, rtts, next_message)
                    break
                except TrevRpcError, BenchError:
                    now = clock.now()
                    if start <= now <= end:
                        worker.errors += 1
                    await clock.sleep(ERROR_BACKOFF)
                    # The messages whose time passed while the stream was down are lost, not
                    # sent late.
                    next_message = max(next_message, int((clock.now() - base) / self.interval) + 1)
        finally:
            # Also when the run cancels a stream that outlives the grace period: the echoes
            # that came back in time still count, and the rest are lost.
            for index, rtt in enumerate(rtts):
                scheduled = base + index * self.interval
                if scheduled < start or scheduled >= end:
                    continue
                if rtt is not None and rtt <= PACED_DEADLINE:
                    worker.latencies.append(rtt)
                    worker.messages += 1
                else:
                    worker.lost += 1

    async def _stream(
        self,
        clock: Clock,
        worker: Worker,
        base: float,
        sent: list[float | None],
        rtts: list[float | None],
        next_message: int,
    ) -> int:
        loop = asyncio.get_running_loop()
        async with self.start_call(**self.options) as call:

            async def receive() -> None:
                while (response := await call.recv()) is not None:
                    arrived = clock.now()
                    sequence = paced_sequence(response.message)
                    if sequence is None or sequence >= len(sent):
                        raise BenchError(f"echo {response.message[:20]!r} carries no number")
                    sent_at = sent[sequence]
                    if sent_at is None:
                        raise BenchError(f"echo of message {sequence}, which was not sent")
                    if rtts[sequence] is None:
                        rtt = arrived - sent_at
                        rtts[sequence] = rtt
                        if rtt <= PACED_DEADLINE:
                            worker.delivered += 1
                            if worker.timeline is not None:
                                worker.timeline.add(arrived, 1)

            receiver = loop.create_task(receive())
            try:
                while next_message < len(sent):
                    delay = base + next_message * self.interval - clock.now()
                    if delay > 0:
                        await clock.sleep(delay)
                    if receiver.done():
                        break
                    request = EchoRequest(
                        message=paced_message(next_message, self.payload.next()), count=1
                    )
                    now = clock.now()
                    # A sender that wakes behind schedule after the window sends its overdue
                    # messages after the end sample: their bytes are not in it, as their echoes
                    # will not be.
                    if self.sampler is not None:
                        self.sampler.observe(now)
                    sent[next_message] = now
                    next_message += 1
                    await call.send(request)
                if not receiver.done():
                    await call.close_send()
                await receiver
            finally:
                if not receiver.done():
                    receiver.cancel()
                    with contextlib.suppress(asyncio.CancelledError, TrevRpcError, BenchError):
                        await receiver
        return next_message


def overlap(began: float, finished: float, start: float, end: float) -> float:
    """How much of [began, finished) lies inside the window [start, end)."""
    return max(min(finished, end) - max(began, start), 0.0)


@dataclass
class BurstWorkload:
    """Keeps one Bidi stream open and asks for a burst of `count` echoes with one request,
    {message, count}, reads them, then leaves the stream idle for `pause` before the next request,
    as a watch or a feed that delivers a batch of changes after a quiet spell does. Each burst is
    one operation, from its request to its last echo, counted when it finishes inside the window;
    its echoes count in msgs when they arrive there, and each has a latency from the request to its
    arrival. Only the time in bursts counts towards msgs_per_sec: the part of each successful burst
    inside the window adds to the worker's busy time. A failed burst counts one error, and the
    worker opens a new stream."""

    start_call: Callable[..., trevrpc.BidiStreamingCall[EchoRequest, EchoResponse]]
    options: dict[str, Any]
    payload: Payload
    count: int
    pause: float
    sampler: WireSampler | None
    clock: Clock | None = None

    async def work(self, worker: Worker, start: float, end: float) -> None:
        clock = self.clock or loop_clock()
        moments = Moments(clock.now, worker)
        call: trevrpc.BidiStreamingCall[EchoRequest, EchoResponse] | None = None
        # The requests sent on the current stream, which number the index of their echoes.
        sent = 0
        try:
            first = True
            while True:
                # A pause that would outlast the window ends with it, and so does the worker.
                over = False
                if not first:
                    now = clock.now()
                    over = now + self.pause >= end
                    await clock.sleep(max(min(self.pause, end - now), 0.0))
                first = False
                # The stream is opened before the burst begins, as the other runtimes open theirs;
                # the call sends its headers with its first request, though, so the first burst on
                # each stream still carries them.
                if call is None:
                    call = self.start_call(**self.options)
                    sent = 0
                began = clock.now()
                if self.sampler is not None:
                    self.sampler.observe(began)
                if over or began >= end:
                    return
                moments.times.clear()
                try:
                    await self._burst(call, sent, moments)
                except TrevRpcError, BenchError:
                    failed = True
                else:
                    failed = False
                sent += 1
                finished = clock.now()
                in_window = start <= finished < end
                if failed:
                    await call.aclose()
                    call = None
                    if in_window:
                        worker.errors += 1
                    await clock.sleep(ERROR_BACKOFF)
                    continue
                worker.count(moments.times, start, end)
                worker.busy += overlap(began, finished, start, end)
                if in_window:
                    worker.operations += 1
                    worker.latencies.extend(at - began for at in moments.times)
        finally:
            if call is not None:
                await call.aclose()

    async def _burst(
        self,
        call: trevrpc.BidiStreamingCall[EchoRequest, EchoResponse],
        index: int,
        moments: Moments,
    ) -> None:
        """Sends the request of burst number `index` on `call` and reads its `count` echoes, noting
        when each arrived."""
        message = self.payload.next()
        await call.send(EchoRequest(message=message, count=self.count))
        for _ in range(self.count):
            response = await call.recv()
            if response is None:
                raise BenchError("the stream ended inside a burst")
            if len(response.message) != len(message) or response.index != index:
                raise BenchError(
                    f"echo of request {response.index} has {len(response.message)} bytes, "
                    f"want request {index} and {len(message)} bytes"
                )
            moments.moved()


# Live frames

# One frame's arrival: (arrived_us, due_us, index), the first two in microseconds since the Unix
# epoch by the wall clock.
Arrival = tuple[int, int, int]


def wall_us() -> int:
    """The wall clock in whole microseconds since the Unix epoch."""
    return time.time_ns() // 1000


@dataclass
class LiveCall:
    """The frames one live call received, in the order they arrived, and when the call began and
    ended by the wall clock."""

    began_us: int
    ended_us: int | None = None
    arrivals: list[Arrival] = field(default_factory=list[Arrival])


def live_video_gop(rate: float) -> int:
    """The frames of a group of pictures of the video scenarios at `rate` frames per second: a
    keyframe a second, at least one."""
    return max(round(rate), 1)


def live_request(config: Config) -> LiveRequest:
    """The request of the live scenarios' calls. The video scenarios ask for a keyframe a second,
    LIVE_KEYFRAME_SCALE times as large as a delta frame: live-video supersedes only the groups
    before each keyframe, live-video-layers sheds layer 1 before each delta frame too, and
    live-video-urgent also sends keyframes at urgency 0."""
    request = LiveRequest(size=config.size, rate=config.rate)
    if not config.video:
        return request
    request.gop = live_video_gop(config.rate)
    request.keyframe_size = config.size * LIVE_KEYFRAME_SCALE
    if config.scenario != "live-video":
        request.shed = LiveShed.LAYERS
    if config.scenario == "live-video-urgent":
        request.keyframe_urgency = 0
    return request


def live_frame_size(request: LiveRequest, index: int) -> int:
    """The payload length of frame `index` of a call with `request`."""
    if request.gop != 0 and request.keyframe_size != 0 and index % request.gop == 0:
        return request.keyframe_size
    return request.size


def decodable(arrivals: Iterable[Arrival], gop: int) -> list[Arrival]:
    """The frames of one call's `arrivals`, of groups of pictures of `gop` frames (see
    LiveRequest.gop), that can be decoded, in the order they could be, each at the time it could
    be: when it and every frame it depends on had arrived. A keyframe depends on nothing, a layer 0
    delta frame on the layer 0 frames before it in its group, back to the keyframe, and a layer 1
    one on those up to the layer 0 frame right before it."""
    at = {index: arrived for arrived, _, index in arrivals}
    ready_frames: list[Arrival] = []
    for arrived, due, index in arrivals:
        first = index - index % gop
        ready = arrived
        # The layer 0 frames it depends on: every even position before its own.
        for depends in range(first, index, 2):
            if depends not in at:
                break
            ready = max(ready, at[depends])
        else:
            ready_frames.append((ready, due, index))
    ready_frames.sort(key=lambda frame: frame[0])
    return ready_frames


def keyframe_latencies(
    call: LiveCall, gop: int, rate: float, start_us: int, end_us: int, cutoff_us: int
) -> tuple[list[int], int]:
    """How long after it was due, in microseconds, each keyframe of groups of `gop` frames due
    inside the window [start_us, end_us) arrived, from the decodable arrivals of `call`, and how
    many of those keyframes never arrived. One that never arrived counts until the end of its call,
    a lower bound: when it failed, or `cutoff_us` for the call the worker cancelled. Its frames are
    due as `due_range` says."""
    arrived = {index: at for at, _, index in call.arrivals if index % gop == 0}
    origin, first, after = due_range(call, rate, start_us, end_us)
    ended = cutoff_us if call.ended_us is None else min(call.ended_us, cutoff_us)
    latencies: list[int] = []
    lost = 0
    for index in range(-(-first // gop) * gop, after, gop):
        at = arrived.get(index)
        if at is None:
            at = ended
            lost += 1
        latencies.append(round(at - (origin + index * 1e6 / rate)))
    return latencies, lost


def staleness_samples(arrivals: Iterable[tuple[int, int]], start_us: int, end_us: int) -> list[int]:
    """The staleness in microseconds of the newest frame at every millisecond of the window
    [start_us, end_us): the instant `t` minus the largest due time among the frames that arrived by
    `t`, given as (arrived_us, due_us). A frame older than one already received changes nothing, and
    an instant before the first arrival has no sample."""
    ordered = sorted(arrivals)
    newest: int | None = None
    next_arrival = 0
    samples: list[int] = []
    for t in range(start_us, end_us, LIVE_SAMPLE_US):
        while next_arrival < len(ordered) and ordered[next_arrival][0] <= t:
            due = ordered[next_arrival][1]
            newest = due if newest is None else max(newest, due)
            next_arrival += 1
        if newest is not None:
            samples.append(t - newest)
    return samples


def due_range(call: LiveCall, rate: float, start_us: int, end_us: int) -> tuple[float, int, int]:
    """The microsecond the server started `call` at, and the indices [first, after) of its frames
    that were due inside the window [start_us, end_us). Frame `i` was due `i / rate` seconds after
    the server started the call, which any frame that arrived gives away (the call's own start, if
    none did); a call that ended early is held to the frames due before it ended, since the frames a
    failed call would have sent are not the next call's."""
    if call.arrivals:
        _, due, index = call.arrivals[0]
        origin = due - index * 1e6 / rate
    else:
        origin = float(call.began_us)
    last = end_us if call.ended_us is None else min(end_us, call.ended_us)
    first = max(math.ceil((start_us - origin) * rate / 1e6), 0)
    return origin, first, max(math.ceil((last - origin) * rate / 1e6), first)


def frames_lost(call: LiveCall, rate: float, start_us: int, end_us: int) -> int:
    """The frames of `call` that were due inside the window [start_us, end_us), as `due_range`
    says, and never arrived."""
    _, first, after = due_range(call, rate, start_us, end_us)
    received = {index for _, _, index in call.arrivals if first <= index < after}
    return after - first - len(received)


@dataclass(frozen=True)
class LiveMeasure:
    """What a worker's live calls measured in the window."""

    samples_us: list[int]
    arrived_us: list[int]
    """When each frame that arrived inside the window did."""
    lost: int
    keyframes_us: list[int] = field(default_factory=list[int])
    """How long after it was due each keyframe due inside the window arrived, or for one that never
    did, until the end of its call, for video-shaped calls."""
    keyframes_lost: int = 0
    """The keyframes of `keyframes_us` that never arrived."""


def measure_live(
    calls: list[LiveCall], rate: float, start_us: int, end_us: int, gop: int = 0
) -> LiveMeasure:
    """The staleness samples, the arrivals and the lost frames of one worker's calls, over the
    window [start_us, end_us). Staleness follows the newest frame across the worker's calls. With
    `gop`, for video-shaped calls, a frame counts once it can be decoded (see `decodable`), and the
    keyframes' latencies are measured too, a call still open ending LIVE_DRAIN after the window."""
    keyframes: list[int] = []
    keyframes_lost = 0
    cutoff_us = end_us + round(LIVE_DRAIN * 1e6)
    if gop != 0:
        decoded = [
            LiveCall(call.began_us, call.ended_us, decodable(call.arrivals, gop)) for call in calls
        ]
        for call in decoded:
            latencies, lost = keyframe_latencies(call, gop, rate, start_us, end_us, cutoff_us)
            keyframes.extend(latencies)
            keyframes_lost += lost
        calls = decoded
    arrivals = [(arrived, due) for call in calls for arrived, due, _ in call.arrivals]
    return LiveMeasure(
        staleness_samples(arrivals, start_us, end_us),
        sorted(arrived for arrived, _ in arrivals if start_us <= arrived < end_us),
        sum(frames_lost(call, rate, start_us, end_us) for call in calls),
        keyframes,
        keyframes_lost,
    )


@dataclass
class LiveWorkload:
    """Makes one call for the whole run, from the start of the warmup until LIVE_DRAIN after the end
    of the window, and records when each frame arrives, by the wall clock, and when it was due. A
    call that fails counts one error, and the worker makes another. The staleness is computed after
    the run, from the recorded arrivals, so that nothing but the receiving runs during it."""

    start_call: Callable[..., trevrpc.ResponseStream[Frame]]
    options: dict[str, Any]
    request: LiveRequest
    rate: float
    wall: Callable[[], int] = wall_us
    clock: Clock | None = None

    async def work(self, worker: Worker, start: float, end: float) -> None:
        clock = self.clock or loop_clock()
        # The window on the wall clock, from two readings of the clocks taken together.
        now = clock.now()
        start_us = self.wall() + round((start - now) * 1e6)
        end_us = start_us + round((end - start) * 1e6)
        calls: list[LiveCall] = []
        try:
            while clock.now() < end:
                call = LiveCall(self.wall())
                calls.append(call)
                try:
                    await self._call(clock, call, end)
                except TrevRpcError, BenchError:
                    if start <= clock.now() <= end:
                        worker.errors += 1
                    await clock.sleep(ERROR_BACKOFF)
                finally:
                    call.ended_us = self.wall()
        finally:
            # Also when the run cancels a call that outlives the grace period: what arrived counts.
            measured = measure_live(calls, self.rate, start_us, end_us, self.request.gop)
            worker.latencies.extend(sample / 1e6 for sample in measured.samples_us)
            worker.keyframes.extend(latency / 1e6 for latency in measured.keyframes_us)
            worker.keyframes_lost += measured.keyframes_lost
            worker.messages += len(measured.arrived_us)
            worker.lost += measured.lost
            if worker.timeline is not None:
                for arrived in measured.arrived_us:
                    worker.timeline.add(start + (arrived - start_us) / 1e6, 1)

    async def _call(self, clock: Clock, call: LiveCall, end: float) -> None:
        """Receives the frames of one call until LIVE_DRAIN after the window ends, when it cancels
        the call, or the call fails."""
        loop = asyncio.get_running_loop()
        async with self.start_call(self.request, **self.options) as stream:

            async def receive() -> None:
                async for frame in stream:
                    arrived = self.wall()
                    size = live_frame_size(self.request, frame.index)
                    if len(frame.payload) != size:
                        raise BenchError(
                            f"frame {frame.index} has {len(frame.payload)} bytes, want {size}"
                        )
                    call.arrivals.append((arrived, frame.due_unix_us, frame.index))
                raise BenchError("the call ended; the server sends frames until it is cancelled")

            receiver = loop.create_task(receive())
            deadline = asyncio.ensure_future(clock.sleep(max(end + LIVE_DRAIN - clock.now(), 0)))
            try:
                await asyncio.wait({receiver, deadline}, return_when=asyncio.FIRST_COMPLETED)
                if receiver.done():
                    receiver.result()
            finally:
                for task in (receiver, deadline):
                    if not task.done():
                        _ = task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, TrevRpcError, BenchError):
                            await task


@dataclass
class BulkCount:
    """The responses the bulk calls received, which the result reports as bulk_msgs so that a run
    whose bulk call never moved fails instead of passing for paced."""

    responses: int = 0


async def run_bulk(echo: EchoClient, options: dict[str, Any], count: BulkCount) -> None:
    """Keeps one bulk call running on `echo` until cancelled, reading its responses as fast as they
    arrive and counting them in `count`, and starts another whenever one ends. A call that fails
    with a TrevRPC error is retried; anything else ends the task with the error, which `run`
    raises."""
    request = EchoRequest(message="b" * BULK_MESSAGE_SIZE, count=BULK_MESSAGES)
    while True:
        try:
            async with echo.server_stream(request, **options) as stream:
                async for _ in stream:
                    count.responses += 1
        except TrevRpcError:
            await asyncio.sleep(ERROR_BACKOFF)


def workload(
    config: Config, clients: Clients, payload: Payload, sampler: WireSampler | None
) -> Workload:
    options = config.call_options()
    scenario = config.scenario
    compressed = config.stream_compressed
    match scenario:
        case "unary":
            call = clients.compressed.unary if compressed else clients.echo.unary
            operation: Operation = UnaryOperation(
                call, lambda m: EchoRequest(message=m), options, payload
            )
        case "server-stream":
            operation = ServerStreamOperation(clients.echo, options, payload, config.messages)
        case "client-stream":
            start = clients.compressed.client_stream if compressed else clients.echo.client_stream
            operation = ClientStreamOperation(
                start, lambda m: EchoRequest(message=m), options, payload, config.messages
            )
        case "bidi":
            start_bidi = clients.compressed.bidi if compressed else clients.echo.bidi
            operation = BidiOperation(start_bidi, options, payload)
        case "unreliable-server-stream":
            operation = UnreliableServerStreamOperation(
                clients.unreliable, options, payload.next(), config.messages
            )
        case "unreliable-client-stream":
            operation = UnreliableClientStreamOperation(
                clients.unreliable, options, payload.next(), config.messages
            )
        case "paced" | "unreliable-paced" | "paced-bulk" | "paced-background":
            start_paced = (
                clients.unreliable.bidi if scenario == "unreliable-paced" else clients.echo.bidi
            )
            return PacedWorkload(start_paced, options, payload, 1 / config.rate, sampler)
        case "burst-stream":
            return BurstWorkload(
                clients.echo.bidi, options, payload, config.messages, config.pause, sampler
            )
        case "validation-unary":
            method = VALIDATION_METHODS[config.validation][0]
            channel = clients.channel

            async def validated_unary(request: Any, **call: Any) -> EchoResponse:
                return await channel.unary(method, request, **call)

            operation = UnaryOperation(
                validated_unary, partial(bench_request, method.request), options, payload
            )
        case "validation-client-stream":
            stream_method = VALIDATION_METHODS[config.validation][1]
            channel = clients.channel

            def validated_client_stream(
                **call: Any,
            ) -> trevrpc.ClientStreamingCall[Any, EchoResponse]:
                return channel.client_stream(stream_method, **call)

            operation = ClientStreamOperation(
                validated_client_stream,
                partial(bench_request, stream_method.request),
                options,
                payload,
                config.messages,
            )
        case "live" | "live-droppable" | "live-video" | "live-video-layers" | "live-video-urgent":
            start_live = (
                clients.live.frames if scenario == "live" else clients.live.droppable_frames
            )
            return LiveWorkload(start_live, options, live_request(config), config.rate)
        case _:
            raise AssertionError(scenario)
    return OperationLoop(operation, sampler)


def percentile_us(ordered: list[float], p: float) -> float:
    """The nearest-rank percentile of sorted latencies in seconds, in microseconds."""
    rank = max(math.ceil(p * len(ordered)), 1)
    return ordered[rank - 1] * 1e6


def summarize(config: Config, transport: str, workers: list[Worker]) -> dict[str, object]:
    latencies = sorted(latency for worker in workers for latency in worker.latencies)
    keyframes = sorted(latency for worker in workers for latency in worker.keyframes)
    errors = sum(worker.errors for worker in workers)
    messages = sum(worker.messages for worker in workers)
    if not latencies and not messages:
        raise BenchError(
            f"no operation completed in the {config.duration:g}s measured window ({errors} failed)"
        )
    # A live frame is an operation of its own; the latencies are the staleness samples. A burst is
    # one, and its latencies are its echoes'.
    ops = messages if config.live else len(latencies)
    msgs_per_sec = messages / config.duration
    busy = sum(worker.busy for worker in workers)
    if config.burst:
        ops = sum(worker.operations for worker in workers)
        # Only the time in bursts counts: the messages over each worker's mean busy time, a
        # worker's rate within its bursts times the workers.
        msgs_per_sec = messages / (busy / config.concurrency) if busy > 0 else 0.0
    result: dict[str, object] = {
        "scenario": config.scenario,
        "transport": transport,
        "size": config.size,
        "metadata_size": config.metadata_size,
        "metadata_scope": config.metadata_scope,
        "connections": config.connections,
        "concurrency": config.concurrency,
        "duration_s": config.duration,
        "ops": ops,
        "msgs": messages,
        "errors": errors,
        "ops_per_sec": ops / config.duration,
        "msgs_per_sec": msgs_per_sec,
        "bytes_per_sec": msgs_per_sec * config.mean_frame_size,
        "lost": sum(worker.lost for worker in workers),
        "payload": config.payload,
        "compression": config.compression,
    }
    if latencies:
        result["latency_us"] = {
            "p50": percentile_us(latencies, 0.50),
            "p90": percentile_us(latencies, 0.90),
            "p99": percentile_us(latencies, 0.99),
            "p999": percentile_us(latencies, 0.999),
        }
    if config.video:
        result["keyframes"] = len(keyframes)
        result["keyframes_lost"] = sum(worker.keyframes_lost for worker in workers)
        if keyframes:
            result["keyframe_us"] = {
                "p50": percentile_us(keyframes, 0.50),
                "p90": percentile_us(keyframes, 0.90),
                "p99": percentile_us(keyframes, 0.99),
                "p999": percentile_us(keyframes, 0.999),
            }
    if config.scenario in PACED_SCENARIOS or config.live:
        result["rate"] = config.rate
    if config.burst:
        result["pause_s"] = config.pause
        result["busy_s"] = busy
    if config.scenario in VALIDATION_SCENARIOS:
        result["validation"] = config.validation
        result["client_validation"] = config.client_validation
    if config.slow_us > 0:
        threshold = config.slow_us / 1e6
        result["slow"] = len(latencies) - bisect.bisect_right(latencies, threshold)
    return result


async def run(args: argparse.Namespace) -> int:
    config = Config(
        scenario=args.scenario,
        size=args.size,
        concurrency=args.concurrency,
        connections=args.connections,
        messages=args.messages,
        rate=args.rate,
        duration=args.duration,
        warmup=args.warmup,
        metadata_size=args.metadata_size,
        metadata_scope=args.metadata_scope,
        payload=args.payload,
        compression=args.compression,
        validation=args.validation,
        client_validation=args.client_validation,
        slow_us=args.slow_us,
        timeline_ms=args.timeline_ms,
        pause=args.pause,
    )
    options: dict[str, Any] = {
        "ca": args.ca,
        "server_name": args.server_name,
        "transport": args.transport,
        "tcp_address": args.tcp_addr or args.addr,
        "connect_timeout": CONNECT_TIMEOUT,
    }
    if args.dictionary is not None:
        data = Path(args.dictionary).read_bytes()
        options["compression"] = trevrpc.Compression(
            (trevrpc.Dictionary(data, DICTIONARY_MESSAGE_TYPES),)
        )
    if config.compression == "stream-zstd":
        options["field_compression"] = False
    if config.metadata_scope == "connection" and config.metadata_size > 0:
        options["connection_metadata"] = {PAD_KEY: "x" * config.metadata_size}
    if config.client_validation == "on":
        # Only here, so that the cells that do not check requests never import protovalidate.
        from trevrpc.protovalidate import RequestValidator

        options["validator"] = RequestValidator()

    channels = [trevrpc.Channel(args.addr, **options) for _ in range(config.connections)]
    try:
        try:
            for channel in channels:
                await channel.connect()
        except TrevRpcError as error:
            print(f"bench: could not connect: {error}", file=sys.stderr)
            return 1
        transport = channels[0].transport or args.transport

        wire = WireCounter(channels)

        loop = asyncio.get_running_loop()
        # The wall clock at the window's start, for the timeline: the runner times outages by it.
        wall_offset = time.time() - loop.time()
        start = loop.time() + config.warmup
        end = start + config.duration
        timeline = (
            Timeline.of(start, config.duration, config.timeline_ms) if config.timeline_ms else None
        )
        workers = [Worker(timeline=timeline) for _ in range(config.concurrency)]
        # Only the QUIC connection counts its bytes; QMux runs on asyncio's TLS streams. The bulk
        # calls' bytes would count against the paced messages, and the live scenarios report none.
        bulk = config.scenario in BULK_PRIORITIES
        sampler = (
            WireSampler(wire.total, workers, start, end, track=wire.track)
            if transport == "quic" and not bulk and not config.live
            else None
        )
        clients = [
            Clients(channel, EchoClient(channel), UnreliableEchoClient(channel),
                    CompressedEchoClient(channel), LiveBenchClient(channel))
            for channel in channels
        ]  # fmt: skip
        bulk_tasks: list[asyncio.Task[None]] = []
        bulk_count = BulkCount()
        if bulk:
            bulk_options = config.call_options()
            if (priority := BULK_PRIORITIES[config.scenario]) is not None:
                bulk_options["priority"] = priority
            bulk_tasks = [
                loop.create_task(run_bulk(c.echo, bulk_options, bulk_count)) for c in clients
            ]
        tasks = [
            loop.create_task(
                workload(
                    config,
                    clients[index % len(clients)],
                    new_payload(config.payload, config.size, index),
                    sampler,
                ).work(worker, start, end)
            )
            for index, worker in enumerate(workers)
        ]
        await asyncio.sleep(max(start - loop.time(), 0))
        if sampler is not None:
            sampler.observe(loop.time())
        await asyncio.sleep(max(end - loop.time(), 0))
        if sampler is not None:
            sampler.observe(loop.time())
        _, pending = await asyncio.wait(tasks, timeout=max(end + GRACE - loop.time(), 0))
        for task in [*pending, *bulk_tasks]:
            task.cancel()
        await asyncio.gather(*pending, *bulk_tasks, return_exceptions=True)
        # A bulk task that ended on its own failed: it only ends when cancelled.
        for task in [*tasks, *bulk_tasks]:
            if not task.cancelled() and (error := task.exception()) is not None:
                raise error

        try:
            result = summarize(config, transport, workers)
        except BenchError as error:
            print(f"bench: {error}", file=sys.stderr)
            return 1
        if timeline is not None:
            result["timeline"] = {
                "start_unix_us": round((start + wall_offset) * 1e6),
                "bucket_ms": config.timeline_ms,
                "msgs": timeline.msgs,
            }
        if sampler is not None:
            per_message = sampler.per_message(int(result["msgs"]))  # pyrefly: ignore[bad-argument-type]
            if per_message is not None:
                result["wire_bytes_per_msg"] = per_message
        if bulk:
            result["bulk_msgs"] = bulk_count.responses
        print(json.dumps(result, separators=(",", ":")), flush=True)
        return 0
    finally:
        for channel in channels:
            await channel.close()


def add_parser(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    bench = commands.add_parser("bench", help="run one load-benchmark cell against a server")
    bench.add_argument("--addr", required=True)
    bench.add_argument("--tcp-addr")
    bench.add_argument("--ca", required=True)
    bench.add_argument("--server-name", default="localhost")
    bench.add_argument("--transport", choices=("quic", "tcp"), required=True)
    bench.add_argument("--scenario", choices=SCENARIOS, required=True)
    bench.add_argument("--size", type=int, default=64)
    bench.add_argument("--concurrency", type=int, default=1)
    bench.add_argument("--connections", type=int, default=1)
    bench.add_argument("--duration", type=float, default=5.0)
    bench.add_argument("--warmup", type=float, default=1.0)
    bench.add_argument("--messages", type=int, default=100)
    bench.add_argument("--rate", type=float, default=100.0)
    bench.add_argument("--pause", type=float, default=1.0)
    bench.add_argument("--metadata-size", type=int, default=0)
    bench.add_argument("--metadata-scope", choices=("call", "connection"), default="call")
    bench.add_argument("--payload", choices=("repeat", "records"), default="repeat")
    bench.add_argument("--compression", choices=tuple(COMPRESSIONS), default="none")
    bench.add_argument("--dictionary")
    bench.add_argument("--validation", choices=tuple(VALIDATION_METHODS), default="none")
    bench.add_argument("--client-validation", choices=("off", "on"), default="off")
    bench.add_argument("--slow-us", type=int, default=0)
    bench.add_argument("--timeline-ms", type=int, default=0)


def check(args: argparse.Namespace) -> str | None:
    """Why the arguments do not make a cell, or None."""
    scenarios = COMPRESSIONS[args.compression]
    if scenarios is not None and args.scenario not in scenarios:
        return f"--compression {args.compression} does not run the {args.scenario} scenario"
    if (args.compression in ("dictionary", "stream-dictionary")) != (args.dictionary is not None):
        return f"--compression {args.compression} and --dictionary go together"
    if args.validation != "none" and args.scenario not in VALIDATION_SCENARIOS:
        return f"--validation {args.validation} runs the validation scenarios only"
    if args.client_validation != "off" and args.scenario not in VALIDATION_SCENARIOS:
        return f"--client-validation {args.client_validation} runs the validation scenarios only"
    if args.scenario in LIVE_SCENARIOS and args.payload != "repeat":
        return f"--payload {args.payload} does not run the {args.scenario} scenario"
    if args.size < 0:
        return "--size must not be negative"
    if args.scenario in VIDEO_SCENARIOS and args.size * LIVE_KEYFRAME_SCALE > LIVE_MAX_SIZE:
        return (
            f"--size must be at most {LIVE_MAX_SIZE // LIVE_KEYFRAME_SCALE} for the "
            f"{args.scenario} scenario, whose keyframes are {LIVE_KEYFRAME_SCALE} times as large"
        )
    if not 0 <= args.metadata_size <= MAX_METADATA_SIZE:
        return f"--metadata-size must be between 0 and {MAX_METADATA_SIZE}"
    if args.concurrency < 1:
        return "--concurrency must be at least 1"
    if not 1 <= args.connections <= args.concurrency:
        return "--connections must be between 1 and --concurrency"
    if not 1 <= args.messages < 2**32:
        return "--messages must be between 1 and 2^32-1"
    if not (args.rate > 0 and math.isfinite(args.rate)):
        return "--rate must be positive"
    if not 0 <= args.pause <= MAX_PAUSE:
        return f"--pause must be between 0 and {MAX_PAUSE:g} seconds"
    if not (args.duration > 0 and math.isfinite(args.duration)):
        return "--duration must be positive"
    if not (args.warmup >= 0 and math.isfinite(args.warmup)):
        return "--warmup must not be negative"
    if args.slow_us < 0:
        return "--slow-us must not be negative"
    if args.timeline_ms < 0:
        return "--timeline-ms must not be negative"
    return None


def main(args: argparse.Namespace) -> int:
    if (problem := check(args)) is not None:
        print(f"bench: {problem}", file=sys.stderr)
        return 2
    return asyncio.run(run(args))
