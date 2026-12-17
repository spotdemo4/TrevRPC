"""The measurement of trevrpc-bench-baseline-python's load client, the Go baseline's in Python:
its flags, workers, windows and JSON line (see README.md), over any Transport. Every worker is a
task on one asyncio event loop, as in TrevRPC's Python client."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import ipaddress
import math
import os
import socket
import stat
import struct
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Protocol

from payload import WORKER_SEED, Records

PROGRAM = "trevrpc-bench-baseline-python"
# How long connecting, TLS handshake included, may take.
CONNECT_TIMEOUT = 10.0
# How long after the measured window a call may still run before the run gives up on it.
DRAIN_GRACE = 10.0
# How long a worker waits after a failed call, so that it does not spin when every call fails.
ERROR_BACKOFF = 0.001
# The request metadata key of --metadata-size, and its largest size, which TrevRPC allows.
PAD_KEY = "bench-pad"
MAX_METADATA_SIZE = 8 * 1024
TRANSPORTS = ("grpc", "connect")
SCENARIOS = ("unary", "server-stream", "client-stream", "bidi")
# The scenarios the compression modes other than none run, in which every message differs.
COMPRESSED_SCENARIOS = ("unary", "client-stream", "bidi")
# The --compression modes each library has: grpcio has gzip (and deflate) but no zstd.
COMPRESSIONS = {"grpc": ("none", "gzip"), "connect": ("none", "gzip", "zstd")}
# connect-py's zstd at level 1, the level TrevRPC compresses at, as the Go baseline's zstd runs at
# klauspost's fastest level; gzip keeps each library's default level.
ZSTD_LEVEL = 1
STARVED = "no operation completed inside the measured window"
# struct tcp_info's tcpi_bytes_acked and tcpi_bytes_received (Linux 4.1 and later).
TCP_INFO_BYTES = 120
TCP_INFO_SIZE = TCP_INFO_BYTES + 16


class BenchError(Exception):
    """A failed operation, or a run that could not measure."""


@dataclass(frozen=True)
class Config:
    addr: str
    ca: str
    server_name: str
    transport: str
    scenario: str
    size: int
    concurrency: int
    duration: float
    warmup: float
    messages: int
    metadata_size: int
    payload: str
    compression: str
    # The latency in microseconds above which an operation counts as slow, or 0 to count none.
    slow_us: int
    # The width in milliseconds of the intervals the delivered messages are counted in, or 0.
    timeline_ms: int


def parse_args(argv: Sequence[str]) -> Config:
    parser = argparse.ArgumentParser(prog=f"{PROGRAM} bench")
    add = parser.add_argument
    _ = add("--addr", required=True, help="server address (host:port)")
    _ = add("--tcp-addr", help="accepted and ignored; present for flag compatibility")
    _ = add("--ca", required=True, help="CA certificate PEM file")
    _ = add("--server-name", default="localhost", help="TLS server name")
    _ = add("--transport", default="grpc", choices=TRANSPORTS)
    _ = add("--scenario", required=True, choices=SCENARIOS)
    _ = add("--size", type=int, default=64, help="EchoRequest.message length in bytes")
    _ = add("--concurrency", type=int, default=1, help="number of workers")
    _ = add("--duration", type=float, default=5.0, help="measured seconds")
    _ = add("--warmup", type=float, default=1.0, help="warmup seconds")
    _ = add("--messages", type=int, default=100, help="messages per streaming call")
    _ = add("--metadata-size", type=int, default=0, help="bytes of the bench-pad entry per call")
    _ = add("--payload", default="repeat", choices=("repeat", "records"))
    _ = add("--compression", default="none", choices=("none", "gzip", "zstd"))
    _ = add("--slow-us", type=int, default=0, help="count operations slower than this as slow")
    _ = add("--timeline-ms", type=int, default=0, help="count messages in intervals of this")
    args = parser.parse_args(argv)
    config = Config(
        addr=args.addr,
        ca=args.ca,
        server_name=args.server_name,
        transport=args.transport,
        scenario=args.scenario,
        size=args.size,
        concurrency=args.concurrency,
        duration=args.duration,
        warmup=args.warmup,
        messages=args.messages,
        metadata_size=args.metadata_size,
        payload=args.payload,
        compression=args.compression,
        slow_us=args.slow_us,
        timeline_ms=args.timeline_ms,
    )
    if problem := config_problem(config):
        parser.error(problem)
    return config


def config_problem(config: Config) -> str | None:
    """Why the configuration cannot run, or None."""
    if config.size < 0 or config.concurrency < 1 or config.messages < 1:
        return "--size must be >= 0, --concurrency and --messages >= 1"
    if not 0 <= config.metadata_size <= MAX_METADATA_SIZE:
        return f"--metadata-size must be between 0 and {MAX_METADATA_SIZE}"
    if config.duration <= 0 or config.warmup < 0:
        return "--duration must be > 0 and --warmup >= 0"
    if config.slow_us < 0 or config.timeline_ms < 0:
        return "--slow-us and --timeline-ms must be >= 0"
    if config.compression not in COMPRESSIONS[config.transport]:
        modes = ", ".join(COMPRESSIONS[config.transport])
        return f"--transport {config.transport} has the compression modes {modes}"
    if config.compression != "none" and config.scenario not in COMPRESSED_SCENARIOS:
        return f"--compression {config.compression} does not run the {config.scenario} scenario"
    return None


class Payload(Protocol):
    def next(self) -> str: ...


@dataclass(frozen=True)
class RepeatPayload:
    """The same size letters x in every request."""

    message: str

    def next(self) -> str:
        return self.message


@dataclass
class RecordsPayload:
    """A new message of log records for every request, from bench/payload.py's generator."""

    records: Records
    size: int

    def next(self) -> str:
        return self.records.message(self.size).decode("ascii")


def new_payload(kind: str, size: int, worker: int) -> Payload:
    """The payload of worker number `worker`, from 0."""
    if kind == "records":
        return RecordsPayload(Records(WORKER_SEED + worker), size)
    return RepeatPayload("x" * size)


class Response(Protocol):
    """An EchoResponse of either library."""

    @property
    def message(self) -> str: ...

    @property
    def index(self) -> int: ...


class BidiCall(Protocol):
    async def receive(self) -> Response | None:
        """The next response, or None once the call ended with OK."""
        ...

    async def cancel(self) -> None: ...


class Transport(Protocol):
    """The Echo API the scenario workers drive, over grpcio or connect-py. Every call carries the
    bench-pad request metadata when --metadata-size is set."""

    def request(self, message: str, count: int = 0) -> object: ...

    async def unary(self, request: object) -> Response: ...

    def server_stream(self, request: object) -> AsyncIterator[Response]: ...

    async def client_stream(self, requests: AsyncIterator[object]) -> Response: ...

    def bidi(self, requests: AsyncIterator[object]) -> BidiCall: ...

    async def close(self) -> None: ...


class WireCounter:
    """The bytes the client's TCP connections to the server have carried both ways, TLS records
    and HTTP/2 framing included, as the kernel's TCP_INFO counts them: the analogue of the Go
    baseline's counting net.Conn, read without changing either library's transport. It finds the
    connections among the process's sockets by their peer address. Linux only; elsewhere, and
    where the kernel's tcp_info has no byte counts, it counts nothing."""

    def __init__(self, peers: set[tuple[str, int]]) -> None:
        self.peers: set[tuple[str, int]] = peers
        # How many connections the last count found.
        self.connections: int = 0

    @classmethod
    def of(cls, addr: str) -> WireCounter | None:
        if not sys.platform.startswith("linux") or not hasattr(socket, "TCP_INFO"):
            return None
        host, _, port = addr.rpartition(":")
        peers = {
            endpoint(info[4])
            for info in socket.getaddrinfo(host.strip("[]"), int(port), type=socket.SOCK_STREAM)
        }
        return cls(peers)

    def total(self) -> int | None:
        total = 0
        connections = 0
        for name in os.listdir("/proc/self/fd"):
            fd = int(name)
            try:
                if not stat.S_ISSOCK(os.fstat(fd).st_mode):
                    continue
                with socket.socket(fileno=os.dup(fd)) as sock:
                    inet = sock.family in (socket.AF_INET, socket.AF_INET6)
                    if not inet or sock.type != socket.SOCK_STREAM:
                        continue
                    if endpoint(sock.getpeername()) not in self.peers:
                        continue
                    info = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, TCP_INFO_SIZE)
            except OSError:
                continue
            if len(info) < TCP_INFO_SIZE:
                return None
            acked, received = struct.unpack_from("=QQ", info, TCP_INFO_BYTES)
            total += acked + received
            connections += 1
        self.connections = connections
        # No connection, or none any more: its bytes are unknown.
        return total if connections else None


def endpoint(address: tuple[object, ...]) -> tuple[str, int]:
    """A socket address as an IP address and port, an IPv4-mapped IPv6 address as IPv4, as gRPC's
    dual-stack sockets report their peer."""
    ip = ipaddress.ip_address(str(address[0]).split("%")[0])
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return str(ip), int(str(address[1]))


class Timeline:
    """Messages counted in the consecutive intervals of the measured window [start, end)."""

    def __init__(self, start: float, end: float, bucket_ms: int) -> None:
        self.start: float = start
        self.end: float = end
        self.bucket_us: int = bucket_ms * 1000
        # The window is rounded to a microsecond first, so that --duration 0.3 does not gain or
        # lose a bucket against --timeline-ms 100.
        window_us = round((end - start) * 1e6)
        self.msgs: list[int] = [0] * -(-window_us // self.bucket_us)

    def add(self, at: float, msgs: int) -> None:
        """Counts msgs in the interval of the instant at, unless the window does not hold it."""
        if at < self.start or at >= self.end:
            return
        index = int((at - self.start) * 1e6) // self.bucket_us
        self.msgs[min(index, len(self.msgs) - 1)] += msgs


@dataclass
class WorkerResult:
    """What one worker measured; latencies in seconds."""

    latencies: list[float] = field(default_factory=list[float])
    msgs: int = 0
    errors: int = 0
    # The latencies above --slow-us.
    slow: int = 0
    timeline: Timeline | None = None
    first_error: BaseException | None = None


class WireSampler:
    """Samples the connections' byte total and the messages the workers delivered at the start
    and at the end of the measured window, so that the bytes are divided by the messages of the
    same interval. Whoever first sees a boundary pass takes its sample: the main task when its
    sleep ends, or a worker about to start an operation. A message counts as delivered once it
    has moved, by when its bytes have."""

    def __init__(self, counter: WireCounter | None, workers: int, start: float, end: float) -> None:
        self.counter: WireCounter | None = counter
        self.delivered: list[int] = [0] * workers
        self.start: float = start
        self.end: float = end
        self.at: list[tuple[int | None, int] | None] = [None, None]

    def observe(self, now: float) -> None:
        """Takes the sample of each boundary that has now passed, unless it is already taken."""
        if now < self.start:
            return
        if self.at[0] is None:
            self.at[0] = self.snapshot()
        if now >= self.end and self.at[1] is None:
            self.at[1] = self.snapshot()

    def snapshot(self) -> tuple[int | None, int]:
        wire = None if self.counter is None else self.counter.total()
        return wire, sum(self.delivered)

    def sample(self) -> tuple[int | None, int]:
        """The bytes and the messages between the two samples, once both are taken; the bytes
        are None where the connections' bytes cannot be counted."""
        begin, end = self.at
        if begin is None or end is None:
            return None, 0
        if begin[0] is None or end[0] is None:
            return None, end[1] - begin[1]
        return end[0] - begin[0], end[1] - begin[1]


class Moments:
    """Notes when each message of a worker's running operation moved: a server stream's response
    when it arrived, a client stream's request when the library took the next one after it. An
    operation that carries one message notes none, and its message moves when it finishes."""

    def __init__(self, sampler: WireSampler, worker: int, now: Callable[[], float]) -> None:
        self.sampler: WireSampler = sampler
        self.worker: int = worker
        self.now: Callable[[], float] = now
        self.times: list[float] = []

    def moved(self) -> None:
        # Delivered before the time is read, so that a message that moves in the window is
        # delivered before the end sample.
        self.sampler.delivered[self.worker] += 1
        self.times.append(self.now())


class Operation(Protocol):
    async def open(self) -> None: ...

    async def run(self, moments: Moments) -> int:
        """Runs one operation and returns how many messages it carried."""
        ...

    async def close(self) -> None: ...


def check_size(got: int, want: int) -> None:
    if got != want:
        raise BenchError(f"response message is {got} bytes, want {want}")


@dataclass
class UnaryOperation:
    transport: Transport
    payload: Payload

    async def open(self) -> None:
        pass

    async def run(self, moments: Moments) -> int:
        message = self.payload.next()
        response = await self.transport.unary(self.transport.request(message))
        check_size(len(response.message), len(message))
        return 1

    async def close(self) -> None:
        pass


@dataclass
class ServerStreamOperation:
    transport: Transport
    payload: Payload
    messages: int

    async def open(self) -> None:
        pass

    async def run(self, moments: Moments) -> int:
        message = self.payload.next()
        received = 0
        async for response in self.transport.server_stream(
            self.transport.request(message, self.messages)
        ):
            check_size(len(response.message), len(message))
            received += 1
            moments.moved()
        if received != self.messages:
            raise BenchError(f"received {received} responses, want {self.messages}")
        return received

    async def close(self) -> None:
        pass


@dataclass
class ClientStreamOperation:
    transport: Transport
    payload: Payload
    messages: int

    async def open(self) -> None:
        pass

    async def run(self, moments: Moments) -> int:
        sent = 0

        async def requests() -> AsyncIterator[object]:
            nonlocal sent
            for _ in range(self.messages):
                message = self.payload.next()
                sent += len(message)
                yield self.transport.request(message)
                # The library takes the next request once it has sent this one.
                moments.moved()

        response = await self.transport.client_stream(requests())
        check_size(len(response.message), sent)
        if response.index != self.messages:
            raise BenchError(f"server counted {response.index} requests, want {self.messages}")
        return self.messages

    async def close(self) -> None:
        pass


@dataclass
class BidiOperation:
    """Keeps one Bidi stream open for the whole run, reopening it only after an error. Both
    libraries take a bidirectional call's requests from an async iterator, which a queue feeds."""

    transport: Transport
    payload: Payload
    call: BidiCall | None = None
    requests: asyncio.Queue[object | None] | None = None
    # The index the next echo must carry.
    next: int = 0

    async def open(self) -> None:
        queue: asyncio.Queue[object | None] = asyncio.Queue()

        async def requests() -> AsyncIterator[object]:
            while (request := await queue.get()) is not None:
                yield request

        self.requests = queue
        self.call = self.transport.bidi(requests())
        self.next = 0

    async def reset(self) -> None:
        if self.requests is not None:
            self.requests.put_nowait(None)
        if self.call is not None:
            await self.call.cancel()
        self.call, self.requests = None, None

    async def run(self, moments: Moments) -> int:
        if self.call is None or self.requests is None:
            await self.open()
        assert self.call is not None and self.requests is not None
        message = self.payload.next()
        self.requests.put_nowait(self.transport.request(message))
        try:
            response = await self.call.receive()
            if response is None:
                raise BenchError("bidi stream ended")
            check_size(len(response.message), len(message))
            if response.index != self.next:
                raise BenchError(f"echo index {response.index}, want {self.next}")
        except BaseException:
            await self.reset()
            raise
        self.next += 1
        return 1

    async def close(self) -> None:
        await self.reset()


def new_operation(transport: Transport, config: Config, payload: Payload) -> Operation:
    match config.scenario:
        case "unary":
            return UnaryOperation(transport, payload)
        case "server-stream":
            return ServerStreamOperation(transport, payload, config.messages)
        case "client-stream":
            return ClientStreamOperation(transport, payload, config.messages)
        case _:
            return BidiOperation(transport, payload)


async def run_worker(
    operation: Operation,
    sampler: WireSampler,
    index: int,
    result: WorkerResult,
    slow_after: float,
    now: Callable[[], float] = time.perf_counter,
) -> None:
    """Runs operations back to back until the measured window ends, into `result`. An operation
    counts, and a failed one as an error, when it finishes inside the window, whenever it
    started; failures that end in the warmup are ignored. The messages of an operation that
    succeeds count when they moved inside the window, whenever it finished."""
    start, end = sampler.start, sampler.end
    moments = Moments(sampler, index, now)
    while True:
        op_start = now()
        sampler.observe(op_start)
        if op_start >= end:
            return
        moments.times.clear()
        error: Exception | None = None
        msgs = 0
        try:
            msgs = await operation.run(moments)
        except Exception as exc:
            error = exc
        if error is None and not moments.times:
            # Before op_end is read, so that an operation that ends in the window is delivered
            # before the end sample.
            sampler.delivered[index] += msgs
        op_end = now()
        in_window = start <= op_end < end
        if error is not None:
            if in_window:
                if result.errors == 0:
                    result.first_error = error
                result.errors += 1
            await asyncio.sleep(ERROR_BACKOFF)
            continue
        if in_window:
            latency = op_end - op_start
            result.latencies.append(latency)
            if slow_after > 0 and latency > slow_after:
                result.slow += 1
        if moments.times:
            for at in moments.times:
                if start <= at < end:
                    result.msgs += 1
                    if result.timeline is not None:
                        result.timeline.add(at, 1)
        elif in_window:
            result.msgs += msgs
            if result.timeline is not None:
                result.timeline.add(op_end, msgs)


def percentile(ordered: list[float], p: float) -> float:
    """The nearest-rank percentile of `ordered`, in microseconds."""
    if not ordered:
        return 0.0
    rank = max(math.ceil(p * len(ordered)) - 1, 0)
    return ordered[min(rank, len(ordered) - 1)] * 1e6


def summarize(
    config: Config,
    results: list[WorkerResult],
    wire: tuple[int | None, int],
    start_unix_us: int,
) -> dict[str, object]:
    """The JSON line of the run, from what the workers measured and the wire sample."""
    latencies = sorted(latency for result in results for latency in result.latencies)
    msgs = sum(result.msgs for result in results)
    errors = sum(result.errors for result in results)
    if not latencies and msgs == 0 and errors == 0:
        raise BenchError(STARVED)
    seconds = config.duration
    line: dict[str, object] = {
        "scenario": config.scenario,
        "transport": config.transport,
        "size": config.size,
        "metadata_size": config.metadata_size,
        "concurrency": config.concurrency,
        "duration_s": seconds,
        "ops": len(latencies),
        "msgs": msgs,
        "errors": errors,
        "ops_per_sec": len(latencies) / seconds,
        "msgs_per_sec": msgs / seconds,
        "bytes_per_sec": msgs / seconds * config.size,
    }
    if latencies:
        line["latency_us"] = {
            "p50": percentile(latencies, 0.50),
            "p90": percentile(latencies, 0.90),
            "p99": percentile(latencies, 0.99),
            "p999": percentile(latencies, 0.999),
        }
    wire_bytes, wire_msgs = wire
    # A sampler starved until the window had passed sees no message; the window's are then the
    # only count there is.
    if wire_msgs == 0:
        wire_msgs = msgs
    if wire_bytes is not None and wire_msgs > 0:
        line["wire_bytes_per_msg"] = wire_bytes / wire_msgs
    line["payload"] = config.payload
    line["compression"] = config.compression
    if config.slow_us > 0:
        line["slow"] = sum(result.slow for result in results)
    timelines = [result.timeline for result in results if result.timeline is not None]
    if timelines:
        line["timeline"] = {
            "start_unix_us": start_unix_us,
            "bucket_ms": config.timeline_ms,
            "msgs": [sum(counts) for counts in zip(*(t.msgs for t in timelines), strict=True)],
        }
    return line


def report_errors(results: list[WorkerResult]) -> None:
    """Prints the first failed call of every worker that had one, so the log of a run that
    reports errors says why."""
    for index, result in enumerate(results):
        if result.first_error is not None:
            print(
                f"worker {index}: {result.errors} call(s) failed, first: {result.first_error!r}",
                file=sys.stderr,
            )


async def run_bench(
    config: Config, dial: Callable[[Config], Awaitable[Transport]]
) -> dict[str, object]:
    """Connects with `dial`, runs the warmup and the measured window, and summarizes."""
    transport = await dial(config)
    operations: list[Operation] = []
    try:
        for index in range(config.concurrency):
            payload = new_payload(config.payload, config.size, index)
            operations.append(new_operation(transport, config, payload))
        for operation in operations:
            with contextlib.suppress(Exception):
                # An error here surfaces on the first operation, which opens again.
                await operation.open()

        now = time.perf_counter
        wall, anchor = time.time(), now()
        start = anchor + config.warmup
        end = start + config.duration
        sampler = WireSampler(WireCounter.of(config.addr), config.concurrency, start, end)
        results = [
            WorkerResult(
                timeline=None
                if config.timeline_ms == 0
                else Timeline(start, end, config.timeline_ms)
            )
            for _ in operations
        ]
        slow_after = config.slow_us / 1e6
        tasks = [
            asyncio.create_task(run_worker(operation, sampler, index, results[index], slow_after))
            for index, operation in enumerate(operations)
        ]
        await asyncio.sleep(max(0.0, start - now()))
        sampler.observe(now())
        await asyncio.sleep(max(0.0, end - now()))
        sampler.observe(now())
        _, pending = await asyncio.wait(tasks, timeout=max(0.0, end + DRAIN_GRACE - now()))
        for task in pending:
            _ = task.cancel()
        _ = await asyncio.gather(*pending, return_exceptions=True)
        for task in tasks:
            if not task.cancelled() and (failure := task.exception()) is not None:
                raise failure
        report_errors(results)
        counter = sampler.counter
        if counter is not None and counter.connections > 1:
            print(f"the workers used {counter.connections} connections", file=sys.stderr)
        start_unix_us = round((wall + config.warmup) * 1e6)
        return summarize(config, results, sampler.sample(), start_unix_us)
    finally:
        for operation in operations:
            with contextlib.suppress(Exception):
                await operation.close()
        await transport.close()
