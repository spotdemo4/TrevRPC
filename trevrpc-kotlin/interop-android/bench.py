#!/usr/bin/env python3
"""The load benchmark's Android client: runs one cell from a phone or emulator over Cronet.

    trevrpc-bench-android install
    trevrpc-bench-android emulator --ca <cert.pem> --work-dir DIR --output DIR [--system-image ID]
    trevrpc-bench-android bench --addr <host:port> [--tcp-addr <host:port>] --ca <cert.pem>
                                [--server-name HOST] --transport quic|tcp --scenario <name>
                                [--size BYTES] [--concurrency N] [--duration SECONDS]
                                [--warmup SECONDS] [--messages N] [--rate N] [--pause SECONDS]
                                [--metadata-size BYTES] [--metadata-scope call|connection]
                                [--validation none|standard|cel] [--client-validation off|on]
                                [--slow-us MICROSECONDS] [--timeline-ms MILLISECONDS]

It follows the client contract of bench/README.md, so `bench/run.py --client android=...` runs it:
it installs the interop app and its test APK on the device adb reaches (`ANDROID_SERIAL` picks one
of several) unless the same APKs are already there, runs the instrumented `BenchTest` with the
cell's arguments, and prints the result line it reports. `install` only installs them, which
takes a while over USB the first time, so that no cell's deadline has to cover it.
`--transport quic` calls over HTTP/3 and `tcp` over HTTP/2 with Cronet's QUIC off, and the
result names them `http3` and `http2`.

Cronet trusts what the device trusts, which is why `--ca` is accepted but not used: the server
needs a certificate the device trusts without root, such as one from ACME on a public host, and the
client connects to `https://<server-name>:<port>`, so `--addr` must name the same host. The client
runs the scenarios unary, server-stream, client-stream, bidi, paced, burst-stream,
validation-unary and validation-client-stream (unreliable-paced would be paced again: Cronet has no
datagrams; the live scenarios measure message streams, which it has none of), one connection,
the repeat payload and no compression, and refuses other cells with exit status 2. It reports no
`wire_bytes_per_msg`: Cronet exposes no connection byte counts. With `--client-validation on`, the
validation scenarios check each request against its rules with protovalidate-javalite before
sending it, as an app with client-side validation does.

`emulator` boots an emulator for bench/run.py --android-emulator, inside the runner's network
namespace, so that the client runs over the emulated link: it trusts `--ca` (which takes root and
two reboots), installs the APKs, prints `{"env": {NAME: VALUE, ...}}` and runs until its stdin
reaches EOF, then shuts the emulator down. The runner runs this client with that environment:
adb's `ANDROID_ADB_SERVER_PORT` and `ANDROID_SERIAL`, which name the emulator, and HOST_VARIABLE,
the emulator's alias for its host's loopback, which the client then dials in place of the
address's host, without checking it against `--server-name`: the certificate must be valid for
the alias. It needs the emulator SDK and KVM, which `trevrpc-kotlin.benchAndroidEmulator` brings.

When the cell fails, the last line of stderr says why, as for every bench client: `could not
connect` when the server did not answer, or not over the transport asked for, and `no operation
completed` when no operation finished in the window.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import shutil
import signal
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import cast

# Modules next to this script, which -I leaves off the path; appended so they never shadow the
# standard library.
sys.path.append(str(Path(__file__).resolve().parent))

from run import (
    DEFAULT_SYSTEM_IMAGE,
    EMULATOR_HOST,
    EMULATOR_TOOLS,
    TEST_PACKAGE,
    Emulator,
    Outcomes,
    RunnerError,
    collect_logcat,
    instrument,
    parse_instrumentation,
    probe,
    require_commands,
    require_free_space,
    run_checked,
)

APP_PACKAGE = "zip.trev.trevrpc.interop.android"
BENCH_CLASS = "zip.trev.trevrpc.interop.BenchTest"
# The status key under which BenchTest reports the result line.
RESULT_KEY = "trevrpc-bench"
# Every scenario of the contract, so that the ones the client does not run are refused by name.
CONTRACT_SCENARIOS = (
    "unary",
    "server-stream",
    "client-stream",
    "bidi",
    "unreliable-server-stream",
    "unreliable-client-stream",
    "paced",
    "unreliable-paced",
    "burst-stream",
    "validation-unary",
    "validation-client-stream",
    "live",
    "live-droppable",
    "live-video",
    "live-video-layers",
    "live-video-urgent",
)
SCENARIOS = (
    "unary",
    "server-stream",
    "client-stream",
    "bidi",
    "paced",
    "burst-stream",
    "validation-unary",
    "validation-client-stream",
)
# The scenarios that call ValidationBench, with the rule set of --validation.
VALIDATION_SCENARIOS = ("validation-unary", "validation-client-stream")
VALIDATIONS = ("none", "standard", "cel")
CLIENT_VALIDATIONS = ("off", "on")
# The longest --pause, as the client takes it: a day, far longer than any window.
MAX_PAUSE = 86400.0
# Cronet's protocol for each of the contract's transports.
TRANSPORTS = {"quic": "http3", "tcp": "http2"}
# Where the digests of the installed APKs are kept on the device, so that a run installs them only
# when they changed.
INSTALLED = "/data/local/tmp/trevrpc-bench-apks"
INSTALL_TIMEOUT = 180
# How long the instrumentation may take on top of the warmup and the window: starting the test
# process and Cronet, connecting, the 10 s the last operations get to finish, and closing.
INSTRUMENTATION_SLACK = 40
# The prefix of the reason of a failure that BenchTest checked for, which the reason leaves out.
BENCH_EXCEPTION = "zip.trev.trevrpc.interop.bench.BenchException: "
MAX_METADATA_SIZE = 8 * 1024
# The host at which the device reaches the address's host, which the client dials in its place.
HOST_VARIABLE = "TREVRPC_BENCH_ANDROID_HOST"


def note(message: str) -> None:
    print(f"trevrpc-bench-android: {message}", file=sys.stderr, flush=True)


class Refused(Exception):
    """A cell the client does not run, or arguments that make none."""


@dataclass(frozen=True)
class Cell:
    """What `am instrument` passes BenchTest: the server's host and port, and the cell."""

    host: str
    port: int
    transport: str
    scenario: str
    size: int
    concurrency: int
    messages: int
    rate: float
    pause: float
    duration: float
    warmup: float
    metadata_size: int
    metadata_scope: str
    slow_us: int
    timeline_ms: int
    validation: str = "none"
    client_validation: str = "off"

    def arguments(self) -> list[str]:
        """The `am instrument -e` arguments of BenchTest."""
        values = {
            "class": BENCH_CLASS,
            "host": self.host,
            "port": str(self.port),
            "transport": self.transport,
            "scenario": self.scenario,
            "size": str(self.size),
            "concurrency": str(self.concurrency),
            "messages": str(self.messages),
            "rate": f"{self.rate:g}",
            "pause": repr(self.pause),
            "duration": f"{self.duration:g}",
            "warmup": f"{self.warmup:g}",
            "metadata-size": str(self.metadata_size),
            "metadata-scope": self.metadata_scope,
            "slow-us": str(self.slow_us),
            "timeline-ms": str(self.timeline_ms),
            "validation": self.validation,
            "client-validation": self.client_validation,
        }
        return [argument for name, value in values.items() for argument in ("-e", name, value)]

    @property
    def timeout(self) -> float:
        return self.warmup + self.duration + INSTRUMENTATION_SLACK


def split_address(address: str) -> tuple[str, int]:
    """The host and port of HOST:PORT, or [IPV6]:PORT."""
    host, colon, port = address.rpartition(":")
    if not colon or not host or not port.isdigit() or not 1 <= int(port) <= 65535:
        raise Refused(f"expected HOST:PORT, got {address!r}")
    return host.removeprefix("[").removesuffix("]"), int(port)


def cell(args: argparse.Namespace) -> Cell:
    """The cell the arguments describe; raises Refused for one the client does not run."""
    if args.scenario not in SCENARIOS:
        raise Refused(f"the Android client does not run the {args.scenario} scenario")
    for flag, value, supported in (
        ("--connections", args.connections, 1),
        ("--payload", args.payload, "repeat"),
        ("--compression", args.compression, "none"),
    ):
        if value != supported:
            raise Refused(f"the Android client runs {flag} {supported} only")
    if args.dictionary is not None:
        raise Refused("the Android client does not compress, so it takes no --dictionary")
    host, port = split_address(
        args.tcp_addr if args.transport == "tcp" and args.tcp_addr else args.addr
    )
    if alias := os.environ.get(HOST_VARIABLE):
        host = alias
    elif args.server_name is not None and args.server_name != host:
        raise Refused(
            f"the Android client connects to the server name, so the address must name it: "
            f"--server-name {args.server_name}, address host {host}"
        )
    checks = (
        (args.size >= 0, "--size must not be negative"),
        (0 <= args.metadata_size <= MAX_METADATA_SIZE,
         f"--metadata-size must be between 0 and {MAX_METADATA_SIZE}"),
        (args.concurrency >= 1, "--concurrency must be at least 1"),
        (args.messages >= 1, "--messages must be at least 1"),
        (args.rate > 0 and math.isfinite(args.rate), "--rate must be positive"),
        (0 <= args.pause <= MAX_PAUSE, f"--pause must be between 0 and {MAX_PAUSE:g}"),
        (args.duration > 0 and math.isfinite(args.duration), "--duration must be positive"),
        (args.warmup >= 0 and math.isfinite(args.warmup), "--warmup must not be negative"),
        (args.slow_us >= 0, "--slow-us must not be negative"),
        (args.timeline_ms >= 0, "--timeline-ms must not be negative"),
        (args.scenario in VALIDATION_SCENARIOS or args.validation == "none",
         "--validation applies to the validation scenarios only"),
        (args.scenario in VALIDATION_SCENARIOS or args.client_validation == "off",
         "--client-validation applies to the validation scenarios only"),
    )  # fmt: skip
    for holds, problem in checks:
        if not holds:
            raise Refused(problem)
    return Cell(
        host=host,
        port=port,
        transport=TRANSPORTS[args.transport],
        scenario=args.scenario,
        size=args.size,
        concurrency=args.concurrency,
        messages=args.messages,
        rate=args.rate,
        pause=args.pause,
        duration=args.duration,
        warmup=args.warmup,
        metadata_size=args.metadata_size,
        metadata_scope=args.metadata_scope,
        slow_us=args.slow_us,
        timeline_ms=args.timeline_ms,
        validation=args.validation,
        client_validation=args.client_validation,
    )


def digest(*files: Path) -> str:
    """The SHA-256 digests of the files, one after the other."""
    return " ".join(hashlib.sha256(file.read_bytes()).hexdigest() for file in files)


def ensure_installed(
    adb: list[str], app_apk: Path, test_apk: Path, env: dict[str, str] | None = None
) -> None:
    """Installs the APKs unless the device already has these two, which INSTALLED records. ADB
    runs with `env`, by default this process's environment."""
    state = probe([*adb, "get-state"], env)
    if state != "device":
        devices = probe([*adb, "devices"], env) or "adb devices failed"
        raise RunnerError(f"no device for adb to use (set ANDROID_SERIAL to pick one):\n{devices}")
    wanted = digest(app_apk, test_apk)
    installed = all(
        (probe([*adb, "shell", "pm", "path", package], env) or "").startswith("package:")
        for package in (APP_PACKAGE, TEST_PACKAGE)
    )
    if installed and probe([*adb, "shell", "cat", INSTALLED], env) == wanted:
        return
    note("installing the interop app and its test APK")
    for apk in (app_apk, test_apk):
        _ = run_checked([*adb, "install", "-r", str(apk)], timeout=INSTALL_TIMEOUT, env=env)
    _ = run_checked([*adb, "shell", f"echo '{wanted}' > {INSTALLED}"], env=env)


def _stop(signal_number: int, _frame: object) -> None:
    """Turns a signal to stop into an exception, so the emulator still shuts down."""
    raise SystemExit(128 + signal_number)


def run_emulator(args: argparse.Namespace) -> int:
    """The `emulator` subcommand: boots an emulator that trusts `--ca`, installs the APKs,
    prints the environment that names it, and runs until stdin reaches EOF."""
    for signal_number in (signal.SIGTERM, signal.SIGQUIT, signal.SIGHUP):
        _ = signal.signal(signal_number, _stop)
    work_dir, output = cast(Path, args.work_dir), cast(Path, args.output)
    emulator: Emulator | None = None
    try:
        require_commands(*EMULATOR_TOOLS)
        work_dir.mkdir(parents=True, exist_ok=True)
        output.mkdir(parents=True, exist_ok=True)
        require_free_space(work_dir)
        emulator = Emulator(work_dir, output, cast(str, args.system_image))
        emulator.prepare(cast(Path, args.ca), work_dir)
        ensure_installed(
            emulator.adb_command(),
            cast(Path, args.app_apk),
            cast(Path, args.test_apk),
            emulator.env,
        )
        env = {
            "ANDROID_ADB_SERVER_PORT": emulator.env["ANDROID_ADB_SERVER_PORT"],
            "ANDROID_SERIAL": str(emulator.serial),
            HOST_VARIABLE: EMULATOR_HOST,
        }
        print(json.dumps({"env": env}), flush=True)
        _ = sys.stdin.read()
        return 0
    except RunnerError as error:
        print(f"trevrpc-bench-android: {error}", file=sys.stderr)
        return 1
    finally:
        if emulator is not None:
            if emulator.process.poll() is None:
                collect_logcat(emulator, output)
            emulator.shutdown()


def outcome(text: str) -> tuple[str | None, str | None]:
    """The result line in BenchTest's output, or why there is none."""
    outcomes: Outcomes = parse_instrumentation(text)
    result = outcomes.reports.get(RESULT_KEY)
    if outcomes.passed and result is not None:
        return result, None
    reasons = [reason for reason in outcomes.scenarios.values() if reason is not None]
    reasons += outcomes.problems
    if not reasons:
        reasons = ["BenchTest passed without reporting a result"]
    return None, "; ".join(reason.removeprefix(BENCH_EXCEPTION) for reason in reasons)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="trevrpc-bench-android",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    _ = parser.add_argument("--app-apk", type=Path, required=True)
    _ = parser.add_argument("--test-apk", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    _ = commands.add_parser("install", help="install the APKs unless the device has them")
    emulator = commands.add_parser(
        "emulator", help="boot an emulator for bench/run.py --android-emulator"
    )
    _ = emulator.add_argument("--ca", type=Path, required=True, help="the CA it trusts")
    _ = emulator.add_argument(
        "--work-dir", type=Path, required=True, help="scratch directory for the AVD (6 GiB)"
    )
    _ = emulator.add_argument("--output", type=Path, required=True, help="for the emulator's logs")
    _ = emulator.add_argument("--system-image", default=DEFAULT_SYSTEM_IMAGE)
    bench = commands.add_parser("bench", help="run one load-benchmark cell against a server")
    _ = bench.add_argument("--addr", required=True)
    _ = bench.add_argument("--tcp-addr")
    _ = bench.add_argument("--ca", required=True, help="accepted for the contract; not used")
    _ = bench.add_argument("--server-name", help="default: the host of the address")
    _ = bench.add_argument("--transport", choices=TRANSPORTS, required=True)
    _ = bench.add_argument("--scenario", choices=CONTRACT_SCENARIOS, required=True)
    _ = bench.add_argument("--size", type=int, default=64)
    _ = bench.add_argument("--concurrency", type=int, default=1)
    _ = bench.add_argument("--connections", type=int, default=1)
    _ = bench.add_argument("--duration", type=float, default=5.0)
    _ = bench.add_argument("--warmup", type=float, default=1.0)
    _ = bench.add_argument("--messages", type=int, default=100)
    _ = bench.add_argument("--rate", type=float, default=100.0)
    _ = bench.add_argument("--pause", type=float, default=1.0)
    _ = bench.add_argument("--metadata-size", type=int, default=0)
    _ = bench.add_argument("--metadata-scope", choices=("call", "connection"), default="call")
    _ = bench.add_argument("--payload", choices=("repeat", "records"), default="repeat")
    _ = bench.add_argument("--compression", default="none")
    _ = bench.add_argument("--dictionary")
    _ = bench.add_argument("--validation", choices=VALIDATIONS, default="none")
    _ = bench.add_argument("--client-validation", choices=CLIENT_VALIDATIONS, default="off")
    _ = bench.add_argument("--slow-us", type=int, default=0)
    _ = bench.add_argument("--timeline-ms", type=int, default=0)
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    if args.command == "emulator":
        return run_emulator(args)
    try:
        bench = None if args.command == "install" else cell(args)
    except Refused as error:
        print(f"trevrpc-bench-android: {error}", file=sys.stderr)
        return 2
    try:
        if shutil.which("adb") is None:
            raise RunnerError("required command not found: adb")
        adb = ["adb"]
        ensure_installed(adb, cast(Path, args.app_apk), cast(Path, args.test_apk))
        if bench is None:
            return 0
        text = instrument(adb, bench.arguments(), bench.timeout)
    except RunnerError as error:
        print(f"trevrpc-bench-android: {error}", file=sys.stderr)
        return 1
    result, reason = outcome(text)
    if result is None:
        # The whole output first, which keeps the stack, then why on the last line.
        print(text.rstrip(), file=sys.stderr)
        print(f"trevrpc-bench-android: {reason}", file=sys.stderr)
        return 1
    print(result, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
