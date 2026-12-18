"""Shared helpers for interop/run.py, bench/run.py, and the Android interop runner.

They generate a throwaway certificate, run interop-style servers (see interop/README.md), and run
commands under a deadline in their own process group, so a command that hangs is stopped along
with any processes it started.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import queue
import shlex
import signal
import ssl
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import IO, cast

# Default flags a package wrapper sets for its runner; see parse_with_defaults.
DEFAULTS_VARIABLE = "TREVRPC_RUNNER_DEFAULTS"
SERVER_TIMEOUT = 30
SHUTDOWN_TIMEOUT = 10
KILL_GRACE = 5
# How long a server that did not exit, or a command past its deadline, gets after SIGQUIT to print
# its state. A Go program prints the stack of every goroutine and exits.
DUMP_GRACE = 5
# How often a group past its deadline is checked for processes that are left.
GROUP_POLL = 0.05
# How many lines from the end of a server's log a server that did not stop cleanly prints.
SERVER_LOG_LINES = 2000


class RunnerError(RuntimeError):
    """An infrastructure failure that stops the whole run."""


# --- arguments -------------------------------------------------------------------------------


@dataclass(frozen=True)
class NamedCommand:
    """A `NAME=CMD` argument; CMD is split like a shell command line."""

    name: str
    command: list[str]


def command_line(value: str) -> list[str]:
    """Parses a command that may carry arguments, as an argparse type."""
    try:
        command = shlex.split(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"cannot parse command {value!r}: {error}") from error
    if not command:
        raise argparse.ArgumentTypeError("empty command")
    return command


def named_command(value: str) -> NamedCommand:
    """Parses a `NAME=CMD` argument, as an argparse type."""
    name, separator, command = value.partition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError(f"expected NAME=CMD, got {value!r}")
    return NamedCommand(name, command_line(command))


def comma_list(value: str) -> list[str]:
    """Parses a comma-separated list, as an argparse type."""
    return [item for item in value.split(",") if item]


def parse_with_defaults(
    parser: argparse.ArgumentParser, argv: list[str], matrix: tuple[str, ...]
) -> argparse.Namespace:
    """Parses argv, falling back to the packaged matrix when no matrix option was given.

    A package wrapper puts the default flags, such as the packaged servers and clients, in
    TREVRPC_RUNNER_DEFAULTS. They apply only when none of the `matrix` options (argparse dests)
    is on the command line, so an explicit matrix replaces the defaults instead of adding to them.
    """
    defaults = os.environ.pop(DEFAULTS_VARIABLE, "")
    args = parser.parse_args(argv)
    if defaults and not any(getattr(args, name) for name in matrix):
        try:
            default_argv = shlex.split(defaults)
        except ValueError as error:
            parser.error(f"cannot parse {DEFAULTS_VARIABLE}: {error}")
        args = parser.parse_args([*default_argv, *argv])
    return args


# --- processes -------------------------------------------------------------------------------


def signal_group(pgid: int, signal_number: int) -> None:
    """Sends a signal to a process group, if any process of it is left that the runner may signal.

    The ones it may not are processes of another user, such as what `sudo` runs as root. Only
    `sudo` itself can pass a signal on to them, so a group is terminated before it is killed:
    SIGKILL ends `sudo` without passing anything on, and leaves its command running.
    """
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pgid, signal_number)


def stop_group(
    process: subprocess.Popen[str] | subprocess.Popen[bytes], grace: float = KILL_GRACE
) -> None:
    """Terminates a running process's group, then kills it after `grace` seconds."""
    for signal_number, timeout in ((signal.SIGTERM, grace), (signal.SIGKILL, None)):
        if process.poll() is not None:
            return
        signal_group(process.pid, signal_number)
        with contextlib.suppress(subprocess.TimeoutExpired):
            _ = process.wait(timeout=timeout)


@dataclass(frozen=True)
class Completed:
    """A finished command: its exit status, or None if its deadline passed, and its stdout."""

    returncode: int | None
    stdout: str


def run_with_deadline(
    command: list[str],
    timeout: float,
    *,
    stdout: IO[str] | int | None = None,
    stderr: IO[str] | int | None = None,
    env: dict[str, str] | None = None,
) -> Completed:
    """Runs a command in a new process group and stops the group when the deadline passes,
    after sending the command SIGQUIT and giving it DUMP_GRACE to exit: a Go program prints every
    goroutine's stack to its stderr, which so says where it hung. The group then gets SIGTERM,
    and SIGKILL if any process of it is still left KILL_GRACE later.

    stdout is captured only when it is subprocess.PIPE, and is what the command wrote before it
    was stopped if it was. `env` replaces the environment.
    """
    try:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=stderr,
            text=True,
            start_new_session=True,
            env=env,
        )
    except OSError as error:
        raise RunnerError(f"could not run {shlex.join(command)}: {error}") from error
    with process:
        try:
            ended, output = _read_for(process, timeout)
            if ended:
                return Completed(process.returncode, output)
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(process.pid, signal.SIGQUIT)
            # Reading on, so that a command writing to a captured stdout cannot block on it.
            ended, output = _read_for(process, DUMP_GRACE)
            # Whether or not the command exited on SIGQUIT, what it started may still run, which
            # stop_group would leave behind once the command has exited.
            signal_group(process.pid, signal.SIGTERM)
            deadline = time.monotonic() + KILL_GRACE
            while (remaining := deadline - time.monotonic()) > 0:
                if not ended:
                    ended, output = _read_for(process, min(GROUP_POLL, remaining))
                elif _group_alive(process.pid):
                    time.sleep(min(GROUP_POLL, remaining))
                else:
                    break
            signal_group(process.pid, signal.SIGKILL)
            if not ended:
                _, output = _read_for(process, GROUP_POLL)
            return Completed(None, output)
        finally:
            stop_group(process)


def _read_for(process: subprocess.Popen[str], timeout: float) -> tuple[bool, str]:
    """Waits up to `timeout` seconds for a process to exit and its captured stdout to end.

    Returns whether both happened and what the process has written so far: communicate keeps what
    it read across calls that time out, and hands it to TimeoutExpired as bytes.
    """
    try:
        output, _ = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        partial = cast(bytes | str | None, error.output)
        if isinstance(partial, bytes):
            return False, partial.decode(errors="replace")
        return False, partial or ""
    return True, output or ""


def _group_alive(pgid: int) -> bool:
    """Whether any process of a group is left, counting the ones the runner may not signal."""
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def run_checked(
    command: list[str],
    *,
    timeout: float = 60,
    input_text: str | None = None,
    env: dict[str, str] | None = None,
) -> str:
    """Runs a command to completion and returns its stdout, raising RunnerError on failure."""
    try:
        result = subprocess.run(
            command,
            input=input_text,
            text=True,
            capture_output=True,
            timeout=timeout,
            env=env,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        raise RunnerError(f"timed out after {timeout}s: {shlex.join(command)}") from error
    except OSError as error:
        raise RunnerError(f"could not run {shlex.join(command)}: {error}") from error
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip()
        raise RunnerError(f"exited {result.returncode}: {shlex.join(command)}\n{detail}")
    return result.stdout


# How many lines of a failed cell's log the closing summary repeats.
FAILURE_LINES = 20


@dataclass(frozen=True)
class Failure:
    """A failed cell, or a server that did not stop cleanly, with the lines that say why."""

    name: str
    details: list[str]


def failure_details(log: str, limit: int = FAILURE_LINES) -> list[str]:
    """The last `limit` lines of a failed cell's log that are not passing or skipped interop
    scenarios: its `fail` lines, browser errors, timeouts, and anything a crashing client
    printed."""
    lines = [
        line for line in log.splitlines() if line.strip() and not line.startswith(("ok ", "skip "))
    ]
    return lines[-limit:]


def failure_summary(failures: list[Failure]) -> str:
    """The closing report of failed cells and why each failed. It comes last, so it survives a
    log truncated to its final lines, as CI and Nix print them."""
    lines: list[str] = []
    for failure in failures:
        lines.append(f"failed: {failure.name}")
        lines += [f"    {detail}" for detail in failure.details]
    return "\n".join(lines)


# --- scenario exemptions ---------------------------------------------------------------------


@dataclass(frozen=True)
class ScenarioExemption:
    """A scenario that one runtime may skip without `--may-skip`, because it cannot run it yet: as
    a server, as a client, or as either when `role` is None. It exempts nothing else: any other
    skip, and the same skip by another runtime or in the other role, still fails the run. Runs
    report every exempt skip, so none passes silently."""

    runtime: str
    scenario: str
    reason: str
    role: str | None = None

    @property
    def who(self) -> str:
        """The runtime the exemption covers, and in which role, such as `erlang servers`."""
        return f"{self.runtime} {self.role}s" if self.role is not None else self.runtime

    def covers(self, client: str | None, server: str | None) -> bool:
        """Whether the exemption covers a cell with this client and server."""
        if self.role == "client":
            return client == self.runtime
        if self.role == "server":
            return server == self.runtime
        return self.runtime in (client, server)


# The scenarios runtimes may skip. Delete an entry once its runtime runs the scenario, and the
# skip fails again.
SCENARIO_EXEMPTIONS = (
    ScenarioExemption(
        "erlang",
        "editions",
        "gpb cannot represent editions files, so the Erlang runtime cannot generate code for "
        "EditionsEcho: its server leaves the scenario out of its readiness line and its client "
        "skips it (#1111)",
    ),
    ScenarioExemption(
        "erlang",
        "early-data",
        "erlang_quic 3.4.0 servers drop a 0-RTT datagram that arrives right behind the "
        "connection's Initial, so an early call can reach the server only after the handshake: "
        "the Erlang server leaves the scenario out of its readiness line until a release fixes "
        "it (#1181), which also skips its QMux, fallback and browser cells, where the call "
        "would report no early data and pass; the Erlang client runs it",
        role="server",
    ),
)


def scenario_exemption(
    scenario: str, client: str | None = None, server: str | None = None
) -> ScenarioExemption | None:
    """The exemption that lets a cell with this client and server, either of which may be
    unknown, skip SCENARIO."""
    for exemption in SCENARIO_EXEMPTIONS:
        if exemption.scenario == scenario and exemption.covers(client, server):
            return exemption
    return None


# --- compression -----------------------------------------------------------------------------

# The golden vector holding the interop dictionary, which every interop server and compressing
# client holds for the Echo messages.
DICTIONARY_ENTRY = "dict.d1.dictionary = "


def write_vectors_dictionary(vectors: str, origin: str, directory: Path) -> Path:
    """Writes the interop dictionary from the text of the compression golden vectors, read from
    ORIGIN, to DIRECTORY and returns its path."""
    for line in vectors.splitlines():
        if line.startswith(DICTIONARY_ENTRY):
            path = directory / "interop.dict"
            _ = path.write_bytes(bytes.fromhex(line.removeprefix(DICTIONARY_ENTRY)))
            return path
    raise RunnerError(f"{origin} has no {DICTIONARY_ENTRY.strip(' =')}")


# --- certificates ----------------------------------------------------------------------------


@dataclass(frozen=True)
class Certificate:
    """A server certificate and its key, and the CA that issued it, which clients trust."""

    cert: Path
    key: Path
    ca: Path

    def der(self) -> bytes:
        """The server certificate, DER-encoded."""
        return ssl.PEM_cert_to_DER_cert(self.cert.read_text(encoding="ascii"))

    def ca_der(self) -> bytes:
        """The CA certificate, DER-encoded."""
        return ssl.PEM_cert_to_DER_cert(self.ca.read_text(encoding="ascii"))


def generate_certificate(directory: Path, addresses: tuple[str, ...] = ()) -> Certificate:
    """Writes an ECDSA P-256 CA and a server certificate it issues for localhost, 127.0.0.1 and
    `addresses`, such as an Android emulator's alias for the host, both valid 10 days.

    Clients trust the CA rather than the server certificate itself: rustls rejects a CA
    certificate as a server's identity, and swift-certificates rejects a self-signed certificate
    that is not a CA as a trust root."""
    directory.mkdir(parents=True, exist_ok=True)
    certificate = Certificate(directory / "cert.pem", directory / "key.pem", directory / "ca.pem")
    ca_key, request, extensions = (
        directory / "ca.key",
        directory / "cert.csr",
        directory / "cert.ext",
    )
    names = ",".join(["DNS:localhost", "IP:127.0.0.1", *(f"IP:{address}" for address in addresses)])
    lines = [
        f"subjectAltName={names}",
        "basicConstraints=critical,CA:FALSE",
        "keyUsage=critical,digitalSignature",
        "extendedKeyUsage=serverAuth",
    ]
    _ = extensions.write_text("\n".join(lines) + "\n", encoding="utf-8")
    curve = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
    _ = run_checked(
        [
            "openssl", "req", "-x509", *curve, "-days", "10", "-subj", "/CN=TrevRPC interop CA",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout", str(ca_key), "-out", str(certificate.ca),
        ]
    )  # fmt: skip
    _ = run_checked(
        [
            "openssl", "req", "-new", *curve, "-subj", "/CN=localhost",
            "-keyout", str(certificate.key), "-out", str(request),
        ]
    )  # fmt: skip
    _ = run_checked(
        [
            "openssl", "x509", "-req", "-in", str(request), "-days", "10",
            "-CA", str(certificate.ca), "-CAkey", str(ca_key), "-CAcreateserial",
            "-extfile", str(extensions), "-out", str(certificate.cert),
        ]
    )  # fmt: skip
    return certificate


# --- servers ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class Readiness:
    """What a server's readiness line reports: the ports of the transports it serves, and the
    scenarios it supports, or None when it supports every scenario."""

    ports: dict[str, int]
    scenarios: list[str] | None


def parse_readiness(line: str) -> Readiness:
    """Parses a server's readiness line, such as `{"native":N,"qmux":N,...}`. A server that
    serves only some transports leaves the others' ports out, and one that supports only some
    scenarios lists them under `scenarios`."""
    try:
        value = cast(object, json.loads(line))
    except json.JSONDecodeError as error:
        raise RunnerError(f"server readiness line is not JSON: {line!r}") from error
    if not isinstance(value, dict):
        raise RunnerError(f"server readiness line is not a JSON object of ports: {line!r}")
    fields = dict(cast(dict[str, object], value))
    scenarios: list[str] | None = None
    if "scenarios" in fields:
        listed = fields.pop("scenarios")
        if not isinstance(listed, list) or not all(
            isinstance(name, str) and name for name in cast(list[object], listed)
        ):
            raise RunnerError(f"server readiness line has invalid scenarios: {line!r}")
        scenarios = cast(list[str], listed)
    if not fields:
        raise RunnerError(f"server readiness line reports no port: {line!r}")
    ports: dict[str, int] = {}
    for name, port in fields.items():
        if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
            raise RunnerError(f"server readiness line has an invalid {name!r} port: {line!r}")
        ports[name] = port
    return Readiness(ports, scenarios)


class Service:
    """A running command that prints one JSON line once it is ready and runs until its stdin
    reaches EOF, such as an interop server. Its stderr lands in `log`, and `line` is what it
    printed."""

    kind: str
    name: str
    log: Path
    line: str
    process: subprocess.Popen[str]

    def __init__(
        self,
        kind: str,
        name: str,
        argv: list[str],
        log: Path,
        timeout: float,
        reports: str = "that it is ready",
    ) -> None:
        """Starts ARGV and waits up to TIMEOUT seconds for its line; `reports` says what the line
        reports, for the error when it does not come."""
        self.kind = kind
        self.name = name
        self.log = log
        with self.log.open("w", encoding="utf-8") as stderr:
            try:
                self.process = subprocess.Popen(
                    argv,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=stderr,
                    text=True,
                    start_new_session=True,
                )
            except OSError as error:
                raise RunnerError(f"could not start {kind} {shlex.join(argv)}: {error}") from error
        # A thread reads the line, then drains stdout so the command never blocks on it.
        lines: queue.Queue[str] = queue.Queue()
        stdout = cast(IO[str], self.process.stdout)
        threading.Thread(target=_drain, args=(stdout, lines), daemon=True).start()
        try:
            try:
                line = lines.get(timeout=timeout).strip()
            except queue.Empty:
                raise RunnerError(
                    f"{kind} {name} did not report {reports} within {timeout:g}s" + self._log_tail()
                ) from None
            if not line:
                status = self.process.wait(timeout=timeout)
                raise RunnerError(
                    f"{kind} {name} exited with {status} before reporting {reports}"
                    + self._log_tail()
                )
        except BaseException:
            _ = self.stop()
            raise
        self.line = line

    def stop(self, timeout: float | None = None) -> str | None:
        """Closes stdin and waits for the command to exit, by default for SHUTDOWN_TIMEOUT.
        After that, it sends SIGQUIT, on which a Go server logs every goroutine's stack, and
        kills the command DUMP_GRACE later.

        Returns a description of the problem unless the command exited cleanly by itself.
        """
        timeout = SHUTDOWN_TIMEOUT if timeout is None else timeout
        if self.process.stdin is not None:
            with contextlib.suppress(OSError):
                self.process.stdin.close()
        problem = None
        try:
            status = self.process.wait(timeout=timeout)
            if status != 0:
                problem = f"{self.kind} {self.name} exited with {status}; see {self.log}"
        except subprocess.TimeoutExpired:
            problem = (
                f"{self.kind} {self.name} did not exit within {timeout:g}s; "
                "sent SIGQUIT and killed it"
            )
            with contextlib.suppress(ProcessLookupError):
                os.kill(self.process.pid, signal.SIGQUIT)
            with contextlib.suppress(subprocess.TimeoutExpired):
                _ = self.process.wait(timeout=DUMP_GRACE)
            stop_group(self.process, grace=0)
        return problem

    def log_size(self) -> int:
        """How many bytes the command has logged so far, for log_since."""
        try:
            return self.log.stat().st_size
        except OSError:
            return 0

    def log_since(self, offset: int) -> list[str]:
        """The non-empty lines the command logged after log_size returned OFFSET."""
        try:
            with self.log.open("rb") as log:
                _ = log.seek(offset)
                text = log.read().decode("utf-8", errors="replace")
        except OSError:
            return []
        return [line for line in text.splitlines() if line.strip()]

    def _log_tail(self) -> str:
        lines = self.log.read_text(encoding="utf-8", errors="replace").splitlines()
        return "; log:\n" + "\n".join(lines[-40:]) if lines else ""


class Server(Service):
    """A running `CMD server --cert --key ARG...`, which prints its ports as one JSON line and
    runs until its stdin reaches EOF.

    Its ports land in OUT/server-NAME.ports and its stderr in OUT/server-NAME.log.
    """

    ports: dict[str, int]
    # The scenarios the server supports, or None for every scenario.
    scenarios: list[str] | None

    def __init__(
        self,
        name: str,
        command: list[str],
        certificate: Certificate,
        out: Path,
        arguments: list[str] | None = None,
    ) -> None:
        argv = [
            *command,
            "server",
            "--cert",
            str(certificate.cert),
            "--key",
            str(certificate.key),
            *(arguments or []),
        ]
        super().__init__(
            "server", name, argv, out / f"server-{name}.log", SERVER_TIMEOUT, "its ports"
        )
        try:
            readiness = parse_readiness(self.line)
        except BaseException:
            _ = self.stop()
            raise
        self.ports = readiness.ports
        self.scenarios = readiness.scenarios
        _ = (out / f"server-{name}.ports").write_text(self.line + "\n", encoding="utf-8")

    def port(self, name: str) -> int:
        try:
            return self.ports[name]
        except KeyError:
            raise RunnerError(f"server {self.name} did not report a {name!r} port") from None

    def missing(self, *names: str) -> list[str]:
        """The transports among `names` the server does not serve."""
        return [name for name in names if name not in self.ports]


def server_details(server: Server, offset: int, limit: int = FAILURE_LINES) -> list[str]:
    """The last `limit` lines the server logged while a cell ran, from the log_size OFFSET
    taken before it, to add to the cell's failure."""
    return [f"server {server.name}: {line}" for line in server.log_since(offset)[-limit:]]


def stop_server(server: Service, timeout: float | None = None) -> Failure | None:
    """Stops the server, or another service, waiting up to `timeout` (by default
    SHUTDOWN_TIMEOUT). Unless it exited cleanly by itself, it prints why and the end of its log,
    which holds a Go server's goroutines if it hung, and returns the failure, with the last lines
    of the log, for the closing summary."""
    problem = server.stop(timeout)
    if problem is None:
        return None
    lines = server.log_since(0)
    print(problem, file=sys.stderr)
    if lines:
        print(f"--- {server.log}, at most its last {SERVER_LOG_LINES} lines", file=sys.stderr)
        print("\n".join(lines[-SERVER_LOG_LINES:]), file=sys.stderr)
        print(f"--- end of {server.log}", file=sys.stderr, flush=True)
    return Failure(f"{server.kind}-{server.name}", [problem, *lines[-FAILURE_LINES:]])


def _drain(stdout: IO[str], lines: queue.Queue[str]) -> None:
    with stdout:
        lines.put(stdout.readline())
        for _ in stdout:
            pass
