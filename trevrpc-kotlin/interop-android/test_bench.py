"""Unit tests for the Android bench client's host side. Run with `python3 -I -m unittest`."""

import contextlib
import io
import os
import stat
import tempfile
import textwrap
import unittest
from collections.abc import Generator
from pathlib import Path
from unittest import mock

import run

import bench

RESULT = '{"scenario":"unary","transport":"http3","ops":10}'

PASSED = textwrap.dedent(
    f"""\
    INSTRUMENTATION_STATUS: class=zip.trev.trevrpc.interop.BenchTest
    INSTRUMENTATION_STATUS: test=bench
    INSTRUMENTATION_STATUS_CODE: 1
    INSTRUMENTATION_STATUS: {bench.RESULT_KEY}={RESULT}
    INSTRUMENTATION_STATUS_CODE: 2
    INSTRUMENTATION_STATUS: class=zip.trev.trevrpc.interop.BenchTest
    INSTRUMENTATION_STATUS: test=bench
    INSTRUMENTATION_STATUS_CODE: 0
    INSTRUMENTATION_RESULT: stream=

    OK (1 test)
    INSTRUMENTATION_CODE: -1
    """
)

UNCONNECTED = textwrap.dedent(
    f"""\
    INSTRUMENTATION_STATUS: test=bench
    INSTRUMENTATION_STATUS_CODE: 1
    INSTRUMENTATION_STATUS: test=bench
    INSTRUMENTATION_STATUS: stack={bench.BENCH_EXCEPTION}could not connect: UNAVAILABLE
    \tat zip.trev.trevrpc.interop.BenchTest.connect(BenchTest.kt:1)
    INSTRUMENTATION_STATUS_CODE: -2
    INSTRUMENTATION_CODE: -1
    """
)


def bench_args(*extra: str) -> list[str]:
    return [
        "--app-apk", "app.apk", "--test-apk", "test.apk", "bench",
        "--addr", "bench.example.com:4433", "--ca", "/etc/ssl/certs/ca-certificates.crt",
        "--transport", "quic", "--scenario", "unary", *extra,
    ]  # fmt: skip


class CellTest(unittest.TestCase):
    def test_passes_the_cell_to_the_instrumented_test(self) -> None:
        args = bench.parse_args(
            bench_args(
                "--size", "1024", "--concurrency", "64", "--warmup", "3", "--slow-us", "68000"
            )
        )

        cell = bench.cell(args)

        arguments = cell.arguments()
        pairs = dict(zip(arguments[1::3], arguments[2::3], strict=True))
        self.assertEqual(["-e"] * len(pairs), arguments[::3])
        self.assertEqual(bench.BENCH_CLASS, pairs["class"])
        self.assertEqual("bench.example.com", pairs["host"])
        self.assertEqual("4433", pairs["port"])
        self.assertEqual("http3", pairs["transport"])
        self.assertEqual("1024", pairs["size"])
        self.assertEqual("64", pairs["concurrency"])
        self.assertEqual("3", pairs["warmup"])
        self.assertEqual("5", pairs["duration"])
        self.assertEqual("68000", pairs["slow-us"])
        self.assertEqual(3 + 5 + bench.INSTRUMENTATION_SLACK, cell.timeout)

    def test_tcp_calls_over_http2_at_the_tcp_address(self) -> None:
        args = bench.parse_args(
            bench_args("--transport", "tcp", "--tcp-addr", "bench.example.com:443")
        )

        cell = bench.cell(args)

        self.assertEqual(("http2", 443), (cell.transport, cell.port))

    def test_takes_bracketed_ipv6_addresses(self) -> None:
        self.assertEqual(("2001:db8::1", 4433), bench.split_address("[2001:db8::1]:4433"))
        with self.assertRaises(bench.Refused):
            _ = bench.split_address("bench.example.com")

    def test_refuses_cells_it_does_not_run(self) -> None:
        for extra in (
            ["--scenario", "unreliable-paced"],
            ["--scenario", "validation-unary", "--validation", "cel"],
            ["--connections", "2", "--concurrency", "2"],
            ["--payload", "records"],
            ["--compression", "dictionary", "--dictionary", "records.dict"],
            ["--server-name", "other.example.com"],
            ["--metadata-size", "8193"],
            ["--duration", "0"],
        ):
            with self.subTest(extra=extra), self.assertRaises(bench.Refused):
                _ = bench.cell(bench.parse_args(bench_args(*extra)))

    def test_main_refuses_with_status_2(self) -> None:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            status = bench.main(bench_args("--scenario", "unreliable-paced"))

        self.assertEqual(2, status)
        self.assertIn("does not run the unreliable-paced scenario", stderr.getvalue())


class OutcomeTest(unittest.TestCase):
    def test_returns_the_reported_result(self) -> None:
        self.assertEqual((RESULT, None), bench.outcome(PASSED))

    def test_says_why_without_the_exception_class(self) -> None:
        self.assertEqual((None, "could not connect: UNAVAILABLE"), bench.outcome(UNCONNECTED))

    def test_a_crash_is_a_failure_even_after_a_report(self) -> None:
        text = PASSED.replace(
            "INSTRUMENTATION_STATUS: class=zip.trev.trevrpc.interop.BenchTest\n"
            "INSTRUMENTATION_STATUS: test=bench\nINSTRUMENTATION_STATUS_CODE: 0\n",
            "INSTRUMENTATION_RESULT: shortMsg=Process crashed.\n",
        ).replace("INSTRUMENTATION_CODE: -1", "INSTRUMENTATION_CODE: 0")

        result, reason = bench.outcome(text)

        self.assertIsNone(result)
        self.assertIn("Process crashed.", reason or "")

    def test_a_pass_without_a_report_is_a_failure(self) -> None:
        text = "\n".join(line for line in PASSED.splitlines() if bench.RESULT_KEY not in line)

        self.assertEqual(
            (None, "BenchTest passed without reporting a result"), bench.outcome(text + "\n")
        )


@contextlib.contextmanager
def fake_adb(instrumentation: str, installed: str = "") -> Generator[tuple[Path, Path]]:
    """A directory holding an `adb` that logs its arguments and answers as a device whose
    INSTALLED marker holds `installed`, and whose instrumentation prints `instrumentation`; yields
    the directory and the log."""
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        log = root / "adb.log"
        output = root / "instrumentation.txt"
        _ = output.write_text(instrumentation, encoding="utf-8")
        marker = root / "marker"
        _ = marker.write_text(installed, encoding="utf-8")
        script = f"""\
            #!/bin/sh
            echo "$*" >> '{log}'
            case "$*" in
              get-state) echo device ;;
              "shell pm path"*) echo package:/data/app/base.apk ;;
              "shell cat {bench.INSTALLED}") cat '{marker}' ;;
              "shell echo"*) echo "$2" | sed "s/^echo '\\(.*\\)' > .*$/\\1/" > '{marker}' ;;
              "shell am instrument"*) cat '{output}' ;;
            esac
            """
        adb = root / "adb"
        _ = adb.write_text(textwrap.dedent(script), encoding="utf-8")
        adb.chmod(adb.stat().st_mode | stat.S_IXUSR)
        yield root, log


class MainTest(unittest.TestCase):
    def run_main(self, root: Path, *extra: str, command: str = "bench") -> tuple[int, str, str]:
        app, test = root / "app.apk", root / "test.apk"
        _ = app.write_bytes(b"app")
        _ = test.write_bytes(b"test")
        argv = (
            bench_args(*extra)
            if command == "bench"
            else ["--app-apk", "", "--test-apk", "", command]
        )
        argv[1], argv[3] = str(app), str(test)
        stdout, stderr = io.StringIO(), io.StringIO()
        path = f"{root}{os.pathsep}{os.environ.get('PATH', '')}"
        with (
            mock.patch.dict(os.environ, {"PATH": path}),
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
        ):
            status = bench.main(argv)
        return status, stdout.getvalue(), stderr.getvalue()

    def test_installs_once_and_prints_the_result(self) -> None:
        with fake_adb(PASSED) as (root, log):
            first = self.run_main(root)
            second = self.run_main(root)
            calls = log.read_text(encoding="utf-8").splitlines()

        self.assertEqual((0, RESULT + "\n"), first[:2])
        self.assertEqual((0, RESULT + "\n"), second[:2])
        installs = [call for call in calls if call.startswith("install -r")]
        self.assertEqual(2, len(installs), calls)
        instrument = [call for call in calls if call.startswith("shell am instrument")]
        self.assertEqual(2, len(instrument))
        self.assertIn(f"-e class {bench.BENCH_CLASS}", instrument[0])
        self.assertTrue(instrument[0].endswith(f"{run.TEST_PACKAGE}/{run.TEST_RUNNER}"))

    def test_install_only_installs(self) -> None:
        with fake_adb(PASSED) as (root, log):
            status, stdout, _ = self.run_main(root, command="install")
            calls = log.read_text(encoding="utf-8").splitlines()

        self.assertEqual((0, ""), (status, stdout))
        self.assertEqual(2, sum(call.startswith("install -r") for call in calls))
        self.assertFalse(any(call.startswith("shell am instrument") for call in calls))

    def test_reinstalls_changed_apks(self) -> None:
        with fake_adb(PASSED, installed="stale") as (root, log):
            status, _, _ = self.run_main(root)
            calls = log.read_text(encoding="utf-8").splitlines()

        self.assertEqual(0, status)
        self.assertEqual(2, sum(call.startswith("install -r") for call in calls))

    def test_ends_stderr_with_why_the_cell_failed(self) -> None:
        with fake_adb(UNCONNECTED) as (root, _):
            status, stdout, stderr = self.run_main(root)

        self.assertEqual((1, ""), (status, stdout))
        self.assertIn("BenchTest.connect", stderr)
        self.assertEqual(
            "trevrpc-bench-android: could not connect: UNAVAILABLE", stderr.splitlines()[-1]
        )


if __name__ == "__main__":
    _ = unittest.main()
