"""Runs the load client briefly against the Go baseline's servers: every scenario over both
transports, each compression mode the transport has, and the metadata, slow and timeline options,
checking the JSON line. Skipped unless TREVRPC_BENCH_BASELINE_GO names the Go baseline's
executable, as the trevrpc-bench-baseline-python-smoke check does. TREVRPC_BENCH_BASELINE_PYTHON
names the client to run, by default this checkout's trevrpc_bench_baseline.py."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import IO, cast, override

from bench import COMPRESSED_SCENARIOS, COMPRESSIONS, SCENARIOS, STARVED

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "interop"))
from harness import generate_certificate  # noqa: E402

GO = os.environ.get("TREVRPC_BENCH_BASELINE_GO")
CLIENT = os.environ.get("TREVRPC_BENCH_BASELINE_PYTHON")
# Generous for a loaded machine: each run lasts well under a second.
RUN_TIMEOUT = 60
# How many more times a run that measured nothing or did not connect runs, as in bench/run.py.
RETRIES = 2


@unittest.skipUnless(GO, "TREVRPC_BENCH_BASELINE_GO is not set")
class SmokeTest(unittest.TestCase):
    directory: tempfile.TemporaryDirectory[str]
    server: subprocess.Popen[str]
    ports: dict[str, int]
    ca: Path

    @classmethod
    @override
    def setUpClass(cls) -> None:
        cls.directory = tempfile.TemporaryDirectory()
        certificate = generate_certificate(Path(cls.directory.name))
        cls.ca = certificate.ca
        assert GO is not None
        cls.server = subprocess.Popen(
            [GO, "server", "--cert", str(certificate.cert), "--key", str(certificate.key)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        cls.ports = cast(dict[str, int], json.loads(cast(IO[str], cls.server.stdout).readline()))

    @classmethod
    @override
    def tearDownClass(cls) -> None:
        cast(IO[str], cls.server.stdin).close()
        _ = cls.server.wait(timeout=30)
        cast(IO[str], cls.server.stdout).close()
        cls.directory.cleanup()

    def bench(self, transport: str, *flags: str) -> dict[str, object]:
        client = [CLIENT] if CLIENT else [sys.executable, str(HERE / "trevrpc_bench_baseline.py")]
        command = [
            *client, "bench", "--addr", f"127.0.0.1:{self.ports[transport]}",
            "--ca", str(self.ca), "--transport", transport, "--concurrency", "4",
            "--duration", "0.3", "--warmup", "0.1", "--messages", "5", *flags,
        ]  # fmt: skip
        # As run.py does, a run that measured nothing or did not connect runs again up to twice:
        # on a busy machine a short window may not fit a single call.
        for _ in range(1 + RETRIES):
            run = subprocess.run(command, capture_output=True, text=True, timeout=RUN_TIMEOUT)
            if not any(reason in run.stderr for reason in (STARVED, "could not connect")):
                break
        self.assertEqual(run.returncode, 0, f"{' '.join(command)}: {run.stderr}")
        line = cast(dict[str, object], json.loads(run.stdout))
        self.assertEqual(line["transport"], transport)
        self.assertEqual(line["errors"], 0, run.stderr)
        self.assertGreater(cast(int, line["msgs"]), 0)
        self.assertIn("latency_us", line)
        self.assertGreater(cast(float, line["wire_bytes_per_msg"]), 0)
        # Every worker shares one connection.
        self.assertNotIn("connections", run.stderr)
        return line

    def test_scenarios(self) -> None:
        for transport in COMPRESSIONS:
            for scenario in SCENARIOS:
                with self.subTest(transport=transport, scenario=scenario):
                    line = self.bench(transport, "--scenario", scenario)
                    self.assertEqual(line["scenario"], scenario)

    def test_compression(self) -> None:
        for transport, modes in COMPRESSIONS.items():
            for mode in modes:
                for scenario in COMPRESSED_SCENARIOS:
                    with self.subTest(transport=transport, mode=mode, scenario=scenario):
                        line = self.bench(
                            transport, "--scenario", scenario, "--payload", "records",
                            "--size", "1024", "--compression", mode,
                        )  # fmt: skip
                        self.assertEqual(line["compression"], mode)

    def test_options(self) -> None:
        for transport in COMPRESSIONS:
            with self.subTest(transport=transport):
                line = self.bench(
                    transport, "--scenario", "unary", "--metadata-size", "256",
                    "--slow-us", "1", "--timeline-ms", "100",
                )  # fmt: skip
                self.assertEqual(line["metadata_size"], 256)
                self.assertIn("slow", line)
                timeline = cast(dict[str, object], line["timeline"])
                self.assertEqual(len(cast(list[int], timeline["msgs"])), 3)

    def test_could_not_connect(self) -> None:
        client = [CLIENT] if CLIENT else [sys.executable, str(HERE / "trevrpc_bench_baseline.py")]
        for transport in COMPRESSIONS:
            with self.subTest(transport=transport):
                command = [
                    *client, "bench", "--addr", "127.0.0.1:1", "--ca", str(self.ca),
                    "--transport", transport, "--scenario", "unary",
                ]  # fmt: skip
                run = subprocess.run(command, capture_output=True, text=True, timeout=RUN_TIMEOUT)
                self.assertEqual(run.returncode, 1)
                self.assertIn("could not connect", run.stderr)


if __name__ == "__main__":
    _ = unittest.main()
