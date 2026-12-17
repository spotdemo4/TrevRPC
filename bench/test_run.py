"""Unit tests for the benchmark runner. Run with `python3 -I -m unittest discover -s bench`."""

import ast
import contextlib
import io
import json
import re
import shutil
import ssl
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from typing import cast

import run
import tables
from harness import NamedCommand

RESULT = {
    "scenario": "unary",
    "transport": "quic",
    "size": 64,
    "metadata_size": 0,
    "concurrency": 4,
    "duration_s": 0.2,
    "ops": 100,
    "msgs": 100,
    "errors": 0,
    "ops_per_sec": 1234.9,
    "msgs_per_sec": 1234.9,
    "bytes_per_sec": 12345678.9,
    "latency_us": {"p50": 10.7, "p90": 20, "p99": 30.2, "p999": 40},
}


class ParseResultTest(unittest.TestCase):
    def test_tags_the_record_with_client_and_server(self) -> None:
        result = run.parse_result("go", "rust", json.dumps(RESULT))

        self.assertEqual({"client": "go", "server": "rust", **RESULT}, result.record)
        self.assertIsNone(result.netem)
        self.assertEqual(0, result.lost)
        self.assertIsNone(result.wire_bytes_per_msg)

    def test_rejects_invalid_results(self) -> None:
        for line in [
            "",
            "[]",
            json.dumps({**RESULT, "size": "64"}),
            json.dumps({**RESULT, "latency_us": None}),
            json.dumps({key: value for key, value in RESULT.items() if key != "latency_us"}),
            json.dumps({key: value for key, value in RESULT.items() if key != "errors"}),
        ]:
            with self.subTest(line=line), self.assertRaises(ValueError):
                _ = run.parse_result("go", "rust", line)

    def test_a_live_result_is_a_valid_result_without_wire_bytes(self) -> None:
        for scenario in run.LIVE_SCENARIOS:
            record = {**LIVE, "scenario": scenario}
            if scenario in run.VIDEO_SCENARIOS:
                record.update(KEYFRAMES)
            result = run.parse_result("go", "go", json.dumps(record))

            self.assertEqual((scenario, 60.0, 10.0), (result.scenario, result.rate, result.lost))
            self.assertEqual((35000, 240000), (result.p50_us, result.p99_us))
            video = scenario in run.VIDEO_SCENARIOS
            self.assertEqual(52000 if video else None, result.keyframe_p99_us)
            self.assertEqual(20.0 if video else None, result.keyframe_lost_percent)

    def test_a_video_result_needs_its_keyframe_latencies_once_a_frame_counted(self) -> None:
        for scenario in run.VIDEO_SCENARIOS:
            for missing in [*KEYFRAMES, "all"]:
                record = {**LIVE, **KEYFRAMES, "scenario": scenario}
                for key in KEYFRAMES if missing == "all" else [missing]:
                    del record[key]
                with (
                    self.subTest(scenario=scenario, missing=missing),
                    self.assertRaises(ValueError),
                ):
                    _ = run.parse_result("go", "go", json.dumps(record))
            # More keyframes lost than were due is no valid count.
            record = {**LIVE, **KEYFRAMES, "scenario": scenario, "keyframes_lost": 6}
            with self.subTest(scenario=scenario, lost=6), self.assertRaises(ValueError):
                _ = run.parse_result("go", "go", json.dumps(record))
            # A window in which no frame counted has none to report.
            empty = {**LIVE, "scenario": scenario, "ops": 0, "msgs": 0, "ops_per_sec": 0}
            empty["msgs_per_sec"] = empty["bytes_per_sec"] = 0
            result = run.parse_result("go", "go", json.dumps(empty))
            self.assertIsNone(result.keyframe_p99_us)
            self.assertIsNone(result.keyframe_lost_percent)
            self.assertIsNone(result.wire_bytes_per_msg)

    def test_a_bulk_scenario_needs_the_bulk_calls_responses(self) -> None:
        # Without them the run measured paced alone.
        for scenario in run.BULK_SCENARIOS:
            paced = {**RESULT, "scenario": scenario, "rate": 100}
            bulks: tuple[dict[str, int], ...] = ({}, {"bulk_msgs": 0})
            for bulk in bulks:
                with self.subTest(scenario=scenario, bulk=bulk), self.assertRaises(ValueError):
                    _ = run.parse_result("go", "go", json.dumps({**paced, **bulk}))
            result = run.parse_result("go", "go", json.dumps({**paced, "bulk_msgs": 1}))
            self.assertEqual(scenario, result.scenario)

    def test_no_latency_when_no_operation_finished_but_messages_moved(self) -> None:
        record = {key: value for key, value in RESULT.items() if key != "latency_us"}
        result = run.parse_result(
            "python", "go", json.dumps({**record, "ops": 0, "ops_per_sec": 0})
        )

        self.assertIsNone(result.p50_us)
        self.assertIsNone(result.p99_us)
        self.assertEqual(1234.9, result.msgs_per_sec)
        self.assertEqual(
            ["0", "1234", "12.34", "-", "-"], run.summary([result]).splitlines()[1].split()[11:16]
        )


LIVE = {
    **RESULT,
    "scenario": "live-droppable",
    "size": 102400,
    "concurrency": 1,
    "rate": 60,
    "ops": 290,
    "msgs": 290,
    "lost": 10,
    "ops_per_sec": 14.5,
    "msgs_per_sec": 14.5,
    "bytes_per_sec": 14.5 * 102400,
    # The staleness of the newest frame, in microseconds.
    "latency_us": {"p50": 35000, "p90": 90000, "p99": 240000, "p999": 410000},
}
# How long after it was due a keyframe of a video scenario arrived, in microseconds, and how
# many keyframes were due in the window and never arrived.
KEYFRAMES = {
    "keyframe_us": {"p50": 21000, "p90": 30000, "p99": 52000, "p999": 52000},
    "keyframes": 5,
    "keyframes_lost": 1,
}


class SummaryTest(unittest.TestCase):
    def test_a_live_row_shows_staleness_and_its_rate_and_no_wire_bytes_or_late_share(self) -> None:
        result = run.parse_result("go", "go", json.dumps({**LIVE, "slow": 100}))

        row = run.summary([result]).splitlines()[1].split()

        self.assertEqual(["live-droppable", "102400", "0", "1", "1", "60"], row[:6])
        # ops/s, msgs/s, MB/s, p50us, p99us, key_p99us, key_lost%, wire_B/msg, lost%, late%
        self.assertEqual(
            ["14", "14", "1.48", "35000", "240000", "-", "-", "-", "3.33", "-"], row[11:21]
        )
        self.assertIsNone(result.wire_bytes_per_msg)
        self.assertIsNone(result.late_percent)

    def test_a_video_row_shows_the_keyframe_latency_and_the_keyframes_lost(self) -> None:
        record = {**LIVE, **KEYFRAMES, "scenario": "live-video-urgent"}
        row = run.summary([run.parse_result("go", "go", json.dumps(record))]).splitlines()[1]
        # p50us, p99us, key_p99us, key_lost%
        self.assertEqual(["35000", "240000", "52000", "20"], row.split()[14:18])

    def test_formats_and_sorts_rows(self) -> None:
        results = [
            run.parse_result("go", "go", json.dumps({**RESULT, "scenario": "bidi"})),
            run.parse_result(
                "rust",
                "go",
                json.dumps({**RESULT, "lost": 1, "msgs": 2, "wire_bytes_per_msg": 80.9}),
            ),
        ]

        lines = run.summary(results).splitlines()

        self.assertTrue(lines[0].startswith("scenario" + " " * 18 + "size"))
        bidi, unary = (line.split() for line in lines[1:])
        self.assertEqual(
            ["bidi", "64", "0", "4", "1", "-", "-", "quic", "none", "go", "go"], bidi[:11]
        )
        # ops/s, msgs/s, MB/s, p50us, p99us, key_p99us, key_lost%, wire_B/msg, lost%, late%,
        # recov_ms, spread%
        self.assertEqual(
            ["1234", "1234", "12.34", "10", "30", "-", "-", "-", "0", "-", "-", "-"], bidi[11:]
        )
        self.assertEqual(["unary", "rust", "go"], [unary[0], unary[9], unary[10]])
        self.assertEqual(["80", "33.33", "-", "-", "-"], unary[18:])

    def test_shows_the_rate_of_paced_runs_in_rate_order(self) -> None:
        paced = {**RESULT, "scenario": "unreliable-paced"}
        results = [
            run.parse_result("go", "go", json.dumps({**paced, "rate": 1000})),
            run.parse_result("go", "go", json.dumps({**paced, "rate": 100})),
        ]

        lines = run.summary(results).splitlines()

        self.assertEqual("rate", lines[0].split()[5])
        self.assertEqual(["100", "1000"], [line.split()[5] for line in lines[1:]])
        self.assertIsNone(run.parse_result("go", "go", json.dumps(RESULT)).rate)

    def test_shows_the_rules_of_validation_runs_in_rule_order(self) -> None:
        validated = {**RESULT, "scenario": "validation-unary"}
        results = [
            run.parse_result("go", "go", json.dumps({**validated, "validation": validation}))
            for validation in ("cel", "none", "standard")
        ]

        lines = run.summary(results).splitlines()

        self.assertEqual("rules", lines[0].split()[6])
        self.assertEqual(["none", "standard", "cel"], [line.split()[6] for line in lines[1:]])
        self.assertIsNone(run.parse_result("go", "go", json.dumps(RESULT)).validation)
        with self.assertRaises(ValueError):
            _ = run.parse_result("go", "go", json.dumps({**validated, "validation": "all"}))

    def test_marks_runs_whose_client_checked_the_requests_too(self) -> None:
        validated = {**RESULT, "scenario": "validation-unary", "validation": "cel"}
        extras: list[dict[str, str]] = [
            {"client_validation": "on"},
            {},
            {"client_validation": "off"},
        ]
        results = [
            run.parse_result("android", "go", json.dumps({**validated, **extra}))
            for extra in extras
        ]

        lines = run.summary(results).splitlines()

        # A client that leaves client_validation out did not check them.
        self.assertEqual(["on", "off", "off"], [result.client_validation for result in results])
        self.assertEqual(["cel", "cel", "cel+client"], [line.split()[6] for line in lines[1:]])
        self.assertIsNone(run.parse_result("go", "go", json.dumps(RESULT)).client_validation)
        with self.assertRaises(ValueError):
            _ = run.parse_result("go", "go", json.dumps({**validated, "client_validation": "yes"}))

    def test_marks_connection_metadata(self) -> None:
        results = [
            run.parse_result("go", "go", json.dumps({**RESULT, "metadata_size": 1024})),
            run.parse_result(
                "go",
                "go",
                json.dumps({**RESULT, "metadata_size": 1024, "metadata_scope": "connection"}),
            ),
        ]

        self.assertEqual(["1024", "1024c"], [result.row()[2] for result in results])

    def test_spreads_workers_over_connections_on_trevrpc_only(self) -> None:
        matrix = run.Matrix(["unary"], [64], [0], [1, 64], 0.2, 0, 10, connections=(1, 4))

        self.assertEqual(
            [(1, 1), (64, 1), (64, 4)],
            [
                (cell.concurrency, cell.connections)
                for cell in matrix.cells("go", "go", "quic", None)
            ],
        )
        self.assertEqual(
            [1, 1], [cell.connections for cell in matrix.cells("grpc-go", "grpc-go", "grpc", None)]
        )
        result = run.parse_result("go", "go", json.dumps({**RESULT, "connections": 4}))
        self.assertEqual("4", result.row()[4])
        self.assertEqual(1, run.parse_result("go", "go", json.dumps(RESULT)).connections)

    def test_shows_the_compression_mode(self) -> None:
        result = run.parse_result(
            "go", "go", json.dumps({**RESULT, "payload": "records", "compression": "stream"})
        )

        self.assertEqual("stream", result.compression)
        self.assertEqual("stream", run.summary([result]).splitlines()[1].split()[8])
        # A mode longer than its column still stands apart from the client.
        longer = replace(result, compression="stream-dictionary")
        self.assertEqual(
            ["stream-dictionary", "go"], run.summary([longer]).splitlines()[1].split()[8:10]
        )

    def test_groups_rows_by_netem_profile_in_run_order(self) -> None:
        results = [
            run.parse_result("go", "go", json.dumps(RESULT), "delay 10ms loss 1%"),
            run.parse_result("go", "go", json.dumps(RESULT), "delay 10ms"),
            run.parse_result("rust", "go", json.dumps(RESULT), "delay 10ms loss 1%"),
        ]

        lines = run.summary(results).splitlines()

        self.assertEqual("netem delay 10ms loss 1%", lines[0])
        self.assertTrue(lines[1].startswith("scenario"))
        self.assertEqual(["go", "rust"], [line.split()[9] for line in lines[2:4]])
        self.assertEqual(["", "netem delay 10ms"], lines[4:6])
        self.assertEqual(8, len(lines))
        self.assertEqual("delay 10ms", results[1].record["netem"])

    def test_repeated_cells_report_the_median_run_and_the_spread(self) -> None:
        results = [
            run.parse_result("go", "go", json.dumps({**RESULT, "msgs_per_sec": rate, "msgs": rate}))
            for rate in (1100.0, 1000.0, 1300.0)
        ]

        median = run.median_run(results)

        self.assertEqual(1100.0, median.msgs_per_sec)
        self.assertEqual((1100.0, 1000.0, 1300.0), median.runs)
        self.assertEqual(3, median.record["repeats"])
        self.assertEqual([1100.0, 1000.0, 1300.0], median.record["msgs_per_sec_runs"])
        # (1300 - 1000) / 1100
        self.assertEqual("27.27", median.row()[-1])
        self.assertIs(results[0], run.median_run(results[:1]))
        self.assertEqual(1000.0, run.median_run(results[:2]).msgs_per_sec)

    def test_plain_drops_a_trailing_zero(self) -> None:
        self.assertEqual("5", run.plain(5.0))
        self.assertEqual("0.2", run.plain(0.2))
        self.assertEqual("12345678.9", run.plain(12345678.9))


class BrowserTest(unittest.TestCase):
    def test_lanes_run_what_their_browser_client_can(self) -> None:
        self.assertTrue(run.runs("none", "webtransport", "bidi"))
        self.assertTrue(run.runs("none", "websocket", "client-stream"))
        self.assertFalse(run.runs("none", "webtransport", "unreliable-paced"))
        for scenario in run.LIVE_SCENARIOS:
            self.assertTrue(run.runs("none", "webtransport", scenario))
            self.assertTrue(run.runs("none", "websocket", scenario))
            self.assertTrue(run.runs("none", "quic", scenario))
            self.assertTrue(run.runs("none", "tcp", scenario))
            # The baselines have no live service, and fetch has no WebTransport.
            self.assertFalse(run.runs("none", "grpc", scenario))
            self.assertFalse(run.runs("none", "connect", scenario))
            self.assertFalse(run.runs("none", "connect-web-h3", scenario))
            self.assertFalse(run.runs("none", "json", scenario))
            # Frames are the repeat payload's, uncompressed.
            self.assertFalse(run.runs("stream", "webtransport", scenario))
            self.assertFalse(run.runs("dictionary", "quic", scenario))
        self.assertTrue(run.runs("none", "connect-web-h3", "server-stream"))
        self.assertFalse(run.runs("none", "connect-web", "client-stream"))
        self.assertFalse(run.runs("none", "grpc-web", "bidi"))
        self.assertTrue(run.runs("none", "json-h3", "server-stream"))
        self.assertFalse(run.runs("none", "json", "client-stream"))
        self.assertFalse(run.runs("dictionary", "json", "unary"))
        self.assertTrue(run.runs("dictionary", "webtransport", "unary"))
        self.assertTrue(run.runs("stream", "websocket", "bidi"))
        self.assertFalse(run.runs("stream", "webtransport", "server-stream"))
        self.assertFalse(run.runs("stream", "connect-web", "unary"))
        self.assertFalse(run.runs("gzip", "connect-web", "unary"))

    def test_a_browser_lane_runs_the_browser_command(self) -> None:
        runner = run.Runner(run.Matrix(["unary"], [64], [0], [4], 1, 0.5, 10), Path("/"))
        commands: list[list[str]] = []

        def run_one(*cell: object) -> None:
            commands.append(cast(list[str], cell[-1]))

        runner.run_one = run_one  # pyrefly: ignore[bad-assignment, method-assign]
        flags = ["--browser", "chromium", "--url", "https://127.0.0.1:1"]
        runner.run_matrix("chromium", "connect-go", run.BROWSER_COMMAND, "grpc-web", flags, None)

        self.assertEqual(
            [["trevrpc-interop-browser", "bench", *flags, "--transport", "grpc-web",
              "--scenario", "unary", "--size", "64", "--metadata-size", "0",
              "--concurrency", "4", "--duration", "1", "--warmup", "0.5", "--messages", "10",
              "--payload", "repeat", "--compression", "none"]],
            commands,
        )  # fmt: skip

    def test_a_browser_lane_gets_the_dictionary(self) -> None:
        matrix = run.Matrix(
            ["unary"], [64], [0], [4], 1, 0.5, 10, payload="records",
            compressions=("dictionary",), dictionary=Path("/records.dict"),
        )  # fmt: skip
        runner = run.Runner(matrix, Path("/"))
        commands: list[list[str]] = []

        def run_one(*cell: object) -> None:
            commands.append(cast(list[str], cell[-1]))

        runner.run_one = run_one  # pyrefly: ignore[bad-assignment, method-assign]
        runner.run_matrix("chromium", "go", run.BROWSER_COMMAND, "webtransport", [], None)
        runner.run_matrix("chromium", "connect-go", run.BROWSER_COMMAND, "connect-web", [], None)

        self.assertEqual(1, len(commands))
        self.assertEqual(
            ["--payload", "records", "--compression", "dictionary",
             "--dictionary", "/records.dict"],
            commands[0][-6:],
        )  # fmt: skip

    def test_a_browser_is_a_client(self) -> None:
        args = run.parse_args(["--server", "go=go", "--browser", "chromium"])
        self.assertEqual(["chromium"], args.browser)
        with (
            self.assertRaises(SystemExit),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            _ = run.parse_args(["--browser", "chromium"])


class ReportedPorts:
    """The ports a server reported, as run.browser_lanes reads them."""

    def __init__(self, ports: dict[str, int]) -> None:
        self.ports = ports

    def port(self, name: str) -> int:
        return self.ports[name]

    def missing(self, *names: str) -> list[str]:
        return [name for name in names if name not in self.ports]


class BrowserLanesTest(unittest.TestCase):
    def lanes(self, ports: dict[str, int]) -> dict[str, list[str]]:
        return run.browser_lanes(cast(run.Server, ReportedPorts(ports)), "ab")

    def test_both_lanes_point_at_the_servers_ports(self) -> None:
        flags = [
            "--url", "https://127.0.0.1:4433/trevrpc",
            "--ws-url", "wss://127.0.0.1:4434/trevrpc",
            "--cert-hash", "ab",
        ]  # fmt: skip

        self.assertEqual(
            {"webtransport": flags, "websocket": flags},
            self.lanes({"webtransport": 4433, "websocket": 4434}),
        )

    def test_a_server_without_webtransport_runs_the_websocket_lane_only(self) -> None:
        self.assertEqual(
            {
                "websocket": [
                    "--url", "https://127.0.0.1:4434/trevrpc",
                    "--ws-url", "wss://127.0.0.1:4434/trevrpc",
                    "--cert-hash", "ab",
                ]
            },
            self.lanes({"native": 4433, "websocket": 4434}),
        )  # fmt: skip

    def test_a_server_without_websocket_runs_the_webtransport_lane_only(self) -> None:
        self.assertEqual(
            {"webtransport": ["--url", "https://127.0.0.1:4433/trevrpc", "--cert-hash", "ab"]},
            self.lanes({"native": 4433, "webtransport": 4433}),
        )

    def test_a_server_without_either_runs_no_lane(self) -> None:
        self.assertEqual({}, self.lanes({"native": 4433}))


class CompressionTest(unittest.TestCase):
    def test_modes_run_only_where_they_mean_something(self) -> None:
        self.assertTrue(run.runs("none", "quic", "server-stream"))
        self.assertTrue(run.runs("none", "quic", "unreliable-client-stream"))
        self.assertFalse(run.runs("none", "grpc", "unreliable-client-stream"))
        self.assertTrue(run.runs("none", "tcp", "paced"))
        self.assertFalse(run.runs("none", "connect", "paced"))
        self.assertTrue(run.runs("zstd", "grpc", "bidi"))
        self.assertFalse(run.runs("zstd", "quic", "bidi"))
        self.assertFalse(run.runs("stream", "connect", "bidi"))
        self.assertTrue(run.runs("dictionary", "tcp", "unary"))
        self.assertTrue(run.runs("stream", "quic", "unary"))
        self.assertTrue(run.runs("stream-dictionary", "quic", "client-stream"))
        self.assertFalse(run.runs("gzip", "connect", "server-stream"))
        self.assertFalse(run.runs("dictionary", "quic", "unreliable-server-stream"))

    def test_compression_needs_the_records_payload(self) -> None:
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            _ = run.parse_args(["--baseline", "go=b", "--compressions", "none,zstd"])
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            _ = run.parse_args(
                ["--baseline", "go=b", "--payload", "records", "--compressions", "lz4"]
            )
        args = run.parse_args(
            ["--baseline", "go=b", "--payload", "records", "--compressions", "zstd"]
        )
        self.assertEqual(["zstd"], args.compressions)

    def test_the_dictionary_is_trained_the_same_way_every_time(self) -> None:
        if shutil.which("zstd") is None:
            self.skipTest("zstd is not installed")
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            dictionaries = [
                run.train_dictionary(Path(directory)).read_bytes() for directory in (first, second)
            ]
        self.assertEqual(dictionaries[0], dictionaries[1])
        # A zstd-format dictionary with ID 2.
        self.assertEqual(bytes.fromhex("37a430ec02000000"), dictionaries[0][:8])


class MatrixTest(unittest.TestCase):
    def test_deadline_allows_for_warmup_and_draining(self) -> None:
        matrix = run.Matrix(["unary"], [64], [0], [1], 0.2, 0, 10)

        self.assertEqual(80, matrix.deadline)

    def test_paced_cells_run_once_per_rate(self) -> None:
        matrix = run.Matrix(
            ["unary", "unreliable-paced"], [64], [0], [1], 0.2, 0, 10, rates=(100, 1000)
        )

        cells = matrix.cells("go", "go", "quic", None)

        self.assertEqual(
            [("unary", None), ("unreliable-paced", 100), ("unreliable-paced", 1000)],
            [(cell.scenario, cell.rate) for cell in cells],
        )
        self.assertEqual([], matrix.cells("grpc-go", "grpc-go", "grpc", None)[1:])

    def test_live_cells_run_once_per_rate_with_the_repeat_payload_on_trevrpc_only(self) -> None:
        matrix = run.Matrix(
            ["unary", "live", "live-droppable"], [102400], [0], [1], 0.2, 0, 10, rates=(30, 60)
        )

        cells = matrix.cells("go", "go", "quic", None)

        self.assertEqual(
            [("unary", None), ("live", 30), ("live", 60), ("live-droppable", 30),
             ("live-droppable", 60)],
            [(cell.scenario, cell.rate) for cell in cells],
        )  # fmt: skip
        self.assertEqual(1, len(matrix.cells("grpc-go", "grpc-go", "grpc", None)))
        self.assertEqual(1, len(matrix.cells("connect-go", "connect-go", "connect", None)))
        # Both browser lanes run them, and the fetch lanes do not.
        self.assertEqual(5, len(matrix.cells("chromium", "go", "webtransport", None)))
        self.assertEqual(5, len(matrix.cells("chromium", "go", "websocket", None)))
        self.assertEqual(1, len(matrix.cells("chromium", "connect-go", "json", None)))
        records = replace(matrix, payload="records")
        self.assertEqual(
            [("unary", None)],
            [(cell.scenario, cell.rate) for cell in records.cells("go", "go", "quic", None)],
        )

    def test_live_scenarios_run_by_default_and_a_live_cell_passes_its_rate(self) -> None:
        self.assertIn("live", run.SCENARIOS)
        self.assertIn("live-droppable", run.SCENARIOS)
        matrix = run.Matrix(["live"], [102400], [0], [1], 1, 0.5, 10, rates=(60,))
        runner = run.Runner(matrix, Path("/"))
        cells: list[tuple[object, ...]] = []

        def run_one(*cell: object) -> None:
            cells.append(cell)

        runner.run_one = run_one  # pyrefly: ignore[bad-assignment, method-assign]
        runner.run_matrix("go", "go", ["go"], "quic", [], "delay 10ms")

        self.assertEqual(1, len(cells))
        self.assertEqual("go-quic-to-go-live-102400-md0-c1-r60-delay_10ms", cells[0][0])
        command = cast(list[str], cells[0][-1])
        self.assertEqual(["--scenario", "live", "--size", "102400"], command[4:8])
        self.assertEqual(["--rate", "60"], command[command.index("--rate") :][:2])
        # Staleness is not a round trip, so no late count.
        self.assertNotIn("--slow-us", command)

    def test_a_live_cell_of_a_browser_lane_passes_its_rate(self) -> None:
        matrix = run.Matrix(["live-droppable"], [16384], [0], [1], 1, 0.5, 10, rates=(60,))
        runner = run.Runner(matrix, Path("/"))
        commands: list[list[str]] = []

        def run_one(*cell: object) -> None:
            commands.append(cast(list[str], cell[-1]))

        runner.run_one = run_one  # pyrefly: ignore[bad-assignment, method-assign]
        flags = ["--browser", "chromium", "--url", "https://127.0.0.1:1"]
        runner.run_matrix("chromium", "go", run.BROWSER_COMMAND, "webtransport", flags, None)

        self.assertEqual(1, len(commands))
        command = commands[0]
        self.assertEqual(["trevrpc-interop-browser", "bench"], command[:2])
        self.assertEqual(["--scenario", "live-droppable", "--size", "16384"],
                         command[command.index("--scenario") :][:4])  # fmt: skip
        self.assertEqual(["--rate", "60"], command[command.index("--rate") :][:2])

    def test_bulk_cells_leave_the_bulk_call_a_stream(self) -> None:
        # The bulk call takes a stream next to the workers', and the servers allow 64.
        matrix = run.Matrix(["paced", *run.BULK_SCENARIOS], [64], [0], [1, 63, 64], 0.2, 0, 10)

        cells = matrix.cells("go", "go", "quic", None)

        self.assertEqual(
            [("paced", 1), ("paced", 63), ("paced", 64), ("paced-bulk", 1), ("paced-bulk", 63),
             ("paced-background", 1), ("paced-background", 63)],
            [(cell.scenario, cell.concurrency) for cell in cells],
        )  # fmt: skip
        # Nor does the default matrix run them at 64.
        default = run.build_matrix(run.parse_args(["--baseline", "go=b"]))
        self.assertEqual(
            [1],
            sorted({
                cell.concurrency
                for cell in default.cells("go", "go", "quic", None)
                if cell.scenario in run.BULK_SCENARIOS
            }),
        )  # fmt: skip

    def test_validation_cells_run_once_per_rule_set_on_trevrpc_only(self) -> None:
        matrix = run.Matrix(
            ["unary", "validation-unary"], [64], [0], [1], 0.2, 0, 10,
            validations=("none", "cel"),
        )  # fmt: skip

        cells = matrix.cells("go", "go", "tcp", None)

        self.assertEqual(
            [("unary", None), ("validation-unary", "none"), ("validation-unary", "cel")],
            [(cell.scenario, cell.validation) for cell in cells],
        )
        self.assertEqual(1, len(matrix.cells("grpc-go", "grpc-go", "grpc", None)))
        # The browsers' TrevRPC lanes run them; their fetch lanes have no ValidationBench.
        for transport in run.TREVRPC_BROWSER_TRANSPORTS:
            self.assertEqual(3, len(matrix.cells("chromium", "go", transport, None)))
        self.assertEqual(1, len(matrix.cells("chromium", "connect-go", "connect-web", None)))

    def test_validations_must_be_known(self) -> None:
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            _ = run.parse_args(["--baseline", "go=b", "--validations", "none,all"])
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            _ = run.parse_args(["--baseline", "go=b", "--client-validations", "off,yes"])

    def test_validation_cells_run_once_per_client_validation(self) -> None:
        matrix = run.Matrix(
            ["unary", "validation-unary"], [64], [0], [1], 0.2, 0, 10,
            validations=("none", "cel"), client_validations=("off", "on"),
        )  # fmt: skip

        cells = matrix.cells("android", "go", "quic", None)

        self.assertEqual(
            [("unary", None, None),
             ("validation-unary", "none", "off"), ("validation-unary", "none", "on"),
             ("validation-unary", "cel", "off"), ("validation-unary", "cel", "on")],
            [(cell.scenario, cell.validation, cell.client_validation) for cell in cells],
        )  # fmt: skip

    def test_a_cell_with_client_validation_passes_the_flag_and_others_do_not(self) -> None:
        matrix = run.Matrix(
            ["validation-unary"], [64], [0], [1], 1, 0.5, 10,
            validations=("cel",), client_validations=("off", "on"),
        )  # fmt: skip
        runner = run.Runner(matrix, Path("/"))
        cells: list[tuple[object, ...]] = []

        def run_one(*cell: object) -> None:
            cells.append(cell)

        runner.run_one = run_one  # pyrefly: ignore[bad-assignment, method-assign]
        runner.run_matrix("android", "go", ["android"], "quic", [], None)

        self.assertEqual(
            ["android-quic-to-go-validation-unary-cel-64-md0-c1",
             "android-quic-to-go-validation-unary-cel-client-64-md0-c1"],
            [cell[0] for cell in cells],
        )  # fmt: skip
        commands = [cast(list[str], cell[-1]) for cell in cells]
        self.assertNotIn("--client-validation", commands[0])
        self.assertEqual(["--client-validation", "on"], commands[1][-2:])

    def test_a_validation_cell_passes_its_rules(self) -> None:
        matrix = run.Matrix(
            ["validation-client-stream"], [64], [0], [1], 1, 0.5, 10, validations=("standard",)
        )
        runner = run.Runner(matrix, Path("/"))
        cells: list[tuple[object, ...]] = []

        def run_one(*cell: object) -> None:
            cells.append(cell)

        runner.run_one = run_one  # pyrefly: ignore[bad-assignment, method-assign]
        runner.run_matrix("go", "go", ["go"], "quic", [], None)

        self.assertEqual(1, len(cells))
        self.assertEqual("go-quic-to-go-validation-client-stream-standard-64-md0-c1", cells[0][0])
        self.assertEqual(["--validation", "standard"], cast(list[str], cells[0][-1])[-2:])

    def test_burst_cells_pass_the_pause_and_run_on_trevrpc_only(self) -> None:
        self.assertIn("burst-stream", run.SCENARIOS)
        matrix = run.Matrix(["unary", "burst-stream"], [64], [0], [1], 1, 0.5, 100, pause=0.25)
        runner = run.Runner(matrix, Path("/"))
        cells: list[tuple[object, ...]] = []

        def run_one(*cell: object) -> None:
            cells.append(cell)

        runner.run_one = run_one  # pyrefly: ignore[bad-assignment, method-assign]
        runner.run_matrix("go", "go", ["go"], "tcp", [], "delay 10ms")
        runner.run_matrix("chromium", "go", run.BROWSER_COMMAND, "websocket", [], None)

        self.assertEqual(
            ["go-tcp-to-go-unary-64-md0-c1-delay_10ms",
             "go-tcp-to-go-burst-stream-64-md0-c1-delay_10ms",
             "chromium-websocket-to-go-unary-64-md0-c1",
             "chromium-websocket-to-go-burst-stream-64-md0-c1"],
            [cell[0] for cell in cells],
        )  # fmt: skip
        commands = [cast(list[str], cell[-1]) for cell in cells]
        for command in commands[::2]:
            self.assertNotIn("--pause", command)
        for command in commands[1::2]:
            self.assertEqual(["--pause", "0.25"], command[command.index("--pause") :][:2])
            self.assertEqual(["--messages", "100"], command[command.index("--messages") :][:2])
            # A burst takes as long as its messages need, so no late count.
            self.assertNotIn("--slow-us", command)
        # The baselines have no burst client, and fetch cannot stream a request.
        self.assertEqual(1, len(matrix.cells("grpc-go", "grpc-go", "grpc", None)))
        self.assertEqual(1, len(matrix.cells("chromium", "connect-go", "connect-web", None)))

    def test_pause_defaults_to_a_second_and_must_not_be_negative(self) -> None:
        self.assertEqual(1.0, run.build_matrix(run.parse_args(["--baseline", "go=b"])).pause)
        args = run.parse_args(["--baseline", "go=b", "--pause", "0"])
        self.assertEqual(0.0, run.build_matrix(args).pause)
        self.assertEqual(86400.0, run.parse_args(["--baseline", "go=b", "--pause", "86400"]).pause)
        for pause in ("-1", "inf", "soon", "86400.5"):
            with (
                self.subTest(pause=pause),
                self.assertRaises(SystemExit),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                _ = run.parse_args(["--baseline", "go=b", "--pause", pause])

    def test_rates_must_be_positive(self) -> None:
        for rates in ("0", "10,-1", "fast"):
            with (
                self.subTest(rates=rates),
                self.assertRaises(SystemExit),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                _ = run.parse_args(["--baseline", "go=b", "--rates", rates])


class TableTest(unittest.TestCase):
    # Which client runs against which server over which transport: the packaged runtimes against
    # each other, and the baseline's clients against the baseline.
    PAIRS = [
        (client, server, transport)
        for client in ("go", "rust")
        for server in ("go", "rust")
        for transport in ("quic", "tcp")
    ] + [("grpc-go", "grpc-go", "grpc"), ("connect-go", "connect-go", "connect")]
    # And a browser's lanes: TrevRPC against each TrevRPC server, fetch against Connect.
    BROWSER_PAIRS = [
        ("chromium", server, transport)
        for server in ("go", "rust")
        for transport in run.TREVRPC_BROWSER_TRANSPORTS
    ] + [("chromium", "connect-go", transport) for transport in run.FETCH_TRANSPORTS]

    def cells(self, table: str) -> dict[tuple[str, str], int]:
        args = run.parse_args(
            ["--table", table, "--server", "go=go", "--server", "rust=rust",
             "--client", "go=go", "--client", "rust=rust", "--baseline", "go=baseline",
             "--browser", "chromium"]
        )  # fmt: skip
        matrix = run.build_matrix(args)
        counts: dict[tuple[str, str], int] = {}
        for client, server, transport in self.PAIRS + self.BROWSER_PAIRS:
            for profile in args.netem or [None]:
                count = len(matrix.cells(client, server, transport, profile))
                if count:
                    if client not in run.BROWSERS:
                        self.assertEqual(tables.home_server(client), server, (table, client))
                    key = (client, transport)
                    counts[key] = counts.get(key, 0) + count
        return counts

    def test_tables_run_only_the_cells_their_wiki_table_reads(self) -> None:
        self.assertEqual(
            {("go", "quic"): 12, ("go", "tcp"): 12, ("rust", "quic"): 12, ("rust", "tcp"): 12,
             ("grpc-go", "grpc"): 12, ("connect-go", "connect"): 12},
            self.cells("comparison"),
        )  # fmt: skip
        self.assertEqual(
            {("go", "quic"): 12, ("go", "tcp"): 4, ("rust", "quic"): 12, ("rust", "tcp"): 8,
             ("grpc-go", "grpc"): 15, ("connect-go", "connect"): 9},
            self.cells("compression"),
        )  # fmt: skip
        self.assertEqual(
            {("rust", "quic"): 12, ("grpc-go", "grpc"): 9, ("connect-go", "connect"): 3},
            self.cells("link"),
        )
        # Six cells per profile for Go over QUIC, five over TCP, four for gRPC.
        self.assertEqual(18, self.cells("lossy")[("go", "quic")])
        self.assertEqual(15, self.cells("lossy")[("go", "tcp")])
        self.assertEqual(12, self.cells("lossy")[("grpc-go", "grpc")])
        # The access networks run the same cells as the lossy links, over five profiles.
        lossy = self.cells("lossy")
        self.assertEqual(
            {lane: count // 3 * 5 for lane, count in lossy.items()}, self.cells("access")
        )
        self.assertEqual(
            {("go", "quic"): 12, ("go", "tcp"): 3, ("rust", "quic"): 12, ("rust", "tcp"): 3},
            self.cells("datagrams"),
        )
        # Poor coverage: three scenarios with one and four workers, on every lane.
        self.assertEqual(
            {("go", "quic"): 6, ("go", "tcp"): 6, ("rust", "quic"): 6, ("rust", "tcp"): 6,
             ("grpc-go", "grpc"): 6, ("connect-go", "connect"): 6},
            self.cells("coverage"),
        )  # fmt: skip
        # Browsers run in their own tables, with the native clients over QUIC and connect-go's
        # for reference; their TrevRPC lanes run against both servers, and fetch has no client
        # streams.
        self.assertEqual(
            {("go", "quic"): 16, ("rust", "quic"): 16, ("connect-go", "connect"): 16,
             ("chromium", "webtransport"): 32, ("chromium", "websocket"): 32,
             ("chromium", "connect-web"): 8, ("chromium", "connect-web-h3"): 8,
             ("chromium", "grpc-web"): 8, ("chromium", "json"): 8, ("chromium", "json-h3"): 8},
            self.cells("browser"),
        )  # fmt: skip
        # Compression on the TrevRPC lanes: bidi at every size over WebTransport, the rest at
        # 1 KiB, in each of four modes, against both servers.
        self.assertEqual(
            {("go", "quic"): 20, ("rust", "quic"): 20,
             ("chromium", "webtransport"): 40, ("chromium", "websocket"): 24},
            self.cells("browser-compression"),
        )  # fmt: skip
        self.assertEqual(8, self.cells("browser-lossy")[("chromium", "webtransport")])
        self.assertEqual(2, self.cells("browser-lossy")[("chromium", "grpc-web")])
        self.assertEqual(2, self.cells("browser-lossy")[("chromium", "json")])
        # Priority runs the three paced scenarios at two sizes, each at its own rate, over both
        # transports, against the client's own server only; the baselines have no paced client.
        self.assertEqual(
            {("go", "quic"): 6, ("go", "tcp"): 6, ("rust", "quic"): 6, ("rust", "tcp"): 6},
            self.cells("priority"),
        )  # fmt: skip
        # Bursts run at two sizes and two worker counts, against the client's own server only; the
        # baselines have no burst client.
        self.assertEqual(
            {("go", "quic"): 4, ("go", "tcp"): 4, ("rust", "quic"): 4, ("rust", "tcp"): 4},
            self.cells("burst"),
        )  # fmt: skip
        # Validation runs each native client against its own server over QUIC, and Chromium over
        # WebTransport against the Go server, each cell with and without the client's check.
        self.assertEqual(
            {("go", "quic"): 48, ("rust", "quic"): 48, ("chromium", "webtransport"): 48},
            self.cells("validation"),
        )
        # Live frames run both scenarios at two loads over the three links, for each native client
        # over QUIC against its own server, and for Chromium over WebTransport against both.
        self.assertEqual(
            {("go", "quic"): 12, ("rust", "quic"): 12, ("chromium", "webtransport"): 24},
            self.cells("live"),
        )  # fmt: skip
        # Video frames run the three video scenarios at one load over the three links, on the
        # live table's cells.
        self.assertEqual(
            {("go", "quic"): 9, ("rust", "quic"): 9, ("chromium", "webtransport"): 18},
            self.cells("video"),
        )  # fmt: skip
        # Connection metadata runs with metadata, on TrevRPC only.
        self.assertEqual(
            {("go", "quic"): 12, ("go", "tcp"): 12, ("rust", "quic"): 12, ("rust", "tcp"): 12,
             ("grpc-go", "grpc"): 8, ("connect-go", "connect"): 8},
            self.cells("metadata"),
        )  # fmt: skip

    def test_tables_run_each_languages_baselines_where_they_compare_runtimes(self) -> None:
        # Each language's baselines, against their own server, or Python's and Swift's against
        # Go's; Erlang and Swift have no Connect client.
        peers = [
            ("grpc-rust", "grpc-rust", "grpc"), ("connect-rust", "connect-rust", "connect"),
            ("grpc-erlang", "grpc-erlang", "grpc"), ("connect-erlang", "connect-erlang", "connect"),
            ("grpc-python", "grpc-go", "grpc"), ("connect-python", "connect-go", "connect"),
            ("grpc-swift", "grpc-go", "grpc"), ("connect-swift", "connect-go", "connect"),
        ]  # fmt: skip

        def cells(table: str) -> dict[str, int]:
            args = run.parse_args(["--table", table, "--baseline", "go=go"])
            matrix = run.build_matrix(args)
            counts = {
                client: sum(
                    len(matrix.cells(client, server, transport, profile))
                    for profile in args.netem or [None]
                )
                for client, server, transport in peers
            }
            return {client: count for client, count in counts.items() if count}

        # The comparison and lossy tables run every one of them as they run Go's.
        grpc_go = self.cells("comparison")[("grpc-go", "grpc")]
        self.assertEqual(
            dict.fromkeys(
                ["grpc-rust", "connect-rust", "grpc-erlang", "grpc-python", "connect-python",
                 "grpc-swift"],
                grpc_go,
            ),
            cells("comparison"),
        )  # fmt: skip
        self.assertEqual(self.cells("lossy")[("grpc-go", "grpc")], cells("lossy")["grpc-python"])
        # The link table runs Rust's next to Go's, with the compression modes they have.
        self.assertEqual({"grpc-rust": 9, "connect-rust": 3}, cells("link"))
        # The other tables run Go's only.
        for table in ("compression", "access", "coverage", "metadata", "browser"):
            with self.subTest(table=table):
                self.assertEqual({}, cells(table))

    def test_baselines_run_against_their_own_server_or_their_home_one(self) -> None:
        baselines = [
            NamedCommand(name, [name]) for name in ("go", "rust", "erlang", "python", "swift")
        ]

        def runs(language: str, ports: dict[str, int]) -> list[tuple[str, str, str]]:
            return [
                (client, server, transport)
                for client, server, _, transport in run.baseline_runs(
                    language, PortsServer(ports), baselines
                )
            ]

        self.assertEqual(
            [("grpc-go", "grpc-go", "grpc"), ("connect-go", "connect-go", "connect"),
             ("grpc-python", "grpc-go", "grpc"), ("connect-python", "connect-go", "connect"),
             ("grpc-swift", "grpc-go", "grpc"), ("connect-swift", "connect-go", "connect")],
            runs("go", {"grpc": 1, "connect": 2, "connect_h3": 2}),
        )  # fmt: skip
        self.assertEqual(
            [("grpc-rust", "grpc-rust", "grpc"), ("connect-rust", "connect-rust", "connect")],
            runs("rust", {"grpc": 1, "connect": 2}),
        )
        # A server runs only the protocols it reports.
        self.assertEqual([("grpc-erlang", "grpc-erlang", "grpc")], runs("erlang", {"grpc": 1}))

    def test_a_baseline_without_a_server_needs_its_home_baseline(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            _ = run.parse_args(["--baseline", "python=py"])
        args = run.parse_args(["--baseline", "go=go", "--baseline", "python=py"])
        self.assertEqual(["go", "python"], [baseline.name for baseline in args.baseline])

    def test_tables_run_the_erlang_client_against_its_own_server(self) -> None:
        def cells(table: str) -> dict[str, int]:
            args = run.parse_args(
                ["--table", table, "--server", "erlang=erlang", "--client", "erlang=erlang",
                 "--baseline", "go=baseline"]
            )  # fmt: skip
            matrix = run.build_matrix(args)
            return {
                transport: sum(
                    len(matrix.cells("erlang", "erlang", transport, profile))
                    for profile in args.netem or [None]
                )
                for transport in run.NATIVE_TRANSPORTS
            }

        # It runs the tables of its own server like the other runtimes.
        self.assertEqual({"quic": 12, "tcp": 12}, cells("comparison"))
        self.assertEqual({"quic": 48, "tcp": 0}, cells("validation"))
        self.assertEqual({"quic": 12, "tcp": 12}, cells("metadata"))
        self.assertEqual({"quic": 4, "tcp": 4}, cells("burst"))
        # Priority leaves out paced-bulk over QUIC, which completes nothing on Erlang (#893).
        self.assertEqual({"quic": 4, "tcp": 6}, cells("priority"))
        self.assertEqual({"quic": 12, "tcp": 0}, cells("live"))
        self.assertEqual({"quic": 9, "tcp": 0}, cells("video"))

    def test_tables_run_the_python_and_swift_clients_against_the_go_server(self) -> None:
        def cells(client: str, table: str, server: str) -> dict[str, int]:
            args = run.parse_args(
                ["--table", table, "--server", "go=go", "--server", "rust=rust",
                 "--client", f"{client}={client}"]
            )  # fmt: skip
            matrix = run.build_matrix(args)
            return {
                transport: sum(
                    len(matrix.cells(client, server, transport, profile))
                    for profile in args.netem or [None]
                )
                for transport in run.NATIVE_TRANSPORTS
            }

        # Python and Swift have no server, so they run the Go client's cells, against the Go
        # server only.
        for client in ("python", "swift"):
            with self.subTest(client=client):
                self.assertEqual({"quic": 12, "tcp": 12}, cells(client, "comparison", "go"))
                self.assertEqual({"quic": 0, "tcp": 0}, cells(client, "comparison", "rust"))
                self.assertEqual({"quic": 18, "tcp": 15}, cells(client, "lossy", "go"))
                self.assertEqual({"quic": 48, "tcp": 0}, cells(client, "validation", "go"))
                self.assertEqual({"quic": 12, "tcp": 0}, cells(client, "live", "go"))
                self.assertEqual({"quic": 0, "tcp": 0}, cells(client, "live", "rust"))
                self.assertEqual({"quic": 9, "tcp": 0}, cells(client, "video", "go"))

    def test_the_live_table_runs_two_loads_not_their_cross_product_over_three_links(self) -> None:
        args = run.parse_args(["--table", "live", "--baseline", "go=b"])

        self.assertEqual(["live", "live-droppable"], args.scenarios)
        self.assertEqual([1], args.concurrency)
        self.assertEqual(["delay 10ms", *tables.GILBERT_ELLIOTT], args.netem)
        self.assertEqual((20.0, 3.0), (args.duration, args.warmup))
        matrix = run.build_matrix(args)
        cells = matrix.cells("go", "go", "quic", None)
        # 100 KiB at 60 a second, which the links cannot carry, is not one of them.
        self.assertEqual(
            [("live", 16384, 60), ("live", 102400, 10),
             ("live-droppable", 16384, 60), ("live-droppable", 102400, 10)],
            sorted((cell.scenario, cell.size, cell.rate) for cell in cells),
        )  # fmt: skip

    def test_the_video_table_runs_one_load_of_the_three_video_scenarios(self) -> None:
        args = run.parse_args(["--table", "video", "--baseline", "go=b"])

        self.assertEqual(list(run.VIDEO_SCENARIOS), args.scenarios)
        self.assertEqual(["delay 10ms", *tables.GILBERT_ELLIOTT], args.netem)
        cells = run.build_matrix(args).cells("go", "go", "quic", None)
        self.assertEqual(
            [(scenario, 16384, 60) for scenario in run.VIDEO_SCENARIOS],
            sorted((cell.scenario, cell.size, cell.rate) for cell in cells),
        )

    def test_explicit_flags_override_the_table(self) -> None:
        args = run.parse_args(
            ["--table", "lossy", "--netem", "delay 1ms", "--sizes", "64", "--baseline", "go=b"]
        )

        self.assertEqual(["delay 1ms"], args.netem)
        self.assertEqual([64], args.sizes)
        self.assertEqual(20.0, args.duration)

    def test_impaired_tables_run_long_windows(self) -> None:
        lossy = run.parse_args(["--table", "lossy", "--baseline", "go=b"])
        access = run.parse_args(["--table", "access", "--baseline", "go=b"])

        browser = run.parse_args(["--table", "browser-lossy", "--baseline", "go=b"])
        live = run.parse_args(["--table", "live", "--baseline", "go=b"])

        # Burst loss, deep queues and outages every 5 s all need long windows.
        for table in (lossy, access, browser, live):
            self.assertEqual((20.0, 3.0), (table.duration, table.warmup))

    def test_the_burst_table_holds_about_twenty_bursts_of_a_worker_per_window(self) -> None:
        burst = run.parse_args(["--table", "burst", "--baseline", "go=b"])

        # A burst a second, and the warmup takes the first, which opens the stream.
        self.assertEqual(
            (20.0, 2.0, 1.0, 100), (burst.duration, burst.warmup, burst.pause, burst.messages)
        )
        self.assertEqual(1.0, run.build_matrix(burst).pause)


def timeline(start: float, msgs: list[int], bucket_ms: int = 100) -> dict[str, object]:
    return {"start_unix_us": round(start * 1e6), "bucket_ms": bucket_ms, "msgs": msgs}


FAKE_CLIENT = """\
import json, sys
argv = sys.argv[1:]
with open(sys.argv[0] + ".log", "a") as log:
    log.write(json.dumps(argv) + "\\n")
flag = lambda name: argv[argv.index(name) + 1]
transport = {"quic": "http3", "tcp": "http2"}[flag("--transport")]
result = {RESULT}
print(json.dumps({**result, "scenario": flag("--scenario"), "transport": transport,
                  "size": int(flag("--size")), "concurrency": int(flag("--concurrency"))}))
"""


class RemoteTest(unittest.TestCase):
    def test_runs_the_clients_against_the_remote_server(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            client = root / "client.py"
            _ = client.write_text(FAKE_CLIENT.replace("{RESULT}", repr(RESULT)), encoding="utf-8")
            args = run.parse_args(
                ["--table", "access", "--remote", "go=bench.example.com:4433",
                 "--ca", "/etc/ssl/certs/ca-certificates.crt", "--round-trip-ms", "34",
                 "--client", f"android={shutil.which('python3')} -I {client}"]
            )  # fmt: skip
            self.assertEqual([], args.netem)

            runner = run.execute(args, root, root)
            calls = [
                cast(list[str], json.loads(line))
                for line in (root / "client.py.log").read_text().splitlines()
            ]
            records = [
                json.loads(line) for line in (root / "results.jsonl").read_text().splitlines()
            ]

        self.assertEqual([], runner.failures)
        # The lossy cells the Android client runs: four scenarios at 1 KiB over both transports,
        # and paced over QUIC; it refuses unreliable-paced.
        cells = sorted((call[call.index("--scenario") + 1], call[call.index("--transport") + 1])
                       for call in calls)  # fmt: skip
        self.assertEqual(
            sorted([(scenario, transport) for scenario in ("unary", "bidi", "server-stream",
                    "client-stream") for transport in ("quic", "tcp")] + [("paced", "quic")]),
            cells,
        )  # fmt: skip
        tcp = next(call for call in calls if "tcp" in call)
        self.assertEqual(
            ["bench", "--addr", "bench.example.com:4433", "--tcp-addr", "bench.example.com:4433",
             "--ca", "/etc/ssl/certs/ca-certificates.crt", "--server-name", "bench.example.com"],
            tcp[:9],
        )  # fmt: skip
        # Round trips are late after twice the measured round trip; streaming calls never are.
        for call in calls:
            scenario = call[call.index("--scenario") + 1]
            late = ["--slow-us", "68000"]
            self.assertEqual(scenario in ("unary", "bidi", "paced"), "--slow-us" in call, call)
            if "--slow-us" in call:
                self.assertEqual(late, call[call.index("--slow-us") :][:2])
            self.assertNotIn("--timeline-ms", call)
        self.assertEqual(9, len(records))
        self.assertEqual(
            {("android", "go", "bench.example.com:4433", 34.0)},
            {(r["client"], r["server"], r["remote"], r["round_trip_ms"]) for r in records},
        )

    def test_remote_needs_a_client_and_a_ca_and_no_servers(self) -> None:
        remote = ["--remote", "go=bench.example.com:4433", "--ca", "ca.pem"]
        for argv in (
            ["--remote", "go=bench.example.com:4433", "--client", "go=go"],
            [*remote],
            [*remote, "--client", "go=go", "--server", "go=go"],
            [*remote, "--client", "go=go", "--browser", "chromium"],
            [*remote, "--client", "go=go", "--netem", "delay 10ms"],
            [*remote, "--client", "go=go", "--scenarios", "unary,live"],
            [*remote, "--client", "go=go", "--table", "live"],
            [*remote, "--client", "go=go", "--payload", "records", "--compressions", "dictionary"],
            ["--remote", "go=bench.example.com", "--ca", "ca.pem", "--client", "go=go"],
            ["--server", "go=go", "--client", "go=go", "--ca", "ca.pem"],
            ["--server", "go=go", "--client", "go=go", "--round-trip-ms", "34"],
        ):
            with (
                self.subTest(argv=argv),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                _ = run.parse_args(argv)

    def test_a_remote_run_leaves_the_live_scenarios_out_of_the_default_ones(self) -> None:
        # The client and the server of a live scenario must share a wall clock.
        args = run.parse_args(
            ["--remote", "go=bench.example.com:4433", "--ca", "ca.pem", "--client", "go=go"]
        )

        self.assertEqual(
            [scenario for scenario in run.SCENARIOS if scenario not in run.LIVE_SCENARIOS],
            args.scenarios,
        )
        _ = run.parse_args(
            ["--remote", "go=bench.example.com:4433", "--ca", "ca.pem", "--client", "go=go",
             "--scenarios", "unary"]
        )  # fmt: skip

    def test_remote_addresses_take_ipv6_hosts(self) -> None:
        remote = run.remote_server("go=[2001:db8::1]:4433")

        self.assertEqual(run.Remote("go", "[2001:db8::1]:4433", "2001:db8::1"), remote)


FAKE_ANDROID = """\
import json, os, sys
argv = sys.argv[1:]
with open(sys.argv[0] + ".log", "a") as log:
    log.write(json.dumps(argv) + "\\n")
if argv[0] == "emulator":
    print(json.dumps({"env": {"TREVRPC_TEST_EMULATOR": "emulator-5554"}}), flush=True)
    sys.stdin.read()
    sys.exit(0)
flag = lambda name: argv[argv.index(name) + 1]
transport = {"quic": "http3", "tcp": "http2"}[flag("--transport")]
result = {RESULT}
print(json.dumps({**result, "scenario": flag("--scenario"), "transport": transport,
                  "emulator": os.environ.get("TREVRPC_TEST_EMULATOR")}))
"""

FAKE_SERVER = """\
import json, sys
print(json.dumps({"native": 1001, "qmux": 1002, "http3": 1003, "http2": 1004}), flush=True)
sys.stdin.read()
"""


class PortsServer(run.Server):
    """A Server named fake that reports only these ports."""

    def __init__(self, ports: dict[str, int]) -> None:
        self.name = "fake"
        self.ports = ports


class AndroidEmulatorTest(unittest.TestCase):
    def test_the_android_client_runs_on_the_emulator_its_command_boots(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            android, server = root / "android.py", root / "server.py"
            _ = android.write_text(FAKE_ANDROID.replace("{RESULT}", repr(RESULT)), "utf-8")
            _ = server.write_text(FAKE_SERVER, encoding="utf-8")
            python = shutil.which("python3")
            args = run.parse_args(
                ["--server", f"go={python} -I {server}",
                 "--client", f"android={python} -I {android}", "--android-emulator",
                 "--scenarios", "unary", "--sizes", "64",
                 "--concurrency", "1", "--duration", "0.1", "--warmup", "0"]
            )  # fmt: skip
            with contextlib.redirect_stderr(io.StringIO()):
                runner = run.execute(args, root, root)
            calls = [
                cast(list[str], json.loads(line))
                for line in (root / "android.py.log").read_text().splitlines()
            ]
            records = [
                json.loads(line) for line in (root / "results.jsonl").read_text().splitlines()
            ]
            certificate = (root / "cert.pem").read_bytes()

        self.assertEqual([], runner.failures)
        boot = calls[0]
        self.assertEqual(["emulator", "--ca", str(root / "ca.pem")], boot[:3])
        self.assertEqual(["--output", str(root / "android-emulator")], boot[5:])
        # The client calls over HTTP/3 and HTTP/2, at the ports the server serves them on.
        quic, tcp = calls[1], calls[2]
        self.assertEqual(["--addr", "127.0.0.1:1003"], quic[1:3])
        self.assertEqual(["--tcp-addr", "127.0.0.1:1004"], tcp[3:5])
        self.assertEqual(["emulator-5554"] * 2, [record["emulator"] for record in records])
        # The certificate is valid for the emulator's alias for the host.
        der = ssl.PEM_cert_to_DER_cert(certificate.decode())
        self.assertIn(bytes([10, 0, 2, 2]), der)

    def test_only_the_android_transport_whose_port_is_missing_is_skipped(self) -> None:
        tls = ["--ca", "cert.pem"]
        server = PortsServer({"native": 1, "qmux": 2, "http3": 3})

        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            self.assertEqual(
                [("quic", ["--addr", "127.0.0.1:3", *tls])],
                run.native_transports(server, "android", tls),
            )
        self.assertIn("skipping android over tcp against fake: the server does not serve http2",
                      stderr.getvalue())  # fmt: skip
        only_http2 = PortsServer({"native": 1, "qmux": 2, "http2": 4})
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(
                [("tcp", ["--addr", "127.0.0.1:4", "--tcp-addr", "127.0.0.1:4", *tls])],
                run.native_transports(only_http2, "android", tls),
            )

    def test_a_server_without_a_native_port_fails_the_run_for_the_other_clients(self) -> None:
        server = PortsServer({"native": 1, "http3": 3, "http2": 4})

        with self.assertRaisesRegex(run.RunnerError, "did not report a 'qmux' port"):
            _ = run.native_transports(server, "go", [])

    def test_the_emulator_needs_the_android_client_and_local_servers(self) -> None:
        for argv in (
            ["--server", "go=go", "--client", "go=go", "--android-emulator"],
            ["--remote", "go=bench.example.com:4433", "--ca", "ca.pem",
             "--client", "android=android", "--android-emulator"],
        ):  # fmt: skip
            with (
                self.subTest(argv=argv),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                _ = run.parse_args(argv)

    def test_an_emulator_that_reports_no_environment_fails(self) -> None:
        self.assertEqual({"A": "b"}, run.emulator_env('{"env": {"A": "b"}}'))
        for line in ("ready", "[]", '{"env": {"A": 1}}', '{"serial": "emulator-5554"}'):
            with self.subTest(line=line), self.assertRaises(run.RunnerError):
                _ = run.emulator_env(line)


class AndroidClientTest(unittest.TestCase):
    """The Android client lists the scenarios it runs in its host script and its instrumented test
    too, which no runner imports; the tables must skip exactly the others."""

    ROOT = Path(__file__).resolve().parents[1] / "trevrpc-kotlin" / "interop-android"

    def host_scenarios(self) -> tuple[str, ...]:
        tree = ast.parse((self.ROOT / "bench.py").read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "SCENARIOS" for target in node.targets
            ):
                return cast(tuple[str, ...], ast.literal_eval(node.value))
        raise AssertionError("bench.py has no SCENARIOS")

    def device_scenarios(self) -> tuple[str, ...]:
        config = self.ROOT / "src/main/kotlin/zip/trev/trevrpc/interop/bench/BenchConfig.kt"
        match = re.search(r"val BENCH_SCENARIOS =\s*listOf\(([^)]*)\)", config.read_text("utf-8"))
        if match is None:
            raise AssertionError("BenchConfig.kt has no BENCH_SCENARIOS")
        return tuple(re.findall(r'"([^"]+)"', match.group(1)))

    def test_tables_run_the_scenarios_the_android_client_runs(self) -> None:
        self.assertEqual(tables.ANDROID_SCENARIOS, self.host_scenarios())
        self.assertEqual(tables.ANDROID_SCENARIOS, self.device_scenarios())

    def test_tables_skip_payloads_compression_and_connections_for_android(self) -> None:
        cell = tables.Cell(
            client="android", server="go", transport="quic", scenario="unary", payload="repeat",
            compression="none", size=64, metadata_size=0, metadata_scope="call",
            concurrency=4, connections=1, rate=None, validation=None, netem=None,
        )  # fmt: skip

        self.assertFalse(tables.refused(cell))
        self.assertTrue(tables.refused(replace(cell, scenario="unreliable-paced")))
        self.assertTrue(tables.refused(replace(cell, payload="records")))
        self.assertTrue(tables.refused(replace(cell, compression="stream")))
        self.assertTrue(tables.refused(replace(cell, connections=2)))

    def test_tables_check_requests_on_the_client_only_where_the_client_does(self) -> None:
        cell = tables.Cell(
            client="android", server="go", transport="quic", scenario="validation-unary",
            payload="repeat", compression="none", size=64, metadata_size=0, metadata_scope="call",
            concurrency=1, connections=1, rate=None, validation="cel", netem=None,
            client_validation="on",
        )  # fmt: skip

        self.assertFalse(tables.refused(cell))
        for client in ("go", "rust", "erlang", "python", "swift", "chromium", "firefox"):
            with self.subTest(client=client):
                self.assertFalse(tables.refused(replace(cell, client=client)))
        # A client that does not check requests itself runs only the server's checks.
        self.assertTrue(tables.refused(replace(cell, client="other")))
        self.assertFalse(tables.refused(replace(cell, client="other", client_validation="off")))

    def test_tables_run_no_android_cell_with_the_records_payload(self) -> None:
        def cells(table: str) -> dict[str, int]:
            args = run.parse_args(
                ["--table", table, "--server", "go=go", "--client", "android=android",
                 "--android-emulator"]
            )  # fmt: skip
            matrix = run.build_matrix(args)
            return {
                transport: sum(
                    len(matrix.cells("android", "go", transport, profile))
                    for profile in args.netem or [None]
                )
                for transport in run.NATIVE_TRANSPORTS
            }

        # It runs neither live scenario.
        self.assertEqual({"quic": 0, "tcp": 0}, cells("live"))
        # The compression tables' uncompressed cells send records, which the client refuses.
        self.assertEqual({"quic": 0, "tcp": 0}, cells("compression"))
        self.assertEqual({"quic": 0, "tcp": 0}, cells("browser-compression"))
        self.assertEqual({"quic": 12, "tcp": 12}, cells("comparison"))
        # It runs the burst table, whose HTTP/2 reads #867 sizes, over both protocols.
        self.assertEqual({"quic": 4, "tcp": 4}, cells("burst"))
        # It runs the validation table over QUIC, each cell with and without checking the
        # requests itself.
        self.assertEqual({"quic": 48, "tcp": 0}, cells("validation"))


class TailTest(unittest.TestCase):
    def test_a_link_asks_for_late_counts_and_timelines_with_outages(self) -> None:
        self.assertEqual([], run.link_flags(None, "unary"))
        self.assertEqual(["--slow-us", "40000"], run.link_flags("delay 10ms loss 1%", "bidi"))
        outages = "delay 35ms up rate 12mbit down rate 40mbit outage 170ms every 5s"
        self.assertEqual(
            ["--slow-us", "140000", "--timeline-ms", "50"], run.link_flags(outages, "paced")
        )
        self.assertEqual([], run.link_flags("rate 10mbit", "unary"))
        # A real link's round trip, measured beforehand, when there is no emulated one.
        self.assertEqual(["--slow-us", "68000"], run.link_flags(None, "unary", 0.034))
        self.assertEqual([], run.link_flags(None, "client-stream", 0.034))
        self.assertEqual(["--slow-us", "40000"], run.link_flags("delay 10ms", "bidi", 0.034))
        # A streaming call takes as long as its messages need, so it is never late.
        self.assertEqual(["--timeline-ms", "50"], run.link_flags(outages, "server-stream"))

    def test_late_share_of_operations_and_of_paced_messages(self) -> None:
        unary = run.parse_result("go", "go", json.dumps({**RESULT, "slow": 25}))
        self.assertEqual(25.0, unary.late_percent)
        paced = {**RESULT, "scenario": "paced", "msgs": 90, "lost": 10, "slow": 5}
        # A paced message that never arrived in time is late too.
        self.assertEqual(15.0, run.parse_result("go", "go", json.dumps(paced)).late_percent)
        self.assertIsNone(run.parse_result("go", "go", json.dumps(RESULT)).late_percent)
        # The slow count of a live run is of staleness samples, which the result has no count of.
        live = {**LIVE, "slow": 100}
        self.assertIsNone(run.parse_result("go", "go", json.dumps(live)).late_percent)

    def test_recovery_runs_from_the_outage_to_the_rate_coming_back(self) -> None:
        # 100 ms buckets from t=100: ten a bucket, nothing during the outage from 101.0 to
        # 101.2, then 3, 5, 9 and 10 a bucket. The first quarter second (3 buckets, rounded up)
        # back to 90% of 10 a bucket starts at 101.4 (9, 10, 10), 0.2 s after the outage.
        msgs = [10] * 10 + [0, 0, 3, 5, 9, 10, 10, 10, 10, 10]
        record = {**RESULT, "timeline": timeline(100.0, msgs)}
        self.assertEqual([0.2], [round(t, 6) for t in run.recoveries(record, [(101.0, 101.2)])])

    def test_no_recovery_before_the_next_outage_lasts_until_it(self) -> None:
        msgs = [10] * 10 + [0, 0, 1, 1, 1, 1, 0, 0, 1, 1]
        record = {**RESULT, "timeline": timeline(100.0, msgs)}
        outages = [(101.0, 101.2), (101.6, 101.8)]
        # The second outage has no clean baseline second, but a full one still counts.
        self.assertEqual([0.4, 0.2], [round(t, 6) for t in run.recoveries(record, outages)])

    def test_outages_without_a_baseline_second_are_left_out(self) -> None:
        record = {**RESULT, "timeline": timeline(100.0, [10] * 20)}
        self.assertEqual([], run.recoveries(record, [(100.5, 100.7)]))
        self.assertEqual([], run.recoveries(RESULT, [(101.0, 101.2)]))

    def test_the_median_recovery_goes_in_the_result(self) -> None:
        msgs = [10] * 10 + [0, 0, 10, 10, 10] + [10] * 5 + [0, 0, 0, 10, 10, 10] + [10] * 4
        result = run.parse_result(
            "go", "go", json.dumps({**RESULT, "timeline": timeline(100.0, msgs)})
        )
        outaged = run.with_outages(result, [(101.0, 101.2), (102.0, 102.3)])
        self.assertEqual(0.0, outaged.recovery_ms)
        self.assertEqual([0.0, 0.0], outaged.record["recoveries_ms"])
        self.assertIs(result, run.with_outages(result, []))


class RepeatTest(unittest.TestCase):
    def results(self, *rates: float) -> list[run.Result]:
        return [
            run.parse_result("go", "go", json.dumps({**RESULT, "msgs_per_sec": rate}))
            for rate in rates
        ]

    def test_two_runs_agree_when_they_differ_by_at_most_the_tolerance(self) -> None:
        self.assertTrue(run.agree(self.results(1000, 1030), 3))
        self.assertFalse(run.agree(self.results(1000, 1031), 3))
        self.assertTrue(run.agree(self.results(1000, 1300, 1290), 3))
        self.assertFalse(run.agree(self.results(1000), 3))

    def test_cells_stop_repeating_once_two_runs_agree(self) -> None:
        rates = iter([1000.0, 1300.0, 1290.0, 999.0])
        runner = run.Runner(
            run.Matrix(["unary"], [64], [0], [1], 0.2, 0, 10, repeat=5, tolerance=3), Path("/")
        )
        calls: list[str] = []

        def run_once(name: str, *_: object) -> run.Result:
            calls.append(name)
            return self.results(next(rates))[0]

        runner.run_once = run_once  # pyrefly: ignore[bad-assignment, method-assign]
        with tempfile.TemporaryDirectory() as out:
            runner.out = Path(out)
            runner.run_one("cell", "go", "go", None, [])

        # 1000 and 1300 differ by 30%; 1300 and 1290 agree within 3% of the median, 1290.
        self.assertEqual(["cell-r1", "cell-r2", "cell-r3"], calls)
        self.assertEqual(1290.0, runner.results[0].msgs_per_sec)

    def test_the_median_comes_from_runs_without_failed_operations(self) -> None:
        failed = run.parse_result(
            "go", "go", json.dumps({**RESULT, "msgs_per_sec": 1100, "errors": 3})
        )
        results = [*self.results(900, 1000), failed]
        median = run.median_run(results)
        self.assertEqual(900.0, median.msgs_per_sec)
        self.assertEqual(1, median.record["failed_runs"])
        self.assertEqual([900.0, 1000.0, 1100.0], median.record["msgs_per_sec_runs"])
        # When every run failed some, the median is of them all.
        self.assertEqual(1100.0, run.median_run([failed]).msgs_per_sec)

    def test_a_run_with_failed_operations_agrees_with_none(self) -> None:
        failed = run.parse_result(
            "go", "go", json.dumps({**RESULT, "msgs_per_sec": 1010, "errors": 3})
        )
        self.assertFalse(run.agree([*self.results(1000), failed], 3))


class FailureTest(unittest.TestCase):
    def test_a_failed_run_keeps_why_and_the_end_of_its_log(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            runner = run.Runner(run.Matrix(["unary"], [64], [0], [1], 0.2, 0, 10), Path(out))
            command = [
                "sh",
                "-c",
                "echo starting >&2; echo >&2; echo 'call failed: reset' >&2; exit 3",
            ]
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertIsNone(runner.run_once("cell", "go", "go", None, command))

            self.assertEqual(
                [run.Failure("cell", [f"exited 3 (see {out}/cell.log)", "starting",
                                      "call failed: reset"])],
                runner.failures,
            )  # fmt: skip

    def test_a_failed_run_keeps_what_the_server_logged_meanwhile(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            runner = run.Runner(run.Matrix(["unary"], [64], [0], [1], 0.2, 0, 10), Path(out))
            server = FakeServer(Path(out) / "server-go.log")
            _ = server.log.write_text("level=WARN msg=earlier\n")
            runner.server = server
            command = ["sh", "-c", f"echo 'level=ERROR msg=stuck' >>{server.log}; exit 1"]
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertIsNone(runner.run_once("cell", "go", "go", None, command))

            self.assertEqual(
                [run.Failure("cell", [f"exited 1 (see {out}/cell.log)",
                                      "server go: level=ERROR msg=stuck"])],
                runner.failures,
            )  # fmt: skip


# What a TrevRPC client prints when its window completed nothing, and the baselines' result line
# when every call in it failed, or some.
STARVED = "echo 'no operation completed in the 200ms measured window (0 failed)' >&2; exit 1"
# What the browser client prints when its WebSocket did not open in time.
UNCONNECTED = (
    "echo 'trevrpc-interop-browser bench: could not connect: Cancelled: connection cancelled "
    "after 10000 ms: the WebSocket was still opening' >&2; exit 1"
)
NO_OPS = "echo '" + json.dumps({**RESULT, "ops": 0, "msgs": 0, "errors": 2, "ops_per_sec": 0}) + "'"
SOME_FAILED = "echo '" + json.dumps({**RESULT, "errors": 1}) + "'"
PASSED = "echo '" + json.dumps(RESULT) + "'"


class Cell:
    """A cell run once in OUT, whose Nth run runs the Nth shell command of RUNS."""

    def __init__(self, out: str, *runs: str) -> None:
        self.out: Path = Path(out)
        self.runner: run.Runner = run.Runner(
            run.Matrix(["unary"], [64], [0], [1], 0.2, 0, 10), self.out
        )
        cases = " ".join(f"{index}) {command};;" for index, command in enumerate(runs, 1))
        count = "n=$(($(cat runs 2>/dev/null || echo 0) + 1)); echo $n >runs"
        script = f"cd {out}; {count}; case $n in {cases} esac"
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            self.result: run.Result | None = self.runner.run_once(
                "cell", "go", "go", None, ["sh", "-c", script]
            )
        self.stderr: str = stderr.getvalue()

    @property
    def runs(self) -> int:
        return int((self.out / "runs").read_text())


class RetryTest(unittest.TestCase):
    def test_a_run_that_completes_no_operation_runs_again(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            cell = Cell(out, STARVED, STARVED, PASSED)

            self.assertIsNotNone(cell.result)
            self.assertEqual([], cell.runner.failures)
            self.assertEqual(3, cell.runs)
            # Each retried run's reason stays in the output.
            self.assertIn(
                f"retrying: cell completed no operation: exited 1 (see {out}/cell.log): "
                "no operation completed in the 200ms measured window (0 failed)",
                cell.stderr,
            )
            self.assertIn("retrying: cell-retry1 completed no operation: exited 1", cell.stderr)
            # Every run keeps its log.
            self.assertIn("no operation completed", (Path(out) / "cell.log").read_text())
            self.assertIn("no operation completed", (Path(out) / "cell-retry1.log").read_text())
            self.assertTrue((Path(out) / "cell-retry2.log").exists())

    def test_a_run_whose_every_call_failed_runs_again(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            cell = Cell(out, NO_OPS, PASSED)

            self.assertIsNotNone(cell.result)
            self.assertEqual([], cell.runner.failures)
            self.assertEqual(2, cell.runs)

    def test_a_cell_that_never_completes_an_operation_still_fails(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            cell = Cell(out, STARVED, STARVED, STARVED, PASSED)

            self.assertIsNone(cell.result)
            self.assertEqual(3, cell.runs)
            self.assertEqual(
                [run.Failure("cell", [
                    f"exited 1 (see {out}/cell-retry2.log): "
                    "no operation completed in the 200ms measured window (0 failed), "
                    "after 2 earlier run(s) completed no operation",
                    "no operation completed in the 200ms measured window (0 failed)",
                ])],
                cell.runner.failures,
            )  # fmt: skip

    def test_a_cell_whose_every_call_always_fails_still_fails(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            cell = Cell(out, NO_OPS, NO_OPS, NO_OPS, PASSED)

            self.assertEqual(3, cell.runs)
            self.assertEqual(1, len(cell.runner.failures))
            self.assertTrue(cell.runner.failures[0].details[0].startswith("reported errors: "))

    def test_a_run_that_did_not_connect_runs_again(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            cell = Cell(out, UNCONNECTED, PASSED)

            self.assertIsNotNone(cell.result)
            self.assertEqual([], cell.runner.failures)
            self.assertEqual(2, cell.runs)
            self.assertIn(
                f"retrying: cell did not connect: exited 1 (see {out}/cell.log): "
                "trevrpc-interop-browser bench: could not connect: Cancelled:",
                cell.stderr,
            )
            self.assertIn("could not connect", (Path(out) / "cell.log").read_text())

    def test_a_cell_that_never_connects_still_fails(self) -> None:
        with tempfile.TemporaryDirectory() as out:
            cell = Cell(out, UNCONNECTED, STARVED, UNCONNECTED, PASSED)

            self.assertIsNone(cell.result)
            self.assertEqual(3, cell.runs)
            self.assertEqual(1, len(cell.runner.failures))
            # Every kind of retry is counted, once each.
            self.assertTrue(
                cell.runner.failures[0]
                .details[0]
                .endswith(
                    "the WebSocket was still opening, "
                    "after 2 earlier run(s) did not connect or completed no operation"
                ),
                cell.runner.failures[0].details[0],
            )

    def test_other_failures_fail_at_once(self) -> None:
        for command in [
            SOME_FAILED,
            "echo 'call failed: reset' >&2; exit 1",
            "echo nonsense",
            # Only the client's last line says whether the window completed nothing.
            "echo 'no operation completed earlier' >&2; echo 'panic: boom' >&2; exit 2",
            "echo 'could not connect earlier' >&2; echo 'panic: boom' >&2; exit 2",
        ]:
            with self.subTest(command=command), tempfile.TemporaryDirectory() as out:
                cell = Cell(out, command, PASSED)

                self.assertEqual(1, cell.runs)
                self.assertEqual(1, len(cell.runner.failures))
                self.assertNotIn("retrying", cell.stderr)


class FakeServer(run.Server):
    """A Server with only a log, which a cell's command appends to."""

    def __init__(self, log: Path) -> None:
        self.name = "go"
        self.log = log


if __name__ == "__main__":
    _ = unittest.main()
