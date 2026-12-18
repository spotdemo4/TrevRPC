"""Unit tests for the runner harness. Run with `python3 -I -m unittest discover -s interop`."""

import argparse
import contextlib
import io
import os
import select
import shlex
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import harness


def fake_server(root: Path, *lines: str) -> list[str]:
    """Writes an executable shell script and returns the command that runs it."""
    path = root / "fake-server"
    _ = path.write_text("#!/bin/sh\n" + "\n".join(lines) + "\n", encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return [str(path)]


class ArgumentsTest(unittest.TestCase):
    def test_named_command_splits_at_the_first_equals_sign(self) -> None:
        self.assertEqual(
            harness.NamedCommand("go", ["trevrpc-interop-go", "--flag=a b"]),
            harness.named_command("go=trevrpc-interop-go '--flag=a b'"),
        )

    def test_named_command_rejects_missing_names(self) -> None:
        for value in ["trevrpc-interop-go", "=trevrpc-interop-go", "go="]:
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                _ = harness.named_command(value)

    def test_comma_list_drops_empty_items(self) -> None:
        self.assertEqual(["a", "b"], harness.comma_list("a,,b,"))
        self.assertEqual([], harness.comma_list(""))


class ParseWithDefaultsTest(unittest.TestCase):
    def parse(self, argv: list[str], defaults: str | None) -> argparse.Namespace:
        parser = argparse.ArgumentParser()
        _ = parser.add_argument("--server", action="append", default=[])
        _ = parser.add_argument("--browser", action="append", default=[])
        _ = parser.add_argument("--out")
        with mock.patch.dict(os.environ, clear=False) as environment:
            _ = environment.pop(harness.DEFAULTS_VARIABLE, None)
            if defaults is not None:
                environment[harness.DEFAULTS_VARIABLE] = defaults
            args = harness.parse_with_defaults(parser, argv, ("server", "browser"))
            self.assertNotIn(harness.DEFAULTS_VARIABLE, os.environ)
        return args

    def test_uses_the_defaults_alongside_other_options(self) -> None:
        args = self.parse(["--out", "dir"], "--server 'go=a b' --browser chromium")

        self.assertEqual((["go=a b"], ["chromium"], "dir"), (args.server, args.browser, args.out))

    def test_an_explicit_matrix_option_replaces_every_default(self) -> None:
        args = self.parse(["--browser", "safari"], "--server go=a --browser chromium")

        self.assertEqual(([], ["safari"]), (args.server, args.browser))

    def test_without_defaults_parses_as_usual(self) -> None:
        self.assertEqual([], self.parse([], None).server)


_real_killpg = os.killpg


def killpg_denied(pgid: int, signal_number: int) -> None:
    """Signals a group, then fails as when what is left of it belongs to another user, such as
    the root command of a sudo that has exited, which keeps the group alive."""
    with contextlib.suppress(ProcessLookupError):
        _real_killpg(pgid, signal_number)
    raise PermissionError(1, "Operation not permitted")


class RunWithDeadlineTest(unittest.TestCase):
    def test_captures_stdout_and_status(self) -> None:
        result = harness.run_with_deadline(
            ["sh", "-c", "echo out; exit 3"], 10, stdout=subprocess.PIPE
        )

        self.assertEqual(harness.Completed(3, "out\n"), result)

    def test_stops_the_whole_process_group_at_the_deadline(self) -> None:
        # The grandchild inherits the pipe as its stdout, so the pipe ends only once every
        # process of the group is gone.
        read_end, write_end = os.pipe()
        try:
            result = harness.run_with_deadline(
                ["sh", "-c", "sleep 30 & sleep 30"], 0.2, stdout=write_end
            )
        finally:
            os.close(write_end)

        with os.fdopen(read_end) as pipe:
            ended, _, _ = select.select([pipe], (), (), 10)
            self.assertTrue(ended, "a process of the group outlived the deadline")
            self.assertEqual("", pipe.read())
        self.assertIsNone(result.returncode)

    def test_sends_sigquit_at_the_deadline_so_the_command_can_say_where_it_hung(self) -> None:
        # The shell writes its trap's output to stderr, the cell's log, before it exits.
        with tempfile.TemporaryFile("w+") as stderr:
            result = harness.run_with_deadline(
                ["sh", "-c", "trap 'echo dumped >&2; exit 2' QUIT; echo ready >&2; "
                 "while :; do sleep 0.01; done"],
                0.5,
                stderr=stderr,
            )  # fmt: skip
            _ = stderr.seek(0)
            self.assertEqual("ready\ndumped\n", stderr.read())
        self.assertIsNone(result.returncode)

    def test_stops_the_group_when_its_leader_exits_on_sigquit(self) -> None:
        # The leader's trap ends it, but the sleep it started keeps the pipe open until the
        # group is killed.
        read_end, write_end = os.pipe()
        try:
            result = harness.run_with_deadline(
                ["sh", "-c", "trap 'exit 2' QUIT; sleep 30 & while :; do sleep 0.01; done"],
                0.5,
                stdout=write_end,
            )
        finally:
            os.close(write_end)

        with os.fdopen(read_end) as pipe:
            ended, _, _ = select.select([pipe], (), (), 10)
            self.assertTrue(ended, "a process of the group outlived its leader")
            self.assertEqual("", pipe.read())
        self.assertIsNone(result.returncode)

    def test_terminates_the_group_before_killing_it(self) -> None:
        # Like sudo, the leader outlives SIGQUIT and passes SIGTERM on to what it runs, which a
        # SIGKILL would leave running.
        with (
            tempfile.TemporaryFile("w+") as stderr,
            mock.patch.object(harness, "DUMP_GRACE", 0.2),
        ):
            result = harness.run_with_deadline(
                ["sh", "-c", "trap '' QUIT; trap 'echo terminated >&2; exit 0' TERM; "
                 "echo ready >&2; while :; do sleep 0.01; done"],
                0.5,
                stderr=stderr,
            )  # fmt: skip
            _ = stderr.seek(0)
            self.assertEqual("ready\nterminated\n", stderr.read())
        self.assertIsNone(result.returncode)

    def test_returns_what_a_captured_command_wrote_before_its_deadline(self) -> None:
        with mock.patch.object(harness, "DUMP_GRACE", 0.2):
            result = harness.run_with_deadline(
                ["sh", "-c", "trap '' QUIT; echo waiting; while :; do sleep 0.01; done"],
                0.5,
                stdout=subprocess.PIPE,
            )

        self.assertEqual(harness.Completed(None, "waiting\n"), result)

    def test_the_kill_grace_covers_every_process_of_the_group(self) -> None:
        # The leader exits on SIGTERM at once; what it started takes a while to clean up, and
        # would be killed half way if SIGKILL came when the leader exited.
        child = "trap 'sleep 0.3; echo cleaned >&2; exit 0' TERM; while :; do sleep 0.01; done"
        leader = (
            f"trap '' QUIT; trap 'exit 0' TERM; sh -c {shlex.quote(child)} & "
            "while :; do sleep 0.01; done"
        )
        with (
            tempfile.TemporaryFile("w+") as stderr,
            mock.patch.object(harness, "DUMP_GRACE", 0.2),
        ):
            result = harness.run_with_deadline(["sh", "-c", leader], 0.5, stderr=stderr)
            _ = stderr.seek(0)
            self.assertEqual("cleaned\n", stderr.read())
        self.assertIsNone(result.returncode)

    def test_a_group_left_with_processes_it_may_not_signal_is_given_up(self) -> None:
        # As when sudo exits and leaves its root command: signalling the group fails with EPERM,
        # and it never looks empty, so the runner waits out the grace and moves on.
        with (
            mock.patch.object(harness.os, "killpg", side_effect=killpg_denied),
            mock.patch.object(harness, "KILL_GRACE", 0.2),
        ):
            result = harness.run_with_deadline(
                ["sh", "-c", "trap 'exit 2' QUIT; while :; do sleep 0.01; done"], 0.5
            )

        self.assertIsNone(result.returncode)


class StopGroupTest(unittest.TestCase):
    def test_a_group_it_may_not_signal_is_killed_as_far_as_it_can_be(self) -> None:
        process = subprocess.Popen(["sleep", "30"], start_new_session=True)
        with process, mock.patch.object(harness.os, "killpg", side_effect=killpg_denied):
            harness.stop_group(process, grace=1)

        self.assertIsNotNone(process.returncode)


class ParseReadinessTest(unittest.TestCase):
    def test_accepts_the_readiness_line(self) -> None:
        self.assertEqual(
            harness.Readiness({"native": 4433, "qmux": 4436}, None),
            harness.parse_readiness('{"native":4433,"qmux":4436}'),
        )

    def test_a_partial_server_lists_its_scenarios(self) -> None:
        self.assertEqual(
            harness.Readiness({"native": 4433}, ["unary", "bidi"]),
            harness.parse_readiness('{"native":4433,"scenarios":["unary","bidi"]}'),
        )

    def test_rejects_malformed_lines(self) -> None:
        for line in [
            "",
            "ready",
            "[]",
            "{}",
            '{"native":0}',
            '{"native":true}',
            '{"native":"1"}',
            '{"scenarios":["unary"]}',
            '{"native":1,"scenarios":"unary"}',
            '{"native":1,"scenarios":[""]}',
            '{"native":1,"scenarios":[1]}',
        ]:
            with self.subTest(line=line), self.assertRaises(harness.RunnerError):
                _ = harness.parse_readiness(line)


class ServerTest(unittest.TestCase):
    def test_passes_tls_flags_and_reports_ports_until_stdin_closes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(
                root, 'echo "$@" >&2', "echo '{\"native\":4433}'", "cat >/dev/null"
            )
            certificate = harness.Certificate(root / "cert.pem", root / "key.pem", root / "ca.pem")

            server = harness.Server("fake", command, certificate, root, ["--web-root", "web"])
            problem = server.stop()

            self.assertIsNone(problem)
            self.assertEqual(4433, server.port("native"))
            self.assertEqual('{"native":4433}\n', (root / "server-fake.ports").read_text())
            self.assertEqual(
                f"server --cert {certificate.cert} --key {certificate.key} --web-root web",
                server.log.read_text().strip(),
            )
            with self.assertRaisesRegex(harness.RunnerError, "'qmux'"):
                _ = server.port("qmux")

    def test_reports_a_server_that_exits_before_its_ports(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, "echo broken >&2", "exit 3")
            certificate = harness.Certificate(root / "cert.pem", root / "key.pem", root / "ca.pem")

            with self.assertRaisesRegex(harness.RunnerError, "exited with 3(.|\n)*broken"):
                _ = harness.Server("fake", command, certificate, root)

    def test_reports_an_unclean_exit(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, "echo '{\"native\":1}'", "cat >/dev/null", "exit 1")
            certificate = harness.Certificate(root / "cert.pem", root / "key.pem", root / "ca.pem")

            server = harness.Server("fake", command, certificate, root)

            self.assertRegex(server.stop() or "", "exited with 1")

    def test_a_server_that_does_not_exit_gets_sigquit_and_its_log_is_reported(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(
                root,
                "trap 'echo goroutine 1 [select]: >&2; exit 2' QUIT",
                "echo '{\"native\":1}'",
                "while :; do sleep 0.05; done",
            )
            certificate = harness.Certificate(root / "cert.pem", root / "key.pem", root / "ca.pem")
            server = harness.Server("fake", command, certificate, root)

            stderr = io.StringIO()
            with (
                mock.patch.object(harness, "SHUTDOWN_TIMEOUT", 0.2),
                contextlib.redirect_stderr(stderr),
            ):
                failure = harness.stop_server(server)

            problem = "server fake did not exit within 0.2s; sent SIGQUIT and killed it"
            self.assertEqual(
                harness.Failure("server-fake", [problem, "goroutine 1 [select]:"]), failure
            )
            self.assertIn(f"{problem}\n--- {server.log}", stderr.getvalue())
            self.assertIn("goroutine 1 [select]:\n--- end of", stderr.getvalue())

    def test_a_clean_stop_reports_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, "echo '{\"native\":1}'", "cat >/dev/null")
            certificate = harness.Certificate(root / "cert.pem", root / "key.pem", root / "ca.pem")
            server = harness.Server("fake", command, certificate, root)

            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                self.assertIsNone(harness.stop_server(server))
            self.assertEqual("", stderr.getvalue())

    def test_server_details_are_the_lines_logged_after_an_offset(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, "echo before >&2", "echo '{\"native\":1}'", "cat")
            certificate = harness.Certificate(root / "cert.pem", root / "key.pem", root / "ca.pem")
            server = harness.Server("fake", command, certificate, root)
            self.assertIsNone(server.stop())

            offset = server.log_size()
            with server.log.open("a", encoding="utf-8") as log:
                _ = log.write("level=WARN msg=one\n\nlevel=ERROR msg=two\n")

            self.assertEqual(
                ["server fake: level=WARN msg=one", "server fake: level=ERROR msg=two"],
                harness.server_details(server, offset),
            )
            self.assertEqual(
                ["server fake: level=ERROR msg=two"], harness.server_details(server, offset, 1)
            )
            self.assertEqual(["before"], server.log_since(0)[:1])


class ServiceTest(unittest.TestCase):
    def test_a_service_reports_its_line_and_stops_on_eof(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, "echo '{\"env\": {}}'", "cat >/dev/null")

            service = harness.Service("emulator", "android", command, root / "log", 5)

            self.assertEqual('{"env": {}}', service.line)
            self.assertIsNone(service.stop())

    def test_a_service_that_never_reports_is_stopped_and_named(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, "echo booting >&2", "sleep 10")

            with (
                mock.patch.object(harness, "SHUTDOWN_TIMEOUT", 0.2),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaisesRegex(
                    harness.RunnerError,
                    "emulator android did not report that it is ready within 0.2s(.|\n)*booting",
                ),
            ):
                _ = harness.Service("emulator", "android", command, root / "log", 0.2)

    def test_a_certificate_covers_the_addresses_it_is_given(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            certificate = harness.generate_certificate(Path(temporary), ("10.0.2.2",))
            text = harness.run_checked(
                ["openssl", "x509", "-noout", "-ext", "subjectAltName", "-in",
                 str(certificate.cert)]
            )  # fmt: skip

        self.assertIn("DNS:localhost, IP Address:127.0.0.1, IP Address:10.0.2.2", text)


class ScenarioExemptionTest(unittest.TestCase):
    def test_erlang_is_exempt_from_editions_alone(self) -> None:
        for client, server in [("go", "erlang"), ("erlang", "go"), (None, "erlang")]:
            with self.subTest(client=client, server=server):
                exemption = harness.scenario_exemption("editions", client, server)
                assert exemption is not None
                self.assertEqual(("erlang", "editions"), (exemption.runtime, exemption.scenario))
        self.assertIsNone(harness.scenario_exemption("unary", "go", "erlang"))
        self.assertIsNone(harness.scenario_exemption("validation", server="erlang"))

    def test_no_other_runtime_is_exempt_from_editions(self) -> None:
        for client, server in [
            ("go", "rust"),
            ("swift", "python"),
            ("chromium", "go"),
            (None, None),
        ]:
            with self.subTest(client=client, server=server):
                self.assertIsNone(harness.scenario_exemption("editions", client, server))

    def test_erlang_is_exempt_from_early_data_only_as_a_server(self) -> None:
        for client in ["go", "erlang", "chromium", "android", None]:
            with self.subTest(client=client):
                exemption = harness.scenario_exemption("early-data", client, "erlang")
                assert exemption is not None
                self.assertEqual("erlang servers", exemption.who)
        for client, server in [("erlang", "go"), ("erlang", "rust"), ("erlang", None)]:
            with self.subTest(client=client, server=server):
                self.assertIsNone(harness.scenario_exemption("early-data", client, server))


class FailureSummaryTest(unittest.TestCase):
    def test_keeps_what_explains_a_failure_and_drops_passing_scenarios(self) -> None:
        log = "\n".join(
            ["ok unary", "[browser error] Failed to load resource", "ok bidi", "",
             "fail compressed-stream: deadline exceeded", "ok refused-stream"]
        )  # fmt: skip

        self.assertEqual(
            [
                "[browser error] Failed to load resource",
                "fail compressed-stream: deadline exceeded",
            ],
            harness.failure_details(log),
        )
        self.assertEqual(["b"], harness.failure_details("a\nb", limit=1))

    def test_the_summary_lists_each_failure_with_its_reasons(self) -> None:
        summary = harness.failure_summary(
            [harness.Failure("chromium-websocket-to-go", ["fail bidi: reset"]),
             harness.Failure("server-rust", ["exited with status 1"])]
        )  # fmt: skip

        self.assertEqual(
            "failed: chromium-websocket-to-go\n    fail bidi: reset\n"
            "failed: server-rust\n    exited with status 1",
            summary,
        )


class CertificateTest(unittest.TestCase):
    def test_certificate_validates_for_localhost_and_loopback(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            certificate = harness.generate_certificate(Path(temporary))

            for flag, value in [("-verify_hostname", "localhost"), ("-verify_ip", "127.0.0.1")]:
                result = subprocess.run(
                    [
                        "openssl", "verify", "-CAfile", str(certificate.ca), "-x509_strict",
                        flag, value, str(certificate.cert),
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )  # fmt: skip
                self.assertEqual(0, result.returncode, f"{flag} {value}: {result.stdout}")
            self.assertTrue(certificate.der().startswith(b"\x30"))


if __name__ == "__main__":
    _ = unittest.main()
