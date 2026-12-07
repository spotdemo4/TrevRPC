"""Unit tests for the benchmark's network emulation. Run with
`python3 -I -m unittest discover -s bench`."""

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import cast, override
from unittest import mock

import netem
from harness import RunnerError


class ProfileTest(unittest.TestCase):
    def test_normalizes_whitespace_and_quoting(self) -> None:
        self.assertEqual("delay 10ms loss 1%", netem.profile("  delay 10ms   'loss' 1% "))

    def test_rejects_empty_and_unparsable_profiles(self) -> None:
        for value in [
            "",
            "   ",
            "delay 'unterminated",
            "delay 10ms up",
            "delay 10ms up rate 1mbit up rate 2mbit",
            "delay 10ms outage 1s",
            "delay 10ms outage 1s each 5s",
            "delay 10ms outage 5s every 5s",
            "delay 10ms outage 1 every 5s",
            "delay 10ms outage 1s every 5s outage 1s every 9s",
            "delay 10ms pause 1s every 1s",
            "delay 10ms episode 1s every 5s",
            "delay 10ms episode 1s every 5s rate 1mbit",
            "delay 10ms up rate 1mbit episode 1s every 5s rate 2mbit",
            "delay 10ms episode 1s every 5s delay 20ms distribution pareto",
            # A slot's distribution is no delay distribution.
            "delay 10ms slot distribution pareto 0.2ms 1ms"
            " episode 4s every 10s delay 30ms 9ms distribution pareto",
            "delay 10ms loss 1% episode 1s every 5s loss gemodel 1% 20% 60% 0%",
            "delay 10ms episode 1s every 5s ecn",
            "delay 10ms trace",
            "delay 10ms trace ../etc/passwd",
            "delay 10ms trace lte from",
            "delay 10ms trace lte trace lte",
            "delay 10ms rate 1mbit episode 1s every 5s rate 2mbit trace lte",
            # A trace sets the rates.
            "delay 10ms trace lte up rate 1mbit",
            "delay 10ms rate 1mbit trace lte",
            # Both would use the plugs.
            "delay 10ms trace lte pause 1s every 5s",
        ]:
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                _ = netem.profile(value)

    def test_a_profile_without_directions_shares_one_queue(self) -> None:
        parsed = netem.parse("delay 10ms rate 20mbit")

        self.assertEqual(("delay", "10ms", "rate", "20mbit"), parsed.up)
        self.assertEqual(parsed.up, parsed.down)
        self.assertFalse(parsed.split)
        self.assertIsNone(parsed.outage)

    def test_direction_sections_add_to_the_shared_arguments(self) -> None:
        parsed = netem.parse("delay 20ms up rate 5mbit limit 100 down rate 30mbit")

        self.assertEqual(("delay", "20ms", "rate", "5mbit", "limit", "100"), parsed.up)
        self.assertEqual(("delay", "20ms", "rate", "30mbit"), parsed.down)
        self.assertTrue(parsed.split)

    def test_one_direction_splits_the_queues_too(self) -> None:
        parsed = netem.parse("delay 20ms rate 30mbit up rate 5mbit")

        self.assertEqual(("delay", "20ms", "rate", "30mbit"), parsed.down)
        self.assertTrue(parsed.split)

    def test_outage_clause_may_come_anywhere(self) -> None:
        parsed = netem.parse("delay 20ms outage 500ms every 4s up rate 5mbit")

        self.assertEqual(netem.Outage(0.5, 4.0), parsed.outage)
        self.assertEqual(("delay", "20ms", "rate", "5mbit"), parsed.up)
        self.assertEqual(("delay", "20ms"), parsed.down)

    def test_pause_and_episode_clauses(self) -> None:
        parsed = netem.parse(
            "delay 10ms slot 1ms 2ms pause 170ms every 5s episode 4s every 10s slot 10ms 60ms"
        )

        self.assertEqual(netem.Outage(0.17, 5.0), parsed.pause)
        self.assertEqual(netem.Outage(4.0, 10.0), parsed.episode)
        self.assertEqual(("slot", "10ms", "60ms"), parsed.episode_arguments)
        self.assertEqual(("delay", "10ms", "slot", "1ms", "2ms"), parsed.up)
        self.assertTrue(parsed.interrupted)
        self.assertFalse(parsed.split)

    def test_an_episode_ends_at_the_next_section(self) -> None:
        parsed = netem.parse("delay 10ms rate 5mbit episode 1s every 4s rate 1mbit up limit 9")

        self.assertEqual(("rate", "1mbit"), parsed.episode_arguments)
        self.assertEqual(("delay", "10ms", "rate", "5mbit", "limit", "9"), parsed.up)

    def test_a_timed_section_ends_an_episode_s_arguments(self) -> None:
        parsed = netem.parse(
            "delay 10ms slot 1ms 2ms episode 4s every 10s slot 5ms 9ms"
            " outage 1s every 5s rate 1mbit"
        )
        self.assertEqual(("slot", "5ms", "9ms"), parsed.episode_arguments)
        self.assertEqual(("delay", "10ms", "slot", "1ms", "2ms", "rate", "1mbit"), parsed.up)

        # Words go back where they went before the episode: here, to the up section.
        parsed = netem.parse(
            "delay 10ms slot 1ms 2ms up limit 5 episode 1s every 5s slot 3ms 4ms"
            " pause 1s every 5s rate 9mbit"
        )
        self.assertEqual(("slot", "3ms", "4ms"), parsed.episode_arguments)
        self.assertEqual(
            ("delay", "10ms", "slot", "1ms", "2ms", "limit", "5", "rate", "9mbit"), parsed.up
        )
        self.assertEqual(("delay", "10ms", "slot", "1ms", "2ms"), parsed.down)

    def test_sticky_options_tell_a_delay_distribution_from_a_slot_s(self) -> None:
        self.assertEqual(
            {"slot"}, netem.sticky_options(("delay", "10ms", "slot", "distribution", "pareto"))
        )
        self.assertEqual(
            {"delay distribution", "rate"},
            netem.sticky_options(
                ("delay", "10ms", "2ms", "distribution", "normal", "rate", "1mbit")
            ),
        )
        self.assertEqual(
            {"gemodel"}, netem.sticky_options(("loss", "gemodel", "1%", "distribution"))
        )

    def test_an_episode_may_change_a_sticky_option_the_profile_sets(self) -> None:
        parsed = netem.parse(
            "delay 10ms 2ms distribution normal"
            " episode 1s every 5s delay 30ms 9ms distribution pareto"
        )
        self.assertEqual(
            ("delay", "30ms", "9ms", "distribution", "pareto"), parsed.episode_arguments
        )

    def test_a_trace_splits_the_directions_and_may_start_later(self) -> None:
        parsed = netem.parse("delay 30ms trace lte from 157s up limit 450")

        self.assertEqual(("lte", 157.0), (parsed.trace, parsed.trace_offset))
        self.assertTrue(parsed.split)
        self.assertFalse(parsed.interrupted)
        self.assertEqual(0.0, netem.parse("delay 30ms trace lte").trace_offset)


class TraceTest(unittest.TestCase):
    def trace(self, *times: int) -> netem.Trace:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "t.up"
            _ = path.write_text("\n".join(map(str, times)) + "\n")
            return netem.Trace(path)

    def test_steps_count_their_opportunities(self) -> None:
        # 100 opportunities at 5 ms and 50 at 250 ms, the trace's last: the third 100 ms step
        # also holds the start of its next cycle, and the fourth nothing.
        trace = self.trace(*[5] * 100, *[250] * 50)

        self.assertEqual([100, 0, 150, 0], [trace.step(step) for step in range(4)])

    def test_a_trace_repeats_after_its_last_millisecond(self) -> None:
        # One opportunity every millisecond from 1 ms, as Mahimahi reads a trace of just 1, but
        # for the first millisecond.
        self.assertEqual([99, 100], [self.trace(1).step(i) for i in range(2)])
        # One every 3 ms: 33 in each of the first three steps.
        self.assertEqual([33] * 3, [self.trace(3).step(i) for i in range(3)])
        # Mahimahi's traces start at 0 ms, which comes with the last of the cycle before: in the
        # first 100 ms of a 50 ms trace with both, at 0, 50 and 50.
        self.assertEqual(3, self.trace(0, 50).step(0))

    def test_rates_change_once_for_each_run_of_equal_steps(self) -> None:
        # Steps of 10, 10, 0, 0, 0 and 15 opportunities: 5 at 501 ms, the trace's last, and the
        # first 10 of its next cycle, at 502 ms.
        trace = self.trace(*[1] * 10, *[101] * 10, *[501] * 5)
        frame = netem.TRACE_OPPORTUNITY * 8

        # The bucket each change fills carries one frame of each run.
        self.assertEqual(
            [(0, 19 * frame * 10 // 2), (2, netem.TRACE_IDLE_RATE), (5, 14 * frame * 10)],
            trace.rates(0, 6),
        )
        # From a later step, and for a run that the window cuts short.
        self.assertEqual([(0, 9 * frame * 10), (1, netem.TRACE_IDLE_RATE)], trace.rates(1, 3))
        # A step of one opportunity needs only the bucket.
        self.assertEqual([(0, netem.TRACE_IDLE_RATE)], self.trace(50, 1000).rates(0, 1))

    def test_unreadable_and_unordered_traces_fail(self) -> None:
        for times in ((5, 3), (-1, 3), (0,)):
            with self.subTest(times=times), self.assertRaises(RunnerError):
                _ = self.trace(*times)
        with self.assertRaises(RunnerError):
            _ = netem.Trace(Path("/nonexistent/t.up"))

    def test_steps_change_each_direction_s_shaper_from_the_offset(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            # Up has an opportunity every millisecond; down 20 in its first step, 40 in its
            # second, and so on, at the step's first millisecond.
            _ = (Path(directory) / "lte.up").write_text("1\n")
            lines = [str(step * 100 + 1) for step in range(4) for _ in range(20 * (step + 1))]
            _ = (Path(directory) / "lte.down").write_text("\n".join(lines))
            with mock.patch.dict(os.environ, {netem.TRACES_VARIABLE: directory}):
                changes = netem.changes(netem.parse("delay 5ms trace lte from 200ms"), 0.25)

        self.assertEqual([0.0, 0.1, 0.2], [round(change.at, 6) for change in changes])
        frame = netem.TRACE_OPPORTUNITY * 8
        # From the third step, up stays at 100 opportunities a step, so it changes once. Down has
        # 60, then 80 at 301 ms and 20 at 1 ms of the next cycle, then 40 at its 101 ms.
        # Each change releases the plug under the shaper, which runs the link's qdiscs.
        up, down = (netem.plug_command(d, "release_indefinite") for d in ("up", "down"))
        self.assertEqual(
            [[netem.shaper_command("change", "up", 299 * frame * 10 // 3), up,
              netem.shaper_command("change", "down", 59 * frame * 10), down],
             [netem.shaper_command("change", "down", 99 * frame * 10), down],
             [netem.shaper_command("change", "down", 39 * frame * 10), down]],
            [list(map(list, change.commands)) for change in changes],
        )  # fmt: skip

    def test_a_trace_plays_until_its_own_end_and_outages_until_the_window_s(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            # Up has an opportunity every millisecond, so its rate changes only after the first
            # step; down has 20 more opportunities in each step than in the one before it.
            _ = (Path(directory) / "lte.up").write_text("1\n")
            lines = [str(step * 100 + 1) for step in range(5) for _ in range(20 * (step + 1))]
            _ = (Path(directory) / "lte.down").write_text("\n".join(lines))
            with mock.patch.dict(os.environ, {netem.TRACES_VARIABLE: directory}):
                profile = netem.parse("delay 5ms trace lte outage 50ms every 200ms")
                changes = netem.changes(profile, 0.25, [4433], trace_until=0.45)

        outages = [change for change in changes if (change.starts, change.ends) != (None, None)]
        steps = [change for change in changes if change not in outages]
        self.assertEqual([0.0, 0.1, 0.2, 0.3, 0.4], [round(change.at, 6) for change in steps])
        # The outage at 300 ms comes after the window, so only the one at 100 ms runs.
        self.assertEqual([0.1, 0.15], [round(change.at, 6) for change in outages])

    def test_a_trace_without_its_directory_fails(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True), self.assertRaises(RunnerError):
            _ = netem.changes(netem.parse("delay 5ms trace lte"), 1.0)


class ChangesTest(unittest.TestCase):
    def test_pauses_block_and_release_both_plugs(self) -> None:
        changes = netem.changes(netem.parse("delay 1ms pause 1s every 4s"), 8.0)

        self.assertEqual([2.0, 3.0, 6.0, 7.0], [change.at for change in changes])
        self.assertEqual(tuple(map(tuple, netem.PAUSE_START)), changes[0].commands)
        self.assertEqual(changes[0].ending, changes[1].commands)
        self.assertEqual(tuple(map(tuple, netem.PAUSE_END)), changes[1].commands)
        self.assertTrue(all(change.interruption for change in changes))

    def test_episodes_change_the_netems_and_back(self) -> None:
        profile = "delay 1ms slot 1ms 2ms up rate 9mbit episode 1s every 4s slot 5ms 9ms"
        changes = netem.changes(netem.parse(profile), 4.0)

        start, end = changes
        self.assertEqual(
            (("delay", "1ms", "slot", "1ms", "2ms", "rate", "9mbit", "slot", "5ms", "9ms"),
             ("delay", "1ms", "slot", "1ms", "2ms", "slot", "5ms", "9ms")),
            tuple(command[12:] for command in start.commands),
        )  # fmt: skip
        self.assertEqual(
            (("delay", "1ms", "slot", "1ms", "2ms", "rate", "9mbit"),
             ("delay", "1ms", "slot", "1ms", "2ms")),
            tuple(command[12:] for command in end.commands),
        )  # fmt: skip
        self.assertFalse(start.interruption)

    def test_an_ending_comes_before_a_start_at_the_same_instant(self) -> None:
        changes = netem.changes(netem.parse("delay 1ms pause 1s every 2s outage 1s every 4s"), 4.0)

        # The first pause ends at 2 s, when the first outage starts.
        at_two = [change for change in changes if change.at == 2.0]
        self.assertEqual(2, len(at_two))
        self.assertIsNotNone(at_two[0].ends)
        self.assertIsNotNone(at_two[1].starts)


class OutageTest(unittest.TestCase):
    def test_outages_start_half_a_period_in_and_end_inside_the_window(self) -> None:
        windows = list(netem.Outage(2.0, 5.0).windows(11.0))

        self.assertEqual([(2.5, 4.5), (7.5, 9.5)], windows)

    def test_no_outage_when_the_window_is_too_short(self) -> None:
        self.assertEqual([], list(netem.Outage(2.0, 5.0).windows(4.0)))


class CommandTest(unittest.TestCase):
    def test_reexecutes_the_script_in_new_user_and_network_namespaces(self) -> None:
        command = netem.namespace_command(Path("/bench/run.py"), ["--netem", "delay 1ms"])

        self.assertEqual(["unshare", "--user", "--map-root-user", "--net", "--"], command[:5])
        self.assertEqual(
            [sys.executable, "-I", "/bench/run.py", "--netem", "delay 1ms"], command[5:]
        )

    def test_segments_frames_to_the_mtu(self) -> None:
        link, ipv4, ipv6, tbf = netem.link_commands()

        self.assertEqual(["ip", "link", "set", "lo", "mtu", "1500", "up"], link)
        self.assertEqual(["ip", "address", "add", "192.0.2.1/32", "dev", "lo"], ipv4)
        self.assertEqual(["ip", "address", "add", "2001:db8::1/128", "dev", "lo"], ipv6)
        self.assertEqual(["root", "handle", "1:", "tbf"], tbf[5:9])
        self.assertEqual("1514", tbf[tbf.index("burst") + 1])

    def test_the_directions_split_under_the_tbf(self) -> None:
        prio, *_ = netem.tree_commands(netem.parse("delay 10ms"), [])

        self.assertEqual(["add", "dev", "lo", "parent", "1:1", "handle", "10:"], prio[2:9])
        self.assertEqual(["prio", "bands", "3"], prio[9:12])
        # Everything goes to the third band, past the netems, unless a filter says otherwise.
        self.assertEqual(["priomap", *["2"] * 16], prio[12:])

    def test_profile_follows_the_default_limit_so_its_own_limit_wins(self) -> None:
        _, up, down = netem.tree_commands(netem.parse("delay 10ms limit 50 down rate 1mbit"), [])

        self.assertEqual(["add", "dev", "lo", "parent", "10:1", "handle", "20:", "netem"], up[2:10])
        self.assertEqual(["limit", "1000000", "delay", "10ms", "limit", "50"], up[10:])
        self.assertEqual(["parent", "10:2", "handle", "30:", "netem"], down[5:10])
        self.assertEqual(
            ["limit", "1000000", "delay", "10ms", "limit", "50", "rate", "1mbit"], down[10:]
        )
        # Every profile filters the server ports it is given.
        self.assertEqual(
            netem.direction_commands(4433, split=True),
            netem.tree_commands(netem.parse("delay 1ms up rate 1mbit"), [4433])[3:],
        )
        self.assertEqual(
            netem.direction_commands(4433, split=False),
            netem.tree_commands(netem.parse("delay 1ms"), [4433])[3:],
        )

    def test_a_trace_puts_a_shaper_under_each_netem(self) -> None:
        commands = netem.tree_commands(netem.parse("delay 1ms trace lte up limit 450"), [4433])

        self.assertEqual(
            [netem.netem_command("add", "up", ("delay", "1ms", "limit", "450")),
             netem.netem_command("add", "down", ("delay", "1ms")),
             netem.shaper_command("add", "up", netem.TRACE_IDLE_RATE),
             netem.shaper_command("add", "down", netem.TRACE_IDLE_RATE)],
            commands[1:5],
        )  # fmt: skip
        self.assertEqual(netem.direction_commands(4433, split=True), commands[9:])
        # Each shaper queues what its netem has delayed.
        self.assertEqual(["parent", "20:1", "handle", "22:", "tbf"], commands[3][5:10])
        self.assertEqual(["parent", "30:1", "handle", "32:", "tbf"], commands[4][5:10])
        # The shaper's bucket holds a frame, the most the tbf above it lets through at once.
        self.assertEqual(str(netem.FRAME_BYTES), commands[3][commands[3].index("burst") + 1])

    def test_a_trace_puts_a_released_plug_under_each_shaper(self) -> None:
        commands = netem.tree_commands(netem.parse("delay 1ms trace lte"), [])

        self.assertEqual(
            [["tc", "qdisc", "add", "dev", "lo", "parent", "22:1", "handle", netem.UP_PLUG,
              "plug", "limit", str(netem.PLUG_LIMIT)],
             netem.plug_command("up", "release_indefinite"),
             ["tc", "qdisc", "add", "dev", "lo", "parent", "32:1", "handle", netem.DOWN_PLUG,
              "plug", "limit", str(netem.PLUG_LIMIT)],
             netem.plug_command("down", "release_indefinite")],
            commands[5:],
        )  # fmt: skip

    def test_direction_filters_match_the_server_port_whatever_the_protocol(self) -> None:
        received, received6, sent, sent6 = netem.direction_commands(4433, split=True)

        self.assertEqual(["protocol", "ip", "prio", "3", "u32"], received[7:12])
        self.assertEqual(
            ["match", "ip", "dport", "4433", "0xffff", "flowid", "10:1"], received[12:]
        )
        self.assertEqual(["match", "ip", "sport", "4433", "0xffff", "flowid", "10:2"], sent[12:])
        # IPv6 at a priority of its own, since tc keeps one protocol to a priority.
        self.assertEqual(["protocol", "ipv6", "prio", "4", "u32"], received6[7:12])
        self.assertEqual(
            ["match", "ip6", "dport", "4433", "0xffff", "flowid", "10:1"], received6[12:]
        )
        self.assertEqual(["match", "ip6", "sport", "4433", "0xffff", "flowid", "10:2"], sent6[12:])
        # Without directions, what the server sends shares the upstream band's queue.
        *_, shared, shared6 = netem.direction_commands(4433, split=False)
        self.assertEqual(["flowid", "10:1"], shared[-2:])
        self.assertEqual(["flowid", "10:1"], shared6[-2:])

    def test_outage_drops_server_traffic_ahead_of_the_direction_filters(self) -> None:
        self.assertEqual(
            [["ip", "prio", "1", "u32", "match", "ip", "dport", "4433", "0xffff", "action", "drop"],
             ["ipv6", "prio", "2", "u32", "match", "ip6", "dport", "4433", "0xffff", "action",
              "drop"],
             ["ip", "prio", "1", "u32", "match", "ip", "sport", "4433", "0xffff", "action", "drop"],
             ["ipv6", "prio", "2", "u32", "match", "ip6", "sport", "4433", "0xffff", "action",
              "drop"]],
            [command[8:] for command in netem.outage_start([4433])],
        )  # fmt: skip
        self.assertEqual([["prio", "1"], ["prio", "2"]], [end[-2:] for end in netem.OUTAGE_END])


class LinkTest(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self.commands: list[list[str]] = []
        self.reserved: list[list[int]] = []
        self.link = netem.Link(self.commands.append, self.reserved.append)

    def filters(self) -> list[list[str]]:
        return [command for command in self.commands if command[1] == "filter"]

    def test_configure_sets_up_the_link_and_tries_every_profile(self) -> None:
        self.link.configure(["delay 1ms", "delay 2ms"])

        self.assertEqual(
            [*netem.link_commands(),
             *netem.tree_commands(netem.parse("delay 1ms"), []),
             netem.REMOVE_TREE,
             *netem.tree_commands(netem.parse("delay 2ms"), []),
             *netem.direction_commands(netem.PROBE_PORT, split=False),
             *netem.delete_filters_commands(netem.DIRECTION_PRIORITIES)],
            self.commands,
        )  # fmt: skip

    def test_each_profile_builds_its_qdiscs_anew(self) -> None:
        # Changing a netem in place would keep the rate and the slot for the second profile.
        self.link.apply("delay 10ms rate 100mbit slot 1ms 8ms")
        self.commands.clear()
        self.link.apply("delay 10ms")

        self.assertEqual(
            [netem.REMOVE_TREE, *netem.tree_commands(netem.parse("delay 10ms"), [])],
            self.commands,
        )

    def test_configure_tries_the_filters_the_profiles_need_once(self) -> None:
        self.link.configure(
            ["delay 1ms up rate 1mbit", "delay 1ms down rate 1mbit outage 1s every 5s"]
        )

        delete = netem.delete_filters_commands(netem.DIRECTION_PRIORITIES)
        self.assertEqual(
            [*netem.direction_commands(netem.PROBE_PORT, split=True), *delete,
             *netem.outage_start([netem.PROBE_PORT]), *netem.OUTAGE_END],
            self.filters(),
        )  # fmt: skip
        self.assertEqual([[]], self.reserved)

    def test_a_pausing_profile_puts_a_released_plug_under_each_netem(self) -> None:
        commands = netem.tree_commands(netem.parse("delay 1ms pause 1s every 5s"), [])

        plugs = [command for command in commands if "plug" in command]
        self.assertEqual(
            [["tc", "qdisc", "add", "dev", "lo", "parent", "20:1", "handle", netem.UP_PLUG,
              "plug", "limit", str(netem.PLUG_LIMIT)],
             netem.plug_command("up", "release_indefinite"),
             ["tc", "qdisc", "add", "dev", "lo", "parent", "30:1", "handle", netem.DOWN_PLUG,
              "plug", "limit", str(netem.PLUG_LIMIT)],
             netem.plug_command("down", "release_indefinite")],
            plugs,
        )  # fmt: skip
        self.assertEqual([], [c for c in netem.tree_commands(netem.parse("delay 1ms"), [])
                              if "plug" in c])  # fmt: skip

    def test_configure_tries_each_change_a_profile_makes_in_place(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            for direction in ("up", "down"):
                _ = (Path(directory) / f"lte.{direction}").write_text("1\n")
            with mock.patch.dict(os.environ, {netem.TRACES_VARIABLE: directory}):
                self.link.configure(
                    ["delay 1ms pause 1s every 5s",
                     "delay 1ms slot 1ms 2ms episode 1s every 5s slot 9ms 9ms",
                     "delay 1ms trace lte"]
                )  # fmt: skip

        # Building the pausing profile releases its plugs; then each change once.
        changes = [command for command in self.commands if command[2] == "change"]
        self.assertEqual(netem.PAUSE_END, changes[:2])
        self.assertEqual([*netem.PAUSE_START, *netem.PAUSE_END], changes[2:6])
        self.assertEqual(["slot", "9ms", "9ms"], changes[6][-3:])
        self.assertEqual(["slot", "1ms", "2ms"], changes[8][-3:])
        # Building the trace's profile releases its plugs too; then its first step: 99
        # opportunities, one carried by the bucket.
        self.assertEqual(netem.PAUSE_END, changes[10:12])
        rate = 98 * netem.TRACE_OPPORTUNITY * 8 * 10
        self.assertEqual(netem.shaper_command("change", "up", rate), changes[12])
        self.assertEqual(netem.PAUSE_END[0], changes[13])
        self.assertEqual(16, len(changes))

    def test_configure_tries_the_shared_filters_for_shared_profiles(self) -> None:
        self.link.configure(["delay 1ms rate 1mbit"])

        delete = netem.delete_filters_commands(netem.DIRECTION_PRIORITIES)
        self.assertEqual(
            [*netem.direction_commands(netem.PROBE_PORT, split=False), *delete], self.filters()
        )
        self.assertEqual([[]], self.reserved)

    def test_a_shared_profile_sends_both_directions_to_one_band(self) -> None:
        self.link.serve([4433, 4434])
        self.link.apply("delay 10ms rate 20mbit")

        self.assertEqual([[4433, 4434]], self.reserved)
        self.assertEqual(
            [*netem.direction_commands(4433, split=False),
             *netem.direction_commands(4434, split=False)],
            self.filters(),
        )  # fmt: skip

    def test_a_split_profile_filters_each_server_port_once(self) -> None:
        self.link.serve([4434, 4433, 4434])
        self.link.apply("delay 10ms up rate 5mbit")

        self.assertEqual([[4433, 4434]], self.reserved)
        self.assertEqual(
            [*netem.direction_commands(4433, split=True),
             *netem.direction_commands(4434, split=True)],
            self.filters(),
        )  # fmt: skip

    def test_a_new_server_s_ports_filter_from_the_next_build(self) -> None:
        self.link.serve([4433])
        self.link.apply("delay 10ms up rate 5mbit")
        self.commands.clear()
        self.link.serve([5000])

        self.assertEqual([], self.commands)
        self.link.apply("delay 10ms up rate 5mbit")
        self.assertEqual(
            [netem.REMOVE_TREE,
             *netem.tree_commands(netem.parse("delay 10ms up rate 5mbit"), [5000])],
            self.commands,
        )  # fmt: skip

    def test_a_server_before_any_profile_builds_nothing(self) -> None:
        self.link.serve([4433])

        self.assertEqual([], self.commands)

    def test_a_profile_without_changes_only_builds_its_qdiscs(self) -> None:
        with self.link.impairments("delay 10ms", 10.0):
            pass

        self.assertEqual(netem.tree_commands(netem.parse("delay 10ms"), []), self.commands)

    def test_each_run_starts_on_a_link_built_anew(self) -> None:
        # The run before leaves a queue and its trace's last rates; the next starts on neither.
        profile = "delay 1ms trace lte up limit 450"
        with tempfile.TemporaryDirectory() as directory:
            for direction in ("up", "down"):
                _ = (Path(directory) / f"lte.{direction}").write_text("1\n")
            with mock.patch.dict(os.environ, {netem.TRACES_VARIABLE: directory}):
                self.link.serve([4433])
                self.link.configure([profile])
                for _ in range(2):
                    self.commands.clear()
                    with self.link.impairments(profile, 0.05):
                        pass

                    tree = netem.tree_commands(netem.parse(profile), [4433])
                    self.assertEqual([netem.REMOVE_TREE, *tree], self.commands[: len(tree) + 1])

    def test_a_trace_plays_past_the_window_until_the_deadline(self) -> None:
        # The window ends after 50 ms, but a call still running then needs the link the trace
        # has later: its step at 300 ms comes while the block runs.
        late = threading.Event()
        profile = "delay 1ms trace lte"
        with tempfile.TemporaryDirectory() as directory:
            _ = (Path(directory) / "lte.up").write_text("1\n")
            # Down carries 20 opportunities in each of its first three steps, then 40, then none
            # until the trace repeats after a second.
            lines = [
                *[str(step * 100 + 1) for step in range(3) for _ in range(20)],
                *["301"] * 40,
                "1000",
            ]
            _ = (Path(directory) / "lte.down").write_text("\n".join(lines))
            last = netem.shaper_command("change", "down", 39 * netem.TRACE_OPPORTUNITY * 8 * 10)

            def run(command: list[str]) -> None:
                if command == last:
                    late.set()

            link = netem.Link(run, lambda _ports: None)
            with (
                mock.patch.dict(os.environ, {netem.TRACES_VARIABLE: directory}),
                link.impairments(profile, 0.05, 0.35),
            ):
                self.assertTrue(late.wait(5))

    def test_round_trip_adds_each_direction_s_last_delay(self) -> None:
        self.assertEqual(0.02, netem.round_trip("delay 10ms loss 1%"))
        self.assertAlmostEqual(0.025, netem.round_trip("delay 5ms up delay 20ms") or 0)
        # Up keeps the shared 1 s, down overrides it with 500 µs.
        self.assertAlmostEqual(1.0005, netem.round_trip("delay 1s down delay 500us") or 0)
        self.assertIsNone(netem.round_trip("rate 1mbit"))

    def test_outages_run_while_the_block_does_and_end_when_it_does(self) -> None:
        # One outage fits the 20 ms window, from 10 ms to 19 ms; the block may end before or
        # after it does, and the outage ends either way.
        started = threading.Event()
        commands: list[list[str]] = []
        profile = "delay 1ms outage 9ms every 20ms"
        tree = netem.tree_commands(netem.parse(profile), [4433])
        outage = netem.outage_start([4433])

        def run(command: list[str]) -> None:
            commands.append(command)
            if command == outage[-1]:
                started.set()

        link = netem.Link(run, lambda _ports: None)
        link.serve([4433])
        with link.impairments(profile, 0.02) as times:
            self.assertTrue(started.wait(5))

        self.assertEqual([*tree, *outage, *netem.OUTAGE_END], commands)
        # The outage that ran, by the wall clock.
        self.assertEqual(1, len(times))
        self.assertLessEqual(times[0][0], times[0][1])

    def test_pauses_block_and_release_and_count_as_interruptions(self) -> None:
        released = threading.Event()
        commands: list[list[str]] = []
        profile = "delay 1ms pause 9ms every 20ms"
        # Building the tree releases the plugs too.
        tree = netem.tree_commands(netem.parse(profile), [])

        def run(command: list[str]) -> None:
            commands.append(command)
            if len(commands) > len(tree) and command == netem.PAUSE_END[-1]:
                released.set()

        link = netem.Link(run, lambda _ports: None)
        with link.impairments(profile, 0.02) as times:
            self.assertTrue(released.wait(5))

        self.assertEqual([*tree, *netem.PAUSE_START, *netem.PAUSE_END], commands)
        self.assertEqual(1, len(times))

    def test_what_has_not_ended_ends_with_the_block(self) -> None:
        blocked = threading.Event()
        commands: list[list[str]] = []
        profile = "delay 1ms pause 1900ms every 2s"
        tree = netem.tree_commands(netem.parse(profile), [])

        def run(command: list[str]) -> None:
            commands.append(command)
            if command == netem.PAUSE_START[-1]:
                blocked.set()

        link = netem.Link(run, lambda _ports: None)
        # The first pause runs from 1 s to 2.9 s: the block ends long before it would.
        with link.impairments(profile, 10.0) as times:
            self.assertTrue(blocked.wait(5))

        self.assertEqual([*tree, *netem.PAUSE_START, *netem.PAUSE_END], commands)
        self.assertEqual(1, len(times))

    def test_outages_that_fail_fail_the_block(self) -> None:
        called = threading.Event()

        def run(command: list[str]) -> None:
            if command == netem.outage_start([4433])[0]:
                called.set()
                raise RunnerError(f"{command[1]} failed")

        link = netem.Link(run, lambda _ports: None)
        link.serve([4433])
        with (
            self.assertRaises(RunnerError),
            link.impairments("delay 1ms outage 1ms every 2ms", 1.0),
        ):
            # Once run has been called, the block may end: leaving it joins the thread, which
            # records the error before it exits.
            self.assertTrue(called.wait(5))


# What a probe sends: a full-sized packet's UDP payload.
PAYLOAD = 1400
# How many packets queue ahead of a probe.
QUEUED = 40


def backlog() -> int:
    """How many packets the namespace's prio qdisc holds, its shapers' and netems' included."""
    shown = subprocess.run(
        ["tc", "-s", "qdisc", "show", "dev", "lo", "handle", netem.PRIO],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    return int(shown.split(" backlog ")[1].split()[1].removesuffix("p"))


def namespace_probe(traces: str) -> dict[str, float]:
    """Runs inside new user and network namespaces, as the runner does: sends packets from a
    client to a server over the emulated link, and says when they arrived.

    The `rise` trace has no capacity upward for its first second, then 1,000 frames a second;
    `steady` has the 1,000 from the start. Both carry 1,000 frames a second downward."""
    os.environ[netem.TRACES_VARIABLE] = traces
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind(("127.0.0.1", 0))
    server.settimeout(10)
    client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    address = server.getsockname()
    rise, steady = "delay 10ms trace rise", "delay 50ms trace steady"
    link = netem.Link()
    link.configure([rise, steady])
    link.serve([address[1]])
    found: dict[str, float] = {}

    def send(count: int, last: bytes = b"") -> None:
        for _ in range(count):
            _ = client.sendto(b"f" * PAYLOAD, address)
        if last:
            _ = client.sendto(last, address)

    def arrival(last: bytes) -> float:
        while server.recv(2048) != last:
            pass
        return time.monotonic()

    # Packets that queue while the trace has no capacity go once it rises, at its new rate.
    with link.impairments(rise, 1.5):
        began = time.monotonic()
        time.sleep(0.1)
        send(QUEUED, b"probe")
        found["rise_probe"] = arrival(b"probe") - began
    # The run before leaves a queue, which the next does not start behind.
    with link.impairments(rise, 0.3):
        send(QUEUED)
        time.sleep(0.1)
        found["left_queued"] = backlog()
    with link.impairments(rise, 0.3):
        found["next_queued"] = backlog()
    # The wait in a shaper's queue adds to its netem's delay.
    with link.impairments(steady, 1.0):
        time.sleep(0.2)
        sent = time.monotonic()
        send(100, b"last")
        found["steady_last"] = arrival(b"last") - sent
    return found


def bypass_probe() -> dict[str, float | None]:
    """Runs inside new user and network namespaces, as the runner does: says how long a packet
    takes to a server's port and between two other sockets, over IPv4 and IPv6, on a link with a
    100 ms delay each way, before and during an outage from 2 s to 4 s. It probes the outage once
    the link has added its filters, and says whether it had ended by the time it was done."""
    families = {"ipv4": (socket.AF_INET, "127.0.0.1"), "ipv6": (socket.AF_INET6, "::1")}
    profile = "delay 100ms outage 2s every 4s"
    started, ended = threading.Event(), threading.Event()
    # How many drop filters the outage adds, once the servers' ports are known, and how many it
    # has: the outage has started once it has added them all, in whatever order.
    drops = {"expected": -1, "added": 0}

    def run(command: list[str]) -> None:
        netem.run_tc(command)
        if command[-2:] == ["action", "drop"]:
            drops["added"] += 1
            if drops["added"] == drops["expected"]:
                started.set()
        elif command == netem.OUTAGE_END[-1]:
            ended.set()

    link = netem.Link(run)
    # Configuring brings the loopback link up, which binding ::1 needs, and tries the outage's
    # filters and end once.
    link.configure([profile])
    ended.clear()
    drops["added"] = 0
    sockets: dict[str, socket.socket] = {}
    for name, (family, host) in families.items():
        for role in ("served", "other", "client"):
            sockets[f"{role}_{name}"] = socket.socket(family, socket.SOCK_DGRAM)
            if role != "client":
                sockets[f"{role}_{name}"].bind((host, 0))
    ports = [sockets[f"served_{name}"].getsockname()[1] for name in families]
    drops["expected"] = len(netem.outage_start(ports))
    link.serve(ports)

    def trip(name: str, role: str, timeout: float) -> float | None:
        target = sockets[f"{role}_{name}"]
        target.settimeout(timeout)
        sent = time.monotonic()
        _ = sockets[f"client_{name}"].sendto(b"probe", target.getsockname())
        try:
            _ = target.recv(64)
        except TimeoutError:
            return None
        return time.monotonic() - sent

    found: dict[str, float | None] = {}
    # Whether getaddrinfo with AI_ADDRCONFIG resolves loopback addresses of both families.
    for name, (family, host) in families.items():
        try:
            _ = socket.getaddrinfo(host, 80, family, socket.SOCK_STREAM, 0, socket.AI_ADDRCONFIG)
            found[f"addrconfig_{name}"] = 1.0
        except OSError:
            found[f"addrconfig_{name}"] = None
    with link.impairments(profile, 5.0):
        for name in families:
            for role in ("served", "other"):
                found[f"{role}_{name}"] = trip(name, role, 1.0)
        found["outage_started"] = 1.0 if started.wait(10) else None
        for name in families:
            for role in ("served", "other"):
                found[f"{role}_{name}_outage"] = trip(name, role, 0.3)
        found["outage_ended_early"] = 1.0 if ended.is_set() else None
    return found


def run_in_namespace(test: unittest.TestCase, call: str, *arguments: str) -> object:
    """Runs `test_netem.CALL(*ARGUMENTS)` in new user and network namespaces, with the runner's
    command, and returns what it returns; skips the test, saying why, where the host cannot
    create them or has no tc."""
    for tool in ("unshare", "tc"):
        if shutil.which(tool) is None:
            test.skipTest(f"no {tool} to build the link with")
    here = Path(__file__).resolve().parent
    code = (
        "import json, sys; sys.path[:0] = sys.argv[1:3]; import test_netem; "
        f"print(json.dumps(test_netem.{call}(*sys.argv[3:])))"
    )
    command = netem.namespace_command(
        Path("-c"), [code, str(here), str(here.parent / "interop"), *arguments]
    )
    completed = subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)
    if completed.returncode != 0 and "unshare:" in completed.stderr:
        test.skipTest(f"cannot create namespaces: {completed.stderr.strip()}")
    test.assertEqual(0, completed.returncode, completed.stderr)
    return cast(object, json.loads(completed.stdout))


class NamespaceTest(unittest.TestCase):
    """The link in new user and network namespaces, as the runner builds it. Skips, saying why,
    where the host cannot create them or has no tc."""

    def test_the_link_replays_a_trace_on_a_fresh_queue(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            traces = Path(directory)
            # The traces repeat every 2 s: from 1000 ms to 2000 ms, an opportunity each.
            _ = (traces / "rise.up").write_text("\n".join(map(str, range(1000, 2001))))
            for name in ("rise.down", "steady.up", "steady.down"):
                _ = (traces / name).write_text("1\n")
            found = cast(dict[str, float], run_in_namespace(self, "namespace_probe", directory))

        # The probe waits for the rise at 1 s, then for 40 frames at 12 Mbit/s, 40 ms. Had its
        # time been fixed as it arrived, at the 120 kbit/s netem would give, it would take 4 s.
        self.assertGreater(found["rise_probe"], 0.9)
        self.assertLess(found["rise_probe"], 2.0)
        self.assertGreater(found["left_queued"], 0)
        self.assertEqual(0, found["next_queued"])
        # 100 frames take 95 ms at 12 Mbit/s, which comes on top of the 50 ms delay.
        # A frame is the payload and 42 bytes of UDP, IP and Ethernet headers.
        drain = 100 * (PAYLOAD + 42) * 8 / (1000 * netem.TRACE_OPPORTUNITY * 8)
        self.assertGreater(found["steady_last"], 0.05 + 0.9 * drain)

    def test_only_server_traffic_crosses_the_emulated_link(self) -> None:
        found = cast(dict[str, float | None], run_in_namespace(self, "bypass_probe"))

        for name in ("ipv4", "ipv6"):
            with self.subTest(name=name):
                # What resolves loopback addresses with AI_ADDRCONFIG, as the emulator's modem
                # does, finds them.
                self.assertIsNotNone(found[f"addrconfig_{name}"])
                served, other = found[f"served_{name}"], found[f"other_{name}"]
                self.assertIsNotNone(served)
                self.assertGreaterEqual(served or 0, 0.1)
                self.assertIsNotNone(other)
                self.assertLess(other or 1, 0.05)
                # An outage drops what goes to the server, and nothing else.
                self.assertIsNone(found[f"served_{name}_outage"])
                self.assertIsNotNone(found[f"other_{name}_outage"])
        self.assertIsNotNone(found["outage_started"])
        self.assertIsNone(found["outage_ended_early"])


if __name__ == "__main__":
    _ = unittest.main()
