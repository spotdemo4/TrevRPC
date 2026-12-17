"""Unit tests for the load-benchmark client, which the trevrpc-interop-python package runs."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import io
import json
import math
import unittest
from types import SimpleNamespace
from typing import Any, ClassVar, cast, override
from unittest import mock

import trevrpc
import trevrpc_bench
from gen.interop_pb import EchoRequest, EchoResponse
from gen.live_bench_pb import Frame, LiveRequest, LiveShed
from gen.validation_bench_pb import BenchRequest, CelBenchRequest, StandardBenchRequest
from trevrpc import Code, MessageValidator, TrevRpcError
from trevrpc.protovalidate import RequestValidator
from trevrpc_bench import (
    BenchError,
    Clock,
    Config,
    LiveCall,
    Moments,
    OperationLoop,
    RecordsPayload,
    WireSampler,
    Worker,
    decodable,
    frames_lost,
    keyframe_latencies,
    live_frame_size,
    live_request,
    live_video_gop,
    measure_live,
    paced_message,
    paced_sequence,
    percentile_us,
    staleness_samples,
    summarize,
)

# bench/payload.py's GOLDEN_SHA256: the SHA-256 of the messages of sizes 64, 256, 1024 and 4096,
# in that order, from the seed of worker 0.
GOLDEN_SHA256 = "1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98"


LIVE_SCENARIO_NAMES = (
    "live",
    "live-droppable",
    "live-video",
    "live-video-layers",
    "live-video-urgent",
)


def config(**fields: object) -> Config:
    values: dict[str, object] = {
        "scenario": "unary",
        "size": 64,
        "concurrency": 1,
        "connections": 1,
        "messages": 10,
        "rate": 100.0,
        "duration": 1.0,
        "warmup": 0.0,
        "metadata_size": 0,
        "metadata_scope": "call",
        "payload": "repeat",
        "compression": "none",
        "validation": "none",
    }
    values.update(fields)
    return Config(**values)  # pyrefly: ignore[bad-argument-type]


class PayloadTest(unittest.TestCase):
    def test_records_match_the_golden_digest(self) -> None:
        payload = RecordsPayload(trevrpc_bench.RECORDS_WORKER_SEED, 0)
        digest = hashlib.sha256()
        for size in (64, 256, 1024, 4096):
            payload.size = size
            digest.update(payload.next().encode("ascii"))
        self.assertEqual(GOLDEN_SHA256, digest.hexdigest())

    def test_each_worker_has_its_own_records(self) -> None:
        first = trevrpc_bench.new_payload("records", 256, 0).next()
        second = trevrpc_bench.new_payload("records", 256, 1).next()
        self.assertEqual(256, len(first))
        self.assertNotEqual(first, second)

    def test_repeat_is_the_same_letters(self) -> None:
        payload = trevrpc_bench.new_payload("repeat", 5, 3)
        self.assertEqual(["xxxxx", "xxxxx"], [payload.next(), payload.next()])


class PacedTest(unittest.TestCase):
    def test_message_carries_its_number_in_place_of_the_payload(self) -> None:
        self.assertEqual("12 xxx", paced_message(12, "xxxxxx"))
        self.assertEqual(12, paced_sequence(paced_message(12, "xxxxxx")))

    def test_number_longer_than_the_payload_makes_the_message_longer(self) -> None:
        self.assertEqual("12345 ", paced_message(12345, "xx"))

    def test_echo_without_a_number(self) -> None:
        self.assertIsNone(paced_sequence("xxxx"))
        self.assertIsNone(paced_sequence("-1 xx"))


class SummaryTest(unittest.TestCase):
    def test_nearest_rank_percentiles(self) -> None:
        ordered = [i / 1000 for i in range(1, 101)]
        self.assertAlmostEqual(50_000, percentile_us(ordered, 0.5))
        self.assertAlmostEqual(99_000, percentile_us(ordered, 0.99))
        self.assertAlmostEqual(100_000, percentile_us(ordered, 0.999))

    def test_result_line(self) -> None:
        workers = [Worker(latencies=[0.001, 0.002], messages=20, lost=1, errors=0)]
        result = summarize(config(scenario="paced", duration=2.0), "quic", workers)
        self.assertEqual(2, result["ops"])
        self.assertEqual(10.0, result["msgs_per_sec"])
        self.assertEqual(640.0, result["bytes_per_sec"])
        self.assertEqual(1, result["lost"])
        self.assertEqual(100.0, result["rate"])
        self.assertNotIn("validation", result)
        self.assertNotIn("client_validation", result)

    def test_the_validation_scenarios_echo_the_rules_and_the_client_check(self) -> None:
        workers = [Worker(latencies=[0.001], messages=1)]
        result = summarize(config(scenario="validation-unary", validation="cel"), "quic", workers)
        self.assertEqual("cel", result["validation"])
        self.assertEqual("off", result["client_validation"])
        result = summarize(
            config(scenario="validation-client-stream", client_validation="on"), "quic", workers
        )
        self.assertEqual("none", result["validation"])
        self.assertEqual("on", result["client_validation"])

    def test_slow_counts_the_latencies_above_the_threshold(self) -> None:
        workers = [Worker(latencies=[0.010, 0.040, 0.041, 0.100], messages=4)]
        result = summarize(config(slow_us=40_000), "quic", workers)
        self.assertEqual(3 - 1, result["slow"])

    def test_a_live_frame_is_an_operation_and_the_latencies_are_staleness_samples(self) -> None:
        workers = [Worker(latencies=[0.001, 0.002, 0.050, 0.060], messages=7, lost=2)]
        result = summarize(config(scenario="live", slow_us=10_000), "quic", workers)
        self.assertEqual(7, result["ops"])
        self.assertEqual(7, result["msgs"])
        self.assertEqual(7.0, result["ops_per_sec"])
        self.assertEqual(2, result["lost"])
        self.assertEqual(2, result["slow"])
        latency = cast(dict[str, float], result["latency_us"])
        self.assertAlmostEqual(2000.0, latency["p50"])
        self.assertNotIn("wire_bytes_per_msg", result)
        self.assertEqual(100.0, result["rate"])
        self.assertNotIn("rate", summarize(config(), "quic", [Worker(latencies=[1.0], messages=1)]))

    def test_a_video_scenario_reports_the_keyframe_latencies_and_its_mean_frame(self) -> None:
        workers = [
            Worker(
                latencies=[0.001],
                keyframes=[0.010, 0.020, 0.030, 0.040],
                keyframes_lost=1,
                messages=10,
            ),
            Worker(keyframes=[0.050], keyframes_lost=1),
        ]
        result = summarize(config(scenario="live-video", size=1000, rate=20.0), "quic", workers)
        keyframe = cast(dict[str, float], result["keyframe_us"])
        self.assertEqual(
            {"p50": 30_000.0, "p90": 50_000.0, "p99": 50_000.0, "p999": 50_000.0}, keyframe
        )
        self.assertEqual(5, result["keyframes"])
        self.assertEqual(2, result["keyframes_lost"])
        # A group of 20 frames, one of them four times as large.
        self.assertEqual(10.0 * 1000 * 23 / 20, result["bytes_per_sec"])
        self.assertEqual(20.0, result["rate"])

    def test_no_keyframe_result_without_a_keyframe_or_for_the_other_live_scenarios(self) -> None:
        workers = [Worker(latencies=[0.001], messages=1)]
        result = summarize(config(scenario="live-video"), "quic", workers)
        self.assertNotIn("keyframe_us", result)
        self.assertEqual((0, 0), (result["keyframes"], result["keyframes_lost"]))
        workers = [Worker(latencies=[0.001], keyframes=[0.001], messages=1)]
        result = summarize(config(scenario="live-droppable", size=1000), "quic", workers)
        self.assertNotIn("keyframe_us", result)
        self.assertNotIn("keyframes", result)
        self.assertNotIn("keyframes_lost", result)
        self.assertEqual(1000.0, result["bytes_per_sec"])

    def test_no_live_frame_arrived(self) -> None:
        with self.assertRaisesRegex(BenchError, "no operation completed"):
            summarize(config(scenario="live-droppable"), "quic", [Worker(errors=1)])

    def test_a_burst_stream_that_never_burst_inside_the_window_has_no_rate(self) -> None:
        result = summarize(
            config(scenario="burst-stream", pause=0.5),
            "quic",
            [Worker(latencies=[0.001], messages=1, operations=1)],
        )
        self.assertEqual(0.0, result["msgs_per_sec"])
        self.assertEqual(0.0, result["bytes_per_sec"])
        self.assertEqual(0.0, result["busy_s"])
        self.assertEqual(0.5, result["pause_s"])

    def test_burst_stream_reports_the_mean_busy_time_of_its_workers(self) -> None:
        workers = [
            Worker(latencies=[0.001] * 10, messages=10, operations=1, busy=0.25),
            Worker(latencies=[0.002] * 10, messages=10, operations=1, busy=0.75),
        ]
        result = summarize(config(scenario="burst-stream", concurrency=2), "quic", workers)
        self.assertEqual(2, result["ops"])
        self.assertEqual(2.0, result["ops_per_sec"])
        # 20 messages over a mean busy time of 0.5 s.
        self.assertEqual(40.0, result["msgs_per_sec"])
        self.assertEqual(1.0, result["busy_s"])

    def test_the_other_scenarios_report_no_pause(self) -> None:
        result = summarize(config(), "quic", [Worker(latencies=[1.0], messages=1)])
        self.assertNotIn("pause_s", result)
        self.assertNotIn("busy_s", result)

    def test_no_slow_count_without_the_flag(self) -> None:
        result = summarize(config(), "quic", [Worker(latencies=[1.0], messages=1)])
        self.assertNotIn("slow", result)

    def test_messages_without_a_finished_operation(self) -> None:
        result = summarize(config(scenario="client-stream"), "quic", [Worker(messages=30)])
        self.assertEqual(0, result["ops"])
        self.assertEqual(30.0, result["msgs_per_sec"])
        self.assertNotIn("latency_us", result)

    def test_no_operation_completed(self) -> None:
        with self.assertRaisesRegex(
            BenchError, r"^no operation completed in the 1s measured window \(3 failed\)$"
        ):
            summarize(config(), "quic", [Worker(errors=3)])


class WireSamplerTest(unittest.TestCase):
    def test_bytes_over_the_messages_between_the_samples(self) -> None:
        wire = [100]
        workers = [Worker(delivered=5)]
        sampler = WireSampler(lambda: wire[0], workers, start=1.0, end=2.0)
        sampler.observe(0.5)
        self.assertEqual([None, None], sampler.at)
        sampler.observe(1.0)
        wire[0] = 400
        workers[0].delivered = 8
        sampler.observe(2.5)
        self.assertEqual(100.0, sampler.per_message(windowed=99))

    def test_window_messages_when_none_were_delivered_between_the_samples(self) -> None:
        sampler = WireSampler(lambda: 60, [Worker()], start=0.0, end=0.0)
        sampler.observe(1.0)
        self.assertIsNone(sampler.per_message(windowed=0))
        sampler.at = [(0, 0), (60, 0)]
        self.assertEqual(20.0, sampler.per_message(windowed=3))


class TimelineTest(unittest.TestCase):
    def test_counts_land_in_the_bucket_of_their_completion(self) -> None:
        timeline = trevrpc_bench.Timeline.of(start=10.0, duration=0.25, bucket_ms=100)
        self.assertEqual([0, 0, 0], timeline.msgs)
        timeline.add(9.99, 5)  # before the window
        timeline.add(10.0, 1)
        timeline.add(10.099, 2)
        timeline.add(10.1, 3)
        timeline.add(10.249, 4)
        timeline.add(10.3, 6)  # after the window
        self.assertEqual([3, 3, 4], timeline.msgs)


class StalenessTest(unittest.TestCase):
    def test_the_age_of_the_newest_frame_at_every_millisecond(self) -> None:
        window = 1_000_000
        arrivals = [
            (window - 500, window - 1000),  # before the window: the first samples start from it
            (window + 2500, window + 2000),
            # An older frame that arrives later changes nothing.
            (window + 2600, window + 1000),
        ]
        self.assertEqual(
            [1000, 2000, 3000, 1000, 2000], staleness_samples(arrivals, window, window + 5000)
        )

    def test_an_instant_before_the_first_arrival_has_no_sample(self) -> None:
        window = 1_000_000
        arrivals = [(window + 2500, window + 2000)]
        self.assertEqual([1000, 2000], staleness_samples(arrivals, window, window + 5000))
        self.assertEqual([], staleness_samples([], window, window + 5000))

    def test_a_frame_arriving_at_the_instant_counts(self) -> None:
        self.assertEqual([0, 1000], staleness_samples([(1000, 1000)], 0, 3000))

    def test_the_window_end_is_exclusive_and_ends_a_partial_millisecond(self) -> None:
        arrivals = [(0, 0)]
        self.assertEqual([0, 1000], staleness_samples(arrivals, 0, 2000))
        self.assertEqual([0, 1000, 2000], staleness_samples(arrivals, 0, 2001))


def live_call(
    origin: int, indices: list[int], rate: float = 100.0, *, ended_us: int | None = None
) -> LiveCall:
    """A call the server started at `origin` microseconds, whose frames `indices` arrived 100
    microseconds after they were due."""
    due = [origin + round(index * 1e6 / rate) for index in indices]
    return LiveCall(
        origin,
        ended_us,
        [(at + 100, at, index) for at, index in zip(due, indices, strict=True)],
    )


class FramesLostTest(unittest.TestCase):
    window = 1_000_000

    def test_the_frames_due_in_the_window_that_never_arrived(self) -> None:
        # Frames due every 10 ms from 25 ms before the window: 3 to 12 are due inside its 100 ms.
        call = live_call(self.window - 25_000, [0, 1, 2, 3, 4, 5, 8, 9])
        self.assertEqual(5, frames_lost(call, 100.0, self.window, self.window + 100_000))

    def test_a_call_that_ended_early_is_held_to_the_frames_due_before_it_ended(self) -> None:
        call = live_call(self.window - 25_000, [3, 4, 5], ended_us=self.window + 50_000)
        # 3 to 7 are due inside the window and before the end of the call.
        self.assertEqual(2, frames_lost(call, 100.0, self.window, self.window + 100_000))

    def test_frames_still_queued_behind_the_newest_one_received_are_lost(self) -> None:
        # Frames 0 to 2 arrived; 3 to 12 are due in the window and none arrived, though no later
        # frame arrived to show a gap.
        call = live_call(self.window - 25_000, [0, 1, 2])
        self.assertEqual(10, frames_lost(call, 100.0, self.window, self.window + 100_000))

    def test_a_call_that_received_nothing_lost_every_frame_due_in_the_window(self) -> None:
        call = LiveCall(self.window - 25_000)
        self.assertEqual(10, frames_lost(call, 100.0, self.window, self.window + 100_000))

    def test_a_call_over_before_the_window_lost_nothing_in_it(self) -> None:
        call = live_call(0, [0, 2], ended_us=500_000)
        self.assertEqual(0, frames_lost(call, 100.0, self.window, self.window + 100_000))

    def test_a_late_frame_that_arrived_after_the_window_arrived(self) -> None:
        call = live_call(self.window, [0, 1, 2])
        call.arrivals[2] = (self.window + 900_000, self.window + 20_000, 2)
        self.assertEqual(0, frames_lost(call, 100.0, self.window, self.window + 30_000))

    def test_fractional_rates(self) -> None:
        # One frame every 400 ms: 0, 1 and 2 are due at 0, 0.4 and 0.8 s.
        call = live_call(self.window, [0, 2], rate=2.5)
        self.assertEqual(1, frames_lost(call, 2.5, self.window, self.window + 1_000_000))


class MeasureLiveTest(unittest.TestCase):
    def test_staleness_follows_the_newest_frame_across_calls(self) -> None:
        window = 1_000_000
        first = live_call(window - 5000, [0], ended_us=window + 1500)
        second = live_call(window + 1000, [0, 1])
        measured = measure_live([first, second], 100.0, window, window + 4000)
        # Call 1's frame is due at window - 5000 and arrives 100 microseconds later; call 2's
        # frames are due at window + 1000 and +11000, and arrive 100 microseconds after that.
        self.assertEqual([5000, 6000, 1000, 2000], measured.samples_us)
        self.assertEqual([window + 1100], measured.arrived_us)

    def test_only_arrivals_inside_the_window_count(self) -> None:
        call = live_call(0, [0, 1, 2, 3])
        measured = measure_live([call], 100.0, 10_000, 30_000)
        self.assertEqual([10_100, 20_100], measured.arrived_us)


class DecodableTest(unittest.TestCase):
    """The frames of a call whose groups have four frames: keyframes at 0 and 4, layer 0 deltas at
    2 and 6, layer 1 deltas at 1, 3, 5 and 7. Times are in milliseconds."""

    @staticmethod
    def arrival(index: int, due: int, at: int) -> tuple[int, int, int]:
        return at * 1000, due * 1000, index

    def test_a_frame_counts_once_every_frame_it_depends_on_arrived(self) -> None:
        arrivals = [
            # Frame 2 arrives before the keyframe it depends on: decodable when the keyframe
            # arrives at 5 ms, and frame 3, which depends on 2, too.
            self.arrival(3, 3, 4),
            self.arrival(2, 2, 4),
            self.arrival(0, 0, 5),
            self.arrival(1, 1, 6),
            # Frame 6 depends on 4, which never arrives: neither 6 nor 7 counts, and nor does 5.
            self.arrival(5, 5, 7),
            self.arrival(6, 6, 8),
            self.arrival(7, 7, 9),
        ]
        got = decodable(arrivals, 4)
        self.assertEqual(
            [
                self.arrival(3, 3, 5),
                self.arrival(2, 2, 5),
                self.arrival(0, 0, 5),
                self.arrival(1, 1, 6),
            ],
            got,
        )

    def test_a_layer_1_frame_does_not_wait_for_the_layer_1_frames_before_it(self) -> None:
        arrivals = [self.arrival(0, 0, 1), self.arrival(2, 2, 2), self.arrival(3, 3, 3)]
        # Frame 1 never arrives, and frame 3 depends only on 0 and 2.
        self.assertEqual(arrivals, decodable(arrivals, 4))

    def test_the_groups_are_told_apart_by_index(self) -> None:
        arrivals = [self.arrival(4, 4, 10), self.arrival(5, 5, 11), self.arrival(6, 6, 12)]
        self.assertEqual(arrivals, decodable(arrivals, 4))
        # Frame 5 depends on 4, which is of the same group; without it neither 5 nor 6 counts.
        self.assertEqual([], decodable(arrivals[1:], 4))

    def test_without_a_group_every_frame_stands_on_its_own(self) -> None:
        arrivals = [self.arrival(1, 1, 2), self.arrival(0, 0, 3), self.arrival(5, 5, 4)]
        self.assertEqual(arrivals, decodable(arrivals, 1))


class KeyframeLatencyTest(unittest.TestCase):
    def test_the_keyframes_due_in_the_window_count_arrived_or_not(self) -> None:
        """Works out by hand the keyframes of groups of three frames at 100 frames per second in a
        window of 100 ms. The first call's frames 2 to 6 are due in the window while it ran:
        keyframe 3 arrived 10 ms after it was due, and keyframe 6 never did, so it counts until the
        call failed at 45 ms, 5 ms after it was due. Its keyframe 12 arrived but was due after the
        window. The second call's frames 0 to 4 are due in the window: keyframe 0 arrived 5 ms
        after it was due, and keyframe 3, due at 80 ms, never did, so it counts until the cutoff at
        130 ms. The third call started after the window."""
        ms = 1000

        def first(index: int) -> tuple[int, int, int]:
            return index * 10 * ms - 10 * ms, index * 10 * ms - 20 * ms, index

        def second(index: int) -> tuple[int, int, int]:
            return index * 10 * ms + 55 * ms, index * 10 * ms + 50 * ms, index

        calls = [
            LiveCall(-20 * ms, 45 * ms, [first(i) for i in (1, 3, 4, 5, 12)]),
            LiveCall(50 * ms, None, [second(i) for i in (0, 1, 2)]),
            LiveCall(150 * ms, None, [(151 * ms, 150 * ms, 0)]),
        ]
        latencies: list[int] = []
        lost = 0
        for call in calls:
            got, missing = keyframe_latencies(call, 3, 100.0, 0, 100 * ms, 130 * ms)
            latencies.extend(got)
            lost += missing
        self.assertEqual([10 * ms, 5 * ms, 5 * ms, 50 * ms], latencies)
        self.assertEqual(2, lost)


class LiveRequestTest(unittest.TestCase):
    def test_the_video_scenarios_ask_for_a_keyframe_a_second_four_times_as_large(self) -> None:
        for scenario, shed, urgency in (
            ("live-video", LiveShed.KEYFRAMES, None),
            ("live-video-layers", LiveShed.LAYERS, None),
            ("live-video-urgent", LiveShed.LAYERS, 0),
        ):
            request = live_request(config(scenario=scenario, size=16384, rate=60.0))
            self.assertEqual(
                (16384, 60.0, 60, 65536, shed),
                (request.size, request.rate, request.gop, request.keyframe_size, request.shed),
                scenario,
            )
            self.assertEqual(urgency is not None, request.has_field("keyframe_urgency"), scenario)
            self.assertEqual(urgency or 0, request.keyframe_urgency, scenario)

    def test_the_other_live_scenarios_ask_for_independent_frames(self) -> None:
        for scenario in ("live", "live-droppable"):
            request = live_request(config(scenario=scenario, size=16384, rate=60.0))
            self.assertEqual(
                (16384, 60.0, 0, 0),
                (request.size, request.rate, request.gop, request.keyframe_size),
            )
            self.assertFalse(request.has_field("keyframe_urgency"))

    def test_a_group_is_the_rate_rounded_and_at_least_one_frame(self) -> None:
        self.assertEqual(1, live_video_gop(0.5))
        self.assertEqual(1, live_video_gop(0.001))
        self.assertEqual(60, live_video_gop(59.6))
        self.assertEqual(20, live_video_gop(20.0))

    def test_a_keyframe_takes_its_own_size(self) -> None:
        request = LiveRequest(size=3, rate=1.0, gop=2, keyframe_size=8)
        self.assertEqual([8, 3, 8, 3], [live_frame_size(request, index) for index in range(4)])
        # Without a gop, keyframe_size is ignored.
        request = LiveRequest(size=3, rate=1.0, keyframe_size=8)
        self.assertEqual(3, live_frame_size(request, 0))

    def test_the_mean_frame_is_over_a_group(self) -> None:
        self.assertEqual(
            16384 * 63 / 60, config(scenario="live-video", size=16384, rate=60.0).mean_frame_size
        )
        self.assertEqual(16384.0, config(scenario="live", size=16384, rate=60.0).mean_frame_size)


class FakeWall:
    """The wall clock in microseconds, which moves only when a test says."""

    def __init__(self, at: int) -> None:
        self.at = at

    def __call__(self) -> int:
        return self.at


class LiveClock:
    """A clock whose long sleeps, such as the wait for the end of the window, last until the test
    ends the window; the short ones, a backoff, only move it."""

    def __init__(self) -> None:
        self.at = 0.0
        self.over = asyncio.Event()
        self.waits: list[float] = []
        self.clock = Clock(self.now, self.sleep)

    def now(self) -> float:
        return self.at

    async def sleep(self, delay: float) -> None:
        if delay > trevrpc_bench.ERROR_BACKOFF:
            self.waits.append(delay)
            await self.over.wait()
        else:
            self.at += delay
            await asyncio.sleep(0)


class FakeFrames:
    """A server-streaming call that yields scripted frames, each after the wall clock moved to its
    arrival, then fails with `error` at clock time `error_at`, or waits until it is cancelled."""

    def __init__(
        self,
        wall: FakeWall,
        clock: LiveClock,
        script: list[tuple[int, Frame]],
        error: BaseException | None = None,
        error_at: tuple[int, float] = (0, 0.0),
    ) -> None:
        self.wall = wall
        self.clock = clock
        self.script = list(script)
        self.error = error
        self.error_at = error_at
        self.drained = asyncio.Event()
        self.closed = False

    async def __aenter__(self) -> FakeFrames:
        return self

    async def __aexit__(self, *_: object) -> None:
        self.closed = True

    def __aiter__(self) -> FakeFrames:
        return self

    async def __anext__(self) -> Frame:
        await asyncio.sleep(0)
        if self.script:
            self.wall.at, frame = self.script.pop(0)
            return frame
        if self.error is not None:
            self.wall.at, self.clock.at = self.error_at
            raise self.error
        self.drained.set()
        await asyncio.get_running_loop().create_future()
        raise AssertionError("unreachable")


def frame(index: int, due_us: int, size: int = 4) -> Frame:
    return Frame(index=index, due_unix_us=due_us, payload=b"x" * size)


class LiveWorkloadTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_failed_call_counts_an_error_and_the_next_call_goes_on(self) -> None:
        window = 5_000_000
        wall = FakeWall(window)
        clock = LiveClock()
        # A 50 ms window at 100 frames per second. The first call loses frame 1 and fails at 30
        # ms; the second starts at once, and its frames are due 1 ms and 11 ms after it began.
        first = FakeFrames(
            wall,
            clock,
            [(window + 300, frame(0, window)), (window + 21_000, frame(2, window + 20_000))],
            TrevRpcError(Code.UNAVAILABLE, "reset"),
            error_at=(window + 30_000, 0.03),
        )
        second = FakeFrames(
            wall,
            clock,
            [
                (window + 31_400, frame(0, window + 31_000)),
                (window + 41_100, frame(1, window + 41_000)),
            ],
        )
        calls = iter([first, second])
        requests: list[LiveRequest] = []

        def start_call(request: LiveRequest, **_: object) -> FakeFrames:
            requests.append(request)
            return next(calls)

        request = LiveRequest(size=4, rate=100.0)
        workload = trevrpc_bench.LiveWorkload(
            start_call,  # pyrefly: ignore[bad-argument-type]
            {},
            request,
            100.0,
            wall,
            clock.clock,
        )
        timeline = trevrpc_bench.Timeline.of(0.0, 0.05, 25)
        worker = Worker(timeline=timeline)
        task = asyncio.get_running_loop().create_task(workload.work(worker, 0.0, 0.05))
        _ = await second.drained.wait()
        # The call stays open 0.5 s past the window's end, so that the frames due at its end can
        # still arrive.
        # (The second call starts after the 1 ms backoff.)
        self.assertEqual([0.55, 0.519], [round(delay, 9) for delay in clock.waits])
        clock.at = 0.55
        wall.at = window + 550_000
        clock.over.set()
        await task

        self.assertEqual([request, request], requests)
        self.assertEqual(1, worker.errors)
        self.assertEqual(4, worker.messages)
        # Frame 1 of the first call was never delivered.
        self.assertEqual(1, worker.lost)
        # Nothing arrives before 300 us, so the first sample is at 1 ms; the staleness grows to
        # 20 ms before frame 2 arrives, and again over the second call's first frame.
        samples = [round(latency * 1e6) for latency in worker.latencies]
        self.assertEqual(49, len(samples))
        self.assertEqual(1000, samples[0])
        self.assertEqual(20_000, samples[19])
        self.assertEqual(1000, samples[20])
        self.assertEqual(11_000, samples[30])
        self.assertEqual(8000, samples[48])
        self.assertEqual([2, 2], timeline.msgs)
        self.assertTrue(first.closed and second.closed)

    async def test_a_frame_of_the_wrong_size_fails_the_call(self) -> None:
        wall = FakeWall(1_000_000)
        clock = LiveClock()
        bad = FakeFrames(wall, clock, [(1_000_100, frame(0, 1_000_000, size=3))])
        good = FakeFrames(wall, clock, [(1_000_300, frame(0, 1_000_200))])
        calls = iter([bad, good])
        workload = trevrpc_bench.LiveWorkload(
            lambda *_, **__: next(calls),  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            LiveRequest(size=4, rate=100.0),
            100.0,
            wall,
            clock.clock,
        )
        worker = Worker()
        task = asyncio.get_running_loop().create_task(workload.work(worker, 0.0, 0.01))
        _ = await good.drained.wait()
        clock.at = 0.01
        wall.at = 1_010_000
        clock.over.set()
        await task

        self.assertEqual(1, worker.errors)
        self.assertEqual(1, worker.messages)

    async def test_a_call_that_ends_by_itself_is_an_error(self) -> None:
        wall = FakeWall(0)
        clock = LiveClock()

        class Ended(FakeFrames):
            @override
            async def __anext__(self) -> Frame:
                raise StopAsyncIteration

        second = FakeFrames(wall, clock, [])
        calls = iter([Ended(wall, clock, []), second])
        workload = trevrpc_bench.LiveWorkload(
            lambda *_, **__: next(calls),  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            LiveRequest(size=4, rate=100.0),
            100.0,
            wall,
            clock.clock,
        )
        worker = Worker()
        task = asyncio.get_running_loop().create_task(workload.work(worker, 0.0, 0.01))
        # The second call is opened after the first one's error.
        _ = await second.drained.wait()
        clock.at = 0.01
        clock.over.set()
        await task

        self.assertEqual(1, worker.errors)
        self.assertEqual(0, worker.messages)
        self.assertEqual([], worker.latencies)


class VideoWorkloadTest(unittest.IsolatedAsyncioTestCase):
    async def test_frames_count_once_decodable_and_keyframes_take_their_size(self) -> None:
        window = 5_000_000
        wall = FakeWall(window)
        clock = LiveClock()
        # A 100 ms window at 20 frames per second (a frame every 50 ms), in groups of 2: frames
        # 0 and 2 are keyframes of 8 bytes, 1 and 3 delta frames of 4. Frame 1 arrives late, and
        # frame 3 never.
        call = FakeFrames(
            wall,
            clock,
            [
                (window + 300, frame(0, window, size=8)),
                (window + 90_000, frame(2, window + 100_000, size=8)),
            ],
        )
        request = LiveRequest(size=4, rate=20.0, gop=2, keyframe_size=8)
        workload = trevrpc_bench.LiveWorkload(
            lambda *_, **__: call,  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            request,
            20.0,
            wall,
            clock.clock,
        )
        worker = Worker()
        task = asyncio.get_running_loop().create_task(workload.work(worker, 0.0, 0.1))
        _ = await call.drained.wait()
        clock.at = 0.6
        wall.at = window + 600_000
        clock.over.set()
        await task

        self.assertEqual(0, worker.errors)
        self.assertEqual(2, worker.messages)
        # Frames 0 and 1 are due in the window and 2 at its end: frame 1 and 2's due times are
        # 50 ms and 100 ms, so only frame 1 is lost.
        self.assertEqual(1, worker.lost)
        # The keyframe of frame 0, due at the start of the window, arrived 300 us after.
        self.assertEqual([300], [round(latency * 1e6) for latency in worker.keyframes])
        self.assertEqual(0, worker.keyframes_lost)

    async def test_a_keyframe_of_the_wrong_size_fails_the_call(self) -> None:
        wall = FakeWall(1_000_000)
        clock = LiveClock()
        bad = FakeFrames(wall, clock, [(1_000_100, frame(0, 1_000_000, size=4))])
        good = FakeFrames(wall, clock, [(1_000_300, frame(0, 1_000_200, size=8))])
        calls = iter([bad, good])
        workload = trevrpc_bench.LiveWorkload(
            lambda *_, **__: next(calls),  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            LiveRequest(size=4, rate=100.0, gop=2, keyframe_size=8),
            100.0,
            wall,
            clock.clock,
        )
        worker = Worker()
        task = asyncio.get_running_loop().create_task(workload.work(worker, 0.0, 0.01))
        _ = await good.drained.wait()
        clock.at = 0.01
        wall.at = 1_010_000
        clock.over.set()
        await task

        self.assertEqual(1, worker.errors)


class FakeClock:
    """A clock that moves only when the code under test waits on it."""

    def __init__(self) -> None:
        self.at = 0.0
        self.clock = Clock(self.now, self.sleep)

    def now(self) -> float:
        return self.at

    async def sleep(self, delay: float) -> None:
        self.at += max(delay, 0.0)
        await asyncio.sleep(0)


class Scripted:
    """An operation that takes the time, then fails or delivers, as its script says."""

    def __init__(self, clock: FakeClock, script: list[tuple[float, bool]]) -> None:
        self.clock = clock
        self.script = script
        self.closed = False

    async def run(self, moments: Moments) -> int:
        delay, ok = self.script.pop(0) if self.script else (10.0, True)
        await self.clock.sleep(delay)
        if not ok:
            raise TrevRpcError(Code.UNAVAILABLE, "scripted")
        return 2

    async def close(self) -> None:
        self.closed = True


class Streamed:
    """An operation that moves `count` messages one by one, `step` seconds apart, then fails or
    succeeds, as its script says."""

    def __init__(self, clock: FakeClock, count: int, step: float, script: list[bool]) -> None:
        self.clock = clock
        self.count = count
        self.step = step
        self.script = script

    async def run(self, moments: Moments) -> int:
        ok = self.script.pop(0) if self.script else True
        for _ in range(self.count):
            await self.clock.sleep(self.step)
            moments.moved()
        if not ok:
            raise TrevRpcError(Code.UNAVAILABLE, "scripted")
        return self.count

    async def close(self) -> None:
        pass


class OperationLoopTest(unittest.IsolatedAsyncioTestCase):
    async def test_counts_the_operations_that_finish_inside_the_window(self) -> None:
        clock = FakeClock()
        # The window is [0.05, 0.25). One operation straddles its start, two finish inside it
        # around a failure (with the failure's 1 ms backoff), and one straddles its end: they
        # finish 0.05, 0.08, 0.10, 0.151 and 0.351 s into the window.
        operation = Scripted(
            clock, [(0.1, True), (0.03, True), (0.02, False), (0.05, True), (0.2, True)]
        )
        timeline = trevrpc_bench.Timeline.of(0.05, 0.2, 100)
        worker = Worker(timeline=timeline)
        await OperationLoop(operation, None, clock.clock).work(worker, 0.05, 0.25)

        self.assertEqual([0.1, 0.03, 0.05], [round(latency, 9) for latency in worker.latencies])
        self.assertEqual(6, worker.messages)
        self.assertEqual(1, worker.errors)
        self.assertEqual(8, worker.delivered)
        # The first three finish in the first 100 ms bucket and the fourth in the second; the
        # last ends after the window.
        self.assertEqual([4, 2], timeline.msgs)
        self.assertTrue(operation.closed)

    async def test_counts_the_messages_of_operations_longer_than_the_window_as_they_move(
        self,
    ) -> None:
        clock = FakeClock()
        # Each operation moves 100 messages over a second, more than the window [0.255, 0.555)
        # holds, so none finishes inside it, but the 30 messages that move inside it count.
        operation = Streamed(clock, 100, 0.01, [])
        timeline = trevrpc_bench.Timeline.of(0.255, 0.3, 100)
        worker = Worker(timeline=timeline)
        await OperationLoop(operation, None, clock.clock).work(worker, 0.255, 0.555)

        self.assertEqual([], worker.latencies)
        self.assertEqual(30, worker.messages)
        self.assertEqual([10, 10, 10], timeline.msgs)
        self.assertEqual(100, worker.delivered)
        result = summarize(config(scenario="server-stream", duration=0.3), "quic", [worker])
        self.assertEqual(30, result["msgs"])
        self.assertNotIn("latency_us", result)

    async def test_messages_of_a_failed_operation_do_not_count(self) -> None:
        clock = FakeClock()
        # The first operation moves its 10 messages inside the window [0, 1) and fails; the
        # second moves 10 more and succeeds, after the 1 ms backoff, 0.201 s in; the third moves
        # its first after the window.
        operation = Streamed(clock, 10, 0.01, [False, True])
        worker = Worker()
        await OperationLoop(operation, None, clock.clock).work(worker, 0.0, 0.21)

        self.assertEqual(1, worker.errors)
        self.assertEqual([0.1], [round(latency, 9) for latency in worker.latencies])
        self.assertEqual(10, worker.messages)


class FakeCall:
    """A bidirectional call that echoes each request at once, and fails its send when told to."""

    def __init__(self, fail_after: int | None = None) -> None:
        self.fail_after = fail_after
        self.sent: list[str] = []
        self.responses: asyncio.Queue[EchoResponse | None] = asyncio.Queue()
        self.closed = False

    async def __aenter__(self) -> FakeCall:
        return self

    async def __aexit__(self, *_: object) -> None:
        self.closed = True

    async def send(self, request: EchoRequest) -> None:
        if self.fail_after is not None and len(self.sent) == self.fail_after:
            raise TrevRpcError(Code.UNAVAILABLE, "stream reset")
        self.sent.append(request.message)
        self.responses.put_nowait(EchoResponse(message=request.message))

    async def recv(self) -> EchoResponse | None:
        return await self.responses.get()

    async def close_send(self) -> None:
        self.responses.put_nowait(None)

    async def aclose(self) -> None:
        self.closed = True


class StalledCall(FakeCall):
    """A bidirectional call that echoes its first `echoed` requests and then nothing, and never
    ends: closing its send side only sets `send_closed`."""

    def __init__(self, echoed: int) -> None:
        super().__init__()
        self.echoed = echoed
        self.send_closed = asyncio.Event()

    @override
    async def send(self, request: EchoRequest) -> None:
        self.sent.append(request.message)
        if len(self.sent) <= self.echoed:
            self.responses.put_nowait(EchoResponse(message=request.message))

    @override
    async def close_send(self) -> None:
        self.send_closed.set()


class PacedWorkloadTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_failed_stream_loses_the_messages_it_held_and_those_while_it_was_down(
        self,
    ) -> None:
        clock = FakeClock()
        # One message every 100 ms from 0 s; the first stream fails sending message 7, at 0.7 s.
        calls = [FakeCall(fail_after=7), FakeCall()]
        opened = iter(calls)
        paced = trevrpc_bench.PacedWorkload(
            lambda **_: next(opened),  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            trevrpc_bench.new_payload("repeat", 64, 0),
            0.1,
            None,
            clock.clock,
        )
        worker = Worker()
        await paced.work(worker, 0.45, 1.45)

        # The second stream starts with message 8, after the 1 ms backoff: message 7 was marked
        # sent when the send failed, and never comes back.
        self.assertEqual(7, len(calls[0].sent))
        self.assertTrue(calls[1].sent[0].startswith("8 "))
        self.assertEqual(1, worker.errors)
        # Messages 5 to 14 are scheduled inside the window: all but 7 come back in time.
        self.assertEqual(9, worker.messages)
        self.assertEqual(1, worker.lost)
        self.assertTrue(all(call.closed for call in calls))

    async def test_a_stream_cancelled_after_the_grace_period_still_counts_its_messages(
        self,
    ) -> None:
        clock = FakeClock()
        # One message every 100 ms from 0 s; only messages 0 to 9 come back, and the stream
        # never ends, so the run cancels the worker as it does once the grace period is over.
        call = StalledCall(echoed=10)
        paced = trevrpc_bench.PacedWorkload(
            lambda **_: call,  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            trevrpc_bench.new_payload("repeat", 64, 0),
            0.1,
            None,
            clock.clock,
        )
        worker = Worker()
        task = asyncio.get_running_loop().create_task(paced.work(worker, 0.45, 1.45))
        _ = await call.send_closed.wait()
        _ = task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        # Messages 5 to 14 are scheduled inside the window: 5 to 9 came back in time, and 10 to
        # 14 are lost.
        self.assertEqual(20, len(call.sent))
        self.assertEqual(5, worker.messages)
        # The fake clock moves only when the sender sleeps until its next message, so each echo
        # is read one interval after its send.
        self.assertEqual([0.1] * 5, [round(latency, 9) for latency in worker.latencies])
        self.assertEqual(5, worker.lost)
        self.assertEqual(0, worker.errors)
        self.assertTrue(call.closed)


class FakeBurstCall:
    """A bidirectional call that answers each request with `count` echoes numbered by the requests
    of the call, `step` seconds apart on the fake clock. With `fail_request` set, the burst of that
    request fails with its second echo, as soon as the first has been read."""

    def __init__(self, clock: FakeClock, step: float, fail_request: int | None = None) -> None:
        self.clock = clock
        self.step = step
        self.fail_request = fail_request
        self.requests = 0
        self.pending: list[EchoResponse] = []
        self.closed = False

    async def send(self, request: EchoRequest) -> None:
        self.pending.extend(
            EchoResponse(message=request.message, index=self.requests) for _ in range(request.count)
        )
        self.requests += 1

    async def recv(self) -> EchoResponse | None:
        if not self.pending:
            return None
        if self.fail_request == self.pending[0].index and len(self.pending) < 4:
            raise TrevRpcError(Code.UNAVAILABLE, "scripted failure")
        await self.clock.sleep(self.step)
        return self.pending.pop(0)

    async def aclose(self) -> None:
        self.closed = True


class BurstWorkloadTest(unittest.IsolatedAsyncioTestCase):
    async def test_counts_only_the_time_in_bursts(self) -> None:
        # One unit of the fake clock is a millisecond. Bursts of 4 echoes 10 apart, 100 apart in
        # their pauses, over the window [150, 450). The first burst, 0 to 40, is before the window;
        # the second, 140 to 180, straddles its start; the third fails after its first echo at
        # 290, and after the backoff and the pause the fourth runs on a new stream, 390.001 to
        # 430.001; the fifth would start after the window.
        clock = FakeClock()
        calls: list[FakeBurstCall] = []

        def start_call(**_: object) -> FakeBurstCall:
            # The first stream fails its third burst.
            call = FakeBurstCall(clock, 10.0, fail_request=2 if not calls else None)
            calls.append(call)
            return call

        workload = trevrpc_bench.BurstWorkload(
            start_call,  # pyrefly: ignore[bad-argument-type]
            {},
            trevrpc_bench.new_payload("repeat", 64, 0),
            4,
            100.0,
            None,
            clock.clock,
        )
        # The timeline's buckets are in milliseconds of seconds, so 100 units are 100_000.
        timeline = trevrpc_bench.Timeline.of(150.0, 300.0, 100_000)
        worker = Worker(timeline=timeline)
        await workload.work(worker, 150.0, 450.0)

        self.assertEqual(2, len(calls))
        self.assertTrue(all(call.closed for call in calls))
        # The first stream carried the first three bursts, and the new one the fourth as its first
        # request, whose echoes are numbered 0.
        self.assertEqual(3, calls[0].requests)
        self.assertEqual(1, calls[1].requests)
        self.assertEqual(
            [10.0, 20.0, 30.0, 40.0] * 2, [round(latency, 6) for latency in worker.latencies]
        )
        self.assertEqual(2, worker.operations)
        self.assertEqual(1, worker.errors)
        self.assertEqual(8, worker.messages)
        self.assertAlmostEqual(70.0, worker.busy)
        # Every echo but the failed burst's later ones was delivered, in the window or not, and
        # the timeline counts those of the window by their arrival.
        self.assertEqual(13, worker.delivered)
        self.assertEqual([4, 0, 4], timeline.msgs)

        result = summarize(
            config(scenario="burst-stream", duration=300.0, pause=100.0), "quic", [worker]
        )
        self.assertEqual(2, result["ops"])
        self.assertEqual(8, result["msgs"])
        self.assertAlmostEqual(2 / 300.0, cast(float, result["ops_per_sec"]))
        self.assertAlmostEqual(8 / 70.0, cast(float, result["msgs_per_sec"]))
        self.assertAlmostEqual(8 / 70.0 * 64, cast(float, result["bytes_per_sec"]))
        self.assertEqual(100.0, result["pause_s"])
        self.assertAlmostEqual(70.0, cast(float, result["busy_s"]))
        self.assertNotIn("rate", result)

    async def test_a_wrong_echo_fails_the_burst(self) -> None:
        clock = FakeClock()
        call = FakeBurstCall(clock, 1.0)
        workload = trevrpc_bench.BurstWorkload(
            lambda **_: call,  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            trevrpc_bench.new_payload("repeat", 8, 0),
            2,
            10.0,
            None,
            clock.clock,
        )
        # An echo of the wrong request: the stream is at its request 0, so index 5 is a bug.
        call.requests = 5
        with self.assertRaisesRegex(BenchError, "want request 0 and 8 bytes"):
            await workload._burst(
                call,  # pyrefly: ignore[bad-argument-type]
                0,
                Moments(clock.now, Worker()),
            )

    async def test_a_stream_that_ends_inside_a_burst_is_an_error(self) -> None:
        clock = FakeClock()

        class Short(FakeBurstCall):
            @override
            async def send(self, request: EchoRequest) -> None:
                await super().send(EchoRequest(message=request.message, count=1))

        call = Short(clock, 1.0)
        workload = trevrpc_bench.BurstWorkload(
            lambda **_: call,  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            trevrpc_bench.new_payload("repeat", 8, 0),
            2,
            10.0,
            None,
            clock.clock,
        )
        with self.assertRaisesRegex(BenchError, "ended inside a burst"):
            await workload._burst(
                call,  # pyrefly: ignore[bad-argument-type]
                0,
                Moments(clock.now, Worker()),
            )

    async def test_a_pause_that_outlasts_the_window_ends_with_it(self) -> None:
        clock = FakeClock()
        call = FakeBurstCall(clock, 1.0)
        workload = trevrpc_bench.BurstWorkload(
            lambda **_: call,  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            trevrpc_bench.new_payload("repeat", 8, 0),
            2,
            1000.0,
            None,
            clock.clock,
        )
        worker = Worker()
        await workload.work(worker, 0.0, 50.0)

        # One burst at 0, then the pause is cut at the window's end and no second burst starts.
        self.assertEqual(1, call.requests)
        self.assertEqual(1, worker.operations)
        self.assertEqual(50.0, clock.now())
        self.assertTrue(call.closed)


class BidiOperationTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_failed_round_trip_closes_the_stream_and_the_next_opens_another(
        self,
    ) -> None:
        calls = [FakeCall(fail_after=1), FakeCall()]
        opened = iter(calls)
        operation = trevrpc_bench.BidiOperation(
            lambda **_: next(opened),  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            {},
            trevrpc_bench.new_payload("repeat", 8, 0),
        )

        moments = Moments(lambda: 0.0, Worker())
        self.assertEqual(1, await operation.run(moments))
        with self.assertRaises(TrevRpcError):
            _ = await operation.run(moments)
        self.assertTrue(calls[0].closed)
        self.assertIsNone(operation.call)
        self.assertEqual(1, await operation.run(moments))
        # A round trip carries one message, which moves when the operation finishes.
        self.assertEqual([], moments.times)
        self.assertEqual(["xxxxxxxx"], calls[1].sent)
        await operation.close()
        self.assertTrue(calls[1].closed)


class FakeClientStream:
    """A client-streaming call that takes the time of each send and answers with what it got."""

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.sent: list[str] = []

    async def __aenter__(self) -> FakeClientStream:
        return self

    async def __aexit__(self, *_: object) -> None:
        pass

    async def send(self, request: EchoRequest) -> None:
        await self.clock.sleep(0.01)
        self.sent.append(request.message)

    async def close_and_recv(self) -> EchoResponse:
        await self.clock.sleep(0.5)
        return EchoResponse(message="".join(self.sent), index=len(self.sent))


class FakeServerStream:
    """A server-streaming call that sends `count` echoes of `message`, 0.01 s apart."""

    def __init__(self, clock: FakeClock, message: str, count: int) -> None:
        self.clock = clock
        self.message = message
        self.count = count

    async def __aenter__(self) -> FakeServerStream:
        return self

    async def __aexit__(self, *_: object) -> None:
        pass

    def __aiter__(self) -> FakeServerStream:
        return self

    async def __anext__(self) -> EchoResponse:
        if self.count == 0:
            raise StopAsyncIteration
        self.count -= 1
        await self.clock.sleep(0.01)
        return EchoResponse(message=self.message)


class StreamingOperationTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_client_stream_notes_when_it_sent_each_request(self) -> None:
        clock = FakeClock()
        worker = Worker()
        moments = Moments(clock.now, worker)
        operation = trevrpc_bench.ClientStreamOperation(
            lambda **_: FakeClientStream(clock),  # pyrefly: ignore[bad-argument-type, implicit-any-lambda]
            lambda m: EchoRequest(message=m),
            {},
            trevrpc_bench.new_payload("repeat", 8, 0),
            3,
        )

        self.assertEqual(3, await operation.run(moments))
        self.assertEqual([0.01, 0.02, 0.03], [round(at, 9) for at in moments.times])
        self.assertEqual(3, worker.delivered)

    async def test_a_server_stream_notes_when_it_received_each_response(self) -> None:
        clock = FakeClock()
        worker = Worker()
        moments = Moments(clock.now, worker)

        def server_stream(request: EchoRequest, **_: object) -> FakeServerStream:
            return FakeServerStream(clock, request.message, request.count)

        echo = SimpleNamespace(server_stream=server_stream)
        operation = trevrpc_bench.ServerStreamOperation(
            echo,  # pyrefly: ignore[bad-argument-type]
            {},
            trevrpc_bench.new_payload("repeat", 8, 0),
            3,
        )

        self.assertEqual(3, await operation.run(moments))
        self.assertEqual([0.01, 0.02, 0.03], [round(at, 9) for at in moments.times])
        self.assertEqual(3, worker.delivered)


class FakeBulkStream:
    """A server-streaming call that yields `responses` echoes, then ends or raises `error`."""

    def __init__(self, responses: int, error: BaseException | None = None) -> None:
        self.responses = responses
        self.error = error

    async def __aenter__(self) -> FakeBulkStream:
        return self

    async def __aexit__(self, *_: object) -> None:
        pass

    def __aiter__(self) -> FakeBulkStream:
        return self

    async def __anext__(self) -> EchoResponse:
        await asyncio.sleep(0)
        if self.responses == 0:
            if self.error is not None:
                raise self.error
            raise StopAsyncIteration
        self.responses -= 1
        return EchoResponse(message="b")


class BulkTest(unittest.IsolatedAsyncioTestCase):
    async def test_counts_every_response_and_retries_after_a_trevrpc_error(self) -> None:
        streams = iter(
            [
                FakeBulkStream(2, TrevRpcError(Code.UNAVAILABLE, "stream reset")),
                FakeBulkStream(3),
                FakeBulkStream(1, RuntimeError("bug")),
            ]
        )
        echo = SimpleNamespace(server_stream=lambda *_, **__: next(streams))  # pyrefly: ignore[implicit-any-lambda]
        count = trevrpc_bench.BulkCount()

        # Anything but a TrevRPC error ends the bulk call, which run then raises.
        with self.assertRaisesRegex(RuntimeError, "bug"):
            await trevrpc_bench.run_bulk(echo, {}, count)  # pyrefly: ignore[bad-argument-type]
        self.assertEqual(6, count.responses)


class WireCounterTest(unittest.TestCase):
    def test_bytes_of_a_replaced_connection_still_count(self) -> None:
        first = SimpleNamespace(bytes_sent=100, bytes_received=50)
        channel = SimpleNamespace(_connection=first)
        counter = trevrpc_bench.WireCounter([channel])

        self.assertEqual(150, counter.total())
        # The channel reconnects; the new connection starts at zero.
        first.bytes_sent = 120
        channel._connection = None
        self.assertEqual(170, counter.total())
        channel._connection = SimpleNamespace(bytes_sent=10, bytes_received=5)
        self.assertEqual(185, counter.total())

    def test_track_sees_a_connection_that_comes_and_goes_between_totals(self) -> None:
        channel = SimpleNamespace(_connection=SimpleNamespace(bytes_sent=1, bytes_received=1))
        counter = trevrpc_bench.WireCounter([channel])
        self.assertEqual(2, counter.total())
        channel._connection = SimpleNamespace(bytes_sent=30, bytes_received=0)
        counter.track()
        channel._connection = SimpleNamespace(bytes_sent=4, bytes_received=0)

        self.assertEqual(36, counter.total())


class CheckTest(unittest.TestCase):
    def parse(self, *argv: str) -> argparse.Namespace:
        parser = argparse.ArgumentParser()
        trevrpc_bench.add_parser(parser.add_subparsers(dest="command"))
        common = ["bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--transport", "quic"]
        return parser.parse_args([*common, *argv])

    def test_valid_cell(self) -> None:
        self.assertIsNone(trevrpc_bench.check(self.parse("--scenario", "unary")))

    def test_compression_mode_that_does_not_run_the_scenario(self) -> None:
        args = self.parse("--scenario", "server-stream", "--compression", "stream")
        self.assertIn("does not run the server-stream scenario", trevrpc_bench.check(args) or "")

    def test_stream_zstd_runs_the_scenarios_stream_does(self) -> None:
        for scenario in ("unary", "client-stream", "bidi"):
            args = self.parse("--scenario", scenario, "--compression", "stream-zstd")
            self.assertIsNone(trevrpc_bench.check(args))
        args = self.parse("--scenario", "server-stream", "--compression", "stream-zstd")
        self.assertIn("does not run the server-stream scenario", trevrpc_bench.check(args) or "")

    def test_dictionary_modes_need_a_dictionary(self) -> None:
        args = self.parse("--scenario", "bidi", "--compression", "dictionary")
        self.assertIn("go together", trevrpc_bench.check(args) or "")

    def test_rules_only_for_the_validation_scenarios(self) -> None:
        args = self.parse("--scenario", "unary", "--validation", "cel")
        self.assertIn("validation scenarios only", trevrpc_bench.check(args) or "")

    def test_client_validation_runs_the_validation_scenarios_only(self) -> None:
        for scenario in ("validation-unary", "validation-client-stream"):
            for value in ("off", "on"):
                args = self.parse("--scenario", scenario, "--client-validation", value)
                self.assertIsNone(trevrpc_bench.check(args))
        self.assertEqual("off", self.parse("--scenario", "validation-unary").client_validation)
        args = self.parse("--scenario", "unary", "--client-validation", "off")
        self.assertIsNone(trevrpc_bench.check(args))
        args = self.parse("--scenario", "unary", "--client-validation", "on")
        self.assertIn("validation scenarios only", trevrpc_bench.check(args) or "")

    def test_client_validation_takes_off_or_on(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self.parse("--scenario", "validation-unary", "--client-validation", "yes")

    def test_live_scenarios(self) -> None:
        for scenario in LIVE_SCENARIO_NAMES:
            self.assertIsNone(trevrpc_bench.check(self.parse("--scenario", scenario)))

    def test_video_keyframes_must_fit_in_a_frame(self) -> None:
        for scenario in LIVE_SCENARIO_NAMES[2:]:
            self.assertIsNone(
                trevrpc_bench.check(self.parse("--scenario", scenario, "--size", "1048576"))
            )
            args = self.parse("--scenario", scenario, "--size", "1048577")
            self.assertIn("--size must be at most 1048576", trevrpc_bench.check(args) or "")

    def test_live_scenarios_run_only_the_repeat_payload_without_compression(self) -> None:
        for scenario in LIVE_SCENARIO_NAMES:
            args = self.parse("--scenario", scenario, "--payload", "records")
            self.assertIn("--payload records", trevrpc_bench.check(args) or "")
            args = self.parse("--scenario", scenario, "--compression", "stream")
            self.assertIn(f"does not run the {scenario} scenario", trevrpc_bench.check(args) or "")

    def test_burst_stream(self) -> None:
        self.assertIsNone(trevrpc_bench.check(self.parse("--scenario", "burst-stream")))
        self.assertIsNone(
            trevrpc_bench.check(self.parse("--scenario", "burst-stream", "--pause", "0"))
        )
        args = self.parse("--scenario", "burst-stream", "--compression", "stream")
        self.assertIn("does not run the burst-stream scenario", trevrpc_bench.check(args) or "")

    def test_pause_is_between_0_and_a_day(self) -> None:
        self.assertIsNone(
            trevrpc_bench.check(self.parse("--scenario", "burst-stream", "--pause", "86400"))
        )
        for pause in ("-1", "inf", "nan", "86400.5", "1e10"):
            args = self.parse("--scenario", "burst-stream", "--pause", pause)
            self.assertIn("--pause", trevrpc_bench.check(args) or "")

    def test_more_connections_than_workers(self) -> None:
        args = self.parse("--scenario", "unary", "--connections", "2")
        self.assertIn("--connections", trevrpc_bench.check(args) or "")


class ValidationRequestTest(unittest.IsolatedAsyncioTestCase):
    def test_every_rule_set_sends_its_own_request_type_with_the_same_bytes(self) -> None:
        types = {"none": BenchRequest, "standard": StandardBenchRequest, "cel": CelBenchRequest}
        encodings = set()
        for rules, request_type in types.items():
            for method in trevrpc_bench.VALIDATION_METHODS[rules]:
                self.assertIs(request_type, method.request, method.path)
            request = trevrpc_bench.bench_request(request_type, "hello")
            self.assertIs(request_type, type(request))
            encodings.add(request.to_binary())
        self.assertEqual(1, len(encodings))

    def test_the_requests_of_the_bench_keep_the_rules_of_every_rule_set(self) -> None:
        checker = MessageValidator(RequestValidator())
        for request_type in (BenchRequest, StandardBenchRequest, CelBenchRequest):
            checker.validate(trevrpc_bench.bench_request(request_type, "x" * 1024))

    def test_the_rules_of_each_request_type_are_its_own(self) -> None:
        checker = MessageValidator(RequestValidator())
        # No rules: nothing to break.
        checker.validate(BenchRequest(quantity=0))
        for request_type in (StandardBenchRequest, CelBenchRequest):
            broken = trevrpc_bench.bench_request(request_type, "x")
            broken.quantity = 0
            with self.assertRaises(TrevRpcError) as caught:
                checker.validate(broken)
            self.assertEqual(Code.INVALID_ARGUMENT, caught.exception.code)
        # Only the CEL rule set compares the window's ends.
        standard = trevrpc_bench.bench_request(StandardBenchRequest, "x")
        cel = trevrpc_bench.bench_request(CelBenchRequest, "x")
        standard.end_ms = cel.end_ms = cel.start_ms
        checker.validate(standard)
        with self.assertRaises(TrevRpcError) as caught:
            checker.validate(cel)
        self.assertEqual(Code.INVALID_ARGUMENT, caught.exception.code)

    async def test_a_channel_with_the_validator_rejects_a_broken_request_before_sending_it(
        self,
    ) -> None:
        # Nothing listens here, and the channel never connects: the check comes first.
        channel = trevrpc.Channel("127.0.0.1:1", validator=RequestValidator())
        try:
            for rules in ("standard", "cel"):
                unary = trevrpc_bench.VALIDATION_METHODS[rules][0]
                request = trevrpc_bench.bench_request(unary.request, "x")
                request.region = "moon-base-1"
                with self.assertRaises(TrevRpcError) as caught:
                    await channel.unary(unary, request)
                self.assertEqual(Code.INVALID_ARGUMENT, caught.exception.code, rules)
                self.assertIsNone(channel.transport)
        finally:
            await channel.close()


class CallClock:
    """The event loop's clock while a bench runs on `FakeChannel`s: it moves only when a call takes
    its `CALL_TIME`, so the measured window holds the same calls however loaded the machine is, or
    when a failed worker, which makes no more calls, runs it out."""

    # About a millisecond, and a binary fraction, so that the clock adds it up exactly.
    CALL_TIME = 2**-10
    # Past any window, and the grace after it, that a test runs.
    RUN_OUT = 86400.0

    def __init__(self, start: float = 0.0) -> None:
        self.start = start
        self.calls = 0
        self.skipped = 0.0

    def time(self) -> float:
        return self.start + self.calls * self.CALL_TIME + self.skipped

    def call(self) -> None:
        self.calls += 1

    def run_out(self) -> None:
        self.skipped += self.RUN_OUT


class FakeChannel:
    """A channel that answers the validation scenarios' calls itself, each taking a call's time on
    `clock`, and checks each request as the runtime's channel would: with the `validator` option,
    if there is one."""

    instances: ClassVar[list[FakeChannel]] = []
    clock: ClassVar[CallClock] = CallClock()

    def __init__(self, address: str, **options: Any) -> None:
        self.options = options
        self.transport = "tcp"
        self._connection: object = None
        self.requests: list[type] = []
        validator = options.get("validator")
        self.checker = MessageValidator(validator) if validator is not None else None
        FakeChannel.instances.append(self)

    async def connect(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def unary(self, method: trevrpc.Method[Any, Any], request: Any, **_: Any) -> EchoResponse:
        await asyncio.sleep(0)
        self.clock.call()
        assert method.request is type(request)
        if self.checker is not None:
            self.checker.validate(request)
        self.requests.append(type(request))
        return EchoResponse(message=request.message)


class ClientValidationRunTest(unittest.IsolatedAsyncioTestCase):
    async def run_bench(self, *argv: str) -> int:
        """Runs a validation-unary bench on `FakeChannel`s and a `CallClock`."""
        parser = argparse.ArgumentParser()
        trevrpc_bench.add_parser(parser.add_subparsers(dest="command"))
        common = "bench --addr 127.0.0.1:1 --ca ca.pem --transport tcp --duration 0.05 --warmup 0"
        args = parser.parse_args([*common.split(), "--scenario", "validation-unary", *argv])
        FakeChannel.instances.clear()
        loop = asyncio.get_running_loop()
        # From the loop's own time, so that the steps that patch and restore it take no time.
        clock = CallClock(loop.time())
        work = OperationLoop.work

        async def work_or_run_out(
            operations: OperationLoop, worker: Worker, start: float, end: float
        ) -> None:
            try:
                await work(operations, worker, start, end)
            except BaseException:
                # Nothing else would move the clock to the bench's timers: `run` would wait for the
                # end of the window forever instead of raising the worker's error.
                clock.run_out()
                raise

        with (
            mock.patch.object(trevrpc, "Channel", FakeChannel),
            mock.patch.object(FakeChannel, "clock", clock),
            # Only the calls move the clock, so the bench's timers fire once the calls reach them.
            # A failed call's backoff would wait on a timer forever: it yields instead.
            mock.patch.object(loop, "time", clock.time),
            # A step that moves the clock would read as slow, however long it took.
            mock.patch.object(loop, "slow_callback_duration", math.inf),
            mock.patch.object(trevrpc_bench, "ERROR_BACKOFF", 0.0),
            mock.patch.object(OperationLoop, "work", work_or_run_out),
        ):
            return await trevrpc_bench.run(args)

    async def bench(self, *argv: str) -> tuple[dict[str, Any], FakeChannel]:
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(0, await self.run_bench(*argv))
        (channel,) = FakeChannel.instances
        result = json.loads(output.getvalue())
        # The bench ran on the calls' time, not the machine's: 51 calls end in the 0.05 s window.
        self.assertEqual(51, result["ops"])
        return result, channel

    async def test_off_leaves_the_channel_without_a_validator(self) -> None:
        for argv in ((), ("--client-validation", "off")):
            result, channel = await self.bench("--validation", "cel", *argv)
            self.assertNotIn("validator", channel.options)
            self.assertEqual("off", result["client_validation"])
            self.assertEqual("cel", result["validation"])
            self.assertEqual(0, result["errors"])
            self.assertEqual({CelBenchRequest}, set(channel.requests))

    async def test_on_checks_the_requests_of_each_rule_set_on_the_channel(self) -> None:
        for rules, request_type in (
            ("none", BenchRequest),
            ("standard", StandardBenchRequest),
            ("cel", CelBenchRequest),
        ):
            result, channel = await self.bench("--validation", rules, "--client-validation", "on")
            self.assertIsInstance(channel.options["validator"], RequestValidator)
            self.assertEqual("on", result["client_validation"])
            self.assertEqual(rules, result["validation"])
            self.assertEqual(0, result["errors"])
            self.assertGreater(result["ops"], 0)
            self.assertEqual({request_type}, set(channel.requests))

    async def finish(self, run: asyncio.Task[int]) -> asyncio.Task[int]:
        """Lets `run` finish in a bounded number of loop turns: the clock moves only on calls, so
        a run that stalls would never end."""
        for _ in range(1000):
            if run.done():
                return run
            await asyncio.sleep(0)
        self.fail("the run stalled")

    async def test_a_rejected_call_counts_as_an_error(self) -> None:
        with (
            mock.patch.object(
                MessageValidator, "validate", side_effect=TrevRpcError(Code.INTERNAL, "broken")
            ),
            contextlib.redirect_stderr(io.StringIO()) as errors,
        ):
            run = await self.finish(
                asyncio.create_task(
                    self.run_bench("--validation", "cel", "--client-validation", "on")
                )
            )
        self.assertEqual(1, run.result())
        # Each of the 51 calls that end in the window is rejected, and counted.
        self.assertIn(
            "no operation completed in the 0.05s measured window (51 failed)", errors.getvalue()
        )

    async def test_a_worker_that_fails_ends_the_run_with_its_error(self) -> None:
        with mock.patch.object(FakeChannel, "unary", side_effect=RuntimeError("broken")):
            run = await self.finish(asyncio.create_task(self.run_bench("--validation", "cel")))
        with self.assertRaisesRegex(RuntimeError, "broken"):
            run.result()


if __name__ == "__main__":
    unittest.main()
