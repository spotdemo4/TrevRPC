// The load-benchmark client's settings, payloads and tallies, ported from the Python client's tests
// (trevrpc-py/interop/test_trevrpc_bench.py), which check the same contract.

import Crypto
import Foundation
import Testing
import TrevRPC

@testable import TrevRPCInterop

func benchConfig(_ change: (inout BenchConfig) -> Void = { _ in }) -> BenchConfig {
    var config = BenchConfig()
    config.addr = "127.0.0.1:1"
    config.ca = "ca.pem"
    config.transport = "quic"
    config.scenario = "unary"
    config.messages = 10
    config.duration = 1
    config.warmup = 0
    change(&config)
    return config
}

func field(_ result: [(String, JSON)], _ key: String) -> JSON? {
    JSON.object(result)[key]
}

@Suite struct PayloadTests {
    /// bench/payload.py's GOLDEN_SHA256: the messages of sizes 64, 256, 1024 and 4096, in that
    /// order, from the seed of worker 0.
    @Test func recordsMatchTheGoldenDigest() {
        var payload = RecordsPayload(worker: 0, size: 0)
        var hash = Crypto.SHA256()
        for size in [64, 256, 1024, 4096] {
            payload.size = size
            hash.update(data: Data(payload.next().utf8))
        }
        let digest = hash.finalize().map { String(format: "%02x", $0) }.joined()
        #expect(digest == "1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98")
    }

    @Test func eachWorkerHasItsOwnRecords() {
        var first = newPayload("records", size: 256, worker: 0)
        var second = newPayload("records", size: 256, worker: 1)
        let (a, b) = (first.next(), second.next())
        #expect(a.utf8.count == 256)
        #expect(a != b)
    }

    @Test func repeatIsTheSameLetters() {
        var payload = newPayload("repeat", size: 5, worker: 3)
        #expect(payload.next() == "xxxxx")
        #expect(payload.next() == "xxxxx")
    }

    @Test func pacedMessageCarriesItsNumberInPlaceOfThePayload() {
        #expect(pacedMessage(12, "xxxxxxxx") == "12 xxxxx")
        #expect(pacedSequence("12 xxxxx") == 12)
    }

    @Test func numberLongerThanThePayloadMakesTheMessageLonger() {
        #expect(pacedMessage(12345, "xxx") == "12345 ")
        #expect(pacedSequence("12345 ") == 12345)
    }

    @Test func echoWithoutANumber() {
        #expect(pacedSequence("xxxx") == nil)
        #expect(pacedSequence(" xxx") == nil)
        #expect(pacedSequence("12x xx") == nil)
        #expect(pacedSequence("12") == nil)
    }
}

@Suite struct SummaryTests {
    @Test func nearestRankPercentiles() {
        let ordered = (1...100).map { Double($0) / 1000 }
        #expect(abs(percentileMicros(ordered, 0.5) - 50_000) < 1e-6)
        #expect(abs(percentileMicros(ordered, 0.99) - 99_000) < 1e-6)
        #expect(abs(percentileMicros(ordered, 0.999) - 100_000) < 1e-6)
    }

    @Test func resultLine() throws {
        let workers = [WorkerResult(latencies: [0.001, 0.002], messages: 20, lost: 1)]
        let result = try summarize(
            benchConfig {
                $0.scenario = "paced"
                $0.duration = 2
            }, transport: "quic", workers)
        #expect(field(result, "ops") == .int(2))
        #expect(field(result, "msgs_per_sec") == .double(10))
        #expect(field(result, "bytes_per_sec") == .double(640))
        #expect(field(result, "lost") == .int(1))
        #expect(field(result, "rate") == .double(100))
        #expect(field(result, "validation") == nil)
        #expect(field(result, "client_validation") == nil)
        #expect(field(result, "transport") == .string("quic"))
    }

    @Test func rendersOneLineOfJSON() throws {
        let workers = [WorkerResult(latencies: [0.001], messages: 1)]
        let line = JSON.object(try summarize(benchConfig(), transport: "qmux", workers)).rendered
        #expect(!line.contains("\n"))
        let decoded = try JSONSerialization.jsonObject(with: Data(line.utf8)) as? [String: Any]
        let transport = decoded?["transport"] as? String
        let latency = decoded?["latency_us"] as? [String: Double]
        #expect(transport == "qmux")
        #expect(latency?["p50"] == 1000)
        #expect(JSON.string("a\"b\\c\n").rendered == #""a\"b\\c\u000a""#)
    }

    @Test func slowCountsTheLatenciesAboveTheThreshold() throws {
        let workers = [WorkerResult(latencies: [0.010, 0.040, 0.041, 0.100], messages: 4)]
        let result = try summarize(benchConfig { $0.slowMicros = 40_000 }, transport: "quic", workers)
        #expect(field(result, "slow") == .int(2))
    }

    @Test func aLiveFrameIsAnOperationAndTheLatenciesAreStalenessSamples() throws {
        let workers = [WorkerResult(latencies: [0.001, 0.002, 0.050, 0.060], messages: 7, lost: 2)]
        let result = try summarize(
            benchConfig {
                $0.scenario = "live"
                $0.slowMicros = 10_000
            }, transport: "quic", workers)
        #expect(field(result, "ops") == .int(7))
        #expect(field(result, "msgs") == .int(7))
        #expect(field(result, "ops_per_sec") == .double(7))
        #expect(field(result, "lost") == .int(2))
        #expect(field(result, "slow") == .int(2))
        #expect(field(result, "latency_us")?["p50"] == .double(2000))
        #expect(field(result, "rate") == .double(100))
        let plain = try summarize(benchConfig(), transport: "quic", [WorkerResult(latencies: [1], messages: 1)])
        #expect(field(plain, "rate") == nil)
    }

    @Test func noLiveFrameArrived() {
        #expect(throws: BenchError.self) {
            try summarize(benchConfig { $0.scenario = "live-droppable" }, transport: "quic", [WorkerResult(errors: 1)])
        }
    }

    @Test func aBurstStreamThatNeverBurstInsideTheWindowHasNoRate() throws {
        let result = try summarize(
            benchConfig {
                $0.scenario = "burst-stream"
                $0.pause = 0.5
            }, transport: "quic",
            [WorkerResult(latencies: [0.001], messages: 1, operations: 1)])
        #expect(field(result, "msgs_per_sec") == .double(0))
        #expect(field(result, "bytes_per_sec") == .double(0))
        #expect(field(result, "busy_s") == .double(0))
        #expect(field(result, "pause_s") == .double(0.5))
    }

    @Test func burstStreamReportsTheMeanBusyTimeOfItsWorkers() throws {
        let workers = [
            WorkerResult(latencies: Array(repeating: 0.001, count: 10), messages: 10, operations: 1, busy: 0.25),
            WorkerResult(latencies: Array(repeating: 0.002, count: 10), messages: 10, operations: 1, busy: 0.75),
        ]
        let result = try summarize(
            benchConfig {
                $0.scenario = "burst-stream"
                $0.concurrency = 2
            }, transport: "quic", workers)
        #expect(field(result, "ops") == .int(2))
        #expect(field(result, "ops_per_sec") == .double(2))
        // 20 messages over a mean busy time of 0.5 s.
        #expect(field(result, "msgs_per_sec") == .double(40))
        #expect(field(result, "busy_s") == .double(1))
    }

    @Test func theOtherScenariosReportNoPauseRateOrSlowCount() throws {
        let result = try summarize(benchConfig(), transport: "quic", [WorkerResult(latencies: [1], messages: 1)])
        #expect(field(result, "pause_s") == nil)
        #expect(field(result, "busy_s") == nil)
        #expect(field(result, "slow") == nil)
        #expect(field(result, "wire_bytes_per_msg") == nil)
    }

    @Test func validationScenariosEchoTheirRules() throws {
        let result = try summarize(
            benchConfig {
                $0.scenario = "validation-unary"
                $0.validation = "cel"
            }, transport: "quic",
            [WorkerResult(latencies: [1], messages: 1)])
        #expect(field(result, "validation") == .string("cel"))
        #expect(field(result, "client_validation") == .string("off"))
        let checked = try summarize(
            benchConfig {
                $0.scenario = "validation-client-stream"
                $0.validation = "standard"
                $0.clientValidation = "on"
            }, transport: "quic",
            [WorkerResult(latencies: [1], messages: 1)])
        #expect(field(checked, "client_validation") == .string("on"))
    }

    @Test func messagesWithoutAFinishedOperation() throws {
        let result = try summarize(
            benchConfig { $0.scenario = "client-stream" }, transport: "quic", [WorkerResult(messages: 30)])
        #expect(field(result, "ops") == .int(0))
        #expect(field(result, "msgs_per_sec") == .double(30))
        #expect(field(result, "latency_us") == nil)
    }

    @Test func noOperationCompleted() {
        #expect {
            try summarize(benchConfig(), transport: "quic", [WorkerResult(errors: 3)])
        } throws: { error in
            "\(error)" == "no operation completed in the 1s measured window (3 failed)"
        }
    }
}

@Suite struct TimelineTests {
    @Test func countsLandInTheBucketOfTheirCompletion() {
        var timeline = Timeline(start: 10, duration: 0.25, bucketMillis: 100)
        #expect(timeline.msgs == [0, 0, 0])
        timeline.add(9.99, 5)  // before the window, which integer division would put in the first bucket
        timeline.add(10.0, 1)
        timeline.add(10.099, 2)
        timeline.add(10.1, 3)
        timeline.add(10.249, 4)
        timeline.add(10.3, 6)  // after the window
        #expect(timeline.msgs == [3, 3, 4])
    }

    @Test func workersTimelinesAddUp() {
        var first = Timeline(start: 0, duration: 0.2, bucketMillis: 100)
        var second = first
        first.add(0.05, 1)
        second.add(0.05, 2)
        second.add(0.15, 4)
        first.merge(second)
        #expect(first.msgs == [3, 4])
    }
}

@Suite struct StalenessTests {
    let window: Int64 = 1_000_000

    @Test func theAgeOfTheNewestFrameAtEveryMillisecond() {
        let arrivals: [(arrived: Int64, due: Int64)] = [
            (window - 500, window - 1000),  // before the window: the first samples start from it
            (window + 2500, window + 2000),
            (window + 2600, window + 1000),  // an older frame that arrives later changes nothing
        ]
        #expect(stalenessSamples(arrivals, window, window + 5000) == [1000, 2000, 3000, 1000, 2000])
    }

    @Test func anInstantBeforeTheFirstArrivalHasNoSample() {
        #expect(stalenessSamples([(window + 2500, window + 2000)], window, window + 5000) == [1000, 2000])
        #expect(stalenessSamples([], window, window + 5000) == [])
    }

    @Test func aFrameArrivingAtTheInstantCounts() {
        #expect(stalenessSamples([(1000, 1000)], 0, 3000) == [0, 1000])
    }

    @Test func theWindowEndIsExclusiveAndEndsAPartialMillisecond() {
        #expect(stalenessSamples([(0, 0)], 0, 2000) == [0, 1000])
        #expect(stalenessSamples([(0, 0)], 0, 2001) == [0, 1000, 2000])
    }
}

/// A call the server started at `origin` microseconds, whose frames `indices` arrived 100
/// microseconds after they were due.
func liveCall(_ origin: Int64, _ indices: [UInt64], rate: Double = 100, ended: Int64? = nil) -> LiveCall {
    var call = LiveCall(began: origin, ended: ended)
    for index in indices {
        let due = origin + Int64((Double(index) * 1e6 / rate).rounded())
        call.arrivals.append(Arrival(arrived: due + 100, due: due, index: index))
    }
    return call
}

@Suite struct FramesLostTests {
    let window: Int64 = 1_000_000

    @Test func theFramesDueInTheWindowThatNeverArrived() {
        // Frames due every 10 ms from 25 ms before the window: 3 to 12 are due inside its 100 ms.
        let call = liveCall(window - 25_000, [0, 1, 2, 3, 4, 5, 8, 9])
        #expect(framesLost(call, rate: 100, window, window + 100_000) == 5)
    }

    @Test func aCallThatEndedEarlyIsHeldToTheFramesDueBeforeItEnded() {
        let call = liveCall(window - 25_000, [3, 4, 5], ended: window + 50_000)
        #expect(framesLost(call, rate: 100, window, window + 100_000) == 2)
    }

    @Test func framesStillQueuedBehindTheNewestOneReceivedAreLost() {
        let call = liveCall(window - 25_000, [0, 1, 2])
        #expect(framesLost(call, rate: 100, window, window + 100_000) == 10)
    }

    @Test func aCallThatReceivedNothingLostEveryFrameDueInTheWindow() {
        #expect(framesLost(LiveCall(began: window - 25_000), rate: 100, window, window + 100_000) == 10)
    }

    @Test func aCallOverBeforeTheWindowLostNothingInIt() {
        let call = liveCall(0, [0, 2], ended: 500_000)
        #expect(framesLost(call, rate: 100, window, window + 100_000) == 0)
    }

    @Test func aLateFrameThatArrivedAfterTheWindowArrived() {
        var call = liveCall(window, [0, 1, 2])
        call.arrivals[2] = Arrival(arrived: window + 900_000, due: window + 20_000, index: 2)
        #expect(framesLost(call, rate: 100, window, window + 30_000) == 0)
    }

    @Test func fractionalRates() {
        // One frame every 400 ms: 0, 1 and 2 are due at 0, 0.4 and 0.8 s.
        let call = liveCall(window, [0, 2], rate: 2.5)
        #expect(framesLost(call, rate: 2.5, window, window + 1_000_000) == 1)
    }

    @Test func stalenessFollowsTheNewestFrameAcrossCalls() {
        let first = liveCall(window - 5000, [0], ended: window + 1500)
        let second = liveCall(window + 1000, [0, 1])
        let measured = measureLive([first, second], rate: 100, window, window + 4000)
        #expect(measured.samples == [5000, 6000, 1000, 2000])
        #expect(measured.arrived == [window + 1100])
    }

    @Test func onlyArrivalsInsideTheWindowCount() {
        let measured = measureLive([liveCall(0, [0, 1, 2, 3])], rate: 100, 10_000, 30_000)
        #expect(measured.arrived == [10_100, 20_100])
    }
}

/// A call whose frames `arrivals` (index, arrived, due) arrived in the order given.
func videoCall(_ arrivals: [(UInt64, Int64, Int64)]) -> LiveCall {
    var call = LiveCall(began: 0)
    call.arrivals = arrivals.map { Arrival(arrived: $0.1, due: $0.2, index: $0.0) }
    return call
}

@Suite struct VideoFramesTests {
    let ms: Int64 = 1000

    /// Groups of four frames: keyframes at 0 and 4, layer 0 deltas at 2 and 6, layer 1 deltas at 1,
    /// 3, 5 and 7.
    @Test func aFrameCountsOnceEveryFrameItDependsOnArrived() {
        // Frame 2 arrives before the keyframe it depends on: decodable when the keyframe arrives at
        // 5 ms, and frame 3, which depends on 2, too.
        let call = videoCall([
            (3, 4 * ms, 3 * ms), (2, 4 * ms, 2 * ms), (0, 5 * ms, 0), (1, 6 * ms, 1 * ms),
            // Frame 4, a keyframe, never arrives: neither 6 nor 7 counts, and nor does 5.
            (5, 7 * ms, 5 * ms), (6, 8 * ms, 6 * ms), (7, 9 * ms, 7 * ms),
        ])
        let got = decodable(call, gop: 4).map { [Int64($0.index), $0.arrived] }
        #expect(got == [[3, 5 * ms], [2, 5 * ms], [0, 5 * ms], [1, 6 * ms]])
    }

    @Test func aLayer1FrameDoesNotHoldBackTheFramesAfterIt() {
        // Frame 1, of layer 1, never arrives; 2 and 3 do not depend on it.
        let call = videoCall([(0, 1 * ms, 0), (2, 3 * ms, 2 * ms), (3, 4 * ms, 3 * ms)])
        #expect(decodable(call, gop: 4).map(\.index) == [0, 2, 3])
    }

    @Test func aLostLayer0FrameHoldsBackTheRestOfItsGroupOnly() {
        // Frame 2 never arrives: 3 depends on it, but the next group's keyframe does not.
        let call = videoCall([
            (0, 1 * ms, 0), (1, 2 * ms, 1 * ms), (3, 4 * ms, 3 * ms), (4, 5 * ms, 4 * ms), (5, 6 * ms, 5 * ms),
        ])
        #expect(decodable(call, gop: 4).map(\.index) == [0, 1, 4, 5])
    }

    @Test func withGroupsOfOneEveryFrameStandsOnItsOwn() {
        let call = videoCall([(2, 1 * ms, 0), (0, 2 * ms, 0), (5, 3 * ms, 0)])
        #expect(decodable(call, gop: 1).map(\.index) == [2, 0, 5])
    }

    /// Groups of three frames at 100 frames a second in a window of 100 ms, as in
    /// `FramesLostTests`. The first call's frames 2 to 6 are due in the window while it ran: keyframe
    /// 3 arrived 10 ms after it was due, and keyframe 6 never did, so it counts until the call failed
    /// at 45 ms, 5 ms after it was due. Its keyframe 12 arrived but was due after the window. The
    /// second call's frames 0 to 4 are due in the window: keyframe 0 arrived 5 ms after it was due,
    /// and keyframe 3, due at 80 ms, never did, so it counts until the cutoff at 130 ms. The third
    /// call started after the window.
    @Test func keyframesCountTheKeyframesDueInTheWindowArrivedOrNot() {
        func call(_ began: Int64, ended: Int64?, _ indices: [UInt64], arrived: Int64) -> LiveCall {
            var call = LiveCall(began: began, ended: ended)
            for index in indices {
                let due = began + Int64(index) * 10 * ms
                call.arrivals.append(Arrival(arrived: due + arrived, due: due, index: index))
            }
            return call
        }
        let calls = [
            call(-20 * ms, ended: 45 * ms, [1, 3, 4, 5, 12], arrived: 10 * ms),
            call(50 * ms, ended: nil, [0, 1, 2], arrived: 5 * ms),
            call(150 * ms, ended: nil, [0], arrived: 1 * ms),
        ]
        var latencies: [Int64] = []
        var lost = 0
        for call in calls {
            let measured = keyframeLatencies(call, gop: 3, rate: 100, 0, 100 * ms, cutoff: 130 * ms)
            latencies += measured.latencies
            lost += measured.lost
        }
        #expect(latencies == [10 * ms, 5 * ms, 5 * ms, 50 * ms])
        #expect(lost == 2)
    }

    @Test func measureLiveCountsDecodableFramesAndLosesTheRest() {
        // 100 frames a second in groups of four, from 0; the window is the first 50 ms: frames 0 to
        // 4 are due in it. Frame 1 arrives, 2 and its dependent 3 do not, and 4 does.
        let call = videoCall([(0, 1 * ms, 0), (1, 11 * ms, 10 * ms), (4, 41 * ms, 40 * ms)])
        let measured = measureLive([call], rate: 100, gop: 4, 0, 50 * ms)
        #expect(measured.arrived == [1 * ms, 11 * ms, 41 * ms])
        #expect(measured.lost == 2)
        #expect(measured.keyframes == [1 * ms, 1 * ms])
        #expect(measured.keyframesLost == 0)
        // Without groups, the same frames are the call's, and no keyframe is reported.
        #expect(measureLive([call], rate: 100, 0, 50 * ms).keyframes.isEmpty)
    }

    @Test func aFrameWhoseDependencyNeverArrivedIsLost() {
        // Frame 2 never arrives, so 3 does not count, though it arrived.
        let call = videoCall([(0, 1 * ms, 0), (3, 31 * ms, 30 * ms)])
        let measured = measureLive([call], rate: 100, gop: 4, 0, 40 * ms)
        #expect(measured.arrived == [1 * ms])
        #expect(measured.lost == 3)
    }
}

@Suite struct VideoConfigTests {
    @Test func theScenariosAskForAKeyframeASecondFourTimesAsLarge() {
        for (scenario, shed, urgent) in [
            ("live-video", Trevrpc_Interop_V1_LiveShed.keyframes, false),
            ("live-video-layers", .layers, false),
            ("live-video-urgent", .layers, true),
        ] {
            let config = benchConfig {
                $0.scenario = scenario
                $0.size = 16384
                $0.rate = 60
            }
            let request = config.liveRequest
            #expect(request.size == 16384)
            #expect(request.rate == 60)
            #expect(request.gop == 60)
            #expect(request.keyframeSize == 65536)
            #expect(request.shed == shed)
            #expect(request.hasKeyframeUrgency == urgent)
            #expect(request.keyframeUrgency == 0)
            #expect(config.meanFrameSize == 16384.0 * 63 / 60)
        }
    }

    @Test func theOtherLiveScenariosHaveFramesOfTheirOwn() {
        for scenario in ["live", "live-droppable"] {
            let config = benchConfig {
                $0.scenario = scenario
                $0.size = 16384
                $0.rate = 60
            }
            let request = config.liveRequest
            #expect(request.gop == 0)
            #expect(request.keyframeSize == 0)
            #expect(request.shed == .keyframes)
            #expect(!request.hasKeyframeUrgency)
            #expect(config.meanFrameSize == 16384)
            #expect(!config.video)
            #expect(config.live)
        }
    }

    @Test func aGroupHasAtLeastOneFrameAndRoundsTheRate() {
        #expect(benchConfig { $0.rate = 0.5 }.liveGOP == 1)
        #expect(benchConfig { $0.rate = 2.5 }.liveGOP == 3)
        #expect(benchConfig { $0.rate = 59.4 }.liveGOP == 59)
    }

    @Test func aKeyframeMustFitTheFrameLimit() throws {
        func problem(_ size: Int, _ rate: Double = 60) -> String? {
            benchConfig {
                $0.scenario = "live-video"
                $0.size = size
                $0.rate = rate
            }.problem
        }
        #expect(problem(1024 * 1024) == nil)
        #expect(
            problem(1024 * 1024 + 1)?.hasPrefix("--size must be at most 1048576 for the live-video scenario") == true)
        #expect(problem(1000, 1_000_001) != nil)
        #expect(
            benchConfig {
                $0.scenario = "live-droppable"
                $0.size = 4 * 1024 * 1024
            }.problem == nil)
    }

    @Test func theResultReportsKeyframeLatencyAndTheMeanFrameSize() throws {
        let workers = [WorkerResult(latencies: [0.001], messages: 60, keyframes: [0.002, 0.004], keyframesLost: 1)]
        let config = benchConfig {
            $0.scenario = "live-video"
            $0.size = 1000
            $0.rate = 20
        }
        let result = try summarize(config, transport: "quic", workers)
        #expect(field(result, "keyframe_us")?["p50"] == .double(2000))
        #expect(field(result, "keyframe_us")?["p99"] == .double(4000))
        #expect(field(result, "keyframes") == .int(2))
        #expect(field(result, "keyframes_lost") == .int(1))
        // A group of 20 frames, one of them four times as large.
        #expect(field(result, "bytes_per_sec") == .double(60 * 1000 * 23 / 20))
        let none = try summarize(config, transport: "quic", [WorkerResult(latencies: [0.001], messages: 60)])
        #expect(field(none, "keyframe_us") == nil)
        #expect(field(none, "keyframes") == .int(0))
        #expect(field(none, "keyframes_lost") == .int(0))
        let plain = try summarize(
            benchConfig { $0.scenario = "live-droppable" }, transport: "quic",
            [WorkerResult(latencies: [0.001], messages: 1, keyframes: [1])])
        #expect(field(plain, "keyframe_us") == nil)
        #expect(field(plain, "keyframes") == nil)
        #expect(field(plain, "keyframes_lost") == nil)
    }

    @Test func videoScenariosTakeNoPayloadOrCompression() {
        let base = ["--addr", "a:1", "--ca", "ca.pem", "--transport", "quic", "--scenario", "live-video-urgent"]
        #expect(throws: BenchError.self) { try BenchConfig.parse(base + ["--payload", "records"]) }
        #expect(throws: BenchError.self) { try BenchConfig.parse(base + ["--compression", "stream"]) }
        #expect((try? BenchConfig.parse(base + ["--size", "16384", "--rate", "60"])) != nil)
    }
}

@Suite struct ConfigTests {
    func problem(_ arguments: [String]) -> String? {
        let base = ["--addr", "127.0.0.1:1", "--ca", "ca.pem", "--transport", "quic", "--scenario", "unary"]
        do {
            _ = try BenchConfig.parse(base + arguments)
            return nil
        } catch {
            return error.description
        }
    }

    @Test func validCell() throws {
        #expect(problem([]) == nil)
        let config = try BenchConfig.parse([
            "--addr", "a:1", "--tcp-addr", "b:2", "--ca", "c", "--transport", "tcp", "--scenario", "paced",
            "--size", "256", "--concurrency", "8", "--connections", "2", "--duration", "0.2", "--warmup", "0",
            "--rate", "2.5", "--metadata-size", "16", "--metadata-scope", "connection", "--payload", "records",
            "--slow-us", "40000", "--timeline-ms", "50",
        ])
        #expect(config.tcpAddr == "b:2")
        #expect(config.connections == 2)
        #expect(config.duration == 0.2)
        #expect(config.rate == 2.5)
        #expect(config.metadataScope == "connection")
        #expect(config.timelineMillis == 50)
    }

    @Test func quicConnectionsReachTheChannelsButABulkScenarioKeepsOne() throws {
        let base = ["--addr", "a:1", "--ca", "c", "--transport", "quic"]
        let pooled = try BenchConfig.parse(
            base + ["--scenario", "unary", "--min-quic-connections", "2", "--max-quic-connections", "3"])
        var options = ChannelOptions()
        pooled.applyConnections(to: &options)
        #expect(options.minQUICConnections == 2 && options.maxQUICConnections == 3)
        let bulk = try BenchConfig.parse(base + ["--scenario", "paced-bulk", "--max-quic-connections", "3"])
        options = ChannelOptions()
        bulk.applyConnections(to: &options)
        #expect(options.minQUICConnections == 1 && options.maxQUICConnections == 1)
        #expect(problem(["--max-quic-connections", "0"]) == "--max-quic-connections must be at least 1")
    }

    @Test func everyScenarioRuns() {
        for scenario in benchScenarios {
            let validation = validationScenarios.contains(scenario) ? ["--validation", "standard"] : []
            #expect(problem(["--scenario", scenario] + validation) == nil, "\(scenario)")
        }
    }

    @Test func transportsTheClientDoesNotHave() {
        #expect(problem(["--transport", "grpc"]) == "--transport must be one of quic, tcp")
        #expect(problem(["--transport", "connect"]) == "--transport must be one of quic, tcp")
    }

    @Test func compressionModeThatDoesNotRunTheScenario() {
        #expect(
            problem(["--scenario", "server-stream", "--compression", "stream"])
                == "--compression stream does not run the server-stream scenario")
        #expect(problem(["--compression", "gzip"]) != nil)
    }

    @Test func dictionaryModesNeedADictionary() {
        #expect(problem(["--compression", "dictionary"]) == "--compression dictionary and --dictionary go together")
        #expect(problem(["--compression", "stream-dictionary", "--dictionary", "d"]) == nil)
        #expect(problem(["--compression", "stream", "--dictionary", "d"]) != nil)
    }

    @Test func rulesOnlyForTheValidationScenarios() {
        #expect(problem(["--validation", "cel"]) == "--validation cel runs the validation scenarios only")
    }

    @Test func clientValidationOnlyForTheValidationScenarios() throws {
        for scenario in validationScenarios {
            for value in ["off", "on"] {
                #expect(problem(["--scenario", scenario, "--client-validation", value]) == nil, "\(scenario) \(value)")
            }
        }
        #expect(problem(["--client-validation", "off"]) == nil)
        #expect(
            problem(["--client-validation", "on"]) == "--client-validation on runs the validation scenarios only")
        #expect(problem(["--scenario", "validation-unary", "--client-validation", "yes"]) != nil)
    }

    @Test func liveScenariosRunOnlyTheRepeatPayloadWithoutCompression() {
        #expect(
            problem(["--scenario", "live", "--payload", "records"])
                == "--payload records does not run the live scenario")
        #expect(problem(["--scenario", "live-droppable", "--compression", "stream"]) != nil)
    }

    @Test func pauseIsBetween0AndADay() {
        #expect(problem(["--pause", "0"]) == nil)
        #expect(problem(["--pause", "86400"]) == nil)
        #expect(problem(["--pause", "86401"]) != nil)
        #expect(problem(["--pause", "-1"]) != nil)
    }

    @Test func boundsOfTheOtherNumbers() {
        #expect(
            problem(["--concurrency", "2", "--connections", "3"])
                == "--connections must be between 1 and --concurrency")
        #expect(problem(["--metadata-size", "8193"]) != nil)
        #expect(problem(["--messages", "0"]) != nil)
        #expect(problem(["--rate", "0"]) != nil)
        #expect(problem(["--rate", "inf"]) != nil)
        #expect(problem(["--duration", "0"]) != nil)
        #expect(problem(["--warmup", "-1"]) != nil)
        #expect(problem(["--size", "-1"]) != nil)
        #expect(problem(["--slow-us", "-1"]) != nil)
        #expect(problem(["--timeline-ms", "-1"]) != nil)
        #expect(problem(["--size", "x"]) == "--size takes an integer")
        #expect(problem(["--bogus", "1"]) == "unknown flag --bogus")
        #expect(problem(["--size"]) == "--size needs a value")
    }

    @Test func requiredFlags() {
        #expect(throws: BenchError.self) {
            try BenchConfig.parse(["--addr", "a:1", "--ca", "c", "--transport", "quic"])
        }
        #expect(throws: BenchError.self) {
            try BenchConfig.parse(["--ca", "c", "--transport", "quic", "--scenario", "unary"])
        }
    }
}
