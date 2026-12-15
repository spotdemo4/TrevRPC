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
