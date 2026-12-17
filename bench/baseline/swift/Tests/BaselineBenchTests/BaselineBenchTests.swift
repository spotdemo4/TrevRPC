import Crypto
import Foundation
import Testing

@testable import BaselineBench

/// The SHA-256 of the records messages of sizes 64, 256, 1024 and 4096 in order from worker 0's
/// seed, as bench/payload.py makes them (bench/baseline/go/payload_test.go checks the same).
@Test func recordsPayloadMatchesTheReference() {
    var payload = RecordsPayload(worker: 0, size: 0)
    var digest = SHA256()
    for size in [64, 256, 1024, 4096] {
        payload.size = size
        let message = payload.next()
        #expect(message.utf8.count == size)
        digest.update(data: Data(message.utf8))
    }
    let hex = digest.finalize().map { String(format: "%02x", $0) }.joined()
    #expect(hex == "1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98")
}

@Test func parsesFlagsAsTheGoBaselineTakesThem() throws {
    let config = try BenchConfig.parse([
        "--addr", "127.0.0.1:1", "-ca=ca.pem", "--tcp-addr", "ignored", "--scenario", "bidi",
        "--size=1024",
        "--concurrency", "64", "--duration", "0.3", "--warmup", "0", "--payload", "records",
        "--compression", "gzip",
        "--metadata-size", "100", "--slow-us", "40000", "--timeline-ms", "50",
    ])
    #expect(config.addr == "127.0.0.1:1")
    #expect(config.ca == "ca.pem")
    #expect(config.transport == "grpc")
    #expect(config.serverName == "localhost")
    #expect(config.size == 1024)
    #expect(config.concurrency == 64)
    #expect(config.duration == 0.3)
    #expect(config.messages == 100)
    #expect(config.compression == "gzip")
    #expect(config.slowMicros == 40000)
    #expect(config.timelineMillis == 50)
}

@Test(arguments: [
    (["--transport", "connect"], "connect-swift does not build on Linux"),
    (["--compression", "zstd"], "--compression must be one of none, gzip"),
    (
        ["--scenario", "server-stream", "--payload", "records", "--compression", "gzip"],
        "does not run the server-stream"
    ),
    (["--metadata-size", "8193"], "--metadata-size must be between 0 and 8192"),
    (["--duration", "0"], "--duration must be > 0"),
    (["--payload", "random"], "--payload must be repeat or records"),
    (["--frobnicate", "1"], "unknown flag --frobnicate"),
])
func refusesWhatIsNotACell(_ flags: [String], _ message: String) {
    var arguments = ["--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary"]
    arguments += flags
    #expect {
        try BenchConfig.parse(arguments)
    } throws: { error in
        String(describing: error).contains(message)
    }
}

@Test func timelineHasABucketPerIntervalOfTheRoundedWindow() {
    let start = Instant.now
    var timeline = Timeline(
        start: start, end: start + duration(seconds: 0.3), bucket: .milliseconds(100))
    #expect(timeline.msgs.count == 3)
    timeline.add(start, 1)
    timeline.add(start + .milliseconds(250), 2)
    timeline.add(start + .milliseconds(300), 4)
    timeline.add(start - .milliseconds(1), 8)
    #expect(timeline.msgs == [1, 0, 2])
}

@Test func percentilesAreNearestRank() {
    let latencies = (1...1000).map { Duration.microseconds($0) }
    #expect(percentile(latencies, 0.5) == 500)
    #expect(percentile(latencies, 0.99) == 990)
    #expect(percentile(latencies, 0.999) == 999)
    #expect(percentile([.microseconds(7)], 0.999) == 7)
}

@Test func summarizesInTheGoBaselinesFields() throws {
    var config = BenchConfig()
    config.scenario = "unary"
    config.duration = 2
    config.slowMicros = 1
    var worker = WorkerResult()
    worker.latencies = [.microseconds(10), .microseconds(30), .microseconds(20)]
    worker.msgs = 3
    worker.errors = 1
    worker.slow = 3
    let result = try summarize(config, [worker], wire: WireSample(bytes: 300, msgs: 0), wallStart: 0)
    guard case .object(let fields) = result else {
        Issue.record("not an object")
        return
    }
    #expect(
        fields.map(\.0) == [
            "scenario", "transport", "size", "metadata_size", "concurrency", "duration_s", "ops", "msgs",
            "errors", "ops_per_sec", "msgs_per_sec", "bytes_per_sec", "latency_us", "wire_bytes_per_msg",
            "payload",
            "compression", "slow",
        ])
    #expect(result["ops_per_sec"] == .double(1.5))
    #expect(result["latency_us"]?["p50"] == .double(20))
    // No message in the wire sample: the window's count stands in.
    #expect(result["wire_bytes_per_msg"] == .double(100))
}

@Test func aWindowWithNothingInItIsStarved() {
    var config = BenchConfig()
    config.scenario = "unary"
    #expect(throws: Starved.self) {
        try summarize(config, [WorkerResult()], wire: nil, wallStart: 0)
    }
    // A window whose every call failed is a result, with no operations.
    var failed = WorkerResult()
    failed.errors = 2
    #expect((try? summarize(config, [failed], wire: nil, wallStart: 0))?["ops"] == .int(0))
}

/// A clock a test moves, and a worker whose operations each take 10 ms on it.
final class SteppingWorker: BenchWorker, @unchecked Sendable {
    var now: Instant
    var calls = 0
    let failing: Set<Int>
    let moments: Int

    init(start: Instant, failing: Set<Int> = [], moments: Int = 0) {
        now = start
        self.failing = failing
        self.moments = moments
    }

    func run(_ moments: Moments) async throws -> Int {
        calls += 1
        for _ in 0..<self.moments {
            now += .milliseconds(5)
            moments.times.append(now)
            moments.sampler.deliver(1)
        }
        now += .milliseconds(10 - 5 * self.moments)
        if failing.contains(calls) { throw BenchFailure(description: "call \(calls) failed") }
        return 1
    }

    func close() {}
}

@Test func countsTheOperationsThatEndInTheWindow() async {
    let base = Instant.now
    // Operations end at 10, 20, ..., 60 ms; the window is [15, 55) ms, so those ending at 20 to
    // 50 count, and the third, which ends at 30, fails.
    let worker = SteppingWorker(start: base, failing: [1, 3])
    let sampler = WireSampler(
        counter: nil, measureStart: base + .milliseconds(15), measureEnd: base + .milliseconds(55))
    let result = await runWorker(
        worker, sampler: sampler, options: WorkerOptions(slowAfter: .milliseconds(9)),
        now: { worker.now })
    #expect(result.latencies.count == 3)
    #expect(result.msgs == 3)
    // The failure in the warmup does not count.
    #expect(result.errors == 1)
    #expect(result.slow == 3)
    #expect(worker.calls == 6)
}

@Test func countsStreamedMessagesWhenTheyMoved() async {
    let base = Instant.now
    // Each operation moves two messages, 5 ms apart: at 5 and 10 ms, 15 and 20, and so on.
    let worker = SteppingWorker(start: base, moments: 2)
    let start = base + .milliseconds(15)
    let end = base + .milliseconds(32)
    let sampler = WireSampler(counter: nil, measureStart: start, measureEnd: end)
    let options = WorkerOptions(timeline: Timeline(start: start, end: end, bucket: .milliseconds(10)))
    let result = await runWorker(worker, sampler: sampler, options: options, now: { worker.now })
    // The messages at 15, 20, 25 and 30 ms, whatever their operations' ends.
    #expect(result.msgs == 4)
    #expect(result.timeline?.msgs == [2, 2])
}
