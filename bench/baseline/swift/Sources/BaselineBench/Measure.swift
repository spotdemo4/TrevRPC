// What the client measures and how, as the Go baseline measures it (bench/baseline/go/bench.go):
// the measured window, the workers' loop, the wire-byte samples, and the result line.

import Foundation
import Synchronization

typealias Instant = ContinuousClock.Instant

/// How long a worker pauses after a failed operation, so that a dead connection is not a busy loop.
let errorBackoff = Duration.milliseconds(1)
/// How long after the measured window an operation may still run before it is cancelled.
let drainGrace = Duration.seconds(10)

/// The error of a run in which no operation completed and no message moved inside the measured
/// window, and none failed. bench/run.py runs such a cell again.
struct Starved: Error, CustomStringConvertible {
    var description: String { "no operation completed inside the measured window" }
}

/// Seconds as a Duration, as Go converts them: truncated to the nanosecond.
func duration(seconds: Double) -> Duration {
    .nanoseconds(Int64(seconds * 1e9))
}

/// A duration in microseconds.
func micros(_ value: Duration) -> Double {
    let (seconds, attoseconds) = value.components
    return Double(seconds) * 1e6 + Double(attoseconds) / 1e12
}

// MARK: Tallies

/// The messages delivered in each interval, bucket, of the measured window [start, end). Each
/// worker has its own, which the result adds up.
struct Timeline: Sendable, Equatable {
    let start: Instant
    let end: Instant
    let bucket: Duration
    var msgs: [UInt64]

    /// A timeline with ceil(window / bucket) buckets, the window rounded to a microsecond first, so
    /// that --duration 0.3 does not gain or lose a bucket against --timeline-ms 100.
    init(start: Instant, end: Instant, bucket: Duration) {
        self.start = start
        self.end = end
        self.bucket = bucket
        let window = Int64(micros(end - start).rounded())
        let width = Int64(micros(bucket))
        msgs = Array(repeating: 0, count: Int((window + width - 1) / width))
    }

    /// Counts `messages` in the bucket of the instant `at`, unless the window does not contain it.
    mutating func add(_ at: Instant, _ messages: Int) {
        guard at >= start, at < end, !msgs.isEmpty else { return }
        let index = min(Int(((at - start) / bucket).rounded(.down)), msgs.count - 1)
        msgs[index] += UInt64(messages)
    }
}

/// What one worker measured.
struct WorkerResult: Sendable {
    var latencies: [Duration] = []
    var msgs: UInt64 = 0
    var errors: UInt64 = 0
    /// The latencies above WorkerOptions.slowAfter.
    var slow: UInt64 = 0
    var timeline: Timeline?
    /// The first of the errors, which reportErrors prints.
    var firstError: (any Error)?
}

/// The optional counts of a worker, both off by default.
struct WorkerOptions: Sendable {
    /// The latency above which a measured operation counts as slow, or nil to count none.
    var slowAfter: Duration?
    /// Counts the messages of every operation that succeeds, by the instant each moved.
    var timeline: Timeline?

    /// The options --slow-us and --timeline-ms ask for, for the window [start, end).
    init(_ config: BenchConfig, start: Instant, end: Instant) {
        if config.slowMicros > 0 { slowAfter = .microseconds(config.slowMicros) }
        if config.timelineMillis > 0 {
            timeline = Timeline(start: start, end: end, bucket: .milliseconds(config.timelineMillis))
        }
    }

    init(slowAfter: Duration? = nil, timeline: Timeline? = nil) {
        self.slowAfter = slowAfter
        self.timeline = timeline
    }
}

// MARK: Wire bytes

/// The bytes the connection carried between two instants, and the messages the workers delivered
/// between the same two instants.
struct WireSample: Sendable, Equatable {
    var bytes: UInt64
    var msgs: UInt64
}

/// Samples the connection's byte total and the messages that moved at the start and at the end of
/// the measured window, so that the bytes are divided by the messages of the same interval.
/// Whoever first sees a boundary pass takes its sample: the main task when its timer fires, or a
/// worker about to start an operation. A message counts as delivered once it has moved, by when
/// its bytes have.
final class WireSampler: Sendable {
    let counter: WireCounter?
    let measureStart: Instant
    let measureEnd: Instant
    private let delivered = Atomic<UInt64>(0)
    /// How many of the two samples are taken, read without the lock once both are.
    private let taken = Atomic<Int>(0)
    private let samples = Mutex<[WireSample]>([])

    init(counter: WireCounter?, measureStart: Instant, measureEnd: Instant) {
        self.counter = counter
        self.measureStart = measureStart
        self.measureEnd = measureEnd
    }

    /// Counts `messages` delivered.
    func deliver(_ messages: UInt64) {
        delivered.add(messages, ordering: .relaxed)
    }

    /// Takes the sample of each boundary that has passed by `now`, unless it is already taken. The
    /// start sample is always taken before the end sample.
    func observe(_ now: Instant) {
        let done = taken.load(ordering: .acquiring)
        if now < measureStart || done == 2 || (done == 1 && now < measureEnd) { return }
        samples.withLock { samples in
            if samples.isEmpty { samples.append(snapshot()) }
            if now >= measureEnd && samples.count == 1 { samples.append(snapshot()) }
            taken.store(samples.count, ordering: .releasing)
        }
    }

    private func snapshot() -> WireSample {
        WireSample(bytes: counter?.total() ?? 0, msgs: delivered.load(ordering: .relaxed))
    }

    /// What changed between the two samples, or nil before both are taken.
    func sample() -> WireSample? {
        samples.withLock { samples in
            guard samples.count == 2 else { return nil }
            return WireSample(
                bytes: samples[1].bytes - samples[0].bytes, msgs: samples[1].msgs - samples[0].msgs)
        }
    }
}

// MARK: The workers' loop

/// When each message of a worker's running operation moved: a server stream's response when it
/// was received, a client stream's request when its send returned. An operation that carries one
/// message notes none, and its message moves when it finishes. Only one operation uses it at a
/// time, and its times are reused from one operation to the next.
final class Moments: @unchecked Sendable {
    let sampler: WireSampler
    var times: [Instant] = []

    init(sampler: WireSampler) {
        self.sampler = sampler
    }

    /// Notes that a message moved now.
    func moved() {
        // Delivered before the time is read, so that a message that moves in the window is
        // delivered before the end sample.
        sampler.deliver(1)
        times.append(.now)
    }
}

/// One benchmark worker, which runs one operation at a time.
protocol BenchWorker: AnyObject {
    /// Performs one operation and returns the messages it carried, noting in `moments` when each
    /// moved if it carried them one by one.
    func run(_ moments: Moments) async throws -> Int
    /// Releases what the worker keeps across operations.
    func close()
}

/// Runs operations back to back until the measured window [measureStart, measureEnd) ends. An
/// operation counts, and a failed one as an error, when it finishes inside the window, whenever
/// it started; failures that end during the warmup are ignored. The messages of an operation
/// that succeeds count when they moved inside the window, whenever it finished, in the result and
/// in options.timeline. The worker tells the sampler when it starts an operation and when each
/// message moves.
func runWorker(
    _ worker: some BenchWorker, sampler: WireSampler, options: WorkerOptions,
    now: () -> Instant = { .now }
) async -> WorkerResult {
    var result = WorkerResult(timeline: options.timeline)
    let (measureStart, measureEnd) = (sampler.measureStart, sampler.measureEnd)
    let moments = Moments(sampler: sampler)
    while true {
        let opStart = now()
        sampler.observe(opStart)
        if opStart >= measureEnd || Task.isCancelled { return result }
        moments.times.removeAll(keepingCapacity: true)
        var messages = 0
        var failure: (any Error)?
        do {
            messages = try await worker.run(moments)
            if moments.times.isEmpty {
                // Before opEnd is read, so that an operation that ends in the window is delivered
                // before the end sample.
                sampler.deliver(UInt64(messages))
            }
        } catch {
            failure = error
        }
        let opEnd = now()
        let inWindow = opEnd >= measureStart && opEnd < measureEnd
        if let failure {
            if inWindow {
                if result.errors == 0 { result.firstError = failure }
                result.errors += 1
            }
            try? await Task.sleep(until: opEnd + errorBackoff, clock: .continuous)
            if Task.isCancelled { return result }
            continue
        }
        if inWindow {
            let latency = opEnd - opStart
            result.latencies.append(latency)
            if let slowAfter = options.slowAfter, latency > slowAfter { result.slow += 1 }
        }
        if !moments.times.isEmpty {
            for at in moments.times where at >= measureStart && at < measureEnd {
                result.msgs += 1
                result.timeline?.add(at, 1)
            }
        } else if inWindow {
            result.msgs += UInt64(messages)
            result.timeline?.add(opEnd, messages)
        }
    }
}

/// Prints the first failed call of every worker that had one, so that the log of a run that
/// reports errors says why.
func reportErrors(_ results: [WorkerResult]) {
    for (index, result) in results.enumerated() {
        if let error = result.firstError {
            complain("worker \(index): \(result.errors) call(s) failed, first: \(error)")
        }
    }
}

// MARK: The result line

/// The nearest-rank percentile `p` of sorted latencies, in microseconds.
func percentile(_ sorted: [Duration], _ p: Double) -> Double {
    guard !sorted.isEmpty else { return 0 }
    let rank = max(Int((p * Double(sorted.count)).rounded(.up)) - 1, 0)
    return micros(sorted[min(rank, sorted.count - 1)])
}

/// The result line of bench/README.md from the workers' tallies and the wire sample, with the
/// fields of the Go baseline's in its order. `wallStart` is the window's start in microseconds
/// since the Unix epoch, for the timeline.
func summarize(
    _ config: BenchConfig, _ results: [WorkerResult], wire: WireSample?, wallStart: Int64
) throws(Starved) -> JSON {
    var latencies: [Duration] = []
    var msgs: UInt64 = 0
    var errors: UInt64 = 0
    var slow: UInt64 = 0
    var timeline: [UInt64]?
    for result in results {
        latencies += result.latencies
        msgs += result.msgs
        errors += result.errors
        slow += result.slow
        if let counts = result.timeline?.msgs {
            if timeline == nil { timeline = Array(repeating: 0, count: counts.count) }
            for (index, count) in counts.enumerated() { timeline![index] += count }
        }
    }
    if latencies.isEmpty && msgs == 0 && errors == 0 { throw Starved() }
    latencies.sort()

    let seconds = config.duration
    let msgsPerSec = Double(msgs) / seconds
    var fields: [(String, JSON)] = [
        ("scenario", .string(config.scenario)),
        ("transport", .string(config.transport)),
        ("size", .int(config.size)),
        ("metadata_size", .int(config.metadataSize)),
        ("concurrency", .int(config.concurrency)),
        ("duration_s", .double(seconds)),
        ("ops", .int(latencies.count)),
        ("msgs", .int(Int(msgs))),
        ("errors", .int(Int(errors))),
        ("ops_per_sec", .double(Double(latencies.count) / seconds)),
        ("msgs_per_sec", .double(msgsPerSec)),
        ("bytes_per_sec", .double(msgsPerSec * Double(config.size))),
    ]
    if !latencies.isEmpty {
        fields.append(
            (
                "latency_us",
                .object([
                    ("p50", .double(percentile(latencies, 0.50))),
                    ("p90", .double(percentile(latencies, 0.90))),
                    ("p99", .double(percentile(latencies, 0.99))),
                    ("p999", .double(percentile(latencies, 0.999))),
                ])
            ))
    }
    if let wire {
        // A sampler starved until the window had passed sees no message; the window's are then
        // the only count there is.
        let wireMsgs = wire.msgs > 0 ? wire.msgs : msgs
        if wireMsgs > 0 {
            fields.append(("wire_bytes_per_msg", .double(Double(wire.bytes) / Double(wireMsgs))))
        }
    }
    fields.append(("payload", .string(config.payload)))
    fields.append(("compression", .string(config.compression)))
    if config.slowMicros > 0 {
        fields.append(("slow", .int(Int(slow))))
    }
    if let timeline {
        fields.append(
            (
                "timeline",
                .object([
                    ("start_unix_us", .int(Int(wallStart))),
                    ("bucket_ms", .int(config.timelineMillis)),
                    ("msgs", .array(timeline.map { .int(Int($0)) })),
                ])
            ))
    }
    return .object(fields)
}

/// A JSON value, rendered with its object keys in order.
indirect enum JSON: Equatable, Sendable {
    case int(Int)
    case double(Double)
    case string(String)
    case array([JSON])
    case object([(String, JSON)])

    static func == (a: JSON, b: JSON) -> Bool { a.rendered == b.rendered }

    var rendered: String {
        switch self {
        case .int(let value): return String(value)
        case .double(let value): return value.isFinite ? "\(value)" : "null"
        case .string(let value): return "\"\(escaped(value))\""
        case .array(let values): return "[" + values.map(\.rendered).joined(separator: ",") + "]"
        case .object(let fields):
            return "{" + fields.map { "\"\(escaped($0.0))\":\($0.1.rendered)" }.joined(separator: ",")
                + "}"
        }
    }

    subscript(key: String) -> JSON? {
        guard case .object(let fields) = self else { return nil }
        return fields.first { $0.0 == key }?.1
    }

    private func escaped(_ text: String) -> String {
        var out = ""
        for scalar in text.unicodeScalars {
            switch scalar {
            case "\"": out += "\\\""
            case "\\": out += "\\\\"
            case _ where scalar.value < 0x20: out += String(format: "\\u%04x", scalar.value)
            default: out.unicodeScalars.append(scalar)
            }
        }
        return out
    }
}

/// Writes `line` to stderr.
func complain(_ line: String) {
    FileHandle.standardError.write(Data((line + "\n").utf8))
}
