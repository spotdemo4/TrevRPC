// What the load-benchmark client measures and reports, apart from the calls that measure it: the
// cell's settings, the payloads, the per-worker tallies, the live scenarios' staleness, and the
// result line of bench/README.md.

import Foundation
import TrevRPC

/// Every scenario of bench/README.md, all of which the Swift client runs.
let benchScenarios = [
    "unary", "server-stream", "client-stream", "bidi", "unreliable-server-stream", "unreliable-client-stream", "paced",
    "unreliable-paced", "paced-bulk", "paced-background", "burst-stream", "validation-unary",
    "validation-client-stream", "live", "live-droppable", "live-video", "live-video-layers", "live-video-urgent",
]
/// The scenarios each compression mode runs; `nil` is every scenario. The stream modes call
/// CompressedEcho, whose streaming methods allow stream compression and whose Unary allows
/// compression without a dictionary.
let benchCompressions: [String: [String]?] = [
    "none": nil,
    "dictionary": ["unary", "client-stream", "bidi"],
    "stream": ["unary", "client-stream", "bidi"],
    "stream-dictionary": ["unary", "client-stream", "bidi"],
]
let pacedScenarios = ["paced", "unreliable-paced", "paced-bulk", "paced-background"]
/// The scenarios that run a bulk call on every channel next to the paced workers.
let bulkScenarios = ["paced-bulk", "paced-background"]
let validationScenarios = ["validation-unary", "validation-client-stream"]
let liveScenarios = ["live", "live-droppable", "live-video", "live-video-layers", "live-video-urgent"]
/// The live scenarios whose frames are video-shaped, on DroppableFrames: groups of pictures with a
/// keyframe each, whose frames count once they can be decoded.
let videoScenarios = ["live-video", "live-video-layers", "live-video-urgent"]
/// How many times as large as a delta frame (`--size`) a keyframe of the video scenarios is.
let liveKeyframeScale = 4
/// The largest frame a LiveBench server sends, and the most `--rate` it takes.
let liveMaxSize = 4 * 1024 * 1024
let liveMaxRate = 1_000_000.0
/// The ValidationBench methods of each `--validation`: unary, then client-streaming.
let benchValidations: [String: (unary: String, clientStream: String)] = [
    "none": ("Unary", "ClientStream"),
    "standard": ("StandardUnary", "StandardClientStream"),
    "cel": ("CelUnary", "CelClientStream"),
]

/// The longest `--pause`: a day, far longer than any window, as every bench client takes it.
let maxPause = 86400.0
/// The largest value TrevRPC metadata allows, and so the largest `--metadata-size`.
let maxMetadataSize = 8 * 1024
/// The interval of the live scenarios' staleness samples, in microseconds.
let liveSampleMicros: Int64 = 1000

struct BenchError: Error, CustomStringConvertible {
    var description: String
}

/// One cell's settings, from the command line.
struct BenchConfig: Sendable {
    var addr = ""
    var tcpAddr: String?
    var ca = ""
    var serverName = "localhost"
    var transport = ""
    var scenario = ""
    var size = 64
    var concurrency = 1
    var connections = 1
    var duration = 5.0
    var warmup = 1.0
    var messages = 100
    var rate = 100.0
    var pause = 1.0
    var metadataSize = 0
    var metadataScope = "call"
    var payload = "repeat"
    var compression = "none"
    var dictionary: String?
    var validation = "none"
    /// Whether the client checks each request against its rule set's rules before it sends it.
    var clientValidation = "off"
    var slowMicros = 0
    var timelineMillis = 0
    /// The channels' `minQUICConnections`, or their default.
    var minQUICConnections: Int?
    /// The channels' `maxQUICConnections`, or their default.
    var maxQUICConnections: Int?

    var live: Bool { liveScenarios.contains(scenario) }
    var video: Bool { videoScenarios.contains(scenario) }
    var burst: Bool { scenario == "burst-stream" }
    var paced: Bool { pacedScenarios.contains(scenario) }
    var bulk: Bool { bulkScenarios.contains(scenario) }
    var streamCompressed: Bool { compression == "stream" || compression == "stream-dictionary" }

    static let usage = """
        usage: trevrpc-interop-swift bench --addr <host:port> [--tcp-addr <host:port>] --ca <cert.pem>
                                           [--server-name localhost] --transport quic|tcp --scenario <name>
                                           [--size BYTES] [--concurrency N] [--connections N]
                                           [--duration SECONDS] [--warmup SECONDS] [--messages N] [--rate N]
                                           [--pause SECONDS] [--metadata-size BYTES] [--metadata-scope call|connection]
                                           [--payload repeat|records] [--compression MODE] [--dictionary FILE]
                                           [--validation none|standard|cel] [--client-validation off|on]
                                           [--slow-us MICROSECONDS]
                                           [--timeline-ms MILLISECONDS] [--min-quic-connections N]
                                           [--max-quic-connections N]
        """

    /// The settings of `arguments`, the command line after `bench`; throws why they do not make a
    /// cell.
    static func parse(_ arguments: [String]) throws(BenchError) -> BenchConfig {
        var config = BenchConfig()
        var rest = arguments[...]
        func choice(_ flag: String, _ value: String, _ choices: [String]) throws(BenchError) -> String {
            guard choices.contains(value) else {
                throw BenchError(description: "\(flag) must be one of \(choices.joined(separator: ", "))")
            }
            return value
        }
        func integer(_ flag: String, _ value: String) throws(BenchError) -> Int {
            guard let number = Int(value) else { throw BenchError(description: "\(flag) takes an integer") }
            return number
        }
        func number(_ flag: String, _ value: String) throws(BenchError) -> Double {
            guard let number = Double(value) else { throw BenchError(description: "\(flag) takes a number") }
            return number
        }
        while let flag = rest.popFirst() {
            guard let value = rest.popFirst() else { throw BenchError(description: "\(flag) needs a value") }
            switch flag {
            case "--addr": config.addr = value
            case "--tcp-addr": config.tcpAddr = value
            case "--ca": config.ca = value
            case "--server-name": config.serverName = value
            case "--transport": config.transport = try choice(flag, value, ["quic", "tcp"])
            case "--scenario": config.scenario = try choice(flag, value, benchScenarios)
            case "--size": config.size = try integer(flag, value)
            case "--concurrency": config.concurrency = try integer(flag, value)
            case "--connections": config.connections = try integer(flag, value)
            case "--duration": config.duration = try number(flag, value)
            case "--warmup": config.warmup = try number(flag, value)
            case "--messages": config.messages = try integer(flag, value)
            case "--rate": config.rate = try number(flag, value)
            case "--pause": config.pause = try number(flag, value)
            case "--metadata-size": config.metadataSize = try integer(flag, value)
            case "--metadata-scope": config.metadataScope = try choice(flag, value, ["call", "connection"])
            case "--payload": config.payload = try choice(flag, value, ["repeat", "records"])
            case "--compression": config.compression = try choice(flag, value, benchCompressions.keys.sorted())
            case "--dictionary": config.dictionary = value
            case "--validation": config.validation = try choice(flag, value, benchValidations.keys.sorted())
            case "--client-validation": config.clientValidation = try choice(flag, value, ["off", "on"])
            case "--slow-us": config.slowMicros = try integer(flag, value)
            case "--timeline-ms": config.timelineMillis = try integer(flag, value)
            case "--min-quic-connections": config.minQUICConnections = try integer(flag, value)
            case "--max-quic-connections": config.maxQUICConnections = try integer(flag, value)
            default: throw BenchError(description: "unknown flag \(flag)")
            }
        }
        for (flag, value) in [("--addr", config.addr), ("--ca", config.ca), ("--transport", config.transport)]
        where value.isEmpty {
            throw BenchError(description: "\(flag) is required")
        }
        if config.scenario.isEmpty { throw BenchError(description: "--scenario is required") }
        if let problem = config.problem { throw BenchError(description: problem) }
        return config
    }

    /// Why the settings do not make a cell, or `nil`.
    var problem: String? {
        if let scenarios = benchCompressions[compression] ?? nil, !scenarios.contains(scenario) {
            return "--compression \(compression) does not run the \(scenario) scenario"
        }
        if (compression == "dictionary" || compression == "stream-dictionary") != (dictionary != nil) {
            return "--compression \(compression) and --dictionary go together"
        }
        if validation != "none" && !validationScenarios.contains(scenario) {
            return "--validation \(validation) runs the validation scenarios only"
        }
        if clientValidation != "off" && !validationScenarios.contains(scenario) {
            return "--client-validation \(clientValidation) runs the validation scenarios only"
        }
        if live && payload != "repeat" { return "--payload \(payload) does not run the \(scenario) scenario" }
        if size < 0 { return "--size must not be negative" }
        if video && size > liveMaxSize / liveKeyframeScale {
            return
                "--size must be at most \(liveMaxSize / liveKeyframeScale) for the \(scenario) scenario, whose keyframes are \(liveKeyframeScale) times as large"
        }
        if video && rate > liveMaxRate {
            return "--rate must be at most \(Int(liveMaxRate)) for the \(scenario) scenario"
        }
        if !(0...maxMetadataSize).contains(metadataSize) {
            return "--metadata-size must be between 0 and \(maxMetadataSize)"
        }
        if concurrency < 1 { return "--concurrency must be at least 1" }
        if !(1...concurrency).contains(connections) { return "--connections must be between 1 and --concurrency" }
        if !(1..<(1 << 32)).contains(messages) { return "--messages must be between 1 and 2^32-1" }
        if !(rate > 0 && rate.isFinite) { return "--rate must be positive" }
        if !(0...maxPause).contains(pause) { return "--pause must be between 0 and 86400 seconds" }
        if !(duration > 0 && duration.isFinite) { return "--duration must be positive" }
        if !(warmup >= 0 && warmup.isFinite) { return "--warmup must not be negative" }
        if slowMicros < 0 { return "--slow-us must not be negative" }
        if timelineMillis < 0 { return "--timeline-ms must not be negative" }
        if let count = minQUICConnections, count < 1 { return "--min-quic-connections must be at least 1" }
        if let count = maxQUICConnections, count < 1 { return "--max-quic-connections must be at least 1" }
        return nil
    }

    /// Sets how many QUIC connections each channel spreads its calls over. A bulk scenario's
    /// channels keep one, which the bulk call must share with the paced calls.
    func applyConnections(to options: inout ChannelOptions) {
        if let count = minQUICConnections { options.minQUICConnections = count }
        if let count = maxQUICConnections { options.maxQUICConnections = count }
        if bulk {
            options.minQUICConnections = 1
            options.maxQUICConnections = 1
        }
    }
}

extension BenchConfig {
    /// The frames of a group of pictures of the video scenarios at `rate`: a keyframe a second, at
    /// least one.
    var liveGOP: UInt32 { UInt32(max(rate.rounded(), 1)) }

    /// The request of the live scenarios' calls. The video scenarios ask for a keyframe a second,
    /// `liveKeyframeScale` times as large as a delta frame: live-video supersedes only the groups
    /// before each keyframe, live-video-layers sheds layer 1 before each delta frame too, and
    /// live-video-urgent also sends keyframes at urgency 0.
    var liveRequest: LiveRequest {
        var request = LiveRequest()
        request.size = UInt32(size)
        request.rate = rate
        guard video else { return request }
        request.gop = liveGOP
        request.keyframeSize = UInt32(size * liveKeyframeScale)
        if scenario != "live-video" { request.shed = .layers }
        if scenario == "live-video-urgent" { request.keyframeUrgency = 0 }
        return request
    }

    /// The mean payload of the scenario's messages: `--size`, but for the video scenarios, whose
    /// keyframes are larger, the mean over a group of pictures.
    var meanFrameSize: Double {
        guard video else { return Double(size) }
        let gop = Double(liveGOP)
        return Double(size) * (gop - 1 + Double(liveKeyframeScale)) / gop
    }
}

// MARK: Payloads

/// What `EchoRequest.message` holds, one request after another.
protocol BenchPayload {
    mutating func next() -> String
}

/// The letter x, `size` times, in every request.
struct RepeatPayload: BenchPayload {
    let message: String

    init(size: Int) {
        message = String(repeating: "x", count: size)
    }

    func next() -> String { message }
}

/// New log records for every request, cut to `size` bytes, as bench/payload.py generates them byte
/// for byte.
struct RecordsPayload: BenchPayload {
    static let workerSeed: UInt64 = 0x9E37_79B9_7F4A_7C15
    private static let services = [
        "checkout", "cart", "payments", "inventory", "search", "auth", "gateway", "notifier",
    ]
    .map { Array($0.utf8) }
    private static let regions = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1"]
        .map { Array($0.utf8) }
    private static let methods = ["GET", "POST", "PUT", "DELETE"].map { Array($0.utf8) }
    private static let routes = [
        "/api/v1/orders", "/api/v1/orders/{id}", "/api/v1/cart", "/api/v1/users/{id}", "/api/v1/search", "/healthz",
    ].map { Array($0.utf8) }
    private static let statuses: [UInt64] = [200, 200, 200, 200, 200, 201, 204, 400, 404, 500]
    private static let hex = Array("0123456789abcdef".utf8)
    private static let baseTimestamp: UInt64 = 1_790_000_000_000

    var state: UInt64
    var size: Int
    private var count: UInt64 = 0
    private var buffer: [UInt8] = []

    init(state: UInt64, size: Int) {
        self.state = state
        self.size = size
    }

    /// The payload of worker `worker`, from its own seed.
    init(worker: Int, size: Int) {
        self.init(state: Self.workerSeed &+ UInt64(worker), size: size)
    }

    private mutating func step() -> UInt64 {
        var x = state
        x ^= x << 13
        x ^= x >> 7
        x ^= x << 17
        state = x
        return x
    }

    private mutating func between(_ low: UInt64, _ high: UInt64) -> UInt64 {
        low + step() % (high - low + 1)
    }

    private mutating func pick(_ values: [[UInt8]]) -> [UInt8] {
        values[Int(step() % UInt64(values.count))]
    }

    private mutating func appendRecord() {
        let timestamp = Self.baseTimestamp + count * 13 + between(0, 12)
        count += 1
        let service = pick(Self.services)
        let region = pick(Self.regions)
        let method = pick(Self.methods)
        let route = pick(Self.routes)
        let status = Self.statuses[Int(step() % UInt64(Self.statuses.count))]
        let latency = between(1, 2000)
        append(#"{"ts":"#)
        appendDecimal(timestamp)
        append(#","service":""#)
        buffer += service
        append(#"","region":""#)
        buffer += region
        append(#"","method":""#)
        buffer += method
        append(#"","route":""#)
        buffer += route
        append(#"","status":"#)
        appendDecimal(status)
        append(#","latency_ms":"#)
        appendDecimal(latency)
        append(#","trace":""#)
        for _ in 0..<32 {
            buffer.append(Self.hex[Int(step() % 16)])
        }
        append(#"","user":"#)
        appendDecimal(between(1, 1_000_000))
        append("}\n")
    }

    private mutating func append(_ text: StaticString) {
        text.withUTF8Buffer { buffer += $0 }
    }

    private mutating func appendDecimal(_ value: UInt64) {
        var digits:
            (
                UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8,
                UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8, UInt8
            ) =
                (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
        var count = 0
        var rest = value
        withUnsafeMutableBytes(of: &digits) { out in
            repeat {
                out[count] = UInt8(ascii: "0") + UInt8(rest % 10)
                rest /= 10
                count += 1
            } while rest > 0
            for index in stride(from: count - 1, through: 0, by: -1) {
                buffer.append(out[index])
            }
        }
    }

    mutating func next() -> String {
        buffer.removeAll(keepingCapacity: true)
        while buffer.count < size {
            appendRecord()
        }
        return String(decoding: buffer[..<size], as: UTF8.self)
    }
}

/// The payload `kind` of worker `worker`, `size` bytes long.
func newPayload(_ kind: String, size: Int, worker: Int) -> any BenchPayload {
    kind == "records" ? RecordsPayload(worker: worker, size: size) : RepeatPayload(size: size)
}

/// A paced request's message: its number in decimal and a space in place of the start of the
/// payload.
func pacedMessage(_ sequence: Int, _ payload: String) -> String {
    let prefix = "\(sequence) "
    let length = prefix.utf8.count
    return payload.utf8.count <= length
        ? prefix : prefix + String(decoding: payload.utf8.dropFirst(length), as: UTF8.self)
}

/// The number at the start of a paced echo, or `nil` if it carries none.
func pacedSequence(_ message: String) -> Int? {
    var value = 0
    var digits = 0
    for byte in message.utf8 {
        if byte == UInt8(ascii: " ") {
            return digits > 0 ? value : nil
        }
        guard (UInt8(ascii: "0")...UInt8(ascii: "9")).contains(byte), digits < 18 else { return nil }
        value = value * 10 + Int(byte - UInt8(ascii: "0"))
        digits += 1
    }
    return nil
}

// MARK: Tallies

/// The messages delivered in each `bucketMicros`-microsecond interval of the measured window,
/// counted when they moved, or when a paced echo arrived in time.
struct Timeline: Sendable, Equatable {
    var start: Double
    var bucketMicros: Int
    var msgs: [Int]

    init(start: Double, duration: Double, bucketMillis: Int) {
        self.start = start
        bucketMicros = bucketMillis * 1000
        // In whole microseconds, so that float error puts no instant in the wrong bucket.
        let micros = (duration * 1e6).rounded()
        msgs = Array(repeating: 0, count: Int((micros / Double(bucketMicros)).rounded(.up)))
    }

    mutating func add(_ at: Double, _ messages: Int = 1) {
        let micros = ((at - start) * 1e6).rounded()
        guard micros >= 0 else { return }
        let index = Int(micros) / bucketMicros
        if index < msgs.count {
            msgs[index] += messages
        }
    }

    /// Adds `other`'s counts, of the same window, to these.
    mutating func merge(_ other: Timeline) {
        for (index, count) in other.msgs.enumerated() {
            msgs[index] += count
        }
    }
}

/// What one worker measured.
struct WorkerResult: Sendable {
    /// Seconds: an operation's latency, a paced message's round trip, a burst's echo's latency from
    /// its request, or for the live scenarios the newest frame's staleness at each millisecond.
    var latencies: [Double] = []
    var messages = 0
    var lost = 0
    var errors = 0
    /// The bursts of burst-stream that finished inside the window.
    var operations = 0
    /// Seconds the successful bursts of burst-stream spent inside the window.
    var busy = 0.0
    /// The worker's own timeline, with `--timeline-ms`, which the result adds up over the workers.
    var timeline: Timeline?
    /// Seconds after it was due that each keyframe due inside the window arrived, for the video
    /// scenarios, or for one that never arrived, until the end of its call (see `keyframeLatencies`).
    var keyframes: [Double] = []
    /// How many of the keyframes never arrived.
    var keyframesLost = 0

    /// Counts the messages that moved at `times` inside the window [start, end).
    mutating func count(_ times: [Double], _ start: Double, _ end: Double) {
        for at in times where start <= at && at < end {
            messages += 1
            timeline?.add(at)
        }
    }
}

/// How much of [began, finished) lies inside the window [start, end).
func overlap(_ began: Double, _ finished: Double, _ start: Double, _ end: Double) -> Double {
    max(min(finished, end) - max(began, start), 0)
}

/// The nearest-rank percentile `p` of sorted latencies in seconds, in microseconds.
func percentileMicros(_ ordered: [Double], _ p: Double) -> Double {
    let rank = max(Int((p * Double(ordered.count)).rounded(.up)), 1)
    return ordered[rank - 1] * 1e6
}

// MARK: Live frames

/// One frame's arrival, the times in microseconds since the Unix epoch by the wall clock.
struct Arrival: Sendable, Equatable {
    var arrived: Int64
    var due: Int64
    var index: UInt64
}

/// The frames one live call received, in the order they arrived, and when it began and ended by
/// the wall clock.
struct LiveCall: Sendable {
    var began: Int64
    var ended: Int64?
    var arrivals: [Arrival] = []
}

/// The staleness in microseconds of the newest frame at every millisecond of the window [start,
/// end): the instant minus the largest due time among the frames that arrived by it. A frame older
/// than one already received changes nothing, and an instant before the first arrival has no
/// sample.
func stalenessSamples(_ arrivals: [(arrived: Int64, due: Int64)], _ start: Int64, _ end: Int64) -> [Int64] {
    let ordered = arrivals.sorted { ($0.arrived, $0.due) < ($1.arrived, $1.due) }
    var newest: Int64?
    var next = 0
    var samples: [Int64] = []
    samples.reserveCapacity(Int(max((end - start) / liveSampleMicros, 0)) + 1)
    for t in stride(from: start, to: end, by: Int(liveSampleMicros)) {
        while next < ordered.count && ordered[next].arrived <= t {
            newest = max(newest ?? ordered[next].due, ordered[next].due)
            next += 1
        }
        if let newest {
            samples.append(t - newest)
        }
    }
    return samples
}

/// The payload length of frame `index` of a call that made `request`.
func liveFrameSize(_ request: LiveRequest, _ index: UInt64) -> Int {
    if request.gop != 0 && request.keyframeSize != 0 && index % UInt64(request.gop) == 0 {
        return Int(request.keyframeSize)
    }
    return Int(request.size)
}

/// The arrivals of `call`'s video-shaped frames, in groups of pictures of `gop` frames (see
/// LiveRequest.gop), that can be decoded, in the order they could be, each at the time it could be:
/// when it and every frame it depends on had arrived. A keyframe depends on nothing, a layer 0
/// delta frame on the layer 0 frames before it in its group, back to the keyframe, and a layer 1
/// one on those up to the layer 0 frame right before it.
func decodable(_ call: LiveCall, gop: UInt32) -> [Arrival] {
    var arrived: [UInt64: Int64] = [:]
    for arrival in call.arrivals { arrived[arrival.index] = arrival.arrived }
    var frames: [(order: Int, arrival: Arrival)] = []
    for (order, var arrival) in call.arrivals.enumerated() {
        let first = arrival.index - arrival.index % UInt64(gop)
        var ready = arrival.arrived
        var possible = true
        // The layer 0 frames it depends on: every even position before its own.
        for index in stride(from: first, to: arrival.index, by: 2) {
            guard let at = arrived[index] else {
                possible = false
                break
            }
            ready = max(ready, at)
        }
        if possible {
            arrival.arrived = ready
            frames.append((order, arrival))
        }
    }
    // Ties keep the order the frames arrived in.
    frames.sort { ($0.arrival.arrived, $0.order) < ($1.arrival.arrived, $1.order) }
    return frames.map(\.arrival)
}

/// Microseconds after the start of a call that frame `index` of it is due, at `rate` frames a
/// second.
func liveOffset(_ index: UInt64, rate: Double) -> Int64 {
    Int64((Double(index) * 1e6 / rate).rounded())
}

/// The start of `call` in microseconds since the Unix epoch, and the indices [first, after) of its
/// frames due inside the window [start, end). Frame `i` was due `i / rate` seconds after the server
/// started the call, which any frame that arrived gives away (the call's own start, if none did); a
/// call that ended early is held to the frames due before it ended.
func liveDueRange(_ call: LiveCall, rate: Double, _ start: Int64, _ end: Int64) -> (
    origin: Int64, first: UInt64, after: UInt64
) {
    let origin: Int64
    if let frame = call.arrivals.first {
        origin = frame.due - liveOffset(frame.index, rate: rate)
    } else {
        origin = call.began
    }
    let last = call.ended.map { min(end, $0) } ?? end
    let first = max(((Double(start - origin)) * rate / 1e6).rounded(.up), 0)
    let after = max(((Double(last - origin)) * rate / 1e6).rounded(.up), first)
    return (origin, UInt64(first), UInt64(after))
}

/// How long after it was due each keyframe of groups of `gop` frames due inside the window [start,
/// end) arrived, in microseconds, from `call`'s decodable arrivals, and how many of those keyframes
/// never arrived. A keyframe that never arrived counts until the end of its call, a lower bound:
/// when the call ended, or `cutoff` for a call that was still running then. Its frames are due as
/// `liveDueRange` says.
func keyframeLatencies(
    _ call: LiveCall, gop: UInt32, rate: Double, _ start: Int64, _ end: Int64, cutoff: Int64
) -> (latencies: [Int64], lost: Int) {
    let (origin, first, after) = liveDueRange(call, rate: rate, start, end)
    var arrived: [UInt64: Int64] = [:]
    for arrival in call.arrivals where arrival.index % UInt64(gop) == 0 { arrived[arrival.index] = arrival.arrived }
    let ended = call.ended ?? cutoff
    var latencies: [Int64] = []
    var lost = 0
    for index in stride(from: (first + UInt64(gop) - 1) / UInt64(gop) * UInt64(gop), to: after, by: Int(gop)) {
        let due = origin + liveOffset(index, rate: rate)
        if let at = arrived[index] {
            latencies.append(at - due)
        } else {
            latencies.append(ended - due)
            lost += 1
        }
    }
    return (latencies, lost)
}

/// The frames of `call` due inside the window [start, end) that never arrived, with the frames due
/// as `liveDueRange` says.
func framesLost(_ call: LiveCall, rate: Double, _ start: Int64, _ end: Int64) -> Int {
    let (_, first, after) = liveDueRange(call, rate: rate, start, end)
    guard after > first else { return 0 }
    let received = Set(call.arrivals.lazy.map(\.index).filter { first <= $0 && $0 < after })
    return Int(after - first) - received.count
}

/// What a worker's live calls measured in the window.
struct LiveMeasure: Equatable {
    var samples: [Int64]
    /// When each frame that arrived inside the window did.
    var arrived: [Int64]
    var lost: Int
    /// How long after it was due each keyframe due inside the window arrived, for video-shaped
    /// frames, or for one that never arrived, until the end of its call (see `keyframeLatencies`).
    var keyframes: [Int64] = []
    /// How many of those keyframes never arrived.
    var keyframesLost = 0
}

/// The staleness samples, the arrivals and the lost frames of one worker's calls over the window
/// [start, end). Staleness follows the newest frame across the worker's calls. With a `gop`, the
/// frames are video-shaped and count when they can be decoded, which also gives the keyframes'
/// latencies; a call still running when the window ended was cancelled `grace` microseconds after
/// it.
func measureLive(
    _ calls: [LiveCall], rate: Double, gop: UInt32 = 0, _ start: Int64, _ end: Int64,
    grace: Int64 = Int64(liveDrain * 1e6)
) -> LiveMeasure {
    var calls = calls
    var keyframes: [Int64] = []
    var keyframesLost = 0
    if gop != 0 {
        for i in calls.indices {
            calls[i].arrivals = decodable(calls[i], gop: gop)
            let measured = keyframeLatencies(calls[i], gop: gop, rate: rate, start, end, cutoff: end + grace)
            keyframes += measured.latencies
            keyframesLost += measured.lost
        }
    }
    let arrivals = calls.flatMap { $0.arrivals.map { (arrived: $0.arrived, due: $0.due) } }
    return LiveMeasure(
        samples: stalenessSamples(arrivals, start, end),
        arrived: arrivals.map(\.arrived).filter { start <= $0 && $0 < end }.sorted(),
        lost: calls.reduce(0) { $0 + framesLost($1, rate: rate, start, end) }, keyframes: keyframes,
        keyframesLost: keyframesLost)
}

// MARK: The result line

/// A JSON value, rendered with its object keys in order.
indirect enum JSON: Equatable {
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
            return "{" + fields.map { "\"\(escaped($0.0))\":\($0.1.rendered)" }.joined(separator: ",") + "}"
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

/// The result line of a cell from its workers' tallies, without the timeline, which needs the
/// wall clock; throws when no operation finished inside the window and no message moved there.
func summarize(_ config: BenchConfig, transport: String, _ workers: [WorkerResult]) throws(BenchError) -> [(
    String, JSON
)] {
    let latencies = workers.flatMap(\.latencies).sorted()
    let keyframes = workers.flatMap(\.keyframes).sorted()
    let errors = workers.reduce(0) { $0 + $1.errors }
    let messages = workers.reduce(0) { $0 + $1.messages }
    if latencies.isEmpty && messages == 0 {
        throw BenchError(
            description: "no operation completed in the \(seconds(config.duration))s measured window (\(errors) failed)"
        )
    }
    // A live frame is an operation of its own; the latencies are the staleness samples. A burst is
    // one, and its latencies are its echoes'.
    var ops = config.live ? messages : latencies.count
    var msgsPerSec = Double(messages) / config.duration
    let busy = workers.reduce(0) { $0 + $1.busy }
    if config.burst {
        ops = workers.reduce(0) { $0 + $1.operations }
        // Only the time in bursts counts: the messages over each worker's mean busy time.
        msgsPerSec = busy > 0 ? Double(messages) / (busy / Double(config.concurrency)) : 0
    }
    var result: [(String, JSON)] = [
        ("scenario", .string(config.scenario)),
        ("transport", .string(transport)),
        ("size", .int(config.size)),
        ("metadata_size", .int(config.metadataSize)),
        ("metadata_scope", .string(config.metadataScope)),
        ("connections", .int(config.connections)),
        ("concurrency", .int(config.concurrency)),
        ("duration_s", .double(config.duration)),
        ("ops", .int(ops)),
        ("msgs", .int(messages)),
        ("errors", .int(errors)),
        ("ops_per_sec", .double(Double(ops) / config.duration)),
        ("msgs_per_sec", .double(msgsPerSec)),
        ("bytes_per_sec", .double(msgsPerSec * config.meanFrameSize)),
        ("lost", .int(workers.reduce(0) { $0 + $1.lost })),
        ("payload", .string(config.payload)),
        ("compression", .string(config.compression)),
    ]
    if !latencies.isEmpty {
        result.append(
            (
                "latency_us",
                .object([
                    ("p50", .double(percentileMicros(latencies, 0.50))),
                    ("p90", .double(percentileMicros(latencies, 0.90))),
                    ("p99", .double(percentileMicros(latencies, 0.99))),
                    ("p999", .double(percentileMicros(latencies, 0.999))),
                ])
            ))
    }
    if config.video {
        result.append(("keyframes", .int(keyframes.count)))
        result.append(("keyframes_lost", .int(workers.reduce(0) { $0 + $1.keyframesLost })))
    }
    if config.video && !keyframes.isEmpty {
        result.append(
            (
                "keyframe_us",
                .object([
                    ("p50", .double(percentileMicros(keyframes, 0.50))),
                    ("p90", .double(percentileMicros(keyframes, 0.90))),
                    ("p99", .double(percentileMicros(keyframes, 0.99))),
                    ("p999", .double(percentileMicros(keyframes, 0.999))),
                ])
            ))
    }
    if config.paced || config.live {
        result.append(("rate", .double(config.rate)))
    }
    if config.burst {
        result.append(("pause_s", .double(config.pause)))
        result.append(("busy_s", .double(busy)))
    }
    if validationScenarios.contains(config.scenario) {
        result.append(("validation", .string(config.validation)))
        result.append(("client_validation", .string(config.clientValidation)))
    }
    if config.slowMicros > 0 {
        let threshold = Double(config.slowMicros) / 1e6
        result.append(("slow", .int(latencies.count - upperBound(latencies, threshold))))
    }
    return result
}

/// The index of the first element of `ordered` greater than `value`.
private func upperBound(_ ordered: [Double], _ value: Double) -> Int {
    var (low, high) = (0, ordered.count)
    while low < high {
        let middle = (low + high) / 2
        if ordered[middle] <= value { low = middle + 1 } else { high = middle }
    }
    return low
}

/// Seconds as Python's `:g` prints them: without a fraction when there is none.
func seconds(_ value: Double) -> String {
    value == value.rounded() && abs(value) < 1e15 ? String(Int(value)) : "\(value)"
}
