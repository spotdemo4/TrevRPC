// The bench subcommand's settings, from the command line, with the flags of the Go baseline's
// (bench/baseline/go/bench.go) and the same checks.

/// Why the command line does not make a cell.
struct UsageError: Error, CustomStringConvertible {
    var description: String
}

/// The transports this client speaks: gRPC only, as connect-swift does not build on Linux (see
/// README.md).
let benchTransports = ["grpc"]
let benchScenarios = ["unary", "server-stream", "client-stream", "bidi"]
/// The --compression modes grpc-swift has of bench/README.md's: it has gzip and deflate, but no
/// zstd. Each compresses every message on its own.
let benchCompressions = ["none", "gzip"]
/// The scenarios a compression mode other than none runs.
let compressedScenarios = ["unary", "client-stream", "bidi"]
/// The largest --metadata-size, the largest value TrevRPC metadata allows, so that every client
/// accepts the same sizes.
let maxMetadataSize = 8 * 1024
/// The request metadata key of --metadata-size.
let padKey = "bench-pad"

/// One cell's settings.
struct BenchConfig: Sendable, Equatable {
    var addr = ""
    var ca = ""
    var serverName = "localhost"
    var transport = "grpc"
    var scenario = ""
    var size = 64
    var concurrency = 1
    var messages = 100
    var metadataSize = 0
    /// Seconds.
    var duration = 5.0
    var warmup = 1.0
    var payload = "repeat"
    var compression = "none"
    /// --slow-us: the latency in microseconds above which an operation counts as slow, or 0 to
    /// count none.
    var slowMicros = 0
    /// --timeline-ms: the width in milliseconds of the intervals the delivered messages are counted
    /// in, or 0 to count none.
    var timelineMillis = 0

    static let usage = """
        usage: trevrpc-bench-baseline-swift bench --addr HOST:PORT --ca FILE [--server-name localhost]
                                                  [--transport grpc] --scenario unary|server-stream|client-stream|bidi
                                                  [--size BYTES] [--concurrency N] [--duration SECONDS]
                                                  [--warmup SECONDS] [--messages N] [--metadata-size BYTES]
                                                  [--payload repeat|records] [--compression none|gzip]
                                                  [--slow-us N] [--timeline-ms N] [--tcp-addr HOST:PORT]
        """

    /// The settings of `arguments`, the command line after `bench`: each flag as `--flag value` or
    /// `--flag=value`, with one dash or two, as Go's flag package takes them.
    static func parse(_ arguments: some Collection<String>) throws(UsageError) -> BenchConfig {
        var config = BenchConfig()
        var rest = arguments[...]
        func integer(_ flag: String, _ value: String) throws(UsageError) -> Int {
            guard let number = Int(value) else {
                throw UsageError(description: "--\(flag) takes an integer")
            }
            return number
        }
        func number(_ flag: String, _ value: String) throws(UsageError) -> Double {
            guard let number = Double(value), number.isFinite else {
                throw UsageError(description: "--\(flag) takes a number")
            }
            return number
        }
        while let argument = rest.popFirst() {
            guard argument.hasPrefix("-") else {
                throw UsageError(description: "unexpected argument \"\(argument)\"")
            }
            var flag = Substring(argument).drop { $0 == "-" }
            let value: String
            if let equals = flag.firstIndex(of: "=") {
                value = String(flag[flag.index(after: equals)...])
                flag = flag[..<equals]
            } else {
                guard let next = rest.popFirst() else {
                    throw UsageError(description: "--\(flag) needs a value")
                }
                value = next
            }
            let name = String(flag)
            switch name {
            case "addr": config.addr = value
            case "tcp-addr": break  // accepted and ignored, as the Go baseline does
            case "ca": config.ca = value
            case "server-name": config.serverName = value
            case "transport": config.transport = value
            case "scenario": config.scenario = value
            case "size": config.size = try integer(name, value)
            case "concurrency": config.concurrency = try integer(name, value)
            case "duration": config.duration = try number(name, value)
            case "warmup": config.warmup = try number(name, value)
            case "messages": config.messages = try integer(name, value)
            case "metadata-size": config.metadataSize = try integer(name, value)
            case "payload": config.payload = value
            case "compression": config.compression = value
            case "slow-us": config.slowMicros = try integer(name, value)
            case "timeline-ms": config.timelineMillis = try integer(name, value)
            default: throw UsageError(description: "unknown flag --\(name)")
            }
        }
        if let problem = config.problem { throw UsageError(description: problem) }
        return config
    }

    /// Why the settings do not make a cell, or `nil`, checked in the Go baseline's order.
    var problem: String? {
        if addr.isEmpty || ca.isEmpty { return "bench needs --addr and --ca" }
        if transport == "connect" {
            return
                "unsupported --transport connect: connect-swift does not build on Linux, so this binary speaks grpc only"
        }
        if !benchTransports.contains(transport) {
            return
                "unsupported --transport \"\(transport)\" (this binary speaks \(benchTransports.joined(separator: ", ")))"
        }
        if !benchScenarios.contains(scenario) {
            return "--scenario must be one of \(benchScenarios.joined(separator: ", "))"
        }
        if size < 0 || concurrency < 1 || messages < 1 {
            return "--size must be >= 0, --concurrency and --messages >= 1"
        }
        if messages > Int(UInt32.max) { return "--messages must be at most \(UInt32.max)" }
        if !(0...maxMetadataSize).contains(metadataSize) {
            return "--metadata-size must be between 0 and \(maxMetadataSize)"
        }
        if duration <= 0 || warmup < 0 { return "--duration must be > 0 and --warmup >= 0" }
        if slowMicros < 0 || timelineMillis < 0 { return "--slow-us and --timeline-ms must be >= 0" }
        if payload != "repeat" && payload != "records" {
            return "--payload must be repeat or records, not \"\(payload)\""
        }
        if !benchCompressions.contains(compression) {
            return "--compression must be one of \(benchCompressions.joined(separator: ", "))"
        }
        if compression != "none" && !compressedScenarios.contains(scenario) {
            return "--compression \(compression) does not run the \(scenario) scenario"
        }
        return nil
    }
}
