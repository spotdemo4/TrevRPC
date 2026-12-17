// The messages of the requests, as --payload makes them: the same generator as the TrevRPC Swift
// bench client's (trevrpc-swift/interop/BenchMeasure.swift) and bench/payload.py, duplicated
// because this package does not depend on TrevRPC. A test checks it against the reference digest.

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
    private static let regions = [
        "us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1",
    ]
    .map { Array($0.utf8) }
    private static let methods = ["GET", "POST", "PUT", "DELETE"].map { Array($0.utf8) }
    private static let routes = [
        "/api/v1/orders", "/api/v1/orders/{id}", "/api/v1/cart", "/api/v1/users/{id}", "/api/v1/search",
        "/healthz",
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
