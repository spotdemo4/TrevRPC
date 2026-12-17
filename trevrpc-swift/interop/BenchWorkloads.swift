// The load-benchmark client's workers: what each scenario of bench/README.md does on its calls, and
// how it counts what they carried inside the measured window.

import Dispatch
import Foundation
import SwiftProtobuf
import Synchronization
import TrevRPC

typealias UnreliableEchoClient = Trevrpc_Interop_V1_UnreliableEchoClient
typealias LiveBenchClient = Trevrpc_Interop_V1_LiveBenchClient
typealias LiveRequest = Trevrpc_Interop_V1_LiveRequest
typealias Frame = Trevrpc_Interop_V1_Frame
typealias BenchRequest = Trevrpc_Interop_V1_BenchRequest

/// How long a worker pauses after a failed operation, so a dead connection is not a busy loop.
let errorBackoff = 0.001
/// How long after its send a paced message's echo may arrive and still count as delivered.
let pacedDeadline = 0.5
/// How long a live call stays open past the end of the window, so that the frames due at its end
/// can still arrive.
let liveDrain = 0.5
/// The bulk call of paced-bulk and paced-background: a server stream of 16 KiB responses, more
/// than any run receives, so that the server always has response data queued.
let bulkMessageSize = 16 * 1024
let bulkMessages: UInt32 = 1 << 20
/// What the server's trailing metadata says it received, for unreliable-client-stream.
let receivedKey = "interop-received"

/// Where a worker reads the time, in seconds, and waits: the monotonic clock, or a test's.
struct BenchClock: Sendable {
    var now: @Sendable () -> Double
    /// Waits `seconds`, or until the task is cancelled.
    var sleep: @Sendable (Double) async -> Void

    static let system = BenchClock(
        now: { Double(DispatchTime.now().uptimeNanoseconds) / 1e9 },
        sleep: { seconds in
            guard seconds > 0 else { return }
            try? await Task.sleep(for: .nanoseconds(Int64(seconds * 1e9)), tolerance: .microseconds(50))
        })
}

/// The wall clock in whole microseconds since the Unix epoch.
@Sendable func wallMicros() -> Int64 {
    Int64((Date().timeIntervalSince1970 * 1e6).rounded(.down))
}

/// The clients of one channel.
struct BenchClients: Sendable {
    let channel: Channel
    let echo: EchoClient
    let unreliable: UnreliableEchoClient
    let compressed: CompressedEchoClient
    let live: LiveBenchClient

    init(_ channel: Channel) {
        self.channel = channel
        echo = EchoClient(channel)
        unreliable = UnreliableEchoClient(channel)
        compressed = CompressedEchoClient(channel)
        live = LiveBenchClient(channel)
    }
}

/// What a worker needs of a bidirectional Echo call, so that tests can stand in for one.
protocol BenchBidi: Sendable {
    func send(_ request: EchoRequest) async throws
    /// The next response, or `nil` after the final OK status.
    func receive() async throws -> EchoResponse?
    func closeSend() async
    func cancel()
}

extension BidiStreamingCall: BenchBidi where Request == EchoRequest, Response == EchoResponse {}

/// What a worker needs of a server-streaming call, so that tests can stand in for one.
protocol BenchResponses<Response>: Sendable {
    associatedtype Response
    /// The next response, or `nil` after the final OK status.
    func receive() async throws -> Response?
    func cancel()
}

extension ServerStreamingCall: BenchResponses {}

/// One worker's part of a cell.
protocol BenchWorkload {
    /// Runs until the end of the window [start, end), or until the task is cancelled, tallying in
    /// `result`.
    func work(into result: inout WorkerResult, start: Double, end: Double) async
}

// MARK: Operations back to back

/// When each message of a worker's running operation moved: a stream's response when it was
/// received, a request when it was sent. An operation that carries one message, or learns how many
/// it delivered only when it ends, notes none, and its messages move when it finishes.
struct Moments {
    let now: @Sendable () -> Double
    var times: [Double] = []

    mutating func moved() {
        times.append(now())
    }
}

/// One kind of operation, which an ``OperationLoop`` runs back to back.
protocol BenchOperation: AnyObject {
    /// Performs one operation and returns the messages it carried, noting in `moments` when each
    /// moved if it carried them one by one.
    func run(_ moments: inout Moments) async throws -> Int
    /// The messages the last operation lost, for the unreliable scenarios; `nil` for the others.
    var lost: Int? { get }
    /// Releases what the operation keeps across runs.
    func close()
}

extension BenchOperation {
    var lost: Int? { nil }
    func close() {}
}

/// Runs its operation back to back until the end of the window. An operation counts when it
/// finishes inside the window, whenever it started; the messages of one that succeeds count when
/// they moved inside it, whenever it finished.
struct OperationLoop: BenchWorkload {
    let operation: any BenchOperation
    let clock: BenchClock

    func work(into result: inout WorkerResult, start: Double, end: Double) async {
        var moments = Moments(now: clock.now)
        defer { operation.close() }
        while !Task.isCancelled {
            let began = clock.now()
            if began >= end { return }
            moments.times.removeAll(keepingCapacity: true)
            let messages: Int
            do {
                messages = try await operation.run(&moments)
            } catch {
                if Task.isCancelled { return }
                let now = clock.now()
                if start <= now && now < end { result.errors += 1 }
                await clock.sleep(errorBackoff)
                continue
            }
            let finished = clock.now()
            let inWindow = start <= finished && finished < end
            if inWindow {
                result.latencies.append(finished - began)
                result.lost += operation.lost ?? 0
            }
            if !moments.times.isEmpty {
                result.count(moments.times, start, end)
            } else if inWindow {
                result.messages += messages
                result.timeline?.add(finished, messages)
            }
        }
    }
}

func checkSize(_ message: String, _ got: String) throws(BenchError) {
    guard got.utf8.count == message.utf8.count else {
        throw BenchError(description: "response has \(got.utf8.count) bytes, want \(message.utf8.count)")
    }
}

/// One unary call of a message from the payload, whose echo must be as long.
final class UnaryOperation: BenchOperation {
    let call: (String) async throws -> String
    var payload: any BenchPayload

    init(payload: any BenchPayload, call: @escaping (String) async throws -> String) {
        self.payload = payload
        self.call = call
    }

    func run(_ moments: inout Moments) async throws -> Int {
        let message = payload.next()
        try checkSize(message, try await call(message))
        return 1
    }
}

/// One server-streaming call asking for `count` echoes, reading every one.
final class ServerStreamOperation: BenchOperation {
    let echo: EchoClient
    let options: CallOptions
    var payload: any BenchPayload
    let count: Int

    init(echo: EchoClient, options: CallOptions, payload: any BenchPayload, count: Int) {
        self.echo = echo
        self.options = options
        self.payload = payload
        self.count = count
    }

    func run(_ moments: inout Moments) async throws -> Int {
        let message = payload.next()
        let call = echo.serverStream(request(message, count: UInt32(count)), options: options)
        var received = 0
        while let response = try await call.receive() {
            try checkSize(message, response.message)
            received += 1
            moments.moved()
        }
        guard received == count else { throw BenchError(description: "received \(received) responses, want \(count)") }
        return received
    }
}

/// One client-streaming call of `count` requests, whose response covers them all.
final class ClientStreamOperation<Request: SwiftProtobuf.Message>: BenchOperation {
    let start: () -> ClientStreamingCall<Request, EchoResponse>
    let request: (String) -> Request
    var payload: any BenchPayload
    let count: Int

    init(
        payload: any BenchPayload, count: Int, request: @escaping (String) -> Request,
        start: @escaping () -> ClientStreamingCall<Request, EchoResponse>
    ) {
        self.start = start
        self.request = request
        self.payload = payload
        self.count = count
    }

    func run(_ moments: inout Moments) async throws -> Int {
        let call = start()
        var sent = 0
        for _ in 0..<count {
            let message = payload.next()
            sent += message.utf8.count
            try await call.send(request(message))
            moments.moved()
        }
        let response = try await call.closeAndReceive()
        guard response.index == count, response.message.utf8.count == sent else {
            throw BenchError(
                description:
                    "response covers \(response.index) messages and \(response.message.utf8.count) bytes, want \(count) and \(sent)"
            )
        }
        return count
    }
}

/// One round trip on a stream kept open across operations, opened again after a failure.
final class BidiOperation: BenchOperation {
    let start: () -> any BenchBidi
    var payload: any BenchPayload
    private var call: (any BenchBidi)?

    init(payload: any BenchPayload, start: @escaping () -> any BenchBidi) {
        self.start = start
        self.payload = payload
    }

    func run(_ moments: inout Moments) async throws -> Int {
        let call = self.call ?? start()
        self.call = call
        let message = payload.next()
        do {
            try await call.send(request(message))
            guard let response = try await call.receive() else {
                throw BenchError(description: "the stream ended before the echo")
            }
            try checkSize(message, response.message)
        } catch {
            close()
            throw error
        }
        return 1
    }

    func close() {
        call?.cancel()
        call = nil
    }
}

/// Asks for `count` responses, which may travel as datagrams, and reads those that arrive until
/// the status.
final class UnreliableServerStreamOperation: BenchOperation {
    let client: UnreliableEchoClient
    let options: CallOptions
    let message: String
    let count: Int
    private(set) var lost: Int? = 0

    init(client: UnreliableEchoClient, options: CallOptions, message: String, count: Int) {
        self.client = client
        self.options = options
        self.message = message
        self.count = count
    }

    func run(_ moments: inout Moments) async throws -> Int {
        let call = client.bidi(options: options)
        try await call.send(request(message, count: UInt32(count)))
        await call.closeSend()
        var received = 0
        while let response = try await call.receive() {
            try checkSize(message, response.message)
            received += 1
            moments.moved()
        }
        guard received <= count else {
            throw BenchError(description: "received \(received) responses, want at most \(count)")
        }
        lost = count - received
        return received
    }
}

/// Sends `count` requests that ask for no response, which may travel as datagrams, and reads from
/// the status how many the server received.
final class UnreliableClientStreamOperation: BenchOperation {
    let client: UnreliableEchoClient
    let options: CallOptions
    let request: EchoRequest
    let count: Int
    private(set) var lost: Int? = 0

    init(client: UnreliableEchoClient, options: CallOptions, message: String, count: Int) {
        self.client = client
        self.options = options
        self.request = TrevRPCInterop.request(message)
        self.count = count
    }

    func run(_ moments: inout Moments) async throws -> Int {
        let call = client.bidi(options: options)
        for _ in 0..<count {
            try await call.send(request)
        }
        await call.closeSend()
        if try await call.receive() != nil {
            throw BenchError(description: "a response to requests that ask for none")
        }
        let received = try metadataCount(try await call.status().metadata, receivedKey)
        guard received <= count else {
            throw BenchError(description: "server received \(received) requests, want at most \(count)")
        }
        lost = count - received
        return received
    }
}

// MARK: Paced

/// What a paced worker's stream sent and received, which its sender and its receiver share.
final class PacedLog: Sendable {
    struct State {
        /// When each message was sent, NaN until it was.
        var sent: [Double]
        /// Each message's round trip, NaN until its first echo arrived.
        var rtts: [Double]
        var timeline: Timeline?
        /// Whether the current stream's receiver has ended.
        var receiverDone = false
    }

    let state: Mutex<State>

    init(total: Int, timeline: Timeline?) {
        state = Mutex(
            State(
                sent: Array(repeating: .nan, count: total), rtts: Array(repeating: .nan, count: total),
                timeline: timeline))
    }

    /// Records the echo of `message` arriving at `arrived`.
    func echoed(_ message: String, at arrived: Double) throws(BenchError) {
        try state.withLock { state throws(BenchError) in
            guard let sequence = pacedSequence(message), sequence < state.sent.count else {
                throw BenchError(description: "echo \(message.prefix(20).debugDescription) carries no number")
            }
            let sent = state.sent[sequence]
            guard !sent.isNaN else { throw BenchError(description: "echo of message \(sequence), which was not sent") }
            if state.rtts[sequence].isNaN {
                let rtt = arrived - sent
                state.rtts[sequence] = rtt
                if rtt <= pacedDeadline {
                    state.timeline?.add(arrived)
                }
            }
        }
    }
}

/// Keeps one Bidi stream open and sends a request asking for one echo every `interval`, reading
/// the echoes as they arrive. Each message scheduled inside the window is one operation: delivered,
/// with the time from its send to its echo, if the echo arrives within `pacedDeadline` of the
/// send, and lost otherwise.
struct PacedWorkload: BenchWorkload {
    let start: @Sendable () -> any BenchBidi
    let payload: any BenchPayload
    let interval: Double
    let clock: BenchClock

    func work(into result: inout WorkerResult, start: Double, end: Double) async {
        let base = clock.now()
        // Sending goes on past the window, so the echoes of its last messages arrive under the same
        // load.
        let total = Int((end + pacedDeadline - base) / interval) + 1
        let log = PacedLog(total: total, timeline: result.timeline)
        var payload = self.payload
        var next = 0
        while next < total && !Task.isCancelled {
            do {
                try await stream(log, base: base, next: &next, payload: &payload)
                break
            } catch {
                if Task.isCancelled { break }
                let now = clock.now()
                if start <= now && now <= end { result.errors += 1 }
                await clock.sleep(errorBackoff)
                // The messages whose time passed while the stream was down are lost, not sent late.
                next = max(next, Int((clock.now() - base) / interval) + 1)
            }
        }
        // Also when the run cancels a stream that outlives the grace period: the echoes that came
        // back in time still count, and the rest are lost.
        let (rtts, timeline) = log.state.withLock { ($0.rtts, $0.timeline) }
        for (index, rtt) in rtts.enumerated() {
            let scheduled = base + Double(index) * interval
            guard start <= scheduled && scheduled < end else { continue }
            if !rtt.isNaN && rtt <= pacedDeadline {
                result.latencies.append(rtt)
                result.messages += 1
            } else {
                result.lost += 1
            }
        }
        result.timeline = timeline
    }

    private func stream(_ log: PacedLog, base: Double, next: inout Int, payload: inout any BenchPayload) async throws {
        let call = start()
        defer { call.cancel() }
        let clock = clock
        let total = log.state.withLock { state in
            state.receiverDone = false
            return state.sent.count
        }
        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                defer { log.state.withLock { $0.receiverDone = true } }
                while let response = try await call.receive() {
                    try log.echoed(response.message, at: clock.now())
                }
            }
            while next < total {
                let delay = base + Double(next) * interval - clock.now()
                if delay > 0 { await clock.sleep(delay) }
                try Task.checkCancellation()
                if log.state.withLock({ $0.receiverDone }) { break }
                let message = request(pacedMessage(next, payload.next()), count: 1)
                let sequence = next
                log.state.withLock { $0.sent[sequence] = clock.now() }
                next += 1
                try await call.send(message)
            }
            if !log.state.withLock({ $0.receiverDone }) {
                await call.closeSend()
            }
            try await group.next()
        }
    }
}

// MARK: Bursts

/// Keeps one Bidi stream open and asks for a burst of `count` echoes with one request, reads them,
/// then leaves the stream idle for `pause` before the next request. Each burst is one operation,
/// from its request to its last echo, counted when it finishes inside the window; its echoes count
/// in msgs when they arrive there, and each has a latency from the request to its arrival. Only the
/// time in bursts counts towards msgs_per_sec. A failed burst counts one error, and the worker opens
/// a new stream.
struct BurstWorkload: BenchWorkload {
    let start: () -> any BenchBidi
    let payload: any BenchPayload
    let count: Int
    let pause: Double
    let clock: BenchClock

    func work(into result: inout WorkerResult, start: Double, end: Double) async {
        var moments = Moments(now: clock.now)
        var payload = self.payload
        var call: (any BenchBidi)?
        defer { call?.cancel() }
        // The requests sent on the current stream, which number the index of their echoes.
        var sent: UInt32 = 0
        var first = true
        while !Task.isCancelled {
            // A pause that would outlast the window ends with it, and so does the worker.
            var over = false
            if !first {
                let now = clock.now()
                over = now + pause >= end
                await clock.sleep(max(min(pause, end - now), 0))
            }
            first = false
            // The stream is opened before the burst begins.
            let stream = call ?? self.start()
            if call == nil { sent = 0 }
            call = stream
            let began = clock.now()
            if over || began >= end || Task.isCancelled { return }
            moments.times.removeAll(keepingCapacity: true)
            var failed = false
            do {
                try await burst(stream, index: sent, message: payload.next(), &moments)
            } catch {
                failed = true
            }
            sent &+= 1
            let finished = clock.now()
            let inWindow = start <= finished && finished < end
            if failed {
                stream.cancel()
                call = nil
                if Task.isCancelled { return }
                if inWindow { result.errors += 1 }
                await clock.sleep(errorBackoff)
                continue
            }
            result.count(moments.times, start, end)
            result.busy += overlap(began, finished, start, end)
            if inWindow {
                result.operations += 1
                result.latencies.append(contentsOf: moments.times.lazy.map { $0 - began })
            }
        }
    }

    /// Sends the request of burst number `index` and reads its `count` echoes, noting when each
    /// arrived.
    private func burst(
        _ call: any BenchBidi, index: UInt32, message: String, _ moments: inout Moments
    ) async throws {
        try await call.send(request(message, count: UInt32(count)))
        for _ in 0..<count {
            guard let response = try await call.receive() else {
                throw BenchError(description: "the stream ended inside a burst")
            }
            guard response.message.utf8.count == message.utf8.count, response.index == index else {
                throw BenchError(
                    description:
                        "echo of request \(response.index) has \(response.message.utf8.count) bytes, want request \(index) and \(message.utf8.count) bytes"
                )
            }
            moments.moved()
        }
    }
}

// MARK: Live frames

/// Makes one call for the whole run, from the start of the warmup until `liveDrain` after the end
/// of the window, and records when each frame arrives, by the wall clock, and when it was due. A
/// call that fails counts one error, and the worker makes another. The staleness is computed after
/// the run, from the recorded arrivals, so that nothing but the receiving runs during it.
struct LiveWorkload: BenchWorkload {
    let start: @Sendable (LiveRequest) -> any BenchResponses<Frame>
    let request: LiveRequest
    let rate: Double
    let clock: BenchClock
    var wall: @Sendable () -> Int64 = wallMicros

    func work(into result: inout WorkerResult, start: Double, end: Double) async {
        // The window on the wall clock, from two readings of the clocks taken together.
        let now = clock.now()
        let startMicros = wall() + Int64(((start - now) * 1e6).rounded())
        let endMicros = startMicros + Int64(((end - start) * 1e6).rounded())
        var calls: [LiveCall] = []
        while clock.now() < end && !Task.isCancelled {
            var call = LiveCall(began: wall())
            let failure = await self.call(&call, end: end)
            call.ended = wall()
            calls.append(call)
            if failure != nil {
                if Task.isCancelled { break }
                let now = clock.now()
                if start <= now && now <= end { result.errors += 1 }
                await clock.sleep(errorBackoff)
            }
        }
        // Also when the run cancels a call that outlives the grace period: what arrived counts.
        let measured = measureLive(calls, rate: rate, gop: request.gop, startMicros, endMicros)
        result.latencies.append(contentsOf: measured.samples.lazy.map { Double($0) / 1e6 })
        result.messages += measured.arrived.count
        result.lost += measured.lost
        result.keyframes.append(contentsOf: measured.keyframes.lazy.map { Double($0) / 1e6 })
        result.keyframesLost += measured.keyframesLost
        for arrived in measured.arrived {
            result.timeline?.add(start + Double(arrived - startMicros) / 1e6)
        }
    }

    private enum Outcome: Sendable {
        case received([Arrival], any Error)
        case deadline
    }

    /// Receives the frames of one call into `call` until `liveDrain` after the window ends, when it
    /// cancels the call, or the call fails; returns why it failed, or `nil`.
    private func call(_ call: inout LiveCall, end: Double) async -> (any Error)? {
        let stream = start(request)
        defer { stream.cancel() }
        let (clock, wall, request) = (clock, wall, request)
        return await withTaskGroup(of: Outcome.self) { group in
            group.addTask {
                var arrivals: [Arrival] = []
                do {
                    while let frame = try await stream.receive() {
                        let arrived = wall()
                        let size = liveFrameSize(request, frame.index)
                        guard frame.payload.count == size else {
                            return .received(
                                arrivals,
                                BenchError(
                                    description: "frame \(frame.index) has \(frame.payload.count) bytes, want \(size)"))
                        }
                        arrivals.append(Arrival(arrived: arrived, due: frame.dueUnixUs, index: frame.index))
                    }
                    return .received(
                        arrivals,
                        BenchError(description: "the call ended; the server sends frames until it is cancelled"))
                } catch {
                    return .received(arrivals, error)
                }
            }
            group.addTask {
                await clock.sleep(max(end + liveDrain - clock.now(), 0))
                return .deadline
            }
            var failure: (any Error)?
            var deadline = false
            while let outcome = await group.next() {
                switch outcome {
                case .deadline:
                    deadline = true
                    group.cancelAll()
                    stream.cancel()
                case .received(let arrivals, let error):
                    call.arrivals = arrivals
                    if !deadline { failure = error }
                    group.cancelAll()
                }
            }
            return Task.isCancelled ? CancellationError() : failure
        }
    }
}

// MARK: Bulk calls

/// The responses the bulk calls received, which the result reports as bulk_msgs, so that a run
/// whose bulk call never moved fails instead of passing for paced.
final class BulkCount: Sendable {
    private let count = Atomic<Int>(0)

    var responses: Int { count.load(ordering: .relaxed) }

    func add() {
        count.add(1, ordering: .relaxed)
    }
}

/// The request of the bulk call.
let bulkRequest = request(String(repeating: "b", count: bulkMessageSize), count: bulkMessages)

/// Keeps one bulk call running, from `start`, until cancelled, reading its responses as fast as they
/// arrive and counting them in `count`, and starts another whenever one ends or fails.
func runBulk(_ start: () -> any BenchResponses<EchoResponse>, count: BulkCount, clock: BenchClock) async {
    while !Task.isCancelled {
        let call = start()
        let failed: Bool
        do {
            while try await call.receive() != nil {
                count.add()
            }
            failed = false
        } catch {
            failed = true
        }
        call.cancel()
        if failed { await clock.sleep(errorBackoff) }
    }
}

// MARK: Scenarios

/// The fields every ValidationBench request type has.
protocol BenchRequestFields: SwiftProtobuf.Message {
    var requestID: String { get set }
    var email: String { get set }
    var region: String { get set }
    var quantity: UInt32 { get set }
    var tags: [String] { get set }
    var startMs: Int64 { get set }
    var endMs: Int64 { get set }
    var message: String { get set }
}

extension BenchRequest: BenchRequestFields {}
extension Trevrpc_Interop_V1_StandardBenchRequest: BenchRequestFields {}
extension Trevrpc_Interop_V1_CelBenchRequest: BenchRequestFields {}

/// The request the validation scenarios send, of `type`: values that keep every rule of
/// StandardBenchRequest and CelBenchRequest, as the other clients send, around the payload.
func benchRequest<Request: BenchRequestFields>(_ type: Request.Type, _ message: String) -> Request {
    var request = Request()
    request.requestID = "0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20"
    request.email = "alice@example.com"
    request.region = "eu-west-1"
    request.quantity = 3
    request.tags = ["checkout", "mobile", "beta"]
    request.startMs = 1_790_000_000_000
    request.endMs = 1_790_000_060_000
    request.message = message
    return request
}

/// A ValidationBench method, sent requests of `type`: every request type of the service has
/// BenchRequest's encoding, so that only the checks differ between them. It carries the service's
/// descriptors, which a validating channel reads the rules of `type` from.
func validationMethod<Request: BenchRequestFields>(_ type: Request.Type, _ name: String, _ kind: MethodKind)
    -> MethodDescriptor<Request, EchoResponse>
{
    MethodDescriptor(
        path: "/trevrpc.interop.v1.ValidationBench/\(name)", kind: kind,
        descriptorSet: Trevrpc_Interop_V1_ValidationBench.unary.descriptorSet)
}

/// What a worker of a validation scenario does: send BenchRequests on the method of the rule set,
/// or with `--client-validation on`, the rule set's own type, which the channel checks against its
/// rules before sending it.
func validationOperation(
    _ config: BenchConfig, _ channel: Channel, options: CallOptions, payload: any BenchPayload
) -> any BenchOperation {
    guard config.clientValidation == "on" else {
        return validationOperation(BenchRequest.self, config, channel, options: options, payload: payload)
    }
    switch config.validation {
    case "standard":
        return validationOperation(
            Trevrpc_Interop_V1_StandardBenchRequest.self, config, channel, options: options, payload: payload)
    case "cel":
        return validationOperation(
            Trevrpc_Interop_V1_CelBenchRequest.self, config, channel, options: options, payload: payload)
    default:
        return validationOperation(BenchRequest.self, config, channel, options: options, payload: payload)
    }
}

func validationOperation<Request: BenchRequestFields>(
    _ type: Request.Type, _ config: BenchConfig, _ channel: Channel, options: CallOptions, payload: any BenchPayload
) -> any BenchOperation {
    let methods = benchValidations[config.validation]!
    if config.scenario == "validation-unary" {
        let method = validationMethod(type, methods.unary, .unary)
        return UnaryOperation(payload: payload) { message in
            try await channel.unary(method, benchRequest(type, message), options: options).message
        }
    }
    let method = validationMethod(type, methods.clientStream, .clientStreaming)
    return ClientStreamOperation(payload: payload, count: config.messages, request: { benchRequest(type, $0) }) {
        channel.clientStream(method, options: options)
    }
}

/// The options every call of `config` carries: the bench-pad entry, unless it is connection
/// metadata.
func callOptions(_ config: BenchConfig) -> CallOptions {
    guard config.metadataSize > 0 && config.metadataScope == "call" else { return CallOptions() }
    return CallOptions(metadata: Metadata(strings: [padKey: String(repeating: "x", count: config.metadataSize)]))
}

/// The request metadata key of --metadata-size.
let padKey = "bench-pad"

/// What one worker of `config` does on `clients`.
func workload(
    _ config: BenchConfig, _ clients: BenchClients, payload: any BenchPayload, clock: BenchClock
) -> any BenchWorkload {
    let options = callOptions(config)
    let compressed = config.streamCompressed
    let operation: any BenchOperation
    switch config.scenario {
    case "unary":
        let (echo, plain) = (clients.compressed, clients.echo)
        operation = UnaryOperation(payload: payload) { message in
            compressed
                ? try await echo.unary(request(message), options: options).message
                : try await plain.unary(request(message), options: options).message
        }
    case "server-stream":
        operation = ServerStreamOperation(
            echo: clients.echo, options: options, payload: payload, count: config.messages)
    case "client-stream":
        let (echo, plain) = (clients.compressed, clients.echo)
        operation = ClientStreamOperation(
            payload: payload, count: config.messages, request: { request($0) },
            start: { compressed ? echo.clientStream(options: options) : plain.clientStream(options: options) })
    case "bidi":
        let (echo, plain) = (clients.compressed, clients.echo)
        operation = BidiOperation(payload: payload) {
            compressed ? echo.bidi(options: options) : plain.bidi(options: options)
        }
    case "unreliable-server-stream":
        var payload = payload
        operation = UnreliableServerStreamOperation(
            client: clients.unreliable, options: options, message: payload.next(), count: config.messages)
    case "unreliable-client-stream":
        var payload = payload
        operation = UnreliableClientStreamOperation(
            client: clients.unreliable, options: options, message: payload.next(), count: config.messages)
    case "paced", "unreliable-paced", "paced-bulk", "paced-background":
        let (unreliable, echo) = (clients.unreliable, clients.echo)
        let datagrams = config.scenario == "unreliable-paced"
        return PacedWorkload(
            start: { datagrams ? unreliable.bidi(options: options) : echo.bidi(options: options) },
            payload: payload, interval: 1 / config.rate, clock: clock)
    case "burst-stream":
        let echo = clients.echo
        return BurstWorkload(
            start: { echo.bidi(options: options) }, payload: payload, count: config.messages, pause: config.pause,
            clock: clock)
    case "validation-unary", "validation-client-stream":
        operation = validationOperation(config, clients.channel, options: options, payload: payload)
    case "live", "live-droppable", "live-video", "live-video-layers", "live-video-urgent":
        let live = clients.live
        let droppable = config.scenario != "live"
        return LiveWorkload(
            start: {
                droppable ? live.droppableFrames($0, options: options) : live.frames($0, options: options)
            }, request: config.liveRequest, rate: config.rate, clock: clock)
    default:
        preconditionFailure("unknown scenario \(config.scenario)")
    }
    return OperationLoop(operation: operation, clock: clock)
}
