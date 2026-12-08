// A transport whose server side a test scripts: it reads what the client wrote and answers frame by
// frame, and sees the client's resets and stops.

import Synchronization
import TrevRPC

/// One fake connection; each stream the client opens goes to `accept()`.
final class FakeConnection: ClientConnection {
    private struct State {
        var open = true
        var refusedStreams = 0
        var streams: [FakeStream] = []
        var pending: [FakeStream] = []
        var acceptor: CheckedContinuation<FakeStream, Never>?
        var closeWaiters: [CheckedContinuation<Void, Never>] = []
    }

    private let state = Mutex(State())
    /// The connection's datagrams and unidirectional streams; none by default, as over QMux.
    let flows: FakeFlows?
    /// The load the connection reports, which lets a channel spread calls over several; none by
    /// default, which keeps one connection.
    private let reportedLoad: ConnectionLoad?

    init(flows: FakeFlows? = nil, load: ConnectionLoad? = nil) {
        self.flows = flows
        reportedLoad = load
    }

    func load() -> ConnectionLoad? { reportedLoad }

    var kind: TransportKind { .quic }
    var isOpen: Bool { state.withLock { $0.open } }
    var flowTransport: (any FlowTransport)? { flows }

    func openStream(priority: Priority?) async throws -> any ClientStream {
        let stream = FakeStream(priority: priority)
        let acceptor = try state.withLock { state throws(RPCError) -> CheckedContinuation<FakeStream, Never>? in
            guard state.open else { throw RPCError(.unavailable, "connection closed") }
            if state.refusedStreams > 0 {
                state.refusedStreams -= 1
                throw RPCError(.unavailable, "no stream")
            }
            state.streams.append(stream)
            if let acceptor = state.acceptor {
                state.acceptor = nil
                return acceptor
            }
            state.pending.append(stream)
            return nil
        }
        acceptor?.resume(returning: stream)
        return stream
    }

    /// The next stream the client opened.
    func accept() async -> FakeStream {
        await withCheckedContinuation { continuation in
            let ready = state.withLock { state -> FakeStream? in
                if !state.pending.isEmpty { return state.pending.removeFirst() }
                state.acceptor = continuation
                return nil
            }
            if let ready { continuation.resume(returning: ready) }
        }
    }

    /// Closes the connection: its streams fail as a QUIC stack's do when the connection ends.
    func close() {
        drop("connection closed")
        let waiters = state.withLock { state in
            defer { state.closeWaiters = [] }
            return state.closeWaiters
        }
        for waiter in waiters { waiter.resume() }
    }

    /// Waits until the connection was closed.
    func waitClosed() async {
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            let closed = state.withLock { state -> Bool in
                if !state.open { return true }
                state.closeWaiters.append(continuation)
                return false
            }
            if closed { continuation.resume() }
        }
    }

    /// Ends the connection under its streams, as a network failure or the server going away does.
    func drop(_ reason: String) {
        let streams = state.withLock { state in
            state.open = false
            return state.streams
        }
        for stream in streams { stream.failConnection(reason) }
        flows?.drop(reason)
    }

    /// Makes the next `openStream` fail while the connection stays open, as a transient refusal
    /// would.
    func refuseNextStream() {
        state.withLock { $0.refusedStreams += 1 }
    }
}

/// Hands out `connections` in order, one per dial; with none left, a dial waits until cancelled.
final class FakeDialer: Dialer {
    private let connections: Mutex<[FakeConnection]>
    private let count = Atomic(0)

    init(_ connections: [FakeConnection]) {
        self.connections = Mutex(connections)
    }

    convenience init(connection: FakeConnection) {
        self.init([connection])
    }

    var dials: Int { count.load(ordering: .acquiring) }

    func connect(to target: DialTarget) async throws -> any ClientConnection {
        count.add(1, ordering: .acquiringAndReleasing)
        if let connection = connections.withLock({ $0.isEmpty ? nil : $0.removeFirst() }) {
            return connection
        }
        try await Task.sleep(for: .seconds(3600))
        throw RPCError(.unavailable, "no connection")
    }
}

/// One fake stream: the client's half is `ClientStream`, the server's the methods below.
final class FakeStream: ClientStream {
    private struct State {
        // Client to server.
        var written: [UInt8] = []
        var clientFIN = false
        var clientReset: UInt64?
        var clientStopped: UInt64?
        var closed = false
        // Server to client.
        var toClient: [UInt8] = []
        /// When each part of `toClient` arrived, as a transport that stamps its reads reports it.
        var stamps: [ArrivedRead] = []
        /// Whether the client asked for its reads to be stamped, and how many timed reads it made.
        var recordsArrivals = false
        var timedReads = 0
        var serverFIN = false
        var serverReset: UInt64?
        var serverStopped: UInt64?
        var connectionFailure: String?
        var writesHeld = false
        var heldWriters = 0
        var refusedWrites = 0
        var priority: Priority?
        var waiters: [CheckedContinuation<Void, Never>] = []
    }

    private let state: Mutex<State>

    /// A stream the client opened for a call of `priority`.
    init(priority: Priority? = nil) {
        state = Mutex(State(priority: priority))
    }

    private func changed(_ body: (inout State) -> Void) {
        let waiters = state.withLock { state in
            body(&state)
            defer { state.waiters = [] }
            return state.waiters
        }
        for waiter in waiters { waiter.resume() }
    }

    private func wait<T>(_ ready: (inout State) -> T?) async -> T {
        while true {
            var result: T?
            await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                let now = state.withLock { state -> Bool in
                    result = ready(&state)
                    if result != nil { return true }
                    state.waiters.append(continuation)
                    return false
                }
                if now { continuation.resume() }
            }
            if let result { return result }
        }
    }

    // MARK: ClientStream

    func write(_ data: [UInt8], end: Bool) async throws {
        var counted = false
        let failure: StreamError? = await wait { state -> StreamError?? in
            if let code = state.serverStopped {
                state.refusedWrites += 1
                if counted { state.heldWriters -= 1 }
                return .some(.stopped(code: code))
            }
            if let reason = state.connectionFailure {
                if counted { state.heldWriters -= 1 }
                return .some(.connectionClosed(reason))
            }
            if state.clientReset != nil {
                // As a QUIC stack fails a write that waits when the send side is reset.
                if counted { state.heldWriters -= 1 }
                return .some(.connectionClosed("the send side was reset"))
            }
            if state.writesHeld {
                if !counted { state.heldWriters += 1 }
                counted = true
                return nil
            }
            if counted { state.heldWriters -= 1 }
            return .some(nil)
        }
        if let failure { throw failure }
        changed { state in
            state.written.append(contentsOf: data)
            if end { state.clientFIN = true }
        }
    }

    func read() async throws -> [UInt8]? {
        try await receive()?.bytes
    }

    func recordArrivals() {
        changed { $0.recordsArrivals = true }
    }

    /// What the server sent since the last read, stamped as ``sendRaw(_:end:at:)`` scripted it.
    func readTimed() async throws -> TimedBytes? {
        changed { $0.timedReads += 1 }
        return try await receive()
    }

    private func receive() async throws -> TimedBytes? {
        let result: Result<TimedBytes?, StreamError> = await wait { state in
            if !state.toClient.isEmpty {
                defer {
                    state.toClient = []
                    state.stamps = []
                }
                return .success(TimedBytes(bytes: state.toClient, reads: state.stamps))
            }
            if let code = state.serverReset { return .failure(.reset(code: code)) }
            if state.serverFIN { return .success(nil) }
            if let reason = state.connectionFailure { return .failure(.connectionClosed(reason)) }
            return nil
        }
        return try result.get()
    }

    func resetSend(code: UInt64) {
        changed { if !$0.clientFIN && $0.clientReset == nil { $0.clientReset = code } }
    }

    func stopReceiving(code: UInt64) {
        changed { if $0.clientStopped == nil { $0.clientStopped = code } }
    }

    func close() {
        changed { $0.closed = true }
    }

    func prioritize(_ priority: Priority) {
        changed { $0.priority = priority }
    }

    // MARK: The server's side

    func failConnection(_ reason: String) {
        changed { $0.connectionFailure = reason }
    }

    /// Makes the client's writes wait, as a transport out of flow-control credit would, until
    /// `releaseWrites`.
    func holdWrites() {
        changed { $0.writesHeld = true }
    }

    func releaseWrites() {
        changed { $0.writesHeld = false }
    }

    /// How many of the client's writes wait for `releaseWrites`.
    var heldWriters: Int { state.withLock { $0.heldWriters } }

    /// How many of the client's writes failed because the server stopped the stream.
    var refusedWrites: Int { state.withLock { $0.refusedWrites } }

    /// The bytes sent to the client that it has not read.
    var unread: Int { state.withLock { $0.toClient.count } }

    /// The next frame the client wrote, or `nil` once it ended its send side and every frame was
    /// read.
    func receiveFrame() async -> (type: UInt64, payload: [UInt8])? {
        await wait { state -> (UInt64, [UInt8])?? in
            if let (type, afterType) = Varint.decode(state.written, at: 0),
                let (length, afterLength) = Varint.decode(state.written, at: afterType),
                state.written.count >= afterLength + Int(length)
            {
                let payload = Array(state.written[afterLength..<afterLength + Int(length)])
                state.written.removeFirst(afterLength + Int(length))
                return .some((type, payload))
            }
            if state.clientFIN || state.clientReset != nil { return .some(nil) }
            return nil
        }
    }

    func send(_ type: UInt64, _ payload: [UInt8] = [], end: Bool = false, at: ContinuousClock.Instant? = nil) {
        var frame: [UInt8] = []
        Varint.append(type, to: &frame)
        Varint.append(UInt64(payload.count), to: &frame)
        frame.append(contentsOf: payload)
        sendRaw(frame, end: end, at: at)
    }

    /// Sends `bytes` to the client, which a timed read reports as one read that returned `at`, now
    /// by default.
    func sendRaw(_ bytes: [UInt8], end: Bool = false, at: ContinuousClock.Instant? = nil) {
        let stamp = ArrivedRead(size: bytes.count, at: at ?? .now)
        changed { state in
            state.toClient.append(contentsOf: bytes)
            if !bytes.isEmpty { state.stamps.append(stamp) }
            if end { state.serverFIN = true }
        }
    }

    func reset(_ code: UInt64) {
        changed { $0.serverReset = code }
    }

    func stop(_ code: UInt64) {
        changed { $0.serverStopped = code }
    }

    /// Everything the client wrote, once it ended its send side, or `nil` once it reset it.
    func receiveAll() async -> [UInt8]? {
        await wait { state -> [UInt8]?? in
            if state.clientReset != nil { return .some(nil) }
            return state.clientFIN ? .some(state.written) : nil
        }
    }

    /// Waits until the client reset its send side, and returns the code.
    func clientResetCode() async -> UInt64 {
        await wait { $0.clientReset }
    }

    /// Waits until the client stopped its receive side, and returns the code.
    func clientStopCode() async -> UInt64 {
        await wait { $0.clientStopped }
    }

    /// Waits until the client released the stream.
    func waitClosed() async {
        _ = await wait { $0.closed ? true : nil }
    }

    var clientReset: UInt64? { state.withLock { $0.clientReset } }
    var clientStopped: UInt64? { state.withLock { $0.clientStopped } }
    /// The priority the client's data goes by: the call's when it opened the stream, or the last
    /// it gave since.
    var priority: Priority? { state.withLock { $0.priority } }
    var clientFIN: Bool { state.withLock { $0.clientFIN } }
    /// Whether the client asked for its reads to be stamped.
    var recordsArrivals: Bool { state.withLock { $0.recordsArrivals } }
    /// How many timed reads the client made.
    var timedReads: Int { state.withLock { $0.timedReads } }
}
