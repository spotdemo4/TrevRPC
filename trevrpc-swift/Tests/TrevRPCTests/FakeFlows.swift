// Datagrams and unidirectional streams for the fake transport: the server's side is scripted by the
// test, which sees the client's datagrams and message streams and sends its own.

import Synchronization
import TrevRPC

/// The datagrams and unidirectional streams of a ``FakeConnection``.
final class FakeFlows: FlowTransport {
    private struct State {
        var maxDatagramSize = 1100
        var refuseDatagrams = false
        var datagrams: [[UInt8]] = []
        var receiver: (any FlowReceiver)?
        /// The unidirectional streams the client may still open.
        var credit = Int.max
        /// Whether the client's new streams hold their writes, as streams out of flow control do.
        var holdWrites = false
        var streams: [FakeStream] = []
        /// The priority each of `streams` was opened with.
        var priorities: [Priority?] = []
        /// Opens that wait for credit.
        var waitingOpens = 0
        var accepted = 0
        var closed: String?
        var waiters: [CheckedContinuation<Void, Never>] = []
    }

    private let state = Mutex(State())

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

    // MARK: FlowTransport

    var maxDatagramSize: Int { state.withLock { $0.maxDatagramSize } }

    func sendDatagram(_ datagram: [UInt8]) async -> Bool {
        var sent = false
        changed { state in
            guard !state.refuseDatagrams && state.closed == nil else { return }
            state.datagrams.append(datagram)
            sent = true
        }
        return sent
    }

    func openUnidirectionalStream(priority: Priority?) async throws -> any ClientStream {
        changed { $0.waitingOpens += 1 }
        defer { changed { $0.waitingOpens -= 1 } }
        let opened: Result<FakeStream, any Error> = await withTaskCancellationHandler {
            await wait { state -> Result<FakeStream, any Error>? in
                if let reason = state.closed { return .failure(RPCError(.unavailable, reason)) }
                if Task.isCancelled { return .failure(CancellationError()) }
                guard state.credit > 0 else { return nil }
                state.credit -= 1
                let stream = FakeStream()
                if state.holdWrites { stream.holdWrites() }
                state.streams.append(stream)
                state.priorities.append(priority)
                return .success(stream)
            }
        } onCancel: {
            changed { _ in }
        }
        let stream = try opened.get()
        changed { _ in }
        return stream
    }

    func setReceiver(_ receiver: any FlowReceiver) {
        changed { $0.receiver = receiver }
    }

    // MARK: The server's side

    /// Sets the largest datagram the client may send; `0` as for a server that accepts none.
    func setMaxDatagramSize(_ size: Int) {
        changed { $0.maxDatagramSize = size }
    }

    /// Makes the stack refuse the client's datagrams.
    func refuseDatagrams() {
        changed { $0.refuseDatagrams = true }
    }

    /// Lets the client open `count` more unidirectional streams; with `0` left, it waits.
    func setCredit(_ count: Int) {
        changed { $0.credit = count }
    }

    /// Makes the client's new unidirectional streams hold their writes, or not, from now on.
    func holdNewStreams(_ hold: Bool) {
        changed { $0.holdWrites = hold }
    }

    /// The datagrams the client sent, once it sent `count`.
    func datagrams(count: Int) async -> [[UInt8]] {
        await wait { state in state.datagrams.count >= count ? state.datagrams : nil }
    }

    /// The client's next unidirectional stream.
    func acceptStream() async -> FakeStream {
        await wait { state -> FakeStream? in
            guard state.accepted < state.streams.count else { return nil }
            defer { state.accepted += 1 }
            return state.streams[state.accepted]
        }
    }

    /// How many of the client's opens are in progress, waiting for credit.
    var streamWaiters: Int { state.withLock { $0.waitingOpens } }

    /// How many unidirectional streams the client opened.
    var openedStreams: Int { state.withLock { $0.streams.count } }

    /// The priority the client opened each of its unidirectional streams with, in the order it opened them.
    var openedPriorities: [Priority?] { state.withLock { $0.priorities } }

    /// Sends the client a datagram.
    func sendToClient(_ datagram: [UInt8]) {
        state.withLock { $0.receiver }?.receiveDatagram(datagram)
    }

    /// Opens a unidirectional stream to the client, on which the test sends with ``FakeStream/sendRaw``.
    func openToClient() -> FakeStream {
        let stream = FakeStream()
        state.withLock { $0.receiver }?.receiveStream(stream)
        return stream
    }

    /// Ends the connection.
    func drop(_ reason: String) {
        var receiver: (any FlowReceiver)?
        changed { state in
            state.closed = reason
            receiver = state.receiver
        }
        for stream in state.withLock({ $0.streams }) { stream.failConnection(reason) }
        receiver?.connectionClosed(reason)
    }
}
