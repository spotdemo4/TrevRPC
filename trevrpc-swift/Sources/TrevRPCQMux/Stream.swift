// A QMux stream as a TrevRPC ClientStream: the call's side of a stream whose state the session
// keeps on its event loop.

import NIOCore
import Synchronization
import TrevRPC

/// One bidirectional QMux stream of a call. What arrives waits here until the call reads it, and
/// reading returns it to the server as stream credit.
final class QMuxClientStream: ClientStream, @unchecked Sendable {
    // @unchecked: the state is behind the mutex, and the session is reached on its event loop.

    private struct State {
        var received: [UInt8] = []
        /// Whether the records that bring the stream's data are stamped, for a call that times its
        /// messages.
        var timed = false
        /// The stamps of the records that brought `received`, when they are stamped.
        var reads: [ArrivedRead] = []
        var fin = false
        var failure: StreamError?
        var stopped: UInt64?
        var reader: CheckedContinuation<Void, Never>?
    }

    private let session: QMuxSession
    let id: UInt64
    private let state = Mutex(State())

    init(session: QMuxSession, id: UInt64) {
        self.session = session
        self.id = id
    }

    /// The code the server stopped the send side with, if it did.
    var stoppedCode: UInt64? { state.withLock { $0.stopped } }

    // MARK: From the session, on its event loop

    func received(_ data: [UInt8], fin: Bool) {
        let reader = state.withLock { state in
            state.received.append(contentsOf: data)
            if state.timed && !data.isEmpty {
                state.reads.append(ArrivedRead(size: data.count, at: session.arrivalTime()))
            }
            if fin { state.fin = true }
            return state.reader.take()
        }
        reader?.resume()
    }

    func stopped(code: UInt64) {
        state.withLock { $0.stopped = code }
    }

    /// The stream cannot be read any more: the server reset it, or the connection ended. Data and a
    /// FIN that arrived stay readable.
    func failed(_ error: StreamError) {
        let reader = state.withLock { state in
            if state.failure == nil && !(state.fin && state.received.isEmpty) {
                state.failure = error
            }
            return state.reader.take()
        }
        reader?.resume()
    }

    // MARK: ClientStream

    func write(_ data: [UInt8], end: Bool) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, any Error>) in
            session.eventLoop.execute { [session, id] in
                session.write(id, data, end: end, continuation)
            }
        }
    }

    func read() async throws -> [UInt8]? {
        try await receive()?.bytes
    }

    func recordArrivals() {
        state.withLock { $0.timed = true }
    }

    func readTimed() async throws -> TimedBytes? {
        try await receive()
    }

    /// What arrived since the last read, with the stamps of the records that brought it when they
    /// are stamped, or `nil` at the end.
    private func receive() async throws -> TimedBytes? {
        while true {
            enum Next {
                case data(TimedBytes)
                case end
                case failure(StreamError)
                case wait
            }
            let next = state.withLock { state -> Next in
                if !state.received.isEmpty {
                    defer {
                        state.received = []
                        if state.timed { state.reads = [] }
                    }
                    return .data(TimedBytes(bytes: state.received, reads: state.reads))
                }
                if state.fin { return .end }
                if let failure = state.failure { return .failure(failure) }
                return .wait
            }
            switch next {
            case .data(let data):
                session.eventLoop.execute { [session, id] in session.release(id, data.bytes.count) }
                return data
            case .end: return nil
            case .failure(let error): throw error
            case .wait:
                await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                    let ready = state.withLock { state -> Bool in
                        if !state.received.isEmpty || state.fin || state.failure != nil { return true }
                        state.reader = continuation
                        return false
                    }
                    if ready { continuation.resume() }
                }
            }
        }
    }

    func resetSend(code: UInt64) {
        session.eventLoop.execute { [session, id] in session.resetSend(id, code: code) }
    }

    func stopReceiving(code: UInt64) {
        session.eventLoop.execute { [session, id] in session.stopReceiving(id, code: code) }
    }

    func close() {
        session.eventLoop.execute { [session, id] in session.finished(id) }
    }

    func prioritize(_ priority: Priority) {
        session.eventLoop.execute { [session, id] in session.prioritize(id, priority) }
    }
}
