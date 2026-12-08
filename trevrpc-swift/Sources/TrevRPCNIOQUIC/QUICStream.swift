// QUIC streams as TrevRPC ClientStreams, on swift-nio-quic's stream table: the consumer visits each
// stream on the connection's event loop when the stack has news for it, and calls reach their
// stream there through the connection.
//
// Writes hand the stack only as much as it has room for (`writableBytes`, which the peer's flow
// control bounds) and finish on its `writable` events, so a call's write returns once the peer can
// take it, and a stream holds at most the one frame being written. Reads take from the stack only
// when a call asks, so a stream nobody reads holds the server back through flow control.

import NIOCore
import NIOQUIC
import NIOQUICHelpers
import Synchronization
import TrevRPC

/// Visits a connection's streams for their ``QUICClientStream``s.
struct StreamConsumer: QUICStreamConsumer {
    /// The stream's ``QUICClientStream``, or `nil` for a stream of the server's nothing reads.
    typealias StreamState = QUICClientStream?

    let connection: QUICStreamConnection<StreamConsumer>
    /// Where the server's unidirectional streams go.
    let sink: FlowSink

    /// The server's unidirectional streams, which carry its message streams, go to the connection's
    /// flows; its bidirectional ones, which the client never allows, are refused.
    mutating func makeStreamState(_ stream: inout QUICStream<Self>) -> QUICClientStream? {
        guard let id = stream.id, id.type == .serverInitiatedUnidirectional else { return nil }
        let received = QUICClientStream(connection: connection, received: stream.handle)
        return sink.stream(received) ? received : nil
    }

    mutating func processStreams(_ streams: inout QUICStreamIterator<Self>) {
        while var visit = streams.next() {
            let news = StreamNews(
                events: visit.events,
                resetCode: visit.resetCode?.rawValue,
                stopSendingCode: visit.stopSendingCode?.rawValue,
                closeError: visit.closeError
            )
            visit.withStream { stream, state in
                if let client = state {
                    client.visit(&stream, news)
                } else if !news.events.contains(.closed) {
                    // A stream of the server's that nothing reads.
                    refuse(&stream)
                }
            }
        }
    }

    private func refuse(_ stream: inout QUICStream<Self>) {
        guard let code = QUICApplicationErrorCode(1) else { return }
        if stream.isReceiveOpen { stream.sendStopSending(code: code) }
        if stream.isSendOpen { stream.sendResetStream(code: code) }
    }
}

/// What a visit reports of a stream.
struct StreamNews {
    var events: QUICStreamEvents
    var resetCode: UInt64?
    var stopSendingCode: UInt64?
    var closeError: (any Error)?
}

/// One bidirectional QUIC stream of a call.
final class QUICClientStream: ClientStream, @unchecked Sendable {
    // @unchecked: the state is behind the mutex, and the connection's methods hop to its event loop.

    /// A write the stack has not taken all of yet.
    private struct PendingWrite {
        var data: ByteBuffer
        var fin: Bool
        var continuation: CheckedContinuation<Void, any Error>
    }

    private struct State {
        var handle: QUICStreamHandle?
        /// Whether the stack gave the stream an ID, after which it can carry data.
        var opened = false
        var openWaiter: CheckedContinuation<Void, any Error>?
        var received: [UInt8] = []
        /// Whether the reads from the stack are stamped, for a call that times its messages.
        var timed = false
        /// The stamps of the reads that brought `received`, when they are stamped.
        var reads: [ArrivedRead] = []
        var fin = false
        /// A reader waits for the stack's next `readable` event.
        var wantsRead = false
        var reader: CheckedContinuation<Void, Never>?
        var pending: PendingWrite?
        /// How much of the write in progress the stack has not taken, or `nil` with none.
        var held: Int?
        var sendEnded = false
        /// The stack took the end of the send side: the stream is never reset after it, since the
        /// peer may have read it all.
        var finSent = false
        /// The call reset the send side: a write being handed over fails.
        var sendReset = false
        /// The peer stopped the send side.
        var stopped: UInt64?
        /// Why the stream cannot be read: the peer reset it, or the connection closed.
        var failure: StreamError?
        /// The stack recycled the stream: its handle no longer reaches it.
        var closed = false
        /// The call gave up on the stream before the stack opened it.
        var abandoned = false
    }

    private let connection: QUICStreamConnection<StreamConsumer>
    private let connectionClosed: @Sendable () -> Void
    private let state = Mutex(State())

    init(connection: QUICStreamConnection<StreamConsumer>, connectionClosed: @escaping @Sendable () -> Void) {
        self.connection = connection
        self.connectionClosed = connectionClosed
    }

    /// A unidirectional stream the server opened, which is read and stopped like a call's.
    init(connection: QUICStreamConnection<StreamConsumer>, received handle: QUICStreamHandle) {
        self.connection = connection
        connectionClosed = {}
        state.withLock { state in
            state.handle = handle
            state.opened = true
            state.sendEnded = true
        }
    }

    /// How much of the write in progress the stack has not taken yet, or `nil` with no write in
    /// progress.
    var pendingBytes: Int? { state.withLock { $0.held } }

    var handle: QUICStreamHandle? {
        get { state.withLock { $0.handle } }
        set { state.withLock { $0.handle = newValue } }
    }

    /// Gives up on a stream the stack has not opened yet, as a cancelled or failed call does: the
    /// open fails with `error`, and the stream is reset and stopped, now if the stack takes that
    /// before the stream has an ID, and otherwise as soon as it opens.
    func abandon(_ error: any Error) {
        let opener = state.withLock { state in
            state.abandoned = true
            state.sendEnded = true
            return state.openWaiter.take()
        }
        opener?.resume(throwing: error)
        onStream { stream in Self.close(&stream) }
    }

    /// Resets the send side and stops the receive side with the cancel code, where still open.
    private static func close(_ stream: inout QUICStream<StreamConsumer>) {
        guard let code = QUICApplicationErrorCode(1) else { return }
        if stream.isSendOpen { stream.sendResetStream(code: code) }
        if stream.isReceiveOpen { stream.sendStopSending(code: code) }
    }

    /// Waits until the stack gives the stream an ID.
    func waitOpened() async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, any Error>) in
            let result = state.withLock { state -> Result<Void, any Error>? in
                if state.opened { return .success(()) }
                if state.abandoned { return .failure(CancellationError()) }
                if let failure = state.failure { return .failure(failure) }
                if state.closed { return .failure(StreamError.connectionClosed("stream closed before it opened")) }
                state.openWaiter = continuation
                return nil
            }
            if let result { continuation.resume(with: result) }
        }
    }

    /// Runs `body` on the stream, on the connection's event loop; `nil` once the stream is gone.
    private func onStream(_ body: @escaping @Sendable (inout QUICStream<StreamConsumer>) -> Void) {
        guard let handle else { return }
        let reached = connection.withStreams { streams in
            streams.withStream(handle: handle) { stream, _ in body(&stream) } != nil
        }
        reached.whenComplete { [weak self] result in
            if case .success(true) = result { return }
            self?.gone()
        }
    }

    /// The stream no longer reaches the stack: fails whatever waits on it.
    private func gone() {
        fail(.connectionClosed("stream closed"))
    }

    // MARK: Visits, on the event loop

    func visit(_ stream: inout QUICStream<StreamConsumer>, _ news: StreamNews) {
        // Before anything writes: a write the peer stopped fails as stopped.
        if let code = news.stopSendingCode {
            let pending = state.withLock { state in
                state.stopped = code
                state.sendEnded = true
                state.held = nil
                return state.pending.take()
            }
            pending?.continuation.resume(throwing: StreamError.stopped(code: code))
            // A peer that stops the send side expects RESET_STREAM in answer, which also lets the
            // stack recycle the stream and free its slot against the peer's stream limit.
            // swift-nio-quic 0.9 sends it itself; this covers a stack that leaves it to the app.
            if stream.isSendOpen, let reset = QUICApplicationErrorCode(code) {
                stream.sendResetStream(code: reset)
            }
        }
        if news.events.contains(.opened) {
            let (waiter, abandoned) = state.withLock { state in
                state.opened = true
                return (state.openWaiter.take(), state.abandoned)
            }
            if abandoned {
                Self.close(&stream)
            } else {
                waiter?.resume()
                pump(&stream)
            }
        }
        if news.events.contains(.readable) && state.withLock({ $0.wantsRead }) {
            readNow(&stream)
        }
        if news.events.contains(.writable) {
            pump(&stream)
        }
        if let code = news.resetCode {
            fail(.reset(code: code))
        }
        if news.events.contains(.closed) {
            if let error = news.closeError as? QUICConnectionError {
                connectionClosed()
                fail(.connectionClosed("connection closed: \(error.reason) (code \(error.code))"))
            } else if let error = news.closeError {
                fail(.connectionClosed("stream closed: \(error)"))
            }
            state.withLock { $0.closed = true }
            gone()
        }
    }

    /// Fails what waits on the stream with `error`, keeping data and a FIN already received.
    /// A peer's reset ends only the receive side; a closed stream or connection ends both.
    private func fail(_ error: StreamError) {
        let (reader, pending, opener, stopped) = state.withLock { state in
            if state.failure == nil && !(state.fin && state.received.isEmpty) {
                state.failure = error
            }
            var pending: PendingWrite?
            if case .connectionClosed = error {
                state.sendEnded = true
                state.held = nil
                pending = state.pending.take()
            }
            return (state.reader.take(), pending, state.openWaiter.take(), state.stopped)
        }
        reader?.resume()
        pending?.continuation.resume(throwing: stopped.map { StreamError.stopped(code: $0) } ?? error)
        opener?.resume(throwing: error)
    }

    /// Takes what the stack holds for the stream, or waits for its next `readable` event.
    private func readNow(_ stream: inout QUICStream<StreamConsumer>) {
        var buffer = ByteBuffer()
        let outcome = stream.read(into: &buffer)
        let reader = state.withLock { state -> CheckedContinuation<Void, Never>? in
            if buffer.readableBytes > 0 {
                state.received.append(contentsOf: buffer.readableBytesView)
                if state.timed {
                    state.reads.append(ArrivedRead(size: buffer.readableBytes, at: .now))
                }
            }
            switch outcome {
            case .endOfStream: state.fin = true
            case .nothingAvailable: state.wantsRead = true
            case .read: break
            }
            guard !state.received.isEmpty || state.fin else { return nil }
            state.wantsRead = false
            return state.reader.take()
        }
        reader?.resume()
    }

    /// Hands the stack as much of the pending write as it has room for, finishing the write once
    /// it took all of it. Runs on the event loop, and calls the stack without holding the lock.
    private func pump(_ stream: inout QUICStream<StreamConsumer>) {
        guard var pending = state.withLock({ $0.opened ? $0.pending.take() : nil }) else { return }
        do {
            if pending.data.readableBytes == 0 {
                // A bare FIN.
                try stream.flush(fin: pending.fin)
            }
            // The stack counts bytes against the stream's room once they are flushed to it, so each
            // slice is flushed before the room is read again.
            while pending.data.readableBytes > 0 {
                let room = stream.writableBytes
                guard room > 0 else { break }
                stream.write(pending.data.readSlice(length: min(room, pending.data.readableBytes))!)
                try stream.flush(fin: pending.data.readableBytes == 0 && pending.fin)
            }
            if pending.fin && pending.data.readableBytes == 0 {
                state.withLock { $0.finSent = true }
            }
        } catch {
            // The stack refuses writes once the peer stopped the send side, which is what the
            // write reports then.
            let failure = state.withLock { state -> StreamError in
                state.held = nil
                if let code = state.stopped { return .stopped(code: code) }
                return .connectionClosed("cannot write to the stream: \(error)")
            }
            pending.continuation.resume(throwing: failure)
            return
        }
        if pending.data.readableBytes == 0 {
            state.withLock { $0.held = nil }
            pending.continuation.resume()
            return
        }
        // The rest goes on the next `writable` event, unless the write ended meanwhile.
        let ended = state.withLock { state -> StreamError? in
            if let code = state.stopped { return .stopped(code: code) }
            if state.sendReset { return .connectionClosed("the send side was reset") }
            if let failure = state.failure, case .connectionClosed = failure { return failure }
            state.pending = pending
            state.held = pending.data.readableBytes
            return nil
        }
        if let ended {
            state.withLock { $0.held = nil }
            pending.continuation.resume(throwing: ended)
        }
    }

    // MARK: ClientStream

    func write(_ data: [UInt8], end: Bool) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, any Error>) in
            let refused = state.withLock { state -> StreamError? in
                if let code = state.stopped { return .stopped(code: code) }
                if let failure = state.failure, case .connectionClosed = failure { return failure }
                if state.sendEnded { return .stopped(code: 0) }
                if end { state.sendEnded = true }
                state.pending = PendingWrite(data: ByteBuffer(bytes: data), fin: end, continuation: continuation)
                state.held = data.count
                return nil
            }
            if let refused {
                continuation.resume(throwing: refused)
                return
            }
            onStream { [self] stream in pump(&stream) }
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

    /// What the stream received since the last read, with the stamps of the reads from the stack
    /// that brought it when they are stamped, or `nil` at the end.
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
            case .data(let data): return data
            case .end: return nil
            case .failure(let error): throw error
            case .wait:
                await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                    let ready = state.withLock { state -> Bool in
                        if !state.received.isEmpty || state.fin || state.failure != nil { return true }
                        state.reader = continuation
                        return false
                    }
                    if ready {
                        continuation.resume()
                    } else {
                        onStream { [self] stream in readNow(&stream) }
                    }
                }
            }
        }
    }

    func resetSend(code: UInt64) {
        let pending = state.withLock { state -> PendingWrite? in
            state.sendEnded = true
            state.sendReset = true
            state.held = nil
            return state.pending.take()
        }
        pending?.continuation.resume(throwing: StreamError.connectionClosed("the send side was reset"))
        guard let code = QUICApplicationErrorCode(code) else { return }
        onStream { [self] stream in
            // On the event loop, where the end is handed over: a stream whose end went first keeps
            // it, and its write succeeds.
            if stream.isSendOpen && !state.withLock({ $0.finSent }) { stream.sendResetStream(code: code) }
        }
    }

    func stopReceiving(code: UInt64) {
        guard let code = QUICApplicationErrorCode(code) else { return }
        onStream { stream in
            if stream.isReceiveOpen { stream.sendStopSending(code: code) }
        }
    }

    func close() {
        // The stack recycles the stream once both its sides have ended, which the call waits for.
    }
}
