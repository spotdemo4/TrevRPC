// Calls: the request and response streams of one RPC on one transport stream.

import Synchronization

/// Options of one call.
public struct CallOptions: Sendable {
    /// Deadline for the whole call, from its start to its final status.
    public var timeout: Duration?
    /// Request metadata. Keys are lowercased; the `trevrpc-` prefix is reserved.
    public var metadata: Metadata
    /// Largest frame accepted or sent, in bytes: from 1 up to the channel's
    /// ``ChannelOptions/maxFrameSize``, which is the default.
    public var maxFrameSize: Int?
    /// The call's priority, over its method's default.
    public var priority: Priority?
    /// Called with the response headers, empty when the server sent none, as soon as they, the
    /// first message or the final status arrive.
    public var onResponseHeaders: (@Sendable (Metadata) -> Void)?
    /// Called with the trailing metadata of a successful call's final status, before its result is
    /// returned or its responses end. A failed call reports its metadata on the ``RPCError``.
    public var onResponseMetadata: (@Sendable (Metadata) -> Void)?

    public init(
        timeout: Duration? = nil,
        metadata: Metadata = [:],
        maxFrameSize: Int? = nil,
        priority: Priority? = nil,
        onResponseHeaders: (@Sendable (Metadata) -> Void)? = nil,
        onResponseMetadata: (@Sendable (Metadata) -> Void)? = nil
    ) {
        self.timeout = timeout
        self.metadata = metadata
        self.maxFrameSize = maxFrameSize
        self.priority = priority
        self.onResponseHeaders = onResponseHeaders
        self.onResponseMetadata = onResponseMetadata
    }
}

/// A streaming call reads at most this far ahead of its caller, plus one message.
private let readAheadMessages = 32
private let readAheadBytes = 1024 * 1024

private func cancelledError() -> RPCError { RPCError(.cancelled, "call cancelled") }
private func uploadAfterOK() -> RPCError { RPCError(.cancelled, "the call ended before the request stream did") }

/// What a failed stream operation means for the call.
func streamFailure(_ error: any Error) -> RPCError {
    switch error {
    case let error as RPCError: error
    case StreamError.reset(let code): RPCError(.cancelled, "stream reset by peer with error code \(code)")
    case StreamError.stopped(let code): RPCError(.cancelled, "stream stopped by peer with error code \(code)")
    case StreamError.connectionClosed(let reason): RPCError(.unavailable, reason)
    default: RPCError.wrap(error)
    }
}

/// The shared state of a call, whatever its kind.
///
/// Opening the stream and writing the REQUEST start at once. While the call runs, its responses are
/// read ahead into a bounded queue, so that the final status is seen even while nobody receives;
/// the queue pauses reading once it holds `readAheadMessages` messages or `readAheadBytes` bytes,
/// which holds back the server through flow control.
final class CallCore: Sendable {
    private enum End {
        case ok(Status)
        case failed(RPCError)
    }

    private struct State {
        var stream: (any ClientStream)?
        /// Whether the REQUEST was written, after which request messages may follow.
        var requestWritten = false
        var headers: Metadata?
        var queue: [[UInt8]] = []
        var queueHead = 0
        var queuedBytes = 0
        /// What follows the queued messages: the OK status or the call's error.
        var end: End?
        /// The error that ended the call early, dropping the queued messages.
        var error: RPCError?
        /// Whether the send side has ended: its end written, or reset.
        var sendDone = false
        /// Whether the receive side has ended: FIN read, reset, or stopped.
        var readFinished = false
        var closed = false
        /// Whether the caller ended the request stream.
        var uploadEnded = false
        var sending = false
        /// Whether reading ahead is paused for room in the queue.
        var waitingForRoom = false
        var timer: Task<Void, Never>?
        /// The task that dials and opens the call's stream, which a call that fails while it waits,
        /// for a connection or for the server's stream limit, cancels.
        var starting: Task<Void, Never>?
        var waiters: [CheckedContinuation<Void, Never>] = []

        var queuedCount: Int { queue.count - queueHead }

        mutating func takeWaiters() -> [CheckedContinuation<Void, Never>] {
            defer { waiters = [] }
            return waiters
        }
    }

    private let channel: Channel
    private let path: String
    private let kind: MethodKind
    private let maxFrameSize: Int
    private let request: RpcRequest
    private let deadline: ContinuousClock.Instant?
    private let onResponseHeaders: (@Sendable (Metadata) -> Void)?
    private let onResponseMetadata: (@Sendable (Metadata) -> Void)?
    private let state = Mutex(State())

    /// Starts a call: opens its stream, then writes its REQUEST, with `first`, the encoded request
    /// message of a unary or server-streaming call, and the end of the request stream after it.
    init(
        channel: Channel, path: String, kind: MethodKind, options: CallOptions, defaultPriority: Priority?,
        first: [UInt8]?, failure: RPCError? = nil
    ) {
        self.channel = channel
        self.path = path
        self.kind = kind
        onResponseHeaders = options.onResponseHeaders
        onResponseMetadata = options.onResponseMetadata
        var prepared: Result<(RpcRequest, Int, ContinuousClock.Instant?), RPCError>
        do throws(RPCError) {
            prepared = .success(
                try Self.prepare(
                    channel: channel, path: path, kind: kind, options: options, defaultPriority: defaultPriority))
        } catch {
            prepared = .failure(error)
        }
        switch prepared {
        case .success(let (request, maxFrameSize, deadline)):
            self.request = request
            self.maxFrameSize = maxFrameSize
            self.deadline = deadline
        case .failure(let error):
            request = RpcRequest(method: path)
            maxFrameSize = channel.options.maxFrameSize
            deadline = nil
            fail(error)
            return
        }
        if let failure {
            fail(failure)
            return
        }
        if let first, first.count > maxFrameSize {
            fail(
                RPCError(
                    .resourceExhausted, "request message of \(first.count) bytes exceeds the \(maxFrameSize)-byte limit"
                ))
            return
        }
        if let deadline {
            let timer = Task { [weak self] in
                do {
                    try await Task.sleep(until: deadline, clock: .continuous)
                } catch {
                    return
                }
                self?.fail(RPCError(.deadlineExceeded, "deadline exceeded"))
            }
            state.withLock { $0.timer = timer }
        }
        if first != nil {
            state.withLock { $0.uploadEnded = true }
        }
        let starting = Task { await self.start(first: first) }
        let ended = state.withLock { state -> Bool in
            state.starting = starting
            return state.end != nil
        }
        // A call that failed before the task was kept cancels it here.
        if ended { starting.cancel() }
    }

    /// The call's REQUEST, before its connection metadata, its frame size limit and its deadline.
    private static func prepare(
        channel: Channel, path: String, kind: MethodKind, options: CallOptions, defaultPriority: Priority?
    ) throws(RPCError) -> (RpcRequest, Int, ContinuousClock.Instant?) {
        let metadata = try normalizeMetadata(options.metadata)
        var maxFrameSize = channel.options.maxFrameSize
        if let limit = options.maxFrameSize {
            guard limit > 0 && limit <= maxFrameSize else {
                throw RPCError(
                    .invalidArgument, "maxFrameSize must be between 1 and the channel's \(maxFrameSize) bytes")
            }
            maxFrameSize = limit
        }
        var timeoutNanos: UInt64 = 0
        var deadline: ContinuousClock.Instant?
        if let timeout = options.timeout {
            guard timeout >= .zero else {
                throw RPCError(.invalidArgument, "RPC timeout must not be negative")
            }
            let (seconds, attoseconds) = timeout.components
            let nanos = attoseconds / 1_000_000_000 + (attoseconds % 1_000_000_000 == 0 ? 0 : 1)
            let (whole, overflow) = UInt64(seconds).multipliedReportingOverflow(by: 1_000_000_000)
            let (total, overflow2) = whole.addingReportingOverflow(UInt64(nanos))
            guard !overflow && !overflow2 else {
                throw RPCError(.invalidArgument, "RPC timeout does not fit in 64-bit nanoseconds")
            }
            timeoutNanos = max(1, total)
            deadline = .now + timeout
        }
        let request = RpcRequest(
            method: path,
            metadata: metadata,
            kind: kind,
            timeoutNanos: timeoutNanos,
            priority: (options.priority ?? defaultPriority)?.wire
        )
        return (request, maxFrameSize, deadline)
    }

    private func start(first: [UInt8]?) async {
        let stream: any ClientStream
        let connection: Channel.Connection
        do {
            connection = try await channel.connection()
        } catch {
            fail(streamFailure(error))
            return
        }
        do {
            stream = try await connection.transport.openStream(
                priority: request.priority.map { Priority(urgency: $0.urgency, incremental: $0.incremental) })
        } catch {
            // A connection that has closed reports it through isOpen, and the next call dials
            // again; one that is still open keeps serving the channel's other calls.
            fail(streamFailure(error))
            return
        }
        let attached = state.withLock { state -> Bool in
            guard state.end == nil && state.error == nil else { return false }
            state.stream = stream
            return true
        }
        guard attached else {
            stream.resetSend(code: cancelCode)
            stream.stopReceiving(code: cancelCode)
            stream.close()
            return
        }
        var metadata = CallConnectionMetadata(channel.connectionMetadata)
        var request = self.request
        request.connectionMetadata = metadata.prepare(connection.metadataState)
        var frame = encodeFrame(.request, request.encode())
        if let first {
            appendFrame(.message, first, to: &frame)
        }
        let grammar = ResponseGrammar(kind: kind, connectionMetadata: metadata)
        Task { await self.pump(stream, grammar) }
        do {
            try await stream.write(frame, end: first != nil)
            let waiters = state.withLock { state in
                state.requestWritten = true
                if first != nil {
                    state.sendDone = true
                }
                return state.takeWaiters()
            }
            for waiter in waiters { waiter.resume() }
            maybeClose()
        } catch StreamError.stopped {
            // A server that ends the call early stops the request after its STATUS, which the
            // response then reports.
            let waiters = state.withLock { state in
                state.requestWritten = true
                state.sendDone = true
                return state.takeWaiters()
            }
            for waiter in waiters { waiter.resume() }
            maybeClose()
        } catch {
            fail(uploadError(streamFailure(error)))
        }
    }

    // MARK: Responses

    private func pump(_ stream: any ClientStream, _ grammar: ResponseGrammar) async {
        var grammar = grammar
        var reader = FrameReader(maxFrameSize: maxFrameSize)
        var headersReported = false
        do {
            while true {
                guard let frame = try await nextFrame(stream, &reader) else {
                    throw RPCError(.internal, "response stream ended before STATUS")
                }
                let payload = try grammar.handle(frame)
                if !headersReported, let headers = grammar.headers {
                    headersReported = true
                    onResponseHeaders?(headers)
                    let waiters = state.withLock { state in
                        state.headers = headers
                        return state.takeWaiters()
                    }
                    for waiter in waiters { waiter.resume() }
                }
                if let payload {
                    guard await enqueue(payload) else { return }
                }
                if grammar.status != nil {
                    break
                }
            }
            let outcome = grammar.outcome()
            if case .success(let status) = outcome {
                onResponseMetadata?(status.metadata)
            }
            finish(outcome)
            await drain(stream, &reader)
        } catch {
            fail(streamFailure(error))
        }
    }

    /// The next known frame of `stream`, or `nil` at its end.
    private func nextFrame(_ stream: any ClientStream, _ reader: inout FrameReader) async throws -> Frame? {
        while true {
            if let frame = try reader.next() {
                return frame
            }
            guard let chunk = try await stream.read() else {
                state.withLock { $0.readFinished = true }
                if reader.buffered > 0 {
                    throw RPCError(.internal, "stream ended in the middle of a frame")
                }
                return nil
            }
            reader.feed(chunk)
        }
    }

    /// Reads what follows STATUS to the end of the stream: a known frame aborts the stream instead
    /// of changing the reported outcome.
    private func drain(_ stream: any ClientStream, _ reader: inout FrameReader) async {
        do {
            if let frame = try await nextFrame(stream, &reader) {
                abort(stream, reason: RPCError(.internal, "frame of type \(frame.type.rawValue) after STATUS"))
                return
            }
        } catch {
            let stopped = state.withLock { state in
                defer { state.readFinished = true }
                return state.readFinished
            }
            if !stopped {
                abort(stream, reason: streamFailure(error))
            }
            maybeClose()
            return
        }
        maybeClose()
    }

    /// Queues a response message, waiting while the queue is full. Returns false once the call
    /// failed.
    private func enqueue(_ payload: [UInt8]) async -> Bool {
        while true {
            let ready = state.withLock { state -> Bool? in
                if state.error != nil { return nil }
                if state.queuedCount > 0
                    && (state.queuedCount >= readAheadMessages || state.queuedBytes >= readAheadBytes)
                {
                    return false
                }
                return true
            }
            switch ready {
            case nil: return false
            case true?:
                let waiters = state.withLock { state in
                    state.queue.append(payload)
                    state.queuedBytes += payload.count
                    return state.takeWaiters()
                }
                for waiter in waiters { waiter.resume() }
                return true
            case false?:
                // A send that the server stopped waits for the outcome or for this pause, behind
                // messages only its caller can receive, so it learns of the pause at once.
                let waiters = state.withLock { state in
                    state.waitingForRoom = true
                    return state.takeWaiters()
                }
                for waiter in waiters { waiter.resume() }
                await wait { state in
                    state.error != nil
                        || !(state.queuedCount >= readAheadMessages || state.queuedBytes >= readAheadBytes)
                }
                state.withLock { $0.waitingForRoom = false }
            }
        }
    }

    /// The next response message, or `nil` after the final OK status.
    func receive() async throws(RPCError) -> [UInt8]? {
        while true {
            let taken = state.withLock { state -> Result<[UInt8]?, RPCError>? in
                if state.queuedCount > 0 {
                    let payload = state.queue[state.queueHead]
                    state.queue[state.queueHead] = []
                    state.queueHead += 1
                    state.queuedBytes -= payload.count
                    if state.queueHead >= 64 && state.queueHead * 2 >= state.queue.count {
                        state.queue.removeFirst(state.queueHead)
                        state.queueHead = 0
                    }
                    return .success(payload)
                }
                switch state.end {
                case .ok?: return .success(nil)
                case .failed(let error)?: return .failure(error)
                case nil: return nil
                }
            }
            if let taken {
                wakeAll()
                return try taken.get()
            }
            await waitCancellable { $0.queuedCount > 0 || $0.end != nil }
        }
    }

    /// The response headers, once they, the first message or the final status arrived.
    func headers() async throws(RPCError) -> Metadata {
        while true {
            let result = state.withLock { state -> Result<Metadata, RPCError>? in
                if let headers = state.headers { return .success(headers) }
                switch state.end {
                case .ok?: return .failure(uploadAfterOK())
                case .failed(let error)?: return .failure(error)
                case nil: return nil
                }
            }
            if let result { return try result.get() }
            await waitCancellable { $0.headers != nil || $0.end != nil }
        }
    }

    /// The final OK status once it arrived; throws the call's error otherwise.
    func status() async throws(RPCError) -> Status {
        while true {
            let result = state.withLock { state -> Result<Status, RPCError>? in
                switch state.end {
                case .ok(let status)?: return .success(status)
                case .failed(let error)?: return .failure(error)
                case nil: return nil
                }
            }
            if let result { return try result.get() }
            await waitCancellable { $0.end != nil }
        }
    }

    // MARK: Requests

    /// Sends one encoded request message, waiting while the transport is not ready for more.
    func send(_ payload: [UInt8]) async throws(RPCError) {
        let begun = state.withLock { state -> RPCError? in
            if state.uploadEnded {
                return uploadError(in: state, RPCError(.failedPrecondition, "the request stream is closed"))
            }
            if state.sending {
                return RPCError(.failedPrecondition, "send called while another send is in progress")
            }
            state.sending = true
            return nil
        }
        if let begun { throw begun }
        defer {
            // A closeSend waiting for this send ends the request stream now.
            let waiters = state.withLock { state in
                state.sending = false
                return state.takeWaiters()
            }
            for waiter in waiters { waiter.resume() }
        }
        guard payload.count <= maxFrameSize else {
            throw RPCError(
                .resourceExhausted, "request message of \(payload.count) bytes exceeds the \(maxFrameSize)-byte limit")
        }
        await waitCancellable { $0.requestWritten || $0.end != nil || $0.error != nil }
        let stream = state.withLock { state -> Result<any ClientStream, RPCError> in
            if state.end != nil || state.error != nil || state.sendDone {
                return .failure(uploadError(in: state, cancelledError()))
            }
            return .success(state.stream!)
        }
        let target = try stream.get()
        do {
            try await withTaskCancellationHandler {
                try await target.write(encodeFrame(.message, payload), end: false)
            } onCancel: {
                self.cancel()
            }
        } catch StreamError.stopped(let code) {
            state.withLock { $0.sendDone = true }
            // The server stopped the requests, which it does after writing its STATUS.
            await waitCancellable { $0.end != nil || $0.error != nil || $0.waitingForRoom }
            throw uploadError(RPCError(.cancelled, "stream stopped by peer with error code \(code)"))
        } catch {
            throw uploadError(streamFailure(error))
        }
    }

    /// Ends the request stream while the responses stay readable, after any send in progress.
    func closeSend() async {
        while true {
            let next = state.withLock { state -> Bool? in
                if state.uploadEnded { return false }
                if state.sending && state.end == nil && state.error == nil { return nil }
                state.uploadEnded = true
                return true
            }
            if next == false { return }
            if next == true { break }
            await waitCancellable { !$0.sending || $0.end != nil || $0.error != nil }
        }
        await waitCancellable { $0.requestWritten || $0.end != nil || $0.error != nil }
        let stream = state.withLock { state -> (any ClientStream)? in
            if state.end != nil || state.error != nil || state.sendDone { return nil }
            return state.stream
        }
        guard let stream else { return }
        do {
            try await stream.write([], end: true)
        } catch {
            // The responses report how the call ended.
        }
        state.withLock { $0.sendDone = true }
        maybeClose()
    }

    /// What a failed write reports: the call's outcome once it has one.
    private func uploadError(_ error: RPCError) -> RPCError {
        state.withLock { uploadError(in: $0, error) }
    }

    private func uploadError(in state: State, _ error: RPCError) -> RPCError {
        if let failure = state.error { return failure }
        switch state.end {
        case .failed(let failure)?: return failure
        case .ok?: return uploadAfterOK()
        case nil: return error
        }
    }

    // MARK: Ending

    /// Ends the call with its final status, after the queued messages.
    private func finish(_ outcome: Result<Status, RPCError>) {
        let (stream, resetSend, timer, waiters) = state.withLock {
            state -> ((any ClientStream)?, Bool, Task<Void, Never>?, [CheckedContinuation<Void, Never>]) in
            guard state.error == nil && state.end == nil else { return (nil, false, nil, []) }
            switch outcome {
            case .success(let status): state.end = .ok(status)
            case .failure(let error): state.end = .failed(error)
            }
            let timer = state.timer
            state.timer = nil
            // An upload still in progress is abandoned: nobody needs its requests now.
            let resetSend = !state.sendDone
            state.sendDone = true
            return (state.stream, resetSend, timer, state.takeWaiters())
        }
        timer?.cancel()
        if resetSend {
            stream?.resetSend(code: cancelCode)
        }
        for waiter in waiters { waiter.resume() }
    }

    /// Ends the call with `error`: the queued messages are dropped, and the stream is reset and
    /// stopped. A call that already has its outcome keeps it, and the messages queued before it: its
    /// stream is only aborted, as a deadline that fires as STATUS arrives, or a write that fails
    /// after the response is complete, must not turn a finished call into a truncated one.
    func fail(_ error: RPCError) {
        let finished = state.withLock { state -> (any ClientStream)? in
            guard state.error == nil, state.end != nil else { return nil }
            return state.stream
        }
        if let finished {
            abort(finished, reason: error)
            return
        }
        let (stream, resetSend, stopReceiving, timer, waiters) = state.withLock {
            state -> ((any ClientStream)?, Bool, Bool, Task<Void, Never>?, [CheckedContinuation<Void, Never>]) in
            guard state.error == nil, state.end == nil else { return (nil, false, false, nil, []) }
            state.error = error
            state.queue = []
            state.queueHead = 0
            state.queuedBytes = 0
            state.end = .failed(error)
            let timer = state.timer
            state.timer = nil
            // Cancelling the start gives up a stream still waiting to open; one already attached is
            // reset below.
            state.starting?.cancel()
            let resetSend = !state.sendDone
            let stopReceiving = !state.readFinished
            state.sendDone = true
            state.readFinished = true
            return (state.stream, resetSend, stopReceiving, timer, state.takeWaiters())
        }
        timer?.cancel()
        if let stream {
            if resetSend { stream.resetSend(code: cancelCode) }
            if stopReceiving { stream.stopReceiving(code: cancelCode) }
        }
        for waiter in waiters { waiter.resume() }
        maybeClose()
    }

    /// Aborts the stream after the call ended, without changing its outcome.
    private func abort(_ stream: any ClientStream, reason: RPCError) {
        let (resetSend, stopReceiving) = state.withLock { state -> (Bool, Bool) in
            defer {
                state.sendDone = true
                state.readFinished = true
            }
            return (!state.sendDone, !state.readFinished)
        }
        if resetSend { stream.resetSend(code: cancelCode) }
        if stopReceiving { stream.stopReceiving(code: cancelCode) }
        maybeClose()
    }

    /// Cancels the call unless it already finished; an upload still in progress is reset.
    func cancel() {
        let (finished, stream, resetSend) = state.withLock { state -> (Bool, (any ClientStream)?, Bool) in
            guard state.end != nil else { return (false, nil, false) }
            let resetSend = !state.sendDone
            state.sendDone = true
            return (true, state.stream, resetSend)
        }
        if !finished {
            fail(cancelledError())
        } else if resetSend {
            stream?.resetSend(code: cancelCode)
            maybeClose()
        }
    }

    /// Releases the stream once both its sides have ended.
    private func maybeClose() {
        let stream = state.withLock { state -> (any ClientStream)? in
            guard state.sendDone && state.readFinished && !state.closed, let stream = state.stream else { return nil }
            state.closed = true
            return stream
        }
        stream?.close()
    }

    // MARK: Waiting

    private func wakeAll() {
        let waiters = state.withLock { $0.takeWaiters() }
        for waiter in waiters { waiter.resume() }
    }

    /// Waits until `ready` holds of the state, checking it again at each change.
    private func wait(_ ready: @Sendable (inout State) -> Bool) async {
        while true {
            var holds = false
            await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                holds = state.withLock { state -> Bool in
                    if ready(&state) { return true }
                    state.waiters.append(continuation)
                    return false
                }
                if holds { continuation.resume() }
            }
            if holds { return }
        }
    }

    /// As `wait`, and cancelling the waiting task cancels the call.
    private func waitCancellable(_ ready: @Sendable (inout State) -> Bool) async {
        await withTaskCancellationHandler {
            await wait(ready)
        } onCancel: {
            self.cancel()
        }
    }

    // MARK: Observing, for tests

    /// How many tasks wait on the call's state.
    var waiterCount: Int { state.withLock { $0.waiters.count } }

    /// How many response messages wait for the caller.
    var queuedMessages: Int { state.withLock { $0.queuedCount } }

    /// Whether reading ahead is paused for room in the queue.
    var isWaitingForRoom: Bool { state.withLock { $0.waitingForRoom } }

    /// Waits until the task that dials and opens the call's stream has ended.
    var started: Void {
        get async { await state.withLock { $0.starting }?.value }
    }

    deinit {
        state.withLock { $0.timer }?.cancel()
    }
}
