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
    /// Lets a server-streaming call change its priority while it runs, with
    /// ``ServerStreamingCall/setPriority(_:)``: the call holds its request side open for priority
    /// updates and ends it when the response ends, which costs an open stream for the whole call.
    /// Servers of TrevRPC 1.14 and earlier wait for that end before they run the call, so leave it
    /// off against them. Client-streaming and bidirectional calls take changes without it.
    public var priorityUpdates: Bool
    /// Records when each response message of a server-streaming or bidirectional call arrives,
    /// which `receiveTimed()` returns with it (see ``MessageTiming``). It reads the clock once per
    /// read of the transport that brings bytes of the call's streams, which a call that does not
    /// use the times need not pay for. Unary and client-streaming calls ignore it.
    public var messageTiming: Bool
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
        priorityUpdates: Bool = false,
        messageTiming: Bool = false,
        onResponseHeaders: (@Sendable (Metadata) -> Void)? = nil,
        onResponseMetadata: (@Sendable (Metadata) -> Void)? = nil
    ) {
        self.timeout = timeout
        self.metadata = metadata
        self.maxFrameSize = maxFrameSize
        self.priority = priority
        self.priorityUpdates = priorityUpdates
        self.messageTiming = messageTiming
        self.onResponseHeaders = onResponseHeaders
        self.onResponseMetadata = onResponseMetadata
    }
}

/// A streaming call reads at most this far ahead of its caller, plus one message.
let readAheadMessages = 32
let readAheadBytes = 1024 * 1024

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
    enum End {
        case ok(Status)
        case failed(RPCError)
    }

    struct State {
        /// For tests: told the size of a timed call's arrival logs after each read.
        var arrivalsObserver: (@Sendable (Int) -> Void)?
        var stream: (any ClientStream)?
        /// Whether the REQUEST was written, after which request messages may follow.
        var requestWritten = false
        var headers: Metadata?
        var queue: [[UInt8]] = []
        /// The timing of each message in `queue`, at the same index, on a call that times its
        /// messages; empty on others.
        var timings: [MessageTiming?] = []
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
        /// Whether somebody writes the request stream: the REQUEST, a send, the end of the requests
        /// or a priority update. Each writes the pending update first, so updates go out in order
        /// with the requests.
        var writing = false
        var updates: PriorityUpdates
        /// The call's latest priority, which its stream sends by.
        var priority: Priority?
        /// Whether a task writes the pending priority update once nobody else writes.
        var flushing = false
        /// Whether the end of a request side held open for priority updates is being written.
        var endingHeld = false
        /// Whether reading ahead is paused for room in the queue.
        var waitingForRoom = false
        var timer: Task<Void, Never>?
        /// The task that dials and opens the call's stream, which a call that fails while it waits,
        /// for a connection or for the server's stream limit, cancels.
        var starting: Task<Void, Never>?
        /// The call's connection, its compression on it and its connection metadata, once its
        /// stream opened.
        var connection: Channel.Connection?
        /// The call's place on its connection, released once both sides of its stream ended, or
        /// the call did without one.
        var lease: ConnectionLease?
        var compression: CallCompression?
        var metadata: CallConnectionMetadata?
        /// Whether an optimistic call was accepted or refused, or the call ended; always true for
        /// other calls. Sends that find no room to keep their message for a replay wait for it.
        var settled = true
        /// Whether a refused optimistic call is being replayed on a new stream: sends wait for it.
        var replaying = false
        var waiters: [CheckedContinuation<Void, Never>] = []
        /// The call's datagrams and message streams, on a connection that has them.
        var flow: Flow?

        var queuedCount: Int { queue.count - queueHead }

        /// Whether a writer may take the request stream now, or nothing can be written to it any
        /// more.
        /// Whether a writer may take the request stream: not while another writes it, or while a
        /// replay moves the call to a new stream.
        var mayWrite: Bool { sendDone || (requestWritten && !writing && !replaying) }

        mutating func takeWaiters() -> [CheckedContinuation<Void, Never>] {
            defer { waiters = [] }
            return waiters
        }
    }

    private let channel: Channel
    private let path: String
    let kind: MethodKind
    let traits: CompressionTraits
    let maxFrameSize: Int
    let requestDelivery: Delivery
    let responseDelivery: Delivery
    let request: RpcRequest
    private let deadline: ContinuousClock.Instant?
    private let onResponseHeaders: (@Sendable (Metadata) -> Void)?
    private let onResponseMetadata: (@Sendable (Metadata) -> Void)?
    /// Whether the call holds its request FIN back for priority updates until the response ends.
    private let held: Bool
    /// Whether the call records when its response messages arrive.
    let timed: Bool
    let state: Mutex<State>
    /// Whether a test observes the call's arrival logs, so that reads of a timed call take the
    /// state's lock for the observer only then.
    private let observingArrivals = Atomic(false)

    /// Starts a call: opens its stream, then writes its REQUEST, with `first`, the encoded request
    /// message of a unary or server-streaming call, and the end of the request stream after it.
    init(
        channel: Channel, path: String, traits: CompressionTraits, options: CallOptions, defaultPriority: Priority?,
        first: [UInt8]?, failure: RPCError? = nil, requestDelivery: Delivery = .reliable,
        responseDelivery: Delivery = .reliable
    ) {
        self.channel = channel
        self.path = path
        self.traits = traits
        let kind = traits.kind
        self.kind = kind
        self.requestDelivery = requestDelivery
        self.responseDelivery = responseDelivery
        onResponseHeaders = options.onResponseHeaders
        onResponseMetadata = options.onResponseMetadata
        let held = kind == .serverStreaming && options.priorityUpdates
        self.held = held
        timed = options.messageTiming && kind.streamsResponses
        state = Mutex(
            State(
                updates: PriorityUpdates(enabled: held || kind.streamsRequests),
                priority: options.priority ?? defaultPriority))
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
            let sleep = channel.options.deadlineSleep
            let timer = Task { [weak self] in
                do {
                    try await sleep(deadline)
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
            // A call with datagram messages or message streams stays on the channel's own
            // connection, whose datagrams the channel reports.
            let lease = try await channel.place(
                streaming: kind != .unary,
                primaryOnly: requestDelivery != .reliable || responseDelivery != .reliable)
            connection = lease.connection
            let ended = state.withLock { state -> Bool in
                state.lease = lease
                return state.sendDone && state.readFinished
            }
            // A call that ended meanwhile released nothing.
            if ended { lease.release() }
        } catch {
            fail(streamFailure(error))
            return
        }
        // A priority changed before the stream opens is the one it opens with.
        let opened = state.withLock { $0.priority }
        do {
            stream = try await connection.transport.openStream(priority: opened)
        } catch {
            // A connection that has closed reports it through isOpen, and the next call dials
            // again; one that is still open keeps serving the channel's other calls.
            fail(streamFailure(error))
            return
        }
        // Before the REQUEST, so before any response byte can arrive.
        if timed { stream.recordArrivals() }
        let flow = openFlow(on: connection)
        // A call with a flow is never optimistic: its replay would need a flow of its own.
        let compression = CallCompression(
            config: channel.compression, connection: connection.compression, budget: channel.streamBudget,
            traits: traits, flow: flow != nil, fields: channel.options.fieldCompression, maxFrameSize: maxFrameSize)
        var metadata = CallConnectionMetadata(channel.connectionMetadata)
        var request = self.request
        request.connectionMetadata = metadata.prepare(connection.metadataState)
        if let flow {
            request.datagramFlow = flow.id
            request.messageStreams = true
        }
        request.acceptDictionaries = compression.acceptDictionaries
        request.dictionaryQuery = compression.dictionaryQuery
        request.streamCompression = compression.streamCompression
        request.fieldCompression = compression.fieldCompression
        let attached = state.withLock { [metadata] state -> Bool in
            guard state.end == nil && state.error == nil else { return false }
            state.stream = stream
            state.connection = connection
            state.compression = compression
            state.metadata = metadata
            state.settled = compression.settled
            // A priority change made while the stream opened found no stream to reschedule.
            if let priority = state.priority, priority != opened {
                stream.prioritize(priority)
            }
            return true
        }
        guard attached else {
            flow?.close()
            compression.close()
            stream.resetSend(code: cancelCode)
            stream.stopReceiving(code: cancelCode)
            stream.close()
            return
        }
        var frame = encodeFrame(.request, request.encode())
        if let first {
            frame.append(contentsOf: compression.encodeMessage(first))
        }
        // A priority change made before goes right after the REQUEST and its message.
        frame += state.withLock { state in
            state.updates.opened()
            return state.updates.take()
        }
        let grammar = ResponseGrammar(
            kind: kind, connectionMetadata: metadata, compression: compression, maxFrameSize: maxFrameSize)
        Task { await self.pump(stream, grammar, compression) }
        let end = first != nil && !held
        do {
            try await stream.write(frame, end: end)
            let waiters = state.withLock { state in
                state.requestWritten = true
                if end {
                    state.sendDone = true
                }
                return state.takeWaiters()
            }
            for waiter in waiters { waiter.resume() }
            maybeClose()
        } catch {
            // A refused optimistic call resets its first stream, maybe before this write returns, and
            // a server that refuses may stop it before the refusal arrives: once the call is decided,
            // a replay carries the REQUEST, and owns the call's send side.
            if !compression.settled {
                await wait { $0.settled || $0.end != nil || $0.error != nil }
            }
            let replayed = compression.generation > 0
            var stopped = false
            if case StreamError.stopped = error { stopped = true }
            guard replayed || stopped else {
                fail(uploadError(streamFailure(error)))
                return
            }
            // A server that ends the call early stops the request after its STATUS, which the
            // response then reports.
            let waiters = state.withLock { state in
                state.requestWritten = true
                if !replayed {
                    state.sendDone = true
                }
                return state.takeWaiters()
            }
            for waiter in waiters { waiter.resume() }
            maybeClose()
        }
    }

    // MARK: Responses

    private func pump(_ stream: any ClientStream, _ grammar: ResponseGrammar, _ compression: CallCompression) async {
        var stream = stream
        var grammar = grammar
        var reader = FrameReader(maxFrameSize: maxFrameSize)
        var arrivals: ArrivalLog? = timed ? ArrivalLog() : nil
        var headersReported = false
        do {
            while true {
                guard let frame = try await nextFrame(stream, &reader, &arrivals) else {
                    throw RPCError(.internal, "response stream ended before STATUS")
                }
                if !compression.settled {
                    // An optimistic call's response starts with its acceptance or refusal.
                    if refusesOptimisticCall(frame) {
                        guard let replay = try await replay(refused: stream, compression) else { return }
                        (stream, grammar) = replay
                        reader = FrameReader(maxFrameSize: maxFrameSize)
                        arrivals = timed ? ArrivalLog() : nil
                        continue
                    }
                    settle(compression)
                    try checkOptimisticAnswer(frame)
                }
                let payload = try grammar.handle(frame)
                if !headersReported, let headers = grammar.headers {
                    headersReported = true
                    onResponseHeaders?(headers)
                    let (waiters, flow) = state.withLock { state in
                        state.headers = headers
                        return (state.takeWaiters(), state.flow)
                    }
                    for waiter in waiters { waiter.resume() }
                    // Datagram messages and message streams are delivered once HEADERS were read.
                    flow?.open()
                }
                if frame.type == .answer, grammar.answer?.messageStreams == true {
                    flowSender?.enable()
                }
                if let payload {
                    let timing = arrivals?.frame(reader.lastFrame)
                    guard await enqueue(payload, timing) else { return }
                }
                if grammar.status != nil {
                    break
                }
            }
            if let failure = await endFlowResponses(grammar) {
                throw failure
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

    // MARK: Optimistic stream compression

    /// The optimistic call was accepted: its copies go, and sends waiting for room go on.
    private func settle(_ compression: CallCompression) {
        compression.settle()
        let waiters = state.withLock { state in
            state.settled = true
            return state.takeWaiters()
        }
        for waiter in waiters { waiter.resume() }
    }

    /// Replays a refused optimistic call on a new stream of the same connection, once: the REQUEST
    /// without optimism, with the time left of the deadline, then the kept requests, and the end of
    /// the request stream if it ended. Sends wait meanwhile; those whose writes failed on the refused
    /// stream succeed once the replay carries their messages.
    ///
    /// The replay is written beside the response reader, which goes on with the new stream at once:
    /// a server that echoes, and stops reading requests while its responses are not read, would
    /// otherwise stall the write until the deadline. A call never moves between connections, so one
    /// whose connection ended fails with `UNAVAILABLE`. Returns `nil` once the call failed.
    private func replay(refused: any ClientStream, _ compression: CallCompression) async throws(RPCError)
        -> (any ClientStream, ResponseGrammar)?
    {
        let refusal = state.withLock {
            state -> (Channel.Connection, CallConnectionMetadata, [UInt8], [CheckedContinuation<Void, Never>])? in
            guard state.end == nil, state.error == nil, let connection = state.connection, let metadata = state.metadata
            else { return nil }
            let kept = compression.refused()
            state.replaying = true
            state.settled = true
            return (connection, metadata, kept, state.takeWaiters())
        }
        guard let (connection, callMetadata, kept, waiters) = refusal else { return nil }
        for waiter in waiters { waiter.resume() }
        refused.resetSend(code: cancelCode)
        refused.stopReceiving(code: cancelCode)
        refused.close()
        let stream: any ClientStream
        // The call's latest priority: the replay's REQUEST carries it, so a change still pending, or
        // lost with the refused stream, needs no update of its own.
        let opened = state.withLock { state in
            state.updates.drop()
            return state.priority
        }
        do {
            stream = try await connection.transport.openStream(priority: opened)
        } catch {
            throw RPCError(
                .unavailable, "transport unavailable: the connection ended before a refused call was replayed")
        }
        if timed { stream.recordArrivals() }
        var metadata = callMetadata
        var request = self.request
        request.priority = opened?.wire
        request.streamCompression = compression.streamCompression
        request.fieldCompression = compression.fieldCompression
        request.acceptDictionaries = compression.acceptDictionaries
        request.dictionaryQuery = compression.dictionaryQuery
        // The call's set again: a reference only while it is still the channel's current one, since
        // the server may have dropped a set replaced since the first REQUEST.
        request.connectionMetadata = metadata.prepare(connection.metadataState)
        if let deadline {
            let remaining = ContinuousClock.now.duration(to: deadline)
            let (seconds, attoseconds) = remaining.components
            let nanos =
                seconds * 1_000_000_000 + attoseconds / 1_000_000_000 + (attoseconds % 1_000_000_000 > 0 ? 1 : 0)
            request.timeoutNanos = UInt64(max(1, nanos))
        }
        let attached = state.withLock { [metadata] state -> Bool in
            guard state.end == nil && state.error == nil else { return false }
            state.stream = stream
            state.metadata = metadata
            // A priority change made while the stream opened found no stream to reschedule.
            if let priority = state.priority, priority != opened {
                stream.prioritize(priority)
            }
            state.sendDone = false
            state.readFinished = false
            state.closed = false
            return true
        }
        guard attached else {
            stream.resetSend(code: cancelCode)
            stream.stopReceiving(code: cancelCode)
            stream.close()
            return nil
        }
        let frame = encodeFrame(.request, request.encode()) + kept
        Task { await self.writeReplay(stream, frame) }
        let grammar = ResponseGrammar(
            kind: kind, connectionMetadata: metadata, compression: compression, maxFrameSize: maxFrameSize)
        return (stream, grammar)
    }

    /// Writes a replay's REQUEST and kept requests, with the end of the request stream if the caller
    /// already ended it, then lets sends go on.
    private func writeReplay(_ stream: any ClientStream, _ frame: [UInt8]) async {
        // A write still in progress on the refused stream fails with it, and gives the slot up.
        await wait { !$0.writing || $0.end != nil || $0.error != nil }
        let (end, update) = state.withLock { state in
            state.writing = true
            // A priority change made since the REQUEST was built goes right after it and the kept
            // requests; if the requests ended meanwhile, the updates end with them.
            let update = state.updates.take()
            if state.uploadEnded { state.updates.end() }
            return (state.uploadEnded, update)
        }
        defer { releaseWrite() }
        var failure: RPCError?
        var sendDone = end
        do {
            try await stream.write(frame + update, end: end)
        } catch StreamError.stopped {
            // A server that ends the call early stops the request after its STATUS, which the
            // response then reports.
            sendDone = true
        } catch {
            failure = uploadError(streamFailure(error))
        }
        let waiters = state.withLock { state in
            state.replaying = false
            if sendDone {
                state.sendDone = true
            }
            return state.takeWaiters()
        }
        for waiter in waiters { waiter.resume() }
        if let failure {
            fail(failure)
        }
        maybeClose()
    }

    /// The next known frame of `stream`, or `nil` at its end; `arrivals` records the reads of a call
    /// that times its messages.
    private func nextFrame(
        _ stream: any ClientStream, _ reader: inout FrameReader, _ arrivals: inout ArrivalLog?
    ) async throws -> Frame? {
        while true {
            if let frame = try reader.next() {
                return frame
            }
            // The frames read so far were handled or skipped: their reads can go, so that frames
            // never resolved, as unknown ones, do not grow the log.
            arrivals?.discard(upTo: reader.consumed)
            if let log = arrivals { observeArrivals(log.count) }
            guard let chunk = try await stream.read(recording: &arrivals) else {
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
        var untimed: ArrivalLog? = nil
        do {
            if let frame = try await nextFrame(stream, &reader, &untimed) {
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
    private func enqueue(_ payload: [UInt8], _ timing: MessageTiming?) async -> Bool {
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
                    if timed { state.timings.append(timing) }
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
        try await receivePayload()?.payload
    }

    /// The next response message with its timing, `nil` unless the call times its messages, or
    /// `nil` after the final OK status.
    ///
    /// A cancelled task gets no message, even one already read ahead: the call is cancelled, as
    /// cancelling a waiting receive does, and its error thrown. A call that already has its outcome
    /// keeps it, and the messages queued before it, for a task that is not cancelled; the cancelled
    /// one gets the call's failure, or `cancelled` after an OK status.
    func receivePayload() async throws(RPCError) -> (payload: [UInt8], timing: MessageTiming?)? {
        while true {
            if Task.isCancelled { throw cancelReceive() }
            if let taken = take() { return try taken.get() }
            await waitCancellable { $0.queuedCount > 0 || $0.end != nil }
        }
    }

    /// The one response of a unary-shaped call, once its final OK status arrived. A task cancelled
    /// after the call finished still gets it, as it gets the status: the call is complete, and its
    /// response already queued.
    func response() async throws(RPCError) -> [UInt8] {
        _ = try await status()
        guard case .success(let taken?)? = take() else {
            throw RPCError(.internal, "OK status without a response message")
        }
        return taken.payload
    }

    /// Takes the next queued response, `nil` after the final OK status, or the call's failure;
    /// `nil` while the call waits for either.
    private func take() -> Result<(payload: [UInt8], timing: MessageTiming?)?, RPCError>? {
        let taken = state.withLock { state -> Result<(payload: [UInt8], timing: MessageTiming?)?, RPCError>? in
            if state.queuedCount > 0 {
                let payload = state.queue[state.queueHead]
                let timing = timed ? state.timings[state.queueHead] : nil
                state.queue[state.queueHead] = []
                state.queueHead += 1
                state.queuedBytes -= payload.count
                if state.queueHead >= 64 && state.queueHead * 2 >= state.queue.count {
                    state.queue.removeFirst(state.queueHead)
                    if timed { state.timings.removeFirst(state.queueHead) }
                    state.queueHead = 0
                }
                return .success((payload, timing))
            }
            switch state.end {
            case .ok?: return .success(nil)
            case .failed(let error)?: return .failure(error)
            case nil: return nil
            }
        }
        if taken != nil { wakeAll() }
        return taken
    }

    /// Cancels the call for a receive whose task was cancelled, and returns what it throws.
    private func cancelReceive() -> RPCError {
        cancel()
        return state.withLock { state in
            if case .failed(let error)? = state.end { return error }
            return cancelledError()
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

    /// Sends one encoded request message tagged with `options`, waiting while the transport is not
    /// ready for more.
    func send(_ payload: [UInt8], options: MessageOptions = MessageOptions()) async throws(RPCError) {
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
        // A supersede from now on that selects the message drops it if it waits for a message stream.
        flowSender?.begin(options)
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
        while true {
            await waitCancellable { ($0.requestWritten && !$0.replaying) || $0.end != nil || $0.error != nil }
            let ready = state.withLock { state -> Result<(CallCompression, Int), RPCError>? in
                if state.end != nil || state.error != nil || state.sendDone {
                    return .failure(uploadError(in: state, cancelledError()))
                }
                // A replay that began since the wait still writes to the refused stream's
                // successor, which it has not opened yet: wait for it again.
                if state.replaying { return nil }
                return .success((state.compression!, state.compression!.generation))
            }
            guard let ready else { continue }
            let (compression, generation) = try ready.get()
            let frame: [UInt8]
            let kept: Bool
            switch compression.prepare(payload, generation: generation) {
            case .stale:
                continue
            case .wait:
                // No room to keep the message for a replay: wait for the server's answer.
                await waitCancellable { $0.settled || $0.end != nil || $0.error != nil }
                continue
            case .frame(let encoded, let keeps):
                frame = encoded
                kept = keeps
            }
            // A message that goes on the call's flow, in a datagram or on a message stream of its
            // own, leaves the request stream's write slot to the others.
            if try await sendOnFlow(frame) { return }
            guard let (target, update) = try await takeWrite(generation: generation, compression) else {
                // The call was replayed since the message was prepared, which kept it: the replay
                // carries it.
                await waitCancellable { !$0.replaying || $0.end != nil || $0.error != nil }
                if let failure = state.withLock({ $0.error }) { throw failure }
                return
            }
            var failure: (any Error)?
            do {
                try await withTaskCancellationHandler {
                    // A priority change made before goes out ahead of this request.
                    try await target.write(update + frame, end: false)
                } onCancel: {
                    self.cancel()
                }
            } catch {
                failure = error
            }
            // Before any wait below: a replay takes the slot to write the new stream.
            releaseWrite()
            if let error = failure {
                if kept {
                    // A server that refuses the call may also stop its request stream, before the
                    // refusal arrives: whether the replay carries this message is known once the
                    // call is accepted or refused.
                    await waitCancellable { $0.settled || $0.end != nil || $0.error != nil }
                }
                if compression.generation != generation {
                    // The refused call's stream: the replay carries this message, and the change
                    // that went with it, as its REQUEST has the latest priority.
                    await waitCancellable { !$0.replaying || $0.end != nil || $0.error != nil }
                    if let failure = state.withLock({ $0.error }) { throw failure }
                    return
                }
                guard case StreamError.stopped(let code) = error else {
                    throw uploadError(streamFailure(error))
                }
                state.withLock { $0.sendDone = true }
                // The server stopped the requests, which it does after writing its STATUS.
                await waitCancellable { $0.end != nil || $0.error != nil || $0.waitingForRoom }
                throw uploadError(RPCError(.cancelled, "stream stopped by peer with error code \(code)"))
            }
            return
        }
    }

    /// Ends the request stream while the responses stay readable, after any send in progress.
    func closeSend() async {
        // Later priority changes do nothing; one made before still goes out ahead of the end.
        state.withLock { $0.updates.close() }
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
        var target: (CallCompression, Int)?
        while true {
            await waitCancellable { ($0.requestWritten && !$0.replaying) || $0.end != nil || $0.error != nil }
            let next = state.withLock { state -> (CallCompression, Int)?? in
                if state.end != nil || state.error != nil || state.sendDone { return .some(nil) }
                // A replay that began since the wait ends the request stream itself, or after it.
                if state.replaying { return nil }
                return .some((state.compression!, state.compression!.generation))
            }
            guard let next else { continue }
            target = next
            break
        }
        guard let (compression, generation) = target else { return }
        // The requests' message streams go out first, and the counts that announce them go after
        // any priority update and before the end.
        let counts = await endFlowRequests()
        let taken: (any ClientStream, [UInt8])?
        do {
            taken = try await takeWrite(generation: generation, compression, ending: true)
        } catch {
            return
        }
        // A replay since ends the new stream's requests itself, with the change still pending.
        guard let (stream, update) = taken else { return }
        do {
            try await stream.write(update + counts, end: true)
        } catch {
            // The responses report how the call ended; a replay since carries the end itself.
        }
        state.withLock { state in
            // Only for the stream it ended: a call replayed meanwhile has a send side of its own.
            if state.stream === stream {
                state.sendDone = true
            }
        }
        releaseWrite()
        maybeClose()
    }

    /// Takes the request stream's write slot, for the stream of the replay generation `generation`,
    /// with the pending priority update, which the writer writes ahead of its own data; with
    /// `ending`, the updates end with the requests. Returns `nil` once the call was replayed since,
    /// and throws once it ended.
    private func takeWrite(
        generation: Int, _ compression: CallCompression, ending: Bool = false
    ) async throws(RPCError) -> (any ClientStream, [UInt8])? {
        while true {
            await waitCancellable { $0.mayWrite || $0.end != nil || $0.error != nil }
            let slot = state.withLock { state -> Result<(any ClientStream, [UInt8])?, RPCError>? in
                if state.end != nil || state.error != nil {
                    return .failure(uploadError(in: state, cancelledError()))
                }
                if compression.generation != generation { return .success(nil) }
                if state.writing || state.replaying { return nil }
                if state.sendDone { return .failure(uploadError(in: state, cancelledError())) }
                state.writing = true
                let update = state.updates.take()
                if ending { state.updates.end() }
                return .success((state.stream!, update))
            }
            guard let slot else { continue }
            return try slot.get()
        }
    }

    /// Gives up the request stream's write slot, which the next writer waits for.
    private func releaseWrite() {
        let waiters = state.withLock { state in
            state.writing = false
            return state.takeWaiters()
        }
        for waiter in waiters { waiter.resume() }
    }

    /// What a failed write reports: the call's outcome once it has one.
    func uploadError(_ error: RPCError) -> RPCError {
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

    // MARK: Priority updates

    /// Changes the call's priority while it runs, without waiting on the network: the call's stream
    /// sends by it from now on, where its transport schedules streams, and a PRIORITY_UPDATE tells
    /// the server, in order with the requests. Does nothing once the call ended its requests, or
    /// ended, or for a call that takes no updates.
    func setPriority(_ priority: Priority) {
        let flush = state.withLock { state -> Bool in
            guard state.end == nil, state.updates.set(priority.wire) else { return false }
            state.priority = priority
            state.stream?.prioritize(priority)
            guard !state.flushing && state.updates.writable else { return false }
            state.flushing = true
            return true
        }
        if flush {
            Task { await self.flushUpdates() }
        }
    }

    /// Writes the pending priority update once nobody else writes the request stream, unless
    /// whoever does took it first, and again for changes made while it wrote.
    private func flushUpdates() async {
        while true {
            // Once the requests close, their end writes the pending change, ahead of the counts and
            // the FIN.
            await wait { $0.mayWrite || !$0.updates.writable || $0.updates.isClosed }
            enum Next {
                case write(any ClientStream, [UInt8])
                case wait
                case done
            }
            let next = state.withLock { state -> Next in
                guard state.updates.writable, !state.updates.isClosed, !state.sendDone, let stream = state.stream
                else {
                    state.flushing = false
                    return .done
                }
                // Another writer took the stream since the wait ended.
                if state.writing { return .wait }
                state.writing = true
                return .write(stream, state.updates.take())
            }
            guard case .write(let stream, let frame) = next else {
                if case .done = next { return }
                continue
            }
            do {
                try await stream.write(frame, end: false)
            } catch {
                // The call failed, or the server stopped the request side as it ended the call,
                // which the responses report: nothing more can be written.
                state.withLock { state in
                    state.updates.end()
                    if case StreamError.stopped = error { state.sendDone = true }
                }
            }
            releaseWrite()
        }
    }

    // MARK: Ending

    /// Ends the call with its final status, after the queued messages.
    private func finish(_ outcome: Result<Status, RPCError>) {
        let (stream, resetSend, endHeld, timer, waiters) = state.withLock {
            state -> ((any ClientStream)?, Bool, Bool, Task<Void, Never>?, [CheckedContinuation<Void, Never>]) in
            guard state.error == nil && state.end == nil else { return (nil, false, false, nil, []) }
            switch outcome {
            case .success(let status): state.end = .ok(status)
            case .failure(let error): state.end = .failed(error)
            }
            let timer = state.timer
            state.timer = nil
            state.compression?.close()
            state.settled = true
            state.updates.end()
            // A request side held open for priority updates ends with the response, unless a write
            // is in progress, which may be blocked partway through a frame: then it is reset.
            if held && !state.sendDone && state.requestWritten && !state.writing {
                state.writing = true
                state.endingHeld = true
                return (state.stream, false, true, timer, state.takeWaiters())
            }
            // An upload still in progress is abandoned: nobody needs its requests now.
            let resetSend = !state.sendDone
            state.sendDone = true
            return (state.stream, resetSend, false, timer, state.takeWaiters())
        }
        timer?.cancel()
        if resetSend {
            stream?.resetSend(code: cancelCode)
        }
        if endHeld, let stream {
            Task { await self.endHeldRequest(stream) }
        }
        for waiter in waiters { waiter.resume() }
    }

    /// Ends the request side a server-streaming call held open for priority updates, once its
    /// response ended. The server stops the request side after its STATUS, so a FIN that fails then
    /// is no error.
    private func endHeldRequest(_ stream: any ClientStream) async {
        try? await stream.write([], end: true)
        let waiters = state.withLock { state in
            state.sendDone = true
            state.writing = false
            state.endingHeld = false
            return state.takeWaiters()
        }
        for waiter in waiters { waiter.resume() }
        maybeClose()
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
            state.updates.end()
            state.queue = []
            state.timings = []
            state.queueHead = 0
            state.queuedBytes = 0
            state.end = .failed(error)
            let timer = state.timer
            state.timer = nil
            state.compression?.close()
            state.settled = true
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
        state.withLock { $0.flow }?.close()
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
            // A request side held open for priority updates ends with a FIN once the response
            // ended, even when the caller drops the call right after.
            if state.endingHeld { return (true, nil, false) }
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

    /// Releases the stream, and the call's place on its connection, once both its sides have ended.
    private func maybeClose() {
        let (stream, lease) = state.withLock { state -> ((any ClientStream)?, ConnectionLease?) in
            guard state.sendDone && state.readFinished else { return (nil, nil) }
            let lease = state.lease.take()
            guard !state.closed, let stream = state.stream else { return (nil, lease) }
            state.closed = true
            return (stream, lease)
        }
        stream?.close()
        lease?.release()
    }

    // MARK: Waiting

    private func wakeAll() {
        let waiters = state.withLock { $0.takeWaiters() }
        for waiter in waiters { waiter.resume() }
    }

    /// Waits until `ready` holds of the state, checking it again at each change.
    func wait(_ ready: @Sendable (inout State) -> Bool) async {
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
    func waitCancellable(_ ready: @Sendable (inout State) -> Bool) async {
        await withTaskCancellationHandler {
            await wait(ready)
        } onCancel: {
            self.cancel()
        }
    }

    // MARK: Observing, for tests

    /// How many tasks wait on the call's state.
    var waiterCount: Int { state.withLock { $0.waiters.count } }

    /// Tells the test observing the call the size of an arrival log; only timed calls ask, and
    /// without an observer it reads one atomic flag.
    func observeArrivals(_ count: Int) {
        guard observingArrivals.load(ordering: .acquiring) else { return }
        state.withLock { $0.arrivalsObserver }?(count)
    }

    /// Has a test told the size of the call's arrival logs after each read.
    func observeArrivals(with observer: @escaping @Sendable (Int) -> Void) {
        state.withLock { $0.arrivalsObserver = observer }
        observingArrivals.store(true, ordering: .releasing)
    }

    /// Whether the call takes no more priority changes: it ended its requests, or takes none.
    var priorityUpdatesClosed: Bool { state.withLock { $0.updates.isClosed } }

    /// The intake of the call's response message streams, if it has a flow that takes them.
    var responseIntake: MessageStreamIntake? { state.withLock { $0.flow?.intake } }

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
