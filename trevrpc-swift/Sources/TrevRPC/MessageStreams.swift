// Message streams on a call: each message of a droppable direction, and each message of an
// unreliable direction that does not travel in a datagram, travels on a unidirectional stream of its
// own. See Message Streams in the protocol specification.
//
// The client sends the messages of a client-streaming or bidirectional call's requests
// (`MessageStreamSender`) and receives the messages of a server-streaming or bidirectional call's
// responses (`MessageStreamIntake`). Both bound a call to `messageStreamLimit` streams at a time.

/// The message streams of one call's request direction.
///
/// A message goes on a stream of its own, written whole with its end in one go, on a task of its
/// own, so that a message waiting for the server's flow control does not hold up the next. The
/// stream is open until the stack took the message and its end; up to `messageStreamLimit` are open
/// at a time, and a message waits for a free one, or for the server's stream credit, instead of
/// going on the call's stream. The stack decides whether a stream's end or its reset came first: a
/// stream whose end it took is never reset, since the server may have read it, and counts in
/// STREAM_COUNT.
///
/// The sender is enabled once the server's ANSWER accepted request message streams, and closed once
/// the request side ended.
final class MessageStreamSender: Sendable {
    private struct Open {
        /// The task opening the stream, until it opened.
        var opening: Task<any ClientStream, any Error>?
        var stream: (any ClientStream)?
        /// What the message was sent with, which a supersede selects it by.
        var options: MessageOptions
        /// Superseded or closed: the stream is reset, unless the stack already took its end.
        var abandoned = false
    }

    /// The message a send is about to put on a stream, or is waiting to: sends do not overlap, so
    /// there is at most one.
    private struct Pending {
        var options: MessageOptions
        /// A supersede that selected the message came since it was sent: it is dropped instead of
        /// taking a stream.
        var superseded = false
    }

    private struct State {
        var enabled = false
        var closed = false
        /// The latest message sent: one that a supersede selects while it still waits for a stream
        /// is dropped. It stays after the message left the sender, where it has no effect.
        var pending = Pending(options: MessageOptions())
        /// The highest group a supersede abandoned the groups below, which only goes up: a message of
        /// a lower group that a send hands over afterwards is dropped too, so a message that the
        /// application held back, or that waits for a stream, does not go out after the supersede.
        var groupFloor: UInt64 = 0
        var open: [UInt64: Open] = [:]
        var nextToken: UInt64 = 0
        /// Streams whose end the stack took: what STREAM_COUNT reports.
        var finished: UInt64 = 0
    }

    /// How a send ended.
    enum Outcome {
        /// The message is on its stream, or was dropped by a supersede.
        case sent
        /// The direction ended, or the stream could not be opened: the connection closed.
        case failed(any Error)
    }

    private let transport: any FlowTransport
    private let flow: UInt64
    private let state = Guarded(State())

    init(transport: any FlowTransport, flow: UInt64) {
        self.transport = transport
        self.flow = flow
    }

    /// How many sends wait for a stream, for tests.
    var waiterCount: Int { state.waiterCount }

    /// Whether the call may send its messages on message streams now.
    var isEnabled: Bool { state.peek { $0.enabled && !$0.closed } }

    /// A message is sent with `options`: a supersede from now on that selects it drops it if it
    /// waits for a message stream, and one before its group has dropped it already. Sends do not
    /// overlap, so this replaces the previous message.
    func begin(_ options: MessageOptions) {
        state.withLock { $0.pending = Pending(options: options) }
    }

    /// The server's ANSWER accepted request message streams.
    func enable() {
        state.withLock { $0.enabled = true }
    }

    /// Sends the message frame of the latest ``begin(_:)`` on a stream of its own, of the priority
    /// the message's options and the call's `priority`, read once a stream is free, give it (see
    /// ``MessageOptions/urgency``): waits while the call has `messageStreamLimit` streams open, then
    /// for the server's stream credit. A message that a supersede selected since it began, or whose group is below
    /// one a supersede with ``SupersedeFilter/beforeGroup(_:)`` abandoned, is dropped instead, and
    /// is not counted.
    func send(_ frame: [UInt8], callPriority: @Sendable () -> Priority?) async -> Outcome {
        enum Slot {
            case token(UInt64, MessageOptions)
            case superseded
            case closed
        }
        let slot = await state.wait { state -> Slot? in
            if state.closed { return .closed }
            if state.pending.superseded || state.pending.options.group < state.groupFloor { return .superseded }
            guard state.open.count < messageStreamLimit else { return nil }
            let token = state.nextToken
            state.nextToken += 1
            state.open[token] = Open(options: state.pending.options)
            return .token(token, state.pending.options)
        }
        let token: UInt64
        let options: MessageOptions
        switch slot {
        case .token(let value, let sent): (token, options) = (value, sent)
        case .superseded: return .sent
        case .closed: return .failed(RPCError(.cancelled, "the request stream is closed"))
        }
        let transport = self.transport
        // The call's priority as of now: a change made while the message waited applies to it, unless
        // the message has an urgency of its own.
        let priority = options.streamPriority(call: callPriority())
        let opening = Task { try await transport.openUnidirectionalStream(priority: priority) }
        let abandoned = state.withLock { state -> Bool in
            guard let open = state.open[token], !open.abandoned else { return true }
            state.open[token]?.opening = opening
            return false
        }
        if abandoned { opening.cancel() }
        let stream: any ClientStream
        do {
            stream = try await opening.value
        } catch {
            let abandoned = state.withLock { state -> Bool in
                defer { state.open[token] = nil }
                return state.open[token]?.abandoned ?? true
            }
            return abandoned ? .sent : .failed(error)
        }
        let kept = state.withLock { state -> Bool in
            guard let open = state.open[token], !open.abandoned else {
                state.open[token] = nil
                return false
            }
            state.open[token]?.opening = nil
            state.open[token]?.stream = stream
            return true
        }
        guard kept else {
            // Nothing was written on it.
            stream.resetSend(code: cancelCode)
            stream.close()
            return .sent
        }
        let data = encodeMessageStream(flow: flow, frame: frame)
        Task { await self.write(data, on: stream, token) }
        return .sent
    }

    private func write(_ data: [UInt8], on stream: any ClientStream, _ token: UInt64) async {
        let finished: Bool
        do {
            try await stream.write(data, end: true)
            finished = true
        } catch {
            // Reset by a supersede, stopped by the server, or the connection closed: the message is
            // dropped, and the stream is not counted.
            finished = false
        }
        stream.close()
        state.withLock { state in
            state.open[token] = nil
            if finished { state.finished += 1 }
        }
    }

    /// Resets the streams the stack has not taken the end of, and drops the message that waits for
    /// a stream, when `filters` select their messages (see ``SupersedeFilter``): every one without
    /// filters. Does nothing without message streams, and after the request side ended.
    ///
    /// A ``SupersedeFilter/beforeGroup(_:)`` filter lasts: the sender also drops the messages of the
    /// groups below its group that are sent afterwards, whatever else the supersede selects. The
    /// other filters, and a supersede without, do not.
    func supersede(_ filters: [SupersedeFilter]) {
        guard
            let (streams, openings) = state.withLock({
                state -> ([any ClientStream], [Task<any ClientStream, any Error>])? in
                guard state.enabled && !state.closed else { return nil }
                state.groupFloor = max(state.groupFloor, SupersedeFilter.groupFloor(filters))
                if SupersedeFilter.select(filters, state.pending.options) { state.pending.superseded = true }
                return Self.abandon(&state) { SupersedeFilter.select(filters, $0) }
            })
        else { return }
        reset(streams, openings)
    }

    /// Ends the direction normally, once every stream's write ended: returns how many message
    /// streams the stack took the end of, which STREAM_COUNT reports.
    func end() async -> UInt64 {
        state.withLock { $0.closed = true }
        return await state.wait { state in state.open.isEmpty ? state.finished : nil }
    }

    /// The call is over: resets the streams the stack has not taken the end of, and sends no more.
    func abandon() {
        let (streams, openings) = state.withLock { state in
            state.closed = true
            return Self.abandon(&state) { _ in true }
        }
        reset(streams, openings)
    }

    /// Marks the open streams whose message `selects` abandoned, and returns what to reset.
    private static func abandon(_ state: inout State, _ selects: (MessageOptions) -> Bool) -> (
        [any ClientStream], [Task<any ClientStream, any Error>]
    ) {
        var streams: [any ClientStream] = []
        var openings: [Task<any ClientStream, any Error>] = []
        for (token, open) in state.open where selects(open.options) {
            state.open[token]?.abandoned = true
            if let stream = state.open[token]?.stream { streams.append(stream) }
            if let opening = state.open[token]?.opening { openings.append(opening) }
        }
        return (streams, openings)
    }

    private func reset(_ streams: [any ClientStream], _ openings: [Task<any ClientStream, any Error>]) {
        // The write of a stream whose end the stack took meanwhile succeeds, and counts.
        for stream in streams { stream.resetSend(code: cancelCode) }
        for opening in openings { opening.cancel() }
    }
}

/// The message streams of one call's response direction.
///
/// Each stream is read on a task of its own, so a stream that is slow does not hold up another. At
/// most `messageStreamLimit` streams are read, or complete and waiting to be delivered, at a time;
/// others wait unread, which their flow control bounds. A completed stream's message is delivered
/// once the call has read the response's HEADERS and has room for it, and then counts toward the
/// response's STREAM_COUNT. A stream that breaks the protocol fails the call; one that is reset is
/// dropped silently. A `timed` intake resolves each message's timing from the stamps of the reads
/// that brought its stream, from the stream's first byte.
final class MessageStreamIntake: Sendable {
    private struct State {
        var reading = 0
        /// Streams waiting for one of the `messageStreamLimit` reading slots.
        var queued = 0
        /// The count the end of the direction waits for, while it waits.
        var awaiting: UInt64?
        var ended = false
        /// Why the connection closed, when that ended the direction.
        var connectionClosed: String?
        var counted: UInt64 = 0
        /// The streams being read, which the end of the direction stops.
        var streams: [ObjectIdentifier: any ClientStream] = [:]
    }

    private weak let owner: (any FlowOwner)?
    private let maxFrameSize: Int
    private let timed: Bool
    private let state = Guarded(State())

    init(owner: any FlowOwner, maxFrameSize: Int, timed: Bool = false) {
        self.owner = owner
        self.maxFrameSize = maxFrameSize
        self.timed = timed
    }

    /// The message streams of the direction counted so far.
    var counted: UInt64 { state.peek { $0.counted } }

    /// How many streams wait for a reading slot.
    var queuedStreams: Int { state.peek { $0.queued } }

    /// Whether the end of the direction waits for message streams its count announced.
    var isAwaitingStreams: Bool { state.peek { $0.awaiting != nil } }

    /// Reads a stream whose flow ID `reader` read, and delivers its message. `ended` says the stream
    /// already ended, and `arrivals` holds the stamps of the reads so far, if the stream is stamped.
    func read(_ stream: any ClientStream, _ reader: MessageStreamReader, ended: Bool, arrivals: ArrivalLog? = nil)
        async
    {
        let id = ObjectIdentifier(stream)
        var queued = false
        let admitted = await state.wait { state -> Bool? in
            if state.ended {
                if queued { state.queued -= 1 }
                return false
            }
            guard state.reading < messageStreamLimit else {
                if !queued { state.queued += 1 }
                queued = true
                return nil
            }
            if queued { state.queued -= 1 }
            state.reading += 1
            state.streams[id] = stream
            return true
        }
        guard admitted else {
            if ended { stream.close() } else { stop(stream) }
            return
        }
        defer {
            state.withLock { state in
                state.reading -= 1
                state.streams[id] = nil
            }
        }
        var reader = reader
        reader.maxFrameSize = maxFrameSize
        // A call that does not time its messages reads without the stamps, which the stream may
        // carry when another call on the connection times its messages.
        var arrivals = timed ? arrivals : nil
        var result = ended ? reader.finish() : reader.feed([])
        var timing: MessageTiming?
        while result == nil {
            let chunk: [UInt8]?
            do {
                chunk = try await stream.read(recording: &arrivals)
            } catch {
                // Reset, or stopped when the direction ended: dropped, and the call goes on.
                stream.close()
                return
            }
            if state.peek({ $0.ended }) {
                stop(stream)
                return
            }
            result = chunk.map { reader.feed($0) } ?? reader.finish()
            if arrivals != nil {
                if reader.hasMessage, let span = reader.messageSpan {
                    // The message arrived whole: its timing is known, and what follows it is not
                    // recorded, so that frames after it do not grow the log.
                    timing = arrivals?.frame(span)
                    arrivals = nil
                } else {
                    arrivals?.discard(upTo: reader.messageSpan?.lowerBound ?? reader.scanned)
                    if let log = arrivals { owner?.observeArrivals(log.count) }
                }
            }
        }
        guard let owner else {
            stop(stream)
            return
        }
        switch result! {
        case .received(let frame):
            stream.close()
            let message: [UInt8]
            do {
                message = try owner.decodeFlowMessage(frame)
            } catch {
                owner.fail(error)
                return
            }
            if timing == nil {
                timing = reader.messageSpan.flatMap { arrivals?.frame($0) }
            }
            guard await owner.deliverStreamMessage(message, timing: timing) else { return }
            state.withLock { state in
                if !state.ended { state.counted += 1 }
            }
        case .invalid(let reason):
            stop(stream)
            owner.fail(RPCError(.internal, "invalid message stream: \(reason)"))
        case .overLimit(let reason):
            stop(stream)
            owner.fail(RPCError(.resourceExhausted, reason))
        case .ignored:
            stop(stream)
        }
    }

    /// Waits until the call counted `count` message streams, with no time limit: each is reliable.
    /// The direction ending, as the call does when it fails or is cancelled, ends the wait early.
    /// Returns why the connection closed if that ended the wait before the count was reached: the
    /// streams still missing will never come, and the responses are not complete.
    func awaitStreams(_ count: UInt64) async -> String? {
        await state.wait { state -> String?? in
            if state.counted >= count || state.ended {
                state.awaiting = nil
                return .some(state.counted >= count ? nil : state.connectionClosed)
            }
            state.awaiting = count
            return nil
        }
    }

    /// Ends the direction: streams still being read are stopped, later streams are stopped as they
    /// arrive, and messages that wait for room are dropped. `connectionClosed` is the reason when
    /// the connection closed.
    func end(connectionClosed reason: String? = nil) {
        let streams = state.withLock { state -> [any ClientStream] in
            guard !state.ended else { return [] }
            state.ended = true
            state.connectionClosed = reason
            return Array(state.streams.values)
        }
        for stream in streams {
            stream.stopReceiving(code: cancelCode)
        }
    }
}
