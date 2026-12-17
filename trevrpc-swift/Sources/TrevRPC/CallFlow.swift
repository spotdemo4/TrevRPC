// A call's flow: where its messages travel when its method is droppable or unreliable (see
// Flow.swift), and how the messages of its datagrams and message streams join its responses.

import Synchronization

extension CallCore: FlowOwner {
    /// Opens the call's flow on `connection`, when its schema marks a streamed direction droppable or
    /// unreliable and the connection has datagrams and unidirectional streams. Responses are
    /// accepted as datagrams and on message streams whenever they stream, and requests are sent on
    /// message streams once the server's ANSWER accepts them.
    func openFlow(on connection: Channel.Connection) -> Flow? {
        let requests = kind.streamsRequests && requestDelivery != .reliable
        let responses = kind.streamsResponses
        guard requests || (responses && responseDelivery != .reliable), let flows = connection.flows,
            let flow = flows.open(
                owner: self, sendsDatagrams: requests && requestDelivery == .unreliable, sendsStreams: requests,
                receives: responses, maxFrameSize: maxFrameSize, timed: timed)
        else { return nil }
        let attached = state.withLock { state -> Bool in
            guard state.end == nil && state.error == nil else { return false }
            state.flow = flow
            return true
        }
        guard attached else {
            flow.close()
            return nil
        }
        return flow
    }

    /// The sender of the call's request message streams, if it has one.
    var flowSender: MessageStreamSender? {
        state.withLock { $0.flow }?.sender
    }

    /// Sends a request's MESSAGE frame as a datagram or on a message stream, where the call's flow
    /// allows; `false` when it goes on the call's stream instead. A message that waits for a
    /// message stream never falls back to the stream, and is dropped by a supersede that selected it
    /// since it began (see `MessageStreamSender.begin(_:)`).
    func sendOnFlow(_ frame: [UInt8]) async throws(RPCError) -> Bool {
        guard let flow = state.withLock({ $0.flow }) else { return false }
        if await flow.sendDatagram(frame) { return true }
        guard let sender = flow.sender, sender.isEnabled else { return false }
        let priority = request.priority.map { Priority(urgency: $0.urgency, incremental: $0.incremental) }
        let outcome = await withTaskCancellationHandler {
            await sender.send(frame, priority: priority)
        } onCancel: {
            self.cancel()
        }
        switch outcome {
        case .sent: return true
        case .failed(let error): throw uploadError(streamFailure(error))
        }
    }

    /// Abandons the request messages sent on message streams that are still being written, and those
    /// that wait for one, when `filters` select them: every one without filters.
    func supersedeRequests(_ filters: [SupersedeFilter]) {
        flowSender?.supersede(filters)
    }

    /// Ends the call's requests on its flow, once their message streams have gone out: the
    /// DATAGRAM_COUNT and STREAM_COUNT to write before the end of the request stream.
    func endFlowRequests() async -> [UInt8] {
        guard let flow = state.withLock({ $0.flow }) else { return [] }
        return await withTaskCancellationHandler {
            await flow.endSend()
        } onCancel: {
            self.cancel()
        }
    }

    /// Ends the call's responses on its flow, after their STATUS: once the datagrams DATAGRAM_COUNT
    /// announced arrived, or after a short wait for them, and the message streams STREAM_COUNT
    /// announced were counted, however long that takes; later ones are dropped. Returns the call's
    /// error when the connection closed before every counted stream arrived.
    func endFlowResponses(_ grammar: ResponseGrammar) async -> RPCError? {
        guard kind.streamsResponses, let flow = state.withLock({ $0.flow }) else { return nil }
        await flow.awaitDatagrams(grammar.datagramCount)
        var failure: RPCError?
        if let intake = flow.intake, let reason = await intake.awaitStreams(grammar.streamCount) {
            failure = RPCError(.unavailable, "transport unavailable: \(reason)")
        }
        flow.close()
        return failure
    }

    // MARK: FlowOwner

    func decodeFlowMessage(_ frame: Frame) throws(RPCError) -> [UInt8] {
        switch frame.type {
        case .message:
            return frame.payload
        case .zstdMessage:
            // Compressed with a dictionary the call accepts, as a message on the call's stream is.
            guard let compression = state.withLock({ $0.compression }) else {
                throw RPCError(.internal, "compressed message before the call negotiated compression")
            }
            return try compression.decode(frame, maxSize: maxFrameSize)
        default:
            // ZSTD_STREAM_MESSAGE never leaves the call's stream.
            throw RPCError(
                .internal, "frame of type \(frame.type.rawValue) in a datagram or on a message stream")
        }
    }

    func deliverDatagramMessages(_ messages: [[UInt8]], timings: [MessageTiming]?) {
        let waiters = state.withLock { state -> [CheckedContinuation<Void, Never>] in
            guard state.error == nil && state.end == nil else { return [] }
            for (index, message) in messages.enumerated() {
                // Datagrams cannot be paced, so those the call has no room for are dropped.
                guard message.count <= maxFrameSize,
                    state.queuedCount < readAheadMessages + heldDatagramMessages,
                    state.queuedBytes + message.count <= readAheadBytes + heldDatagramBytes
                else { continue }
                state.queue.append(message)
                if timed { state.timings.append(timings?[index]) }
                state.queuedBytes += message.count
            }
            return state.takeWaiters()
        }
        for waiter in waiters { waiter.resume() }
    }

    func deliverStreamMessage(_ message: [UInt8], timing: MessageTiming?) async -> Bool {
        while true {
            let delivered = state.withLock { state -> (Bool, [CheckedContinuation<Void, Never>])? in
                if state.error != nil || state.end != nil { return (false, []) }
                guard state.headers != nil && Self.hasRoom(state) else { return nil }
                state.queue.append(message)
                if timed { state.timings.append(timing) }
                state.queuedBytes += message.count
                return (true, state.takeWaiters())
            }
            if let (delivered, waiters) = delivered {
                for waiter in waiters { waiter.resume() }
                return delivered
            }
            await wait { state in
                state.error != nil || state.end != nil || (state.headers != nil && Self.hasRoom(state))
            }
        }
    }

    /// Whether the read-ahead queue takes another message.
    private static func hasRoom(_ state: State) -> Bool {
        state.queuedCount == 0 || (state.queuedCount < readAheadMessages && state.queuedBytes < readAheadBytes)
    }
}
