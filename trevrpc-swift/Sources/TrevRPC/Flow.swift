// Flows: the datagrams and message streams of a call, on a connection that has them (native QUIC).
//
// A call gets a flow when its schema marks a streamed direction droppable or unreliable and its
// connection has a ``FlowTransport``. The client sends a message of an unreliable request direction
// as a datagram when it fits and the stack takes it, otherwise on a message stream once the server's
// ANSWER accepted them, and on the call's stream when neither works; the messages of a droppable
// request direction go on message streams, or on the stream. It accepts the server's datagram
// messages and message streams on a call whose responses stream. A direction that sent datagrams
// ends with DATAGRAM_COUNT, so the receiver can wait a little for those still on their way, and one
// that ended message streams with STREAM_COUNT. See Flows, Datagram Messages and Message Streams in
// the protocol specification.

/// Datagram messages a call holds for its caller: more are dropped, since datagrams cannot be
/// paced. They count on top of the read-ahead of the call's stream.
let heldDatagramMessages = 128
let heldDatagramBytes = 64 * 1024

/// How long a call whose responses ended waits for the datagrams DATAGRAM_COUNT announced.
let datagramCountWait = Duration.milliseconds(10)

/// How many message streams a call has open in a direction at once, and how many it reads at once,
/// as in the other runtimes. A sender with more waits; a receiver reads others once one is done.
let messageStreamLimit = 16

/// How many of the server's unidirectional streams a connection holds at once, being read or with a
/// message that waits for its call; the stack holds back the server's later streams until one is
/// done.
let heldMessageStreams = 128

/// What a flow needs of its call.
protocol FlowOwner: AnyObject, Sendable {
    /// The message a message frame carries; throws for one the call cannot accept.
    func decodeFlowMessage(_ frame: Frame) throws(RPCError) -> [UInt8]
    /// Queues datagram messages behind the messages that arrived before them, dropping those the
    /// call has no room for, with their timings, at the same indices, when the flow is timed. It
    /// must not block.
    func deliverDatagramMessages(_ messages: [[UInt8]], timings: [MessageTiming]?)
    /// Queues a message stream's message, with its timing when the flow is timed, once the call read
    /// the response's HEADERS and has room, waiting until then. Returns `false` once the call ended.
    func deliverStreamMessage(_ message: [UInt8], timing: MessageTiming?) async -> Bool
    /// Fails the call.
    func fail(_ error: RPCError)
    /// For tests: the size of a timed message stream's arrival log after each of its reads.
    func observeArrivals(_ count: Int)
}

extension FlowOwner {
    func observeArrivals(_ count: Int) {}
}

/// The flows of one connection: gives calls their flow IDs, and hands each datagram and each of the
/// server's unidirectional streams to the call whose flow it names.
final class FlowTable: FlowReceiver {
    private struct State {
        var flows: [UInt64: Flow] = [:]
        var next: UInt64 = 1
        var closed: String?
        var heldStreams = 0
        var datagramsReceived = 0
        /// The open flows whose calls time their messages: while there are any, the server's
        /// streams are stamped from their first byte, before their flow ID says whose they are.
        var timedFlows = 0
    }

    let transport: any FlowTransport
    private let state = Guarded(State())

    init(_ transport: any FlowTransport) {
        self.transport = transport
        transport.setReceiver(self)
    }

    /// DATAGRAM frames the connection received, for diagnostics.
    var datagramsReceived: Int { state.peek { $0.datagramsReceived } }

    /// Opens a flow for a call, `nil` once the connection closed. IDs count up from 1 and are never
    /// reused on the connection. A `timed` flow stamps the datagrams and message streams it
    /// receives (see ``MessageTiming``).
    func open(
        owner: any FlowOwner, sendsDatagrams: Bool, sendsStreams: Bool, receives: Bool, maxFrameSize: Int,
        timed: Bool = false
    ) -> Flow? {
        state.withLock { state -> Flow? in
            guard state.closed == nil else { return nil }
            let id = state.next
            state.next += 1
            let flow = Flow(
                id: id, table: self, owner: owner, sendsDatagrams: sendsDatagrams, sendsStreams: sendsStreams,
                receives: receives, maxFrameSize: maxFrameSize, timed: timed)
            state.flows[id] = flow
            if timed { state.timedFlows += 1 }
            return flow
        }
    }

    func remove(_ id: UInt64) {
        state.withLock { state in
            if state.flows.removeValue(forKey: id)?.timed == true { state.timedFlows -= 1 }
        }
    }

    // MARK: FlowReceiver

    func receiveDatagram(_ datagram: [UInt8]) {
        let flow = state.withLock { state -> (Flow, Int)? in
            state.datagramsReceived += 1
            guard let (id, start) = datagramFlow(datagram), let flow = state.flows[id] else { return nil }
            return (flow, start)
        }
        if let (flow, start) = flow {
            flow.receiveDatagram(datagram, from: start)
        }
    }

    func receiveStream(_ stream: any ClientStream) {
        Task { await self.route(stream) }
    }

    func connectionClosed(_ reason: String) {
        let flows = state.withLock { state -> [Flow] in
            state.closed = state.closed ?? reason
            state.timedFlows = 0
            defer { state.flows = [:] }
            return Array(state.flows.values)
        }
        for flow in flows {
            flow.connectionClosed(reason)
        }
    }

    /// Reads a stream of the server's until its flow ID, and hands it to that flow's call. A stream
    /// that belongs to no call taking message streams is stopped.
    private func route(_ stream: any ClientStream) async {
        let admitted = await state.wait { state -> Bool? in
            if state.closed != nil { return false }
            guard state.heldStreams < heldMessageStreams else { return nil }
            state.heldStreams += 1
            return true
        }
        guard admitted else {
            stop(stream)
            return
        }
        defer { state.withLock { $0.heldStreams -= 1 } }
        var arrivals: ArrivalLog? = state.peek { $0.timedFlows > 0 } ? ArrivalLog() : nil
        if arrivals != nil { stream.recordArrivals() }
        var reader = MessageStreamReader()
        var ended = false
        while reader.flow == nil {
            let chunk: [UInt8]?
            do {
                chunk = try await stream.read(recording: &arrivals)
            } catch {
                // Reset before its flow ID: it belongs to no call.
                stream.close()
                return
            }
            guard let chunk else {
                ended = true
                break
            }
            if reader.feed(chunk) == .ignored {
                stop(stream)
                return
            }
        }
        guard let id = reader.flow, let intake = state.peek({ $0.flows[id] })?.intake else {
            // Ended before its flow ID, or an unknown or ended flow, or a call whose responses take
            // no message streams.
            if ended { stream.close() } else { stop(stream) }
            return
        }
        await intake.read(stream, reader, ended: ended, arrivals: arrivals)
    }
}

/// Stops a received stream with the cancel code and lets it go.
func stop(_ stream: any ClientStream) {
    stream.stopReceiving(code: cancelCode)
    stream.close()
}

/// One call's flow: its datagrams both ways, the message streams of its requests (``sender``) and
/// of its responses (``intake``), when it has them.
///
/// Datagram messages that arrive before the call has read the response's HEADERS, or its first
/// other frame, are held, within `heldDatagramMessages` and `heldDatagramBytes`, then delivered in
/// arrival order. Every datagram of the flow counts toward DATAGRAM_COUNT, including those dropped.
final class Flow: Sendable {
    private struct State {
        var closed = false
        var sendEnded = false
        var opened = false
        var held: [[UInt8]] = []
        /// The timings of the held messages, at the same indices, when the flow is timed.
        var heldTimings: [MessageTiming] = []
        var heldBytes = 0
        /// Datagrams the stack took, which DATAGRAM_COUNT reports.
        var sent: UInt64 = 0
        var received: UInt64 = 0
        var countWaitOver = false
    }

    let id: UInt64
    /// Sends the requests on message streams, once the server's ANSWER accepted them.
    let sender: MessageStreamSender?
    /// Receives the responses' message streams.
    let intake: MessageStreamIntake?
    private let table: FlowTable
    private weak let owner: (any FlowOwner)?
    private let sendsDatagrams: Bool
    private let receives: Bool
    /// Whether the flow's call times its messages.
    let timed: Bool
    private let state = Guarded(State())

    fileprivate init(
        id: UInt64, table: FlowTable, owner: any FlowOwner, sendsDatagrams: Bool, sendsStreams: Bool, receives: Bool,
        maxFrameSize: Int, timed: Bool
    ) {
        self.id = id
        self.table = table
        self.owner = owner
        self.sendsDatagrams = sendsDatagrams
        self.receives = receives
        self.timed = timed
        sender = sendsStreams ? MessageStreamSender(transport: table.transport, flow: id) : nil
        intake = receives ? MessageStreamIntake(owner: owner, maxFrameSize: maxFrameSize, timed: timed) : nil
    }

    // MARK: Requests

    /// Sends a message frame as a datagram; `false` when it must go another way: the requests are
    /// not unreliable or have ended, it does not fit, or the stack refused it.
    func sendDatagram(_ frame: [UInt8]) async -> Bool {
        guard sendsDatagrams, state.peek({ !$0.sendEnded && !$0.closed }) else { return false }
        let datagram = encodeDatagram(flow: id, frame: frame)
        guard datagram.count <= table.transport.maxDatagramSize, await table.transport.sendDatagram(datagram) else {
            return false
        }
        state.withLock { $0.sent += 1 }
        return true
    }

    /// Ends the request direction normally, once its message streams have gone out: returns the
    /// DATAGRAM_COUNT and the STREAM_COUNT to write before its end, for the datagrams and message
    /// streams it sent.
    func endSend() async -> [UInt8] {
        let sent = state.withLock { state -> UInt64 in
            state.sendEnded = true
            return state.sent
        }
        var counts: [UInt8] = []
        if sent > 0 {
            appendFrame(.datagramCount, Varint.encode(sent), to: &counts)
        }
        if let finished = await sender?.end(), finished > 0 {
            appendFrame(.streamCount, Varint.encode(finished), to: &counts)
        }
        return counts
    }

    // MARK: Responses

    fileprivate func receiveDatagram(_ datagram: [UInt8], from start: Int) {
        let arrived: ContinuousClock.Instant? = timed ? .now : nil
        let accepted = state.withLock { state -> Bool in
            guard receives && !state.closed else { return false }
            state.received += 1
            return true
        }
        guard accepted, let owner, let frames = datagramFrames(datagram, from: start) else { return }
        var messages: [[UInt8]] = []
        var timings: [MessageTiming]?
        if let arrived {
            timings = frames.map { MessageTiming.datagram(at: arrived, wireSize: $0.wireSize) }
        }
        for (frame, _) in frames {
            // A message the call cannot take drops its datagram whole.
            guard let message = try? owner.decodeFlowMessage(frame) else { return }
            messages.append(message)
        }
        // Delivered under the flow's lock, so that a datagram never overtakes the held ones `open`
        // delivers. The call's lock, which delivery takes, never calls into the flow.
        state.withLock { state in
            guard !state.closed else { return }
            if state.opened {
                owner.deliverDatagramMessages(messages, timings: timings)
                return
            }
            for (index, message) in messages.enumerated() {
                if !state.held.isEmpty
                    && (state.held.count >= heldDatagramMessages
                        || state.heldBytes + message.count > heldDatagramBytes)
                {
                    break
                }
                state.held.append(message)
                if let timings { state.heldTimings.append(timings[index]) }
                state.heldBytes += message.count
            }
        }
    }

    /// The call read the response's HEADERS, or its first other frame: held messages are delivered,
    /// and later ones as they arrive.
    func open() {
        // Under the flow's lock, as `receiveDatagram` delivers: a datagram that arrives meanwhile
        // waits, and joins the responses after the held ones.
        state.withLock { state in
            guard !state.opened else { return }
            state.opened = true
            if !state.held.isEmpty {
                owner?.deliverDatagramMessages(state.held, timings: timed ? state.heldTimings : nil)
            }
            state.held = []
            state.heldTimings = []
            state.heldBytes = 0
        }
    }

    /// Waits until `count` datagrams have arrived, at most `datagramCountWait`, or the flow closes.
    func awaitDatagrams(_ count: UInt64) async {
        guard state.peek({ $0.received < count && !$0.closed }) else { return }
        let timer = Task {
            try? await Task.sleep(for: datagramCountWait)
            state.withLock { $0.countWaitOver = true }
        }
        _ = await state.wait { state in
            state.received >= count || state.closed || state.countWaitOver ? true : nil
        }
        timer.cancel()
    }

    /// Ends the flow: no more datagrams or message streams are sent, the request message streams
    /// still being written are reset, the response message streams still being read are stopped,
    /// and later datagrams and streams are dropped.
    func close() {
        let first = state.withLock { state -> Bool in
            defer { state.closed = true }
            state.held = []
            state.heldTimings = []
            state.heldBytes = 0
            return !state.closed
        }
        guard first else { return }
        sender?.abandon()
        intake?.end()
        table.remove(id)
    }

    /// The connection closed under the call: a response that waits for message streams will not get
    /// them.
    fileprivate func connectionClosed(_ reason: String) {
        intake?.end(connectionClosed: reason)
        close()
    }
}
