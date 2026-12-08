// A QMux session over a TLS connection: QUIC's bidirectional streams and flow control, on the
// channel's event loop, which owns every bit of the session's state.
//
// The session keeps the bounds of the QUIC transport: a write waits until the stream's unsent bytes
// drop to `sendLowWater`, and stream receive credit follows what the call has read, so a slow call
// holds the server at the stream window. Connection credit is returned as data arrives, since
// frames still arriving on many streams at once would otherwise fill the connection window with
// parts no call can take. Streams send by their call's priority (see `SendQueue`), as the other
// runtimes' QMux senders schedule them.
//
// A client opens only bidirectional streams, and lets the server open none. Datagrams are refused,
// so unreliable methods stay on the stream.

import NIOCore
import TrevRPC

/// A write returns once at most this many of the stream's bytes are still unsent.
let sendLowWater = 64 * 1024

/// How much of an incremental stream a turn sends before the next one of its urgency gets one.
let streamQuantum = 16 * 1024

let urgencies = 8

/// How long a closing session may take to send its CONNECTION_CLOSE before the connection is
/// aborted, as when the peer stopped reading and the send buffer is full.
let closeGrace = TimeAmount.seconds(1)

/// The session's side of one stream: its send buffer, offsets and credit. Event loop only.
final class StreamState {
    let id: UInt64
    let client: QMuxClientStream
    var pending = ByteBuffer()
    var sent: UInt64 = 0
    var sendMax: UInt64
    var finRequested = false
    var finSent = false
    var resetSent = false
    /// Whether the stream is in the send queue.
    var ready = false
    /// A write waiting for the stream's unsent bytes to drop to `sendLowWater`.
    var drainWaiter: CheckedContinuation<Void, any Error>?
    var received: UInt64 = 0
    var receiveMax: UInt64
    var receiveConsumed: UInt64 = 0
    /// Bytes delivered to the call that it has not read yet.
    var held: UInt64 = 0
    var finalSize: UInt64?
    var finReceived = false
    var resetReceived = false
    /// Nobody reads the stream any more: what still arrives is credited at once.
    var readCancelled = false
    /// The priority the stream sends by: urgency 3, incremental, unless its call has one.
    var urgency = 3
    var incremental = true
    /// Where the stream ranks among the non-incremental streams of its urgency.
    var order = 0

    init(id: UInt64, client: QMuxClientStream, sendMax: UInt64, receiveMax: UInt64) {
        self.id = id
        self.client = client
        self.sendMax = sendMax
        self.receiveMax = receiveMax
    }

    var sendDone: Bool { finSent || resetSent }
    var receiveDone: Bool { finalSize != nil && received == finalSize }
}

/// What one STREAM frame of a stream's turn did.
enum Turn {
    /// The record is full; the stream keeps its place.
    case noRoom
    /// It sent, and has more to send.
    case more
    /// It is blocked on the connection's credit, which MAX_DATA lifts; it stays queued.
    case blocked
    /// It left the queue: it sent everything, ended, or is blocked on its own credit, which
    /// MAX_STREAM_DATA lifts.
    case done
}

/// The streams that may have something to send, by priority, with the meaning of RFC 9218's urgency
/// and incremental parameters: a more urgent stream always sends first, and at one urgency the
/// streams that are not incremental send one at a time, in the order they were given their
/// priority, ahead of the incremental ones, which take turns of `streamQuantum` bytes. A stream is
/// queued while its `ready` is set; one that ended clears it and is dropped when its turn comes.
struct SendQueue {
    /// Per urgency, the non-incremental streams, by order.
    var sequential = [[StreamState]](repeating: [], count: urgencies)
    /// Per urgency, the incremental streams, in turn order.
    var shared = [[StreamState]](repeating: [], count: urgencies)
    private var nextOrder = 0

    /// Queues the stream by its priority, unless it is queued.
    mutating func push(_ state: StreamState) {
        guard !state.ready else { return }
        state.ready = true
        if state.incremental {
            shared[state.urgency].append(state)
        } else {
            var index = sequential[state.urgency].count
            while index > 0 && sequential[state.urgency][index - 1].order > state.order { index -= 1 }
            sequential[state.urgency].insert(state, at: index)
        }
    }

    /// Gives a stream that is not queued its call's priority.
    mutating func prioritize(_ state: StreamState, _ priority: Priority) {
        state.urgency = Int(min(priority.urgency, UInt32(urgencies - 1)))
        state.incremental = priority.incremental
        if !priority.incremental {
            nextOrder += 1
            state.order = nextOrder
        }
    }

    /// Gives a stream a new priority while its call runs, moving it in the queue if it is queued. A
    /// stream that is not incremental then goes after those of its urgency that were given their
    /// priority before.
    mutating func reprioritize(_ state: StreamState, _ priority: Priority) {
        guard state.ready else {
            prioritize(state, priority)
            return
        }
        if state.incremental {
            shared[state.urgency].removeAll { $0 === state }
        } else {
            sequential[state.urgency].removeAll { $0 === state }
        }
        state.ready = false
        prioritize(state, priority)
        push(state)
    }

    var hasPending: Bool {
        func pending(_ levels: [[StreamState]]) -> Bool {
            levels.contains { level in level.contains { $0.pending.readableBytes > 0 } }
        }
        return pending(sequential) || pending(shared)
    }

    mutating func clear() {
        sequential = [[StreamState]](repeating: [], count: urgencies)
        shared = [[StreamState]](repeating: [], count: urgencies)
    }
}

/// A QMux session, as the handler of its TLS channel.
final class QMuxSession: ChannelInboundHandler, @unchecked Sendable {
    // @unchecked: every method runs on the channel's event loop, apart from the ones that say they
    // hop to it.
    typealias InboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    let eventLoop: any EventLoop
    let local: Parameters
    let maxFrameSize: Int
    private(set) var peer: Parameters?
    private var context: ChannelHandlerContext?
    private var inbound = ByteBuffer()

    private var states: [UInt64: StreamState] = [:]
    private var opened: UInt64 = 0
    private var openMax: UInt64 = 0
    private var openWaiters: [UInt64: CheckedContinuation<Void, any Error>] = [:]
    /// Openers cancelled before their wait was registered, which must not register it.
    private var cancelledOpeners: Set<UInt64> = []
    private var nextWaiter: UInt64 = 0

    private var connectionSendMax: UInt64 = 0
    private var connectionSent: UInt64 = 0
    private var connectionReceiveWindow: UInt64
    private var connectionReceiveMax: UInt64
    private var connectionReceived: UInt64 = 0
    private var connectionConsumed: UInt64 = 0
    private var sendMaxData = false
    private var streamCredit: Set<UInt64> = []
    private var control: [[UInt8]]
    private var queue = SendQueue()
    private var blocked: [ObjectIdentifier: StreamState] = [:]
    private var pingReceived: UInt64?
    private var sendPingReply = false

    private var idleTimeout: TimeAmount = .zero
    private var lastActivity = NIODeadline.now()
    /// When the record being handled arrived, once a stream that times its messages asked.
    private var recordArrival: ContinuousClock.Instant?
    private var idleTimer: RepeatedTask?
    private var flushScheduled = false
    private var closeFrame: [UInt8]?
    private var abortTimer: Scheduled<Void>?

    /// Why the session ended, once it has.
    private(set) var error: RPCError?
    /// Completes once the server's transport parameters arrived.
    let handshake: EventLoopPromise<Void>
    private var handshakeDone = false
    /// Called once the session ends.
    var onClose: (@Sendable () -> Void)?

    init(eventLoop: any EventLoop, parameters: Parameters, maxFrameSize: Int) {
        self.eventLoop = eventLoop
        local = parameters
        self.maxFrameSize = maxFrameSize
        connectionReceiveWindow = parameters.initialMaxData
        connectionReceiveMax = parameters.initialMaxData
        control = [parameters.encode()]
        handshake = eventLoop.makePromise()
    }

    // MARK: Channel events

    func handlerAdded(context: ChannelHandlerContext) {
        self.context = context
        if context.channel.isActive { scheduleFlush() }
    }

    func channelActive(context: ChannelHandlerContext) {
        scheduleFlush()
        context.fireChannelActive()
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        var buffer = unwrapInboundIn(data)
        inbound.writeBuffer(&buffer)
        do {
            try readRecords()
        } catch {
            fail(error)
        }
    }

    func channelWritabilityChanged(context: ChannelHandlerContext) {
        if context.channel.isWritable { scheduleFlush() }
        context.fireChannelWritabilityChanged()
    }

    func channelInactive(context: ChannelHandlerContext) {
        terminated(unavailable("connection closed by the server"))
        context.fireChannelInactive()
    }

    /// A channel that never connected goes without channelInactive.
    func handlerRemoved(context: ChannelHandlerContext) {
        terminated(unavailable("connection closed"))
        self.context = nil
    }

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        terminated(unavailable("\(error)"))
        context.close(promise: nil)
    }

    // MARK: Streams, from calls (these hop to the event loop)

    /// Opens a bidirectional stream, waiting for the server's stream limit.
    func openStream(priority: Priority?) async throws -> QMuxClientStream {
        let waiter = eventLoop.submit {
            self.nextWaiter += 1
            return self.nextWaiter
        }
        let id = try await waiter.get()
        defer { eventLoop.execute { self.cancelledOpeners.remove(id) } }
        while true {
            try Task.checkCancellation()
            let ready = try await eventLoop.submit { () throws -> QMuxClientStream? in
                if let error = self.error { throw error }
                guard self.opened < self.openMax, let peer = self.peer else { return nil }
                let streamID = self.opened << 2
                self.opened += 1
                let client = QMuxClientStream(session: self, id: streamID)
                let state = StreamState(
                    id: streamID, client: client, sendMax: peer.initialMaxStreamDataBidiRemote,
                    receiveMax: self.local.initialMaxStreamDataBidiLocal)
                if let priority { self.queue.prioritize(state, priority) }
                self.states[streamID] = state
                return client
            }.get()
            if let ready { return ready }
            try await withTaskCancellationHandler {
                try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, any Error>) in
                    eventLoop.execute {
                        if let error = self.error {
                            continuation.resume(throwing: error)
                        } else if self.cancelledOpeners.contains(id) {
                            continuation.resume(throwing: CancellationError())
                        } else if self.opened < self.openMax {
                            continuation.resume()
                        } else {
                            self.openWaiters[id] = continuation
                        }
                    }
                }
            } onCancel: {
                // This can run before the wait registers, when the task was cancelled already.
                self.eventLoop.execute {
                    self.cancelledOpeners.insert(id)
                    self.openWaiters.removeValue(forKey: id)?.resume(throwing: CancellationError())
                }
            }
        }
    }

    /// Queues `data`, and the end of the stream with `end`, and resumes `continuation` once at most
    /// `sendLowWater` of the stream's bytes are unsent.
    func write(_ id: UInt64, _ data: [UInt8], end: Bool, _ continuation: CheckedContinuation<Void, any Error>) {
        guard let state = states[id], !state.sendDone, error == nil else {
            continuation.resume(throwing: sendFailure(states[id]))
            return
        }
        state.pending.writeBytes(data)
        if end { state.finRequested = true }
        queue.push(state)
        scheduleFlush()
        if state.pending.readableBytes <= sendLowWater {
            continuation.resume()
        } else {
            state.drainWaiter = continuation
            blocked[ObjectIdentifier(state)] = state
        }
    }

    /// Why a write to `state` cannot go out.
    private func sendFailure(_ state: StreamState?) -> any Error {
        if let error { return StreamError.connectionClosed(error.message) }
        if let code = state?.client.stoppedCode { return StreamError.stopped(code: code) }
        return StreamError.stopped(code: 0)
    }

    /// The call changed its priority: what the stream has not sent goes by the new one, from the
    /// next record.
    func prioritize(_ id: UInt64, _ priority: Priority) {
        guard let state = states[id], !state.sendDone else { return }
        queue.reprioritize(state, priority)
    }

    /// The call read `size` bytes of the stream: they go back to the server as stream credit.
    func release(_ id: UInt64, _ size: Int) {
        // A stream whose call stopped reading, or that closed, between the read and this release had
        // what it held credited then.
        guard let state = states[id], !state.readCancelled else { return }
        state.held -= UInt64(size)
        streamConsumed(state, UInt64(size))
    }

    func resetSend(_ id: UInt64, code: UInt64) {
        guard let state = states[id] else { return }
        reset(state, code: code)
        maybeForget(state)
    }

    func stopReceiving(_ id: UInt64, code: UInt64) {
        guard let state = states[id], error == nil else { return }
        if !(state.receiveDone || state.resetReceived) {
            control.append(stopSendingFrame(id, code: code))
            scheduleFlush()
        }
        cancelRead(state)
    }

    /// The call is done with the stream: what it holds, and what still arrives, is credited.
    func finished(_ id: UInt64) {
        guard let state = states[id] else { return }
        cancelRead(state)
    }

    /// Resets the send side unless it already ended: QMux delivers what was sent, so a stream whose
    /// FIN went out is complete.
    private func reset(_ state: StreamState, code: UInt64) {
        guard !state.sendDone, error == nil else { return }
        state.resetSent = true
        state.pending.clear()
        // The queue drops it when its turn comes.
        state.ready = false
        blocked.removeValue(forKey: ObjectIdentifier(state))
        state.drainWaiter.take()?.resume(throwing: StreamError.connectionClosed("the send side was reset"))
        control.append(resetStreamFrame(state.id, code: code, finalSize: state.sent))
        scheduleFlush()
    }

    private func cancelRead(_ state: StreamState) {
        if !state.readCancelled {
            state.readCancelled = true
            let held = state.held
            state.held = 0
            streamConsumed(state, held)
        }
        maybeForget(state)
    }

    /// Forgets a stream once both sides ended on the wire and its call is done with it.
    private func maybeForget(_ state: StreamState) {
        guard state.sendDone, state.receiveDone || state.resetReceived, state.readCancelled else { return }
        guard states.removeValue(forKey: state.id) != nil else { return }
        state.ready = false
        blocked.removeValue(forKey: ObjectIdentifier(state))
        streamCredit.remove(state.id)
    }

    /// Returns `size` received bytes of the stream as stream credit to the server.
    private func streamConsumed(_ state: StreamState, _ size: UInt64) {
        guard size > 0 else { return }
        state.receiveConsumed += size
        let window = local.initialMaxStreamDataBidiLocal
        if state.finalSize == nil && !state.readCancelled && state.receiveMax - state.receiveConsumed <= window / 2 {
            state.receiveMax = state.receiveConsumed + window
            streamCredit.insert(state.id)
            scheduleFlush()
        }
    }

    /// Returns `size` received bytes as connection credit to the server.
    private func connectionConsumedBytes(_ size: UInt64) {
        guard size > 0 else { return }
        connectionConsumed += size
        if connectionReceiveMax - connectionConsumed <= connectionReceiveWindow / 2 {
            connectionReceiveMax = connectionConsumed + connectionReceiveWindow
            sendMaxData = true
            scheduleFlush()
        }
    }

    // MARK: Reading

    private func readRecords() throws {
        let limit = local.maxRecordSize
        // What was read goes, whether the loop ends at a partial record or after the last one.
        defer { inbound.discardReadBytes() }
        while error == nil {
            guard let first = inbound.getInteger(at: inbound.readerIndex, as: UInt8.self) else { return }
            let headerLength = 1 << Int(first >> 6)
            guard inbound.readableBytes >= headerLength,
                let header = inbound.getBytes(at: inbound.readerIndex, length: headerLength),
                let (size, _) = Varint.decode(header, at: 0)
            else { return }
            guard size <= limit else {
                throw QMuxError(.frameEncoding, 0, "record of \(size) bytes exceeds max_record_size \(limit)")
            }
            guard inbound.readableBytes >= headerLength + Int(size) else { return }
            inbound.moveReaderIndex(forwardBy: headerLength)
            let data = inbound.readBytes(length: Int(size))!
            lastActivity = .now()
            recordArrival = nil
            try handleRecord(data)
        }
    }

    /// When the record whose frames are being handled arrived, for the streams that time their
    /// messages: the clock is read once per record, and only when one asks.
    func arrivalTime() -> ContinuousClock.Instant {
        if let at = recordArrival { return at }
        let at = ContinuousClock.now
        recordArrival = at
        return at
    }

    private func handleRecord(_ data: [UInt8]) throws(QMuxError) {
        for frame in try parseFrames(data) {
            guard error == nil else { return }
            if peer == nil && frame.type != FrameCode.transportParameters {
                throw QMuxError(.protocolViolation, frame.type, "first frame is not QX_TRANSPORT_PARAMETERS")
            }
            try handleFrame(frame)
        }
    }

    private func handleFrame(_ frame: QMuxFrame) throws(QMuxError) {
        let type = frame.type
        switch type {
        case FrameCode.stream...(FrameCode.stream | 0x07):
            try onStreamFrame(frame)
        case FrameCode.maxStreamData:
            if let state = try state(frame.streamID, type), frame.maximum > state.sendMax {
                state.sendMax = frame.maximum
                if state.pending.readableBytes > 0 || (state.finRequested && !state.finSent) {
                    queue.push(state)
                    scheduleFlush()
                }
            }
        case FrameCode.maxData:
            if frame.maximum > connectionSendMax {
                connectionSendMax = frame.maximum
                scheduleFlush()
            }
        case FrameCode.resetStream:
            try onResetStream(frame)
        case FrameCode.stopSending:
            if let state = try state(frame.streamID, type), !state.sendDone {
                state.client.stopped(code: frame.code)
                let waiter = state.drainWaiter.take()
                reset(state, code: frame.code)
                waiter?.resume(throwing: StreamError.stopped(code: frame.code))
                maybeForget(state)
            }
        case FrameCode.maxStreamsBidi, FrameCode.maxStreamsUni, FrameCode.streamsBlockedBidi,
            FrameCode.streamsBlockedUni:
            guard frame.maximum <= maxStreamCount else {
                throw QMuxError(.frameEncoding, type, "\(frame.maximum) exceeds 2^60")
            }
            if type == FrameCode.maxStreamsBidi && frame.maximum > openMax {
                openMax = frame.maximum
                wakeOpeners()
            }
        case FrameCode.streamDataBlocked:
            _ = try state(frame.streamID, type)
        case FrameCode.connectionClose, FrameCode.applicationClose:
            let text = String(decoding: frame.reason, as: UTF8.self)
            terminated(
                unavailable("connection closed by the server: \(text.isEmpty ? "error code \(frame.code)" : text)"))
        case FrameCode.ping:
            if let previous = pingReceived, frame.sequence <= previous {
                throw QMuxError(.protocolViolation, type, "QX_PING sequence number \(frame.sequence) is not increasing")
            }
            pingReceived = frame.sequence
            sendPingReply = true
            scheduleFlush()
        case FrameCode.pingResponse:
            // This endpoint sends no QX_PING, so no response is ever due.
            throw QMuxError(.protocolViolation, type, "QX_PING response \(frame.sequence) was never requested")
        case FrameCode.transportParameters:
            try onParameters(frame)
        case FrameCode.datagram, FrameCode.datagramWithLength:
            throw QMuxError(.protocolViolation, type, "DATAGRAM frame without max_datagram_frame_size")
        default:
            // PADDING and DATA_BLOCKED need nothing.
            break
        }
    }

    /// The stream a frame names; `nil` for one that ended and was forgotten. The server may open no
    /// streams.
    private func state(_ streamID: UInt64, _ type: UInt64) throws(QMuxError) -> StreamState? {
        guard streamID & 1 == 0 else {
            throw QMuxError(.streamLimit, type, "stream \(streamID) exceeds the stream limit 0")
        }
        guard streamID & 2 == 0, streamID >> 2 < opened else {
            throw QMuxError(.streamState, type, "stream \(streamID) was never opened")
        }
        return states[streamID]
    }

    private func onParameters(_ frame: QMuxFrame) throws(QMuxError) {
        guard peer == nil else {
            throw QMuxError(.protocolViolation, frame.type, "repeated QX_TRANSPORT_PARAMETERS")
        }
        let parameters = try Parameters.decode(frame.data)
        peer = parameters
        openMax = parameters.initialMaxStreamsBidi
        connectionSendMax = parameters.initialMaxData
        let timeouts = [local.maxIdleTimeout, parameters.maxIdleTimeout].filter { $0 > 0 }
        if let timeout = timeouts.min() {
            idleTimeout = .milliseconds(Int64(timeout))
            let tick = TimeAmount.nanoseconds(max(idleTimeout.nanoseconds / 4, 10_000_000))
            idleTimer = eventLoop.scheduleRepeatedTask(initialDelay: tick, delay: tick) { [weak self] _ in
                self?.checkIdle()
            }
        }
        handshakeDone = true
        handshake.succeed()
        wakeOpeners()
    }

    private func onStreamFrame(_ frame: QMuxFrame) throws(QMuxError) {
        guard let state = try state(frame.streamID, frame.type) else {
            // The stream ended and every byte up to its final size arrived: a conforming peer sends
            // nothing more. Data would skip the flow control checks, so it ends the connection,
            // while an empty frame costs nothing to ignore.
            if !frame.data.isEmpty {
                throw QMuxError(.finalSize, frame.type, "stream \(frame.streamID) data beyond its final size")
            }
            return
        }
        let size = UInt64(frame.data.count)
        let end = frame.offset + size
        if let finalSize = state.finalSize, end > finalSize || (frame.fin && end != finalSize) {
            throw QMuxError(.finalSize, frame.type, "stream \(frame.streamID) data beyond its final size")
        }
        guard frame.offset == state.received else {
            throw QMuxError(
                .protocolViolation, frame.type,
                "stream \(frame.streamID) data at offset \(frame.offset), expected \(state.received)")
        }
        guard end <= state.receiveMax else {
            throw QMuxError(.flowControl, frame.type, "stream \(frame.streamID) exceeds its flow control limit")
        }
        connectionReceived += size
        guard connectionReceived <= connectionReceiveMax else {
            throw QMuxError(.flowControl, frame.type, "connection flow control limit exceeded")
        }
        state.received = end
        if frame.fin {
            state.finalSize = end
            state.finReceived = true
        }
        if state.readCancelled || state.resetReceived {
            streamConsumed(state, size)
            connectionConsumedBytes(size)
            maybeForget(state)
            return
        }
        state.held += size
        connectionConsumedBytes(size)
        state.client.received(Array(frame.data), fin: frame.fin)
    }

    private func onResetStream(_ frame: QMuxFrame) throws(QMuxError) {
        guard let state = try state(frame.streamID, frame.type) else { return }
        // Every byte arrived already, so the reset changes nothing.
        if state.finReceived && frame.finalSize == state.finalSize { return }
        if let finalSize = state.finalSize, frame.finalSize != finalSize {
            throw QMuxError(.finalSize, frame.type, "stream \(frame.streamID) reset with an inconsistent final size")
        }
        guard frame.finalSize >= state.received else {
            throw QMuxError(.finalSize, frame.type, "stream \(frame.streamID) reset with an inconsistent final size")
        }
        guard frame.finalSize <= state.receiveMax else {
            throw QMuxError(
                .flowControl, frame.type, "stream \(frame.streamID) final size exceeds its flow control limit")
        }
        let unsent = frame.finalSize - state.received
        connectionReceived += unsent
        guard connectionReceived <= connectionReceiveMax else {
            throw QMuxError(.flowControl, frame.type, "connection flow control limit exceeded")
        }
        state.received = frame.finalSize
        state.finalSize = frame.finalSize
        if !state.resetReceived {
            state.resetReceived = true
            // Bytes that will never arrive count as read.
            streamConsumed(state, unsent)
            connectionConsumedBytes(unsent)
            if !state.readCancelled { state.client.failed(.reset(code: frame.code)) }
        }
        maybeForget(state)
    }

    private func wakeOpeners() {
        let waiters = openWaiters
        openWaiters = [:]
        for waiter in waiters.values {
            if let error { waiter.resume(throwing: error) } else { waiter.resume() }
        }
    }

    // MARK: Writing

    /// Writes what waits to be sent on the next event loop tick, once for everything queued until
    /// then.
    private func scheduleFlush() {
        guard !flushScheduled else { return }
        flushScheduled = true
        eventLoop.execute { self.flushRecords() }
    }

    private func flushRecords() {
        flushScheduled = false
        guard let context else { return }
        var wrote = false
        while context.channel.isWritable, let frames = buildRecord() {
            context.write(wrapOutboundOut(recordBuffer(frames, context.channel.allocator)), promise: nil)
            lastActivity = .now()
            wrote = true
        }
        if let closing = closeFrame {
            closeFrame = nil
            let channel = context.channel
            let flushed = context.writeAndFlush(wrapOutboundOut(recordBuffer(closing, context.channel.allocator)))
            flushed.whenComplete { _ in channel.close(promise: nil) }
            armAbort()
            return
        }
        if wrote { context.flush() }
        checkDrained()
    }

    private func checkDrained() {
        for (key, state) in blocked where state.pending.readableBytes <= sendLowWater {
            blocked.removeValue(forKey: key)
            state.drainWaiter.take()?.resume()
        }
    }

    /// The frames of the next record, or `nil` when nothing waits to be sent.
    private func buildRecord() -> [UInt8]? {
        if error != nil { return nil }
        let peerLimit = peer?.maxRecordSize ?? defaultMaxRecordSize
        let limit = Int(min(peerLimit, UInt64(recordSize)))
        var out: [UInt8] = []
        while let first = control.first, out.count + first.count <= limit {
            out.append(contentsOf: control.removeFirst())
        }
        if !control.isEmpty { return out }
        guard peer != nil else { return out.isEmpty ? nil : out }
        if sendMaxData {
            out.append(contentsOf: maxDataFrame(connectionReceiveMax))
            sendMaxData = false
        }
        while out.count + 17 <= limit, let id = streamCredit.popFirst() {
            if let state = states[id], state.finalSize == nil {
                out.append(contentsOf: maxStreamDataFrame(id, state.receiveMax))
            }
        }
        if sendPingReply, let sequence = pingReceived {
            out.append(contentsOf: pingFrame(FrameCode.pingResponse, sequence: sequence))
            sendPingReply = false
        }
        appendStreamData(&out, limit)
        return out.isEmpty ? nil : out
    }

    /// Appends STREAM frames of the queued streams by priority until the record is full or none may
    /// send more: per urgency, the non-incremental streams one at a time, each as much as it may,
    /// then the incremental ones in turns of `streamQuantum`.
    private func appendStreamData(_ out: inout [UInt8], _ limit: Int) {
        let start = out.count
        for urgency in 0..<urgencies {
            if appendSequential(&out, limit, urgency) { break }
            if appendShared(&out, limit, urgency) { break }
        }
        // Another record for what is left, but only after progress: a stream blocked on the
        // connection's credit waits for MAX_DATA, which schedules a flush.
        if out.count > start && queue.hasPending { scheduleFlush() }
    }

    private func appendSequential(_ out: inout [UInt8], _ limit: Int, _ urgency: Int) -> Bool {
        let level = queue.sequential[urgency]
        var kept: [StreamState] = []
        for (index, state) in level.enumerated() {
            var turn = Turn.more
            while turn == .more { turn = sendTurn(&out, limit, state, quantum: limit) }
            if turn == .noRoom {
                queue.sequential[urgency] = kept + level[index...]
                return true
            }
            if turn == .blocked { kept.append(state) }
        }
        queue.sequential[urgency] = kept
        return false
    }

    private func appendShared(_ out: inout [UInt8], _ limit: Int, _ urgency: Int) -> Bool {
        var turns = queue.shared[urgency]
        defer { queue.shared[urgency] = turns }
        while !turns.isEmpty {
            var again: [StreamState] = []
            var kept: [StreamState] = []
            for (index, state) in turns.enumerated() {
                let turn = sendTurn(&out, limit, state, quantum: streamQuantum)
                if turn == .noRoom {
                    turns = kept + turns[index...] + again
                    return true
                }
                if turn == .more { again.append(state) } else if turn == .blocked { kept.append(state) }
            }
            turns = kept + again
            if again.isEmpty { break }
        }
        return false
    }

    /// Appends one STREAM frame of at most `quantum` bytes of the stream, or its FIN.
    private func sendTurn(_ out: inout [UInt8], _ limit: Int, _ state: StreamState, quantum: Int) -> Turn {
        let room = limit - out.count - 32
        guard room > 0 else { return .noRoom }
        guard state.ready, !state.sendDone else {
            // Ended, reset or forgotten while queued.
            state.ready = false
            return .done
        }
        let credit = min(
            state.sendMax - min(state.sent, state.sendMax), connectionSendMax - min(connectionSent, connectionSendMax))
        let pending = state.pending.readableBytes
        let size = max(0, min(pending, Int(min(credit, UInt64(Int.max))), quantum, room))
        let fin = state.finRequested && size == pending
        if size == 0 && !fin {
            if pending > 0 && state.sent < state.sendMax { return .blocked }
            // Nothing to send, or blocked on the stream's credit, which MAX_STREAM_DATA lifts.
            state.ready = false
            return .done
        }
        let data = state.pending.readSlice(length: size)!
        appendStreamFrame(state.id, offset: state.sent, data.readableBytesView, fin: fin, to: &out)
        // Reclaim what was sent only now and then: moving the rest down after every turn would
        // copy a large write over and over.
        if state.pending.readableBytes == 0 {
            state.pending.clear()
        } else if state.pending.readerIndex >= 1 << 20 {
            state.pending.discardReadBytes()
        }
        state.sent += UInt64(size)
        connectionSent += UInt64(size)
        if fin {
            state.finSent = true
            state.ready = false
            maybeForget(state)
            return .done
        }
        if state.pending.readableBytes > 0 || state.finRequested { return .more }
        state.ready = false
        return .done
    }

    // MARK: Idle timeout

    private func checkIdle() {
        guard error == nil, idleTimeout > .zero else { return }
        // Every record sent or received restarts the idle timeout. The client sends no keep-alives,
        // so an idle session closes and the channel reconnects at its next call.
        if NIODeadline.now() - lastActivity >= idleTimeout {
            terminated(unavailable("connection idle timeout"))
        }
    }

    // MARK: Ending

    /// Closes the session with an application CONNECTION_CLOSE; its calls fail.
    func close() {
        guard error == nil else { return }
        closeFrame = applicationCloseFrame(code: 0, reason: "client closed")
        terminated(RPCError(.cancelled, "transport closed locally"))
        scheduleFlush()
        armAbort()
    }

    /// Closes the session after a protocol error of the server's.
    private func fail(_ error: any Error) {
        guard self.error == nil else { return }
        if let error = error as? QMuxError {
            closeFrame = transportCloseFrame(
                code: error.code.rawValue, frameType: error.frameType, reason: error.reason)
            terminated(unavailable("QMux protocol error: \(error)"))
        } else {
            terminated(unavailable("\(error)"))
        }
        scheduleFlush()
        armAbort()
    }

    private func armAbort() {
        guard abortTimer == nil, let channel = context?.channel else { return }
        abortTimer = eventLoop.scheduleTask(in: closeGrace) {
            channel.close(promise: nil)
        }
    }

    private func terminated(_ error: RPCError) {
        guard self.error == nil else { return }
        self.error = error
        if !handshakeDone {
            handshakeDone = true
            handshake.fail(error)
        }
        idleTimer?.cancel()
        idleTimer = nil
        let ended = Array(states.values)
        states.removeAll()
        queue.clear()
        blocked.removeAll()
        wakeOpeners()
        for state in ended {
            state.drainWaiter.take()?.resume(throwing: StreamError.connectionClosed(error.message))
            state.client.failed(.connectionClosed(error.message))
        }
        if closeFrame == nil { context?.close(promise: nil) }
        onClose?()
    }
}

func unavailable(_ reason: String) -> RPCError {
    RPCError(.unavailable, "transport unavailable: \(reason)")
}
