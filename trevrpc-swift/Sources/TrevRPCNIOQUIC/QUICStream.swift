// A QUIC stream channel as a TrevRPC ClientStream: reads paced by the caller, writes, FIN, and the
// RESET_STREAM and STOP_SENDING of the protocol's cancel semantics.

import NIOCore
import NIOQUICHelpers
import Synchronization
import TrevRPC

/// One bidirectional QUIC stream. Reading is pull-based: the channel reads from the QUIC stack only
/// when the call asks for more, so an unread stream holds the server back through flow control.
final class QUICClientStream: ClientStream {
    private struct State {
        var received: [UInt8] = []
        var fin = false
        var failure: StreamError?
        /// The peer stopped the send side.
        var stopped: UInt64?
        var sendEnded = false
        var reader: CheckedContinuation<Void, Never>?
    }

    let channel: any NIOCore.Channel
    private let state = Mutex(State())
    /// Tells the connection that it closed, as this stream saw.
    let connectionClosed: @Sendable () -> Void

    init(channel: any NIOCore.Channel, connectionClosed: @escaping @Sendable () -> Void) {
        self.channel = channel
        self.connectionClosed = connectionClosed
    }

    // MARK: Events from the channel, on its event loop

    func received(_ buffer: ByteBuffer) {
        let reader = state.withLock { state in
            buffer.withUnsafeReadableBytes { state.received.append(contentsOf: $0) }
            return state.reader.take()
        }
        reader?.resume()
    }

    func receivedFIN() {
        let reader = state.withLock { state in
            state.fin = true
            return state.reader.take()
        }
        reader?.resume()
    }

    func receivedStopSending(_ code: UInt64) {
        state.withLock { $0.stopped = code }
    }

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

    func read() async throws -> [UInt8]? {
        while true {
            enum Next {
                case data([UInt8])
                case end
                case failure(StreamError)
                case wait
            }
            let next = state.withLock { state -> Next in
                if !state.received.isEmpty {
                    defer { state.received = [] }
                    return .data(state.received)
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
                        channel.read()
                    }
                }
            }
        }
    }

    func write(_ data: [UInt8], end: Bool) async throws {
        try state.withLock { state throws(StreamError) in
            if let code = state.stopped { throw .stopped(code: code) }
            if let failure = state.failure, case .connectionClosed = failure { throw failure }
            if state.sendEnded { throw StreamError.stopped(code: 0) }
            if end { state.sendEnded = true }
        }
        if !end {
            do {
                try await channel.writeAndFlush(ByteBuffer(bytes: data))
            } catch {
                throw state.withLock { state -> StreamError in
                    if let code = state.stopped { return .stopped(code: code) }
                    return state.failure ?? .connectionClosed("cannot write to the stream: \(error)")
                }
            }
            return
        }
        // The data and the FIN go out together, in one packet where they fit: closing the send side
        // flushes what was written with the FIN.
        let written = data.isEmpty ? nil : channel.write(ByteBuffer(bytes: data))
        do {
            try await channel.close(mode: .output)
            try await written?.get()
        } catch {
            // The send side closed under the write: the peer stopped it, or the stream ended.
            throw state.withLock { state -> StreamError in
                if let code = state.stopped { return .stopped(code: code) }
                return state.failure ?? .connectionClosed("cannot end the stream: \(error)")
            }
        }
    }

    func resetSend(code: UInt64) {
        let reset = state.withLock { state -> Bool in
            defer { state.sendEnded = true }
            return !state.sendEnded && state.stopped == nil
        }
        guard reset, let code = QUICApplicationErrorCode(code) else { return }
        channel.triggerUserOutboundEvent(QUICResetStreamEvent(code: code), promise: nil)
    }

    func stopReceiving(code: UInt64) {
        let stop = state.withLock { !$0.fin && $0.failure == nil }
        guard stop, let code = QUICApplicationErrorCode(code) else { return }
        channel.triggerUserOutboundEvent(QUICStopSendingEvent(code: code), promise: nil)
    }

    func close() {
        channel.close(promise: nil)
    }
}

/// Feeds a stream channel's events to its ``QUICClientStream``.
final class QUICStreamHandler: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer

    private let stream: QUICClientStream

    init(_ stream: QUICClientStream) {
        self.stream = stream
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        stream.received(unwrapInboundIn(data))
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        switch event {
        case let event as ChannelEvent where event == .inputClosed:
            stream.receivedFIN()
        case let event as QUICStopSendingEvent:
            stream.receivedStopSending(event.code.rawValue)
        default:
            context.fireUserInboundEventTriggered(event)
        }
    }

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        switch error {
        case let error as QUICStreamResetError:
            stream.failed(.reset(code: error.code.rawValue))
        case let error as QUICStopSendingError:
            stream.receivedStopSending(error.code.rawValue)
        case let error as QUICConnectionError:
            stream.connectionClosed()
            stream.failed(.connectionClosed("connection closed: \(error.reason) (code \(error.code))"))
        default:
            stream.failed(.connectionClosed("stream failed: \(error)"))
        }
    }

    func channelInactive(context: ChannelHandlerContext) {
        stream.failed(.connectionClosed("stream closed"))
        context.fireChannelInactive()
    }
}
