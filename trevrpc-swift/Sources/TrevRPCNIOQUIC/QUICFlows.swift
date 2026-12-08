// Datagrams (RFC 9221) and unidirectional streams for the flows of TrevRPC calls: the connection's
// `FlowTransport`.
//
// swift-nio-quic hands the connection's datagrams to its channel's pipeline, where `DatagramReader`
// passes them on, and takes datagrams written to that channel. The server's unidirectional streams
// reach the stream consumer, which makes each a `QUICClientStream` and passes it on.

import NIOCore
import NIOQUIC
import NIOQUICHelpers
import Synchronization
import TrevRPC

/// The largest datagram payload the client sends. swift-nio-quic checks a datagram only against the
/// server's `max_datagram_frame_size`, and the stack drops one that does not fit a packet, so the
/// client stays within the smallest packet QUIC allows (1200 bytes) less a short header with the
/// longest connection ID (1 + 20 + 4 bytes), the AEAD tag (16 bytes) and the DATAGRAM frame's own
/// header (3 bytes), with room to spare.
let maxDatagramPayload = 1100

/// How many unidirectional streams the server may have open at once, which carry its message
/// streams; the stack grants more as they end.
let maxServerUnidirectionalStreams = 128

/// Where a connection's datagrams and the server's unidirectional streams go: the receiver its
/// channel set, once it did.
final class FlowSink: Sendable {
    private struct State {
        var receiver: (any FlowReceiver)?
        var closed = false
    }

    private let state = Mutex(State())

    func setReceiver(_ receiver: any FlowReceiver) {
        state.withLock { $0.receiver = receiver }
    }

    func datagram(_ datagram: [UInt8]) {
        state.withLock { $0.receiver }?.receiveDatagram(datagram)
    }

    /// Hands over a stream of the server's; `false` when nothing takes it, and it must be refused.
    func stream(_ stream: QUICClientStream) -> Bool {
        guard let receiver = state.withLock({ $0.closed ? nil : $0.receiver }) else { return false }
        receiver.receiveStream(stream)
        return true
    }

    func closed(_ reason: String) {
        let receiver = state.withLock { state -> (any FlowReceiver)? in
            guard !state.closed else { return nil }
            state.closed = true
            defer { state.receiver = nil }
            return state.receiver
        }
        receiver?.connectionClosed(reason)
    }
}

/// Passes the datagrams the connection's channel reads to its sink.
final class DatagramReader: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer

    private let sink: FlowSink

    init(sink: FlowSink) {
        self.sink = sink
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let buffer = unwrapInboundIn(data)
        sink.datagram(Array(buffer.readableBytesView))
    }

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        // A datagram send that failed in the stack: datagrams are unreliable anyway.
    }
}

extension QUICClientConnection: FlowTransport {
    var flowTransport: (any FlowTransport)? { self }

    var maxDatagramSize: Int {
        peerAcceptsDatagrams && isOpen ? maxDatagramPayload : 0
    }

    func sendDatagram(_ datagram: [UInt8]) async -> Bool {
        guard isOpen else { return false }
        do {
            try await connection.channel.writeAndFlush(ByteBuffer(bytes: datagram)).get()
            return true
        } catch let error as QUICError where error == .peerDoesNotAcceptDatagrams {
            refuseDatagrams()
            return false
        } catch {
            return false
        }
    }

    func openUnidirectionalStream(priority: Priority?) async throws -> any ClientStream {
        try await openStream(.clientInitiatedUnidirectional)
    }

    func setReceiver(_ receiver: any FlowReceiver) {
        sink.setReceiver(receiver)
        if !isOpen { sink.closed("connection closed") }
    }
}
