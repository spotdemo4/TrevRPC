// Wire bytes: what the client's TCP connection sends and receives.

import NIOCore
import Synchronization

/// The bytes a client's TCP connection sends and receives, counted by a ByteCountingHandler at the
/// socket end of its channel pipeline, below the TLS handler that grpc-swift's transport adds. So
/// it counts the TLS records on the TCP stream (HTTP/2 frames, TLS record headers and
/// authentication tags, the handshake and session tickets), as the Go baseline's counting net.Conn
/// does: the closest analogue of the UDP payload bytes the QUIC clients report. Neither includes
/// IP or TCP headers.
final class WireCounter: Sendable {
    private let read = Atomic<UInt64>(0)
    private let written = Atomic<UInt64>(0)

    /// Every byte transferred in either direction so far.
    func total() -> UInt64 {
        read.load(ordering: .relaxed) + written.load(ordering: .relaxed)
    }

    func didRead(_ bytes: Int) {
        read.add(UInt64(bytes), ordering: .relaxed)
    }

    func didWrite(_ bytes: Int) {
        written.add(UInt64(bytes), ordering: .relaxed)
    }
}

/// Counts what passes it into a WireCounter, and passes it on unchanged.
final class ByteCountingHandler: ChannelDuplexHandler {
    typealias InboundIn = ByteBuffer
    typealias InboundOut = ByteBuffer
    typealias OutboundIn = IOData
    typealias OutboundOut = IOData

    private let counter: WireCounter

    init(_ counter: WireCounter) {
        self.counter = counter
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        counter.didRead(Self.unwrapInboundIn(data).readableBytes)
        context.fireChannelRead(data)
    }

    func write(context: ChannelHandlerContext, data: NIOAny, promise: EventLoopPromise<Void>?) {
        counter.didWrite(Self.unwrapOutboundIn(data).readableBytes)
        context.write(data, promise: promise)
    }
}
