// The QMux session against a server a test plays, record by record, on NIO's async testing channel.

import NIOCore
import NIOEmbedded
import Testing
import TrevRPC

@testable import TrevRPCQMux

/// A session on a testing channel, and the server's side of it.
struct Peer {
    let channel: NIOAsyncTestingChannel
    let session: QMuxSession

    /// A session whose streams have room for frames of `maxFrameSize` bytes, whose first record
    /// the peer has read.
    static func make(maxFrameSize: Int = 1024) async throws -> Peer {
        let channel = NIOAsyncTestingChannel()
        let session = QMuxSession(
            eventLoop: channel.eventLoop,
            parameters: Parameters.client(maxFrameSize: maxFrameSize, idleTimeout: .seconds(30)),
            maxFrameSize: maxFrameSize)
        try await channel.pipeline.addHandler(session)
        try await channel.connect(to: SocketAddress(ipAddress: "127.0.0.1", port: 1))
        let peer = Peer(channel: channel, session: session)
        let first = try await peer.receive()
        #expect(first.first?.type == FrameCode.transportParameters)
        return peer
    }

    /// Sends the server's transport parameters.
    func handshake(_ parameters: Parameters) async throws {
        try await send(parameters.encode())
        try await session.handshake.futureResult.get()
    }

    func send(_ frames: [UInt8]) async throws {
        try await channel.writeInbound(ByteBuffer(bytes: record(frames)))
    }

    /// The frames of the next record the session wrote.
    func receive() async throws -> [QMuxFrame] {
        var buffer = try await channel.waitForOutboundWrite(as: ByteBuffer.self)
        let bytes = buffer.readBytes(length: buffer.readableBytes)!
        let (size, start) = try #require(Varint.decode(bytes, at: 0))
        #expect(Int(size) == bytes.count - start)
        return try parseFrames(Array(bytes[start...]))
    }

    /// The frames of the records the session writes until one holds a frame of `type`.
    func receive(until type: UInt64) async throws -> [QMuxFrame] {
        var frames: [QMuxFrame] = []
        while !frames.contains(where: { $0.type == type }) {
            frames += try await receive()
        }
        return frames
    }
}

func streamFrame(_ id: UInt64, offset: UInt64 = 0, _ data: [UInt8], fin: Bool = false) -> [UInt8] {
    var out: [UInt8] = []
    appendStreamFrame(id, offset: offset, data, fin: fin, to: &out)
    return out
}

/// Holds every write without completing it, as a TCP connection whose peer stopped reading.
final class HoldWrites: ChannelOutboundHandler, @unchecked Sendable {
    // @unchecked: event loop only.
    typealias OutboundIn = ByteBuffer
    private var held: [EventLoopPromise<Void>] = []

    func write(context: ChannelHandlerContext, data: NIOAny, promise: EventLoopPromise<Void>?) {
        if let promise { held.append(promise) }
    }

    func handlerRemoved(context: ChannelHandlerContext) {
        for promise in held { promise.fail(ChannelError.ioOnClosedChannel) }
        held = []
    }
}

let server = Parameters(
    maxIdleTimeout: 30000, initialMaxData: 1 << 20, initialMaxStreamDataBidiRemote: 1 << 20,
    initialMaxStreamsBidi: 8, maxRecordSize: 65536)

@Suite(.timeLimit(.minutes(1)))
struct SessionTests {
    @Test func sendsItsParametersFirstAndOpensStreamsAsTheServerAllows() async throws {
        let peer = try await Peer.make()
        var limited = server
        limited.initialMaxStreamsBidi = 1
        try await peer.handshake(limited)
        let first = try await peer.session.openStream(priority: nil)
        #expect(first.id == 0)
        // The server allows one stream, so the second waits for MAX_STREAMS.
        let second = Task { try await peer.session.openStream(priority: nil) }
        try await peer.send(maxStreamsBidiFrame(2))
        #expect(try await second.value.id == 4)
    }

    @Test func writesWithinTheServersCreditAndTheRestOnceItGrows() async throws {
        let peer = try await Peer.make()
        var limited = server
        limited.initialMaxStreamDataBidiRemote = 10
        try await peer.handshake(limited)
        let stream = try await peer.session.openStream(priority: nil)
        let data = (0..<25).map { UInt8($0) }
        try await stream.write(data, end: true)
        let first = try await peer.receive(until: FrameCode.stream | FrameCode.length)
        let sent = try #require(first.first { $0.type & ~0x07 == FrameCode.stream })
        #expect(Array(sent.data) == Array(data[..<10]) && !sent.fin)
        try await peer.send(maxStreamDataFrame(0, 25))
        let rest = try #require(try await peer.receive().first { $0.type & ~0x07 == FrameCode.stream })
        #expect(rest.offset == 10 && Array(rest.data) == Array(data[10...]) && rest.fin)
    }

    @Test func readingReturnsCreditToTheServer() async throws {
        let peer = try await Peer.make(maxFrameSize: 1024)
        try await peer.handshake(server)
        let stream = try await peer.session.openStream(priority: nil)
        try await stream.write([1], end: false)
        _ = try await peer.receive()
        try await peer.send(streamFrame(0, [UInt8](repeating: 7, count: 600)))
        #expect(try await stream.read()?.count == 600)
        // The window is a frame and its header, 1040 bytes; after 600 of them, it opens again.
        let credit = try await peer.receive(until: FrameCode.maxStreamData)
        let update = try #require(credit.first { $0.type == FrameCode.maxStreamData })
        #expect(update.streamID == 0 && update.maximum == 600 + 1040)
    }

    @Test func dataBeyondTheStreamWindowClosesTheConnection() async throws {
        let peer = try await Peer.make(maxFrameSize: 1024)
        try await peer.handshake(server)
        let stream = try await peer.session.openStream(priority: nil)
        try await stream.write([1], end: false)
        _ = try await peer.receive()
        try await peer.send(streamFrame(0, [UInt8](repeating: 7, count: 2000)))
        let close = try #require(try await peer.receive(until: FrameCode.connectionClose).last)
        #expect(close.code == TransportError.flowControl.rawValue)
        await #expect(throws: StreamError.self) { _ = try await stream.read() }
    }

    @Test func aStopSendingFailsTheWriteAsStoppedAndIsAnsweredWithAReset() async throws {
        let peer = try await Peer.make()
        var limited = server
        limited.initialMaxStreamDataBidiRemote = 0
        try await peer.handshake(limited)
        let stream = try await peer.session.openStream(priority: nil)
        // More than the low water mark, with no credit, so the write waits.
        let writing = Task { try await stream.write([UInt8](repeating: 1, count: 100 * 1024), end: false) }
        try await peer.send(stopSendingFrame(0, code: 7))
        await #expect(throws: StreamError.stopped(code: 7)) { try await writing.value }
        let reset = try #require(try await peer.receive(until: FrameCode.resetStream).last)
        #expect(reset.streamID == 0 && reset.code == 7 && reset.finalSize == 0)
    }

    @Test func aResetEndsTheReads() async throws {
        let peer = try await Peer.make()
        try await peer.handshake(server)
        let stream = try await peer.session.openStream(priority: nil)
        try await stream.write([1], end: false)
        _ = try await peer.receive()
        try await peer.send(streamFrame(0, Array("hi".utf8)))
        try await peer.send(resetStreamFrame(0, code: 5, finalSize: 2))
        #expect(try await stream.read() == Array("hi".utf8))
        await #expect(throws: StreamError.reset(code: 5)) { _ = try await stream.read() }
    }

    @Test func aFirstFrameOtherThanTheParametersIsAProtocolViolation() async throws {
        let peer = try await Peer.make()
        try await peer.send(maxDataFrame(10))
        let close = try #require(try await peer.receive().last)
        #expect(close.type == FrameCode.connectionClose && close.code == TransportError.protocolViolation.rawValue)
        await #expect(throws: RPCError.self) { _ = try await peer.session.openStream(priority: nil) }
    }

    @Test func aPingIsAnswered() async throws {
        let peer = try await Peer.make()
        try await peer.handshake(server)
        try await peer.send(pingFrame(FrameCode.ping, sequence: 3))
        let reply = try #require(try await peer.receive().last)
        #expect(reply.type == FrameCode.pingResponse && reply.sequence == 3)
    }

    @Test func streamsSendByTheirCallsPriority() async throws {
        let peer = try await Peer.make()
        var noCredit = server
        noCredit.initialMaxData = 0
        try await peer.handshake(noCredit)
        let background = try await peer.session.openStream(priority: Priority(urgency: 6, incremental: true))
        let ordinary = try await peer.session.openStream(priority: nil)
        let urgent = try await peer.session.openStream(priority: Priority(urgency: 1))
        for stream in [background, ordinary, urgent] {
            try await stream.write([UInt8(stream.id)], end: true)
        }
        // Nothing goes out until the connection has credit, and then the most urgent goes first.
        try await peer.send(maxDataFrame(100))
        let frames = try await peer.receive(until: FrameCode.stream | FrameCode.length | FrameCode.fin)
        let order = frames.filter { $0.type & ~0x07 == FrameCode.stream }.map(\.streamID)
        #expect(order == [urgent.id, ordinary.id, background.id])
    }

    @Test func aQueuedStreamMovesWithItsCallsNewPriority() async throws {
        let peer = try await Peer.make()
        var noCredit = server
        noCredit.initialMaxData = 0
        try await peer.handshake(noCredit)
        let bulk = try await peer.session.openStream(priority: Priority(urgency: 6, incremental: true))
        let ordinary = try await peer.session.openStream(priority: nil)
        let first = try await peer.session.openStream(priority: Priority(urgency: 2))
        let second = try await peer.session.openStream(priority: Priority(urgency: 2))
        for stream in [bulk, ordinary, first, second] {
            try await stream.write([UInt8(stream.id)], end: true)
        }
        // Queued, the bulk stream jumps ahead of everything, and the first stream, given its
        // priority again, goes after the second, which had it since.
        bulk.prioritize(Priority(urgency: 0))
        first.prioritize(Priority(urgency: 2))
        try await peer.send(maxDataFrame(100))
        let frames = try await peer.receive(until: FrameCode.stream | FrameCode.length | FrameCode.fin)
        let order = frames.filter { $0.type & ~0x07 == FrameCode.stream }.map(\.streamID)
        #expect(order == [bulk.id, second.id, first.id, ordinary.id])
    }

    @Test func theServersCloseFailsTheStreams() async throws {
        let peer = try await Peer.make()
        try await peer.handshake(server)
        let stream = try await peer.session.openStream(priority: nil)
        try await peer.send(applicationCloseFrame(code: 0, reason: "shutting down"))
        let error = await #expect(throws: StreamError.self) { _ = try await stream.read() }
        guard case .connectionClosed(let reason)? = error else {
            Issue.record("expected connectionClosed, got \(String(describing: error))")
            return
        }
        #expect(reason.contains("shutting down"))
    }

    @Test func closingSendsAnApplicationClose() async throws {
        let peer = try await Peer.make()
        try await peer.handshake(server)
        peer.channel.eventLoop.execute { peer.session.close() }
        let close = try #require(try await peer.receive().last)
        #expect(close.type == FrameCode.applicationClose && close.code == 0)
    }

    @Test func aReleaseAfterTheCallStoppedReadingIsIgnored() async throws {
        let peer = try await Peer.make()
        try await peer.handshake(server)
        let stream = try await peer.session.openStream(priority: nil)
        try await stream.write([1], end: false)
        _ = try await peer.receive()
        try await peer.send(streamFrame(0, [UInt8](repeating: 7, count: 600)))
        // As when a read takes the data, and a cancel queues the stream's stop before the read's
        // release reaches the event loop.
        let id = stream.id
        try await peer.channel.eventLoop.submit {
            peer.session.stopReceiving(id, code: 1)
            peer.session.release(id, 600)
        }.get()
        let stop = try #require(try await peer.receive(until: FrameCode.stopSending).last)
        #expect(stop.streamID == id && stop.code == 1)
    }

    @Test func anOpenerWaitingForTheStreamLimitCanBeCancelled() async throws {
        let peer = try await Peer.make()
        var limited = server
        limited.initialMaxStreamsBidi = 1
        try await peer.handshake(limited)
        _ = try await peer.session.openStream(priority: nil)
        // Cancelled at whatever point it reached, the opener fails rather than wait for MAX_STREAMS.
        let waiting = Task { try await peer.session.openStream(priority: nil) }
        waiting.cancel()
        await #expect(throws: CancellationError.self) { _ = try await waiting.value }
        // And one cancelled before it asked.
        let early = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await peer.session.openStream(priority: nil)
        }
        await #expect(throws: CancellationError.self) { _ = try await early.value }
        // Neither took a stream.
        try await peer.send(maxStreamsBidiFrame(2))
        #expect(try await peer.session.openStream(priority: nil).id == 4)
    }

    @Test func anIdleSessionCloses() async throws {
        let peer = try await Peer.make()
        var quick = server
        quick.maxIdleTimeout = 50
        try await peer.handshake(quick)
        // The idle timer runs on the testing loop's clock, and measures the silence on the real one.
        try await Task.sleep(for: .milliseconds(60))
        await peer.channel.testingEventLoop.advanceTime(by: .milliseconds(60))
        let error = await #expect(throws: RPCError.self) { _ = try await peer.session.openStream(priority: nil) }
        #expect(error?.message.contains("idle") == true)
    }

    @Test func aCloseThatCannotBeSentIsAbortedAfterTheGrace() async throws {
        let channel = NIOAsyncTestingChannel()
        let session = QMuxSession(
            eventLoop: channel.eventLoop,
            parameters: Parameters.client(maxFrameSize: 1024, idleTimeout: .seconds(30)), maxFrameSize: 1024)
        try await channel.pipeline.addHandlers([HoldWrites(), session])
        try await channel.connect(to: SocketAddress(ipAddress: "127.0.0.1", port: 1))
        try await channel.writeInbound(ByteBuffer(bytes: record(server.encode())))
        try await session.handshake.futureResult.get()
        try await channel.eventLoop.submit { session.close() }.get()
        await channel.testingEventLoop.advanceTime(by: closeGrace - .milliseconds(1))
        #expect(channel.isActive)
        await channel.testingEventLoop.advanceTime(by: .milliseconds(1))
        try await channel.closeFuture.get()
    }

    @Test func writesWithinTheConnectionsCreditAndTheRestOnceItGrows() async throws {
        let peer = try await Peer.make()
        var limited = server
        limited.initialMaxData = 10
        try await peer.handshake(limited)
        let stream = try await peer.session.openStream(priority: nil)
        let data = (0..<25).map { UInt8($0) }
        try await stream.write(data, end: true)
        let first = try await peer.receive(until: FrameCode.stream | FrameCode.length)
        let sent = try #require(first.first { $0.type & ~0x07 == FrameCode.stream })
        #expect(Array(sent.data) == Array(data[..<10]) && !sent.fin)
        try await peer.send(maxDataFrame(25))
        let rest = try #require(try await peer.receive().first { $0.type & ~0x07 == FrameCode.stream })
        #expect(rest.offset == 10 && Array(rest.data) == Array(data[10...]) && rest.fin)
    }
}
