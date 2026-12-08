// The QUIC transport against a swift-nio-quic server that a test drives: it reads only when told
// to, stops and resets streams on command, and reports what it saw, which the tests wait on.
//
// SwiftNetwork grows a stream's receive window from its initial value with the rate data arrives,
// up to 4 MiB however little the receiver reads, so the writes that must wait are larger than that.

import Crypto
import Foundation
import Logging
import NIOCore
import NIOPosix
import NIOQUIC
import NIOQUICHelpers
import SwiftASN1
import SwiftProtobuf
import Synchronization
import TestSupport
import Testing
import X509

@testable import TrevRPC
@testable import TrevRPCNIOQUIC

// MARK: The server

/// What the server saw of its streams, which tests wait on, and what they tell it to do.
final class ServerSide: Sendable {
    struct Received {
        var bytes: [UInt8] = []
        var fin = false
        var readable = false
        /// The client reset its send side with this code.
        var resetCode: UInt64?
        /// The client stopped its receive side with this code.
        var stopSendingCode: UInt64?
        /// The stack closed the stream: both sides ended, and nothing more arrives on it.
        var closed = false
    }

    private struct State {
        var streams: [QUICStreamHandle: Received] = [:]
        /// The streams in the order the server first saw them.
        var order: [QUICStreamHandle] = []
        var waiters: [CheckedContinuation<Void, Never>] = []
    }

    private let state = Mutex(State())
    /// Whether the server reads what arrives; until then the stack holds it.
    let reading = Atomic(false)
    let connection = Mutex<QUICStreamConnection<ServerConsumer>?>(nil)

    /// The streams the server saw, in order.
    var streams: [Received] { state.withLock { state in state.order.map { state.streams[$0]! } } }

    var handles: [QUICStreamHandle] { state.withLock { $0.order } }

    func update(_ handle: QUICStreamHandle, _ body: (inout Received) -> Void) {
        let waiters = state.withLock { state in
            if state.streams[handle] == nil {
                state.streams[handle] = Received()
                state.order.append(handle)
            }
            body(&state.streams[handle]!)
            defer { state.waiters = [] }
            return state.waiters
        }
        for waiter in waiters { waiter.resume() }
    }

    /// Waits until `condition` holds of the streams the server saw.
    func wait(until condition: @Sendable ([Received]) -> Bool) async {
        while true {
            var holds = false
            await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                holds = state.withLock { state in
                    if condition(state.order.map { state.streams[$0]! }) { return true }
                    state.waiters.append(continuation)
                    return false
                }
                if holds { continuation.resume() }
            }
            if holds { return }
        }
    }

    /// Runs `body` on the stream the server saw `index`th, on its event loop.
    func on(_ index: Int, _ body: @escaping @Sendable (inout QUICStream<ServerConsumer>, QUICStreamHandle) -> Void)
        async throws
    {
        let handle = handles[index]
        let connection = try #require(connection.withLock { $0 })
        _ = try await connection.withStreams { streams in
            streams.withStream(handle: handle) { stream, _ in body(&stream, handle) }
        }.get()
    }

    /// Lets the server read, and reads what its streams already hold.
    func startReading() async throws {
        reading.store(true, ordering: .releasing)
        for index in handles.indices {
            try await on(index) { [self] stream, handle in read(&stream, handle) }
        }
    }

    func read(_ stream: inout QUICStream<ServerConsumer>, _ handle: QUICStreamHandle) {
        var buffer = ByteBuffer()
        let outcome = stream.read(into: &buffer)
        update(handle) { received in
            received.bytes.append(contentsOf: buffer.readableBytesView)
            if case .endOfStream = outcome { received.fin = true }
        }
        // A stream that ended its requests gets the end of the responses, so the stack can recycle
        // it and free its slot against the stream limit.
        if case .endOfStream = outcome, stream.isSendOpen {
            try? stream.flush(fin: true)
        }
    }
}

struct ServerConsumer: QUICStreamConsumer {
    typealias StreamState = Void

    let side: ServerSide

    func makeStreamState(_ stream: inout QUICStream<Self>) {}

    mutating func processStreams(_ streams: inout QUICStreamIterator<Self>) {
        while var visit = streams.next() {
            let handle = visit.handle
            let events = visit.events
            let reset = visit.resetCode?.rawValue
            let stop = visit.stopSendingCode?.rawValue
            side.update(handle) { received in
                if events.contains(.readable) { received.readable = true }
                if events.contains(.closed) { received.closed = true }
                if let reset { received.resetCode = reset }
                if let stop { received.stopSendingCode = stop }
            }
            let side = side
            visit.withStream { stream, _ in
                // A stream the server opened carries what was written on it, and its end, once it
                // has an ID.
                if events.contains(.opened), stream.id?.type.isServerInitiated == true {
                    try? stream.flush(fin: true)
                }
                if events.contains(.readable) && side.reading.load(ordering: .acquiring) {
                    side.read(&stream, handle)
                }
                // Answer the client's STOP_SENDING, and end what the client reset, as a server
                // does, so the stream closes.
                if let stop, stream.isSendOpen, let code = QUICApplicationErrorCode(stop) {
                    stream.sendResetStream(code: code)
                }
                if reset != nil, stream.isReceiveOpen, let code = QUICApplicationErrorCode(1) {
                    stream.sendStopSending(code: code)
                }
            }
        }
    }
}

/// A QUIC server whose streams the client opens with `window` bytes of receive window each, at most
/// `streams` at once.
struct TestServer {
    let channel: any NIOCore.Channel
    let side: ServerSide
    let port: Int

    init(certificates: TestCertificates, window: Int = 64 * 1024, streams: Int = 8, datagrams: Bool = true) async throws
    {
        var configuration = QUICConfiguration.forServer(
            serverName: "localhost",
            authenticationConfiguration: .x509Certificates(
                certificateChainFilePath: certificates.chain, privateKeyFilePath: certificates.key),
            applicationProtocols: [alpn]
        )
        configuration.initialMaxStreamDataBidiRemote = window
        configuration.initialMaxData = 16 * window
        configuration.initialMaxStreamsBidi = streams
        if !datagrams { configuration.maxDatagramFrameSize = 0 }
        let side = ServerSide()
        let server = configuration
        let chain = certificates.chain
        let key = certificates.key
        channel = try await DatagramBootstrap(group: .singletonMultiThreadedEventLoopGroup)
            .bind(host: "127.0.0.1", port: 0)
            .flatMapThrowing { channel -> any NIOCore.Channel in
                let handler = QUICHandler<ServerConsumer>(
                    channel: channel,
                    quicConfiguration: server,
                    asyncVerifier: nil,
                    authenticator: try Authenticator(certificateFilePath: chain, privateKeyFilePath: key),
                    logger: Logger(label: "test.server", factory: { _ in SwiftLogNoOpLogHandler() }),
                    makeConsumer: { connection in
                        side.connection.withLock { $0 = connection }
                        return ServerConsumer(side: side)
                    }
                )
                try channel.pipeline.syncOperations.addHandler(handler)
                return channel
            }
            .get()
        self.side = side
        port = channel.localAddress!.port!
    }
}

// MARK: Tests

// Expectations check locals, never properties of the stream, connection or server: swift-testing
// describes the values in an expectation, and reflecting their state crashes the runtime.
@Suite(.timeLimit(.minutes(1)))
struct QUICTransportTests {
    /// The most SwiftNetwork lets a stream hold unread, however its window grows.
    static let receiverMax = 4 * 1024 * 1024
    /// A write the server holds back while it reads nothing.
    static let large = 8 << 20

    let certificates: TestCertificates

    init() throws {
        certificates = try TestCertificates()
    }

    func connect(_ server: TestServer) async throws -> any ClientConnection {
        let dialer = QUICDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        return try await dialer.connect(to: DialTarget(host: "127.0.0.1", port: server.port, maxFrameSize: 4 << 20))
    }

    /// Opens a stream and starts writing `count` bytes on it, which waits while the server reads
    /// nothing, and returns once the server has seen the first of them.
    func startLargeWrite(
        _ connection: any ClientConnection, _ server: TestServer, count: Int = large, end: Bool = false
    ) async throws -> (QUICClientStream, [UInt8], Task<Void, any Error>) {
        let stream = try #require(try await connection.openStream() as? QUICClientStream)
        let data = (0..<count).map { UInt8(truncatingIfNeeded: $0 &* 31) }
        let writing = Task { try await stream.write(data, end: end) }
        await server.side.wait { $0.first?.readable == true }
        return (stream, data, writing)
    }

    @Test func aWriteWaitsForThePeersFlowControlAndHoldsTheRest() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let (stream, data, writing) = try await startLargeWrite(connection, server, end: true)
        // The server reads nothing, so it never lets more than `receiverMax` and the stack's send
        // headroom through, and the rest waits in the stream, with the write.
        let pending = stream.pendingBytes
        let held = try #require(pending)
        #expect(held > data.count - Self.receiverMax - 1024 * 1024)

        try await server.side.startReading()
        try await writing.value
        let left = stream.pendingBytes
        #expect(left == nil)
        await server.side.wait { $0.first?.fin == true }
        let received = server.side.streams.first?.bytes
        #expect(received == data)
    }

    @Test func resettingAStreamFailsTheWriteThatWaits() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let (stream, _, writing) = try await startLargeWrite(connection, server)
        let pending = stream.pendingBytes
        #expect(pending != nil)
        stream.resetSend(code: 1)
        await #expect(throws: StreamError.self) { try await writing.value }
        await server.side.wait { $0.first?.resetCode == 1 }
    }

    @Test func aStopSendingFailsTheWriteThatWaitsAsStoppedAndEndsTheSendSide() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let (_, _, writing) = try await startLargeWrite(connection, server)
        try await server.side.on(0) { stream, _ in
            stream.sendStopSending(code: QUICApplicationErrorCode(7)!)
        }
        await #expect(throws: StreamError.stopped(code: 7)) { try await writing.value }
        // The send side is answered with RESET_STREAM, so the stream can close. swift-nio-quic sends
        // it itself; the client sends it too while the send side is still open.
        await server.side.wait { $0.first?.resetCode == 7 }
    }

    @Test func aPeersResetEndsTheReadsButLeavesTheWriteRunning() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let (stream, data, writing) = try await startLargeWrite(connection, server, end: true)
        try await server.side.on(0) { stream, _ in
            stream.sendResetStream(code: QUICApplicationErrorCode(5)!)
        }
        await #expect(throws: StreamError.reset(code: 5)) { _ = try await stream.read() }
        try await server.side.startReading()
        try await writing.value
        await server.side.wait { $0.first?.fin == true }
        let received = server.side.streams.first?.bytes
        #expect(received == data)
    }

    @Test func aConnectionThatClosesFailsTheWriteThatWaits() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let (_, _, writing) = try await startLargeWrite(connection, server)
        let serverConnection = try #require(server.side.connection.withLock { $0 })
        try await serverConnection.channel.close()
        do {
            try await writing.value
            Issue.record("the write outlived its connection")
        } catch let error as StreamError {
            guard case .connectionClosed = error else {
                Issue.record("the write failed with \(error), not connectionClosed")
                return
            }
        }
        // The stack ends the streams just before the connection, which then reports it.
        try await #require(connection as? QUICClientConnection).closed.get()
        let open = connection.isOpen
        #expect(!open)
    }

    @Test func anOpenWaitsForTheStreamLimitAndACancelledOneGivesItsStreamUp() async throws {
        let server = try await TestServer(certificates: certificates, streams: 1)
        defer { server.channel.close(promise: nil) }
        try await server.side.startReading()
        let connection = try await connect(server)
        defer { connection.close() }
        let first = try await connection.openStream()
        try await first.write([1], end: false)
        await server.side.wait { $0.count == 1 && $0[0].bytes == [1] }

        // The server allows one stream, so another open waits; cancelled, it gives up.
        let cancelled = Task { try await connection.openStream() }
        cancelled.cancel()
        await #expect(throws: CancellationError.self) { _ = try await cancelled.value }

        // A later open waits for the first stream to close, and gets a stream once it has,
        // however the cancelled one took and gave back its turn.
        let waiting = Task { try await connection.openStream() }
        try await first.write([], end: true)
        let end = try await first.read()
        #expect(end == nil)
        let second = try await waiting.value
        try await second.write([2], end: true)
        await server.side.wait { streams in streams.contains { $0.bytes == [2] && $0.fin } }
        // If the server saw the cancelled stream at all, it was reset and carried nothing.
        let streams = server.side.streams
        #expect(streams.allSatisfy { $0.resetCode == nil || $0.bytes.isEmpty })
    }

    @Test func aCallWhoseDeadlinePassesWhileTheStreamLimitIsFullGivesItsStreamUp() async throws {
        let server = try await TestServer(certificates: certificates, streams: 1)
        defer { server.channel.close(promise: nil) }
        try await server.side.startReading()
        let channel = try Channel(
            address: "127.0.0.1:\(server.port)",
            dialer: QUICDialer(serverName: "localhost", trustRootsPath: certificates.ca))
        defer { channel.close() }
        let method = MethodDescriptor<Google_Protobuf_StringValue, Google_Protobuf_StringValue>(
            path: "/test.Echo/Bidi", kind: .bidiStreaming)

        // The server allows one stream, which this call holds.
        let holder = channel.bidiStream(method)
        try await holder.send(Google_Protobuf_StringValue("hold"))
        await server.side.wait { $0.count == 1 && !$0[0].bytes.isEmpty }

        // This one waits for the limit until its deadline fails it, which gives its stream up: its
        // start ends now rather than when the limit allows another stream.
        let late = channel.bidiStream(method, options: CallOptions(timeout: .milliseconds(200)))
        let error = await #expect(throws: RPCError.self) { _ = try await late.receive() }
        #expect(error?.code == .deadlineExceeded)
        await late.core.started

        // Once the holder ends, another call gets the stream.
        holder.cancel()
        let next = channel.bidiStream(method)
        try await next.send(Google_Protobuf_StringValue("next"))
        await server.side.wait { streams in
            streams.contains { String(decoding: $0.bytes, as: UTF8.self).contains("next") }
        }
        // Whatever the server saw of the late call carried nothing.
        let streams = server.side.streams
        #expect(streams.filter { !$0.bytes.isEmpty }.count == 2)
        next.cancel()
    }

    /// Opens a stream, which the server sees once it carries a byte; `observe` sees the stream
    /// before anything arrives on it.
    func opened(
        _ connection: any ClientConnection, _ server: TestServer, observe: (QUICClientStream) -> Void = { _ in }
    ) async throws -> QUICClientStream {
        let stream = try #require(try await connection.openStream() as? QUICClientStream)
        observe(stream)
        try await stream.write([0], end: true)
        await server.side.wait { $0.first?.readable == true }
        return stream
    }

    /// Has the server answer `data` on its first stream, and the end of the stream with `end`.
    func answer(_ server: TestServer, _ data: [UInt8], end: Bool) async throws {
        try await server.side.on(0) { stream, _ in
            stream.write(ByteBuffer(bytes: data))
            try? stream.flush(fin: end)
        }
    }

    /// `count` bytes to answer.
    func answerData(_ count: Int) -> [UInt8] {
        (0..<count).map { UInt8(truncatingIfNeeded: $0 &* 7) }
    }

    /// Reads `stream` to its end.
    func readAll(_ stream: QUICClientStream) async throws -> [UInt8] {
        var bytes: [UInt8] = []
        while let chunk = try await stream.read() { bytes += chunk }
        return bytes
    }

    @Test func aStreamTakesWhatArrivesWithoutItsReaderAsking() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let stream = try await opened(connection, server)
        let data = answerData(1000)
        try await answer(server, data, end: true)
        // Whether the bytes came before the reader or after it, the stream read them on the
        // stack's `readable` events.
        let received = try await readAll(stream)
        #expect(received == data)
        let asked = stream.readsAsked
        #expect(asked == 0)
    }

    @Test func aStreamThatHoldsEnoughLeavesTheRestInTheStackUntilItsReaderAsks() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let took = Latch()
        let left = Latch()
        let held = Mutex(0)
        let stream = try await opened(connection, server) { stream in
            stream.observeReads { count, leftInStack in
                if leftInStack {
                    held.withLock { $0 = count }
                    left.open()
                } else if count >= eagerReadBytes {
                    took.open()
                }
            }
        }
        // Nothing reads, and the stream takes what arrives until it holds `eagerReadBytes`.
        let data = answerData(1 << 20)
        try await answer(server, Array(data[..<(2 * eagerReadBytes)]), end: false)
        await took.wait()
        // So what arrives after that stays in the stack.
        try await answer(server, Array(data[(2 * eagerReadBytes)...]), end: true)
        await left.wait()
        let count = held.withLock { $0 }
        #expect(count >= eagerReadBytes)
        #expect(count < data.count)

        // A reader that took what the stream held has the rest read, in order.
        let received = try await readAll(stream)
        #expect(received == data)
        let asked = stream.readsAsked
        #expect(asked > 0)
    }

    @Test func aHopRunsAtMostItsLimitAndLetsTheEventLoopRunInBetween() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try #require(try await connect(server) as? QUICClientConnection)
        defer { connection.close() }
        let streams = try await (0..<2).asyncMap { _ in try await opened(connection, server) }
        let handles = try streams.map { try #require($0.handle) }
        let ops = connection.ops
        ops.setHopLimit(4)

        // The event loop is busy while 10 operations queue, so one hop takes them, and a task
        // submitted after that hop waits behind it. It's made busy once the connection's ops are
        // idle: opening the streams leaves a hop running or scheduled for a while, which would
        // take some of the 10 and count before them.
        let eventLoop = connection.connection.eventLoop
        let busy = DispatchSemaphore(value: 0)
        defer { busy.signal() }
        // Not a promise: waiting on a future off the event loop needs a task on it.
        let idle = Latch()
        let hopsIdle = Mutex(0)
        @Sendable func blockOnceIdle() {
            let run = ops.hopsRun
            // A scheduled hop runs before a task queued now.
            guard !run.scheduled else { return eventLoop.execute(blockOnceIdle) }
            hopsIdle.withLock { $0 = run.hops }
            idle.open()
            busy.wait()
        }
        eventLoop.execute(blockOnceIdle)
        await idle.wait()
        let before = hopsIdle.withLock { $0 }
        for index in 0..<10 {
            ops.run(.read, on: streams[index % 2], handle: handles[index % 2])
        }
        // Tasks run in the order they were queued: each hop queues the next as it ends, so a task
        // that each of the tasks after a hop queues runs after the following hop.
        let after = eventLoop.makePromise(of: (hops: Int, scheduled: Bool).self)
        let between = eventLoop.submit {
            let hops = ops.hopsRun.hops
            eventLoop.execute { eventLoop.execute { after.succeed(ops.hopsRun) } }
            return hops
        }
        busy.signal()

        // The first hop ran 4 of them and gave the event loop back, so the task ran next; the rest
        // took two more hops, and nothing is left scheduled.
        let hopsBetween = try await between.get()
        #expect(hopsBetween == before + 1)
        let end = try await after.futureResult.get()
        #expect(end.hops == before + 3)
        #expect(!end.scheduled)
    }

    @Test func writesInTurnDeliverEveryByteInOrder() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        try await server.side.startReading()
        let connection = try await connect(server)
        defer { connection.close() }
        let stream = try await connection.openStream()

        var sent: [UInt8] = []
        for index in 0..<64 {
            let chunk = [UInt8](repeating: UInt8(index), count: 48 * 1024 + index)
            try await stream.write(chunk, end: index == 63)
            sent.append(contentsOf: chunk)
        }
        await server.side.wait { $0.first?.fin == true }
        let received = server.side.streams.first?.bytes
        #expect(received == sent)
    }
}

extension Sequence where Element: Sendable {
    func asyncMap<T>(_ transform: (Element) async throws -> T) async rethrows -> [T] {
        var results: [T] = []
        for element in self { results.append(try await transform(element)) }
        return results
    }
}
