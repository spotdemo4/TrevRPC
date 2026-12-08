// The QUIC transport's datagrams and unidirectional streams, against the test server.

import NIOCore
import NIOQUIC
import NIOQUICHelpers
import Synchronization
import TestSupport
import Testing

@testable import TrevRPC
@testable import TrevRPCNIOQUIC

/// Records what a connection delivers to its flows.
final class RecordingReceiver: FlowReceiver {
    struct State {
        var datagrams: [[UInt8]] = []
        var streams: [any ClientStream] = []
        var closed: String?
        var waiters: [CheckedContinuation<Void, Never>] = []
    }

    private let state = Mutex(State())

    private func changed(_ body: (inout State) -> Void) {
        let waiters = state.withLock { state in
            body(&state)
            defer { state.waiters = [] }
            return state.waiters
        }
        for waiter in waiters { waiter.resume() }
    }

    func wait<T: Sendable>(_ ready: @escaping @Sendable (State) -> T?) async -> T {
        while true {
            var result: T?
            await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                let now = state.withLock { state -> Bool in
                    result = ready(state)
                    if result != nil { return true }
                    state.waiters.append(continuation)
                    return false
                }
                if now { continuation.resume() }
            }
            if let result { return result }
        }
    }

    func receiveDatagram(_ datagram: [UInt8]) { changed { $0.datagrams.append(datagram) } }
    func receiveStream(_ stream: any ClientStream) { changed { $0.streams.append(stream) } }
    func connectionClosed(_ reason: String) { changed { $0.closed = reason } }

    func datagram() async -> [UInt8] { await wait { $0.datagrams.first } }
    func stream() async -> any ClientStream { await wait { $0.streams.first } }
    func closed() async -> String { await wait { $0.closed } }
}

/// Collects the datagrams the test server's connection reads.
final class ServerDatagrams: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer
    let received = Mutex<[[UInt8]]>([])

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let buffer = unwrapInboundIn(data)
        received.withLock { $0.append(Array(buffer.readableBytesView)) }
    }
}

@Suite(.timeLimit(.minutes(1)))
struct QUICFlowTests {
    let certificates: TestCertificates

    init() throws {
        certificates = try TestCertificates()
    }

    func connect(_ server: TestServer) async throws -> QUICClientConnection {
        let dialer = QUICDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        let connection = try await dialer.connect(
            to: DialTarget(host: "127.0.0.1", port: server.port, maxFrameSize: 4 << 20))
        return try #require(connection as? QUICClientConnection)
    }

    func serverConnection(_ server: TestServer) throws -> QUICStreamConnection<ServerConsumer> {
        try #require(server.side.connection.withLock { $0 })
    }

    @Test func datagramsGoBothWays() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let receiver = RecordingReceiver()
        connection.setReceiver(receiver)
        let peer = try serverConnection(server)
        let collected = ServerDatagrams()
        try await peer.eventLoop.submit {
            try peer.channel.pipeline.syncOperations.addHandler(collected)
        }.get()

        let size = connection.maxDatagramSize
        #expect(size == maxDatagramPayload)
        let sent = await connection.sendDatagram([1, 2, 3])
        #expect(sent)
        for _ in 0..<5000 where collected.received.withLock({ $0.isEmpty }) {
            try await Task.sleep(for: .milliseconds(1))
        }
        let received = collected.received.withLock { $0 }
        #expect(received == [[1, 2, 3]])

        try await peer.channel.writeAndFlush(ByteBuffer(bytes: [4, 5])).get()
        let datagram = await receiver.datagram()
        #expect(datagram == [4, 5])
    }

    @Test func aServerThatAcceptsNoDatagramsGetsNone() async throws {
        let server = try await TestServer(certificates: certificates, datagrams: false)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let sent = await connection.sendDatagram([1])
        #expect(!sent)
        let size = connection.maxDatagramSize
        #expect(size == 0)
    }

    @Test func aUnidirectionalStreamCarriesItsDataAndEnd() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        try await server.side.startReading()
        let connection = try await connect(server)
        defer { connection.close() }
        let stream = try await connection.openUnidirectionalStream(priority: nil)
        try await stream.write([0, 1, 0, 1, 7], end: true)
        // The stack took the end first, so a reset now leaves the stream as it is: the server may
        // already have read it all.
        stream.resetSend(code: 1)
        await server.side.wait { $0.first?.fin == true }
        // Once the stack closed the stream, no reset can still arrive on it.
        await server.side.wait { $0.first?.closed == true }
        let received = server.side.streams.first
        #expect(received?.bytes == [0, 1, 0, 1, 7])
        #expect(received?.resetCode == nil)
    }

    @Test func aStreamTheServerOpensReachesTheReceiver() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        let receiver = RecordingReceiver()
        connection.setReceiver(receiver)
        let peer = try serverConnection(server)
        _ = try await peer.withStreams { streams -> Bool in
            let handle = try streams.open(.serverInitiatedUnidirectional, state: ())
            _ = streams.withStream(handle: handle) { stream, _ in
                stream.write(ByteBuffer(bytes: [0, 1, 0, 1, 9]))
            }
            return true
        }.get()
        let stream = await receiver.stream()
        var bytes: [UInt8] = []
        while let chunk = try await stream.read() {
            bytes += chunk
        }
        #expect(bytes == [0, 1, 0, 1, 9])
        connection.close()
        let reason = await receiver.closed()
        #expect(reason == "connection closed")
    }
}
