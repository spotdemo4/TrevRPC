// QMuxDialer against a TLS server that sends its transport parameters the moment the handshake
// completes, as TrevRPC servers do, and against servers that fail it.

import NIOCore
import NIOPosix
import NIOSSL
import NIOTLS
import TestSupport
import Testing
import TrevRPC

@testable import TrevRPCQMux

/// Sends the server's transport parameters as soon as the TLS handshake completes, opens `written`
/// once they are on their way, and reads nothing else.
final class ParametersOnHandshake: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    let written: Latch

    init(written: Latch) {
        self.written = written
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case TLSUserEvent.handshakeCompleted = event {
            context.writeAndFlush(wrapOutboundOut(ByteBuffer(bytes: record(server.encode()))))
                .whenComplete { [written] _ in written.open() }
        }
        context.fireUserInboundEventTriggered(event)
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {}
}

/// Accepts connections and says nothing, opening `accepted` and then `closed` as a connection
/// comes and goes.
final class Silent: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer

    let accepted = Latch()
    let closed = Latch()

    func channelActive(context: ChannelHandlerContext) {
        accepted.open()
        context.fireChannelActive()
    }

    func channelInactive(context: ChannelHandlerContext) {
        closed.open()
        context.fireChannelInactive()
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {}
}

/// A TLS server on loopback that offers `protocols` by ALPN.
func startTLSServer(
    _ certificates: TestCertificates, protocols: [String], written: Latch = Latch()
) async throws -> any NIOCore.Channel {
    var configuration = TLSConfiguration.makeServerConfiguration(
        certificateChain: try NIOSSLCertificate.fromPEMFile(certificates.chain).map { .certificate($0) },
        privateKey: .privateKey(try NIOSSLPrivateKey(file: certificates.key, format: .pem)))
    configuration.applicationProtocols = protocols
    let context = try NIOSSLContext(configuration: configuration)
    return try await ServerBootstrap(group: .singletonMultiThreadedEventLoopGroup)
        .childChannelInitializer { channel in
            channel.eventLoop.makeCompletedFuture {
                try channel.pipeline.syncOperations.addHandlers(
                    NIOSSLServerHandler(context: context), ParametersOnHandshake(written: written))
            }
        }
        .bind(host: "127.0.0.1", port: 0)
        .get()
}

/// A TCP server on loopback whose one connection `silent` sees.
func startSilentServer(_ silent: Silent) async throws -> any NIOCore.Channel {
    try await ServerBootstrap(group: .singletonMultiThreadedEventLoopGroup)
        .childChannelInitializer { channel in
            channel.eventLoop.makeCompletedFuture { try channel.pipeline.syncOperations.addHandler(silent) }
        }
        .bind(host: "127.0.0.1", port: 0)
        .get()
}

@Suite(.timeLimit(.minutes(1)))
struct DialerTests {
    let certificates: TestCertificates

    init() throws {
        certificates = try TestCertificates()
    }

    func target(_ server: any NIOCore.Channel) -> DialTarget {
        DialTarget(host: "127.0.0.1", port: server.localAddress!.port!, maxFrameSize: 1024)
    }

    @Test func theServersParametersArrivingWithTheHandshakeAreNotLost() async throws {
        let written = Latch()
        let server = try await startTLSServer(certificates, protocols: [qmuxALPN], written: written)
        defer { server.close(promise: nil) }
        var dialer = QMuxDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        // A dial that a loaded machine slows down between the TCP connection and the session: the
        // server's parameters, sent with the end of the handshake, are read in the meantime. Once
        // the server wrote them, they are in the client's socket on loopback, and the client's event
        // loop reads them before it runs a task submitted after.
        dialer.afterConnect = { channel in
            await written.wait()
            try? await channel.eventLoop.submit {}.get()
        }
        let connection = try await dialer.connect(to: target(server))
        defer { connection.close() }
        let open = connection.isOpen
        #expect(open)
        _ = try await connection.openStream()
    }

    @Test func aServerThatDoesNotNegotiateQMuxIsRefused() async throws {
        let server = try await startTLSServer(certificates, protocols: ["h2"])
        defer { server.close(promise: nil) }
        let dialer = QMuxDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        let error = await #expect(throws: RPCError.self) { _ = try await dialer.connect(to: target(server)) }
        #expect(error?.code == .unavailable)
    }

    @Test func aServerWhoseCertificateIsNotTrustedIsRefused() async throws {
        let server = try await startTLSServer(certificates, protocols: [qmuxALPN])
        defer { server.close(promise: nil) }
        let other = try TestCertificates()
        let dialer = QMuxDialer(serverName: "localhost", trustRootsPath: other.ca)
        let error = await #expect(throws: RPCError.self) { _ = try await dialer.connect(to: target(server)) }
        #expect(error?.code == .unavailable)
    }

    @Test func aRefusedConnectionFails() async throws {
        // A port that was just free.
        let closed = try await startSilentServer(Silent())
        let refused = target(closed)
        try await closed.close()
        let dialer = QMuxDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        let error = await #expect(throws: RPCError.self) { _ = try await dialer.connect(to: refused) }
        #expect(error?.code == .unavailable)
    }

    @Test func aServerThatNeverAnswersTheHandshakeTimesOutAndIsHungUpOn() async throws {
        let silent = Silent()
        let server = try await startSilentServer(silent)
        defer { server.close(promise: nil) }
        let dialer = QMuxDialer(
            serverName: "localhost", trustRootsPath: certificates.ca, handshakeTimeout: .milliseconds(200))
        let error = await #expect(throws: RPCError.self) { _ = try await dialer.connect(to: target(server)) }
        #expect(error?.code == .unavailable)
        #expect(error?.message.contains("within") == true)
        await silent.closed.wait()
    }

    @Test func cancellingADialThatStalledAfterConnectingHangsUp() async throws {
        let silent = Silent()
        let server = try await startSilentServer(silent)
        defer { server.close(promise: nil) }
        let dialer = QMuxDialer(
            serverName: "localhost", trustRootsPath: certificates.ca, handshakeTimeout: .seconds(600))
        let dial = Task { [target = target(server)] in try await dialer.connect(to: target) }
        await silent.accepted.wait()
        dial.cancel()
        await #expect(throws: CancellationError.self) { _ = try await dial.value }
        await silent.closed.wait()
    }
}
