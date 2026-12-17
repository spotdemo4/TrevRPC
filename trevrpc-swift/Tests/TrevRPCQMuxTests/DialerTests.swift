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
/// once they are on their way, and reads nothing else; with `stopReading`, not even from the
/// socket, whose receive window then shuts once the client fills it, and with no idle timeout, which
/// would end the connection too.
final class ParametersOnHandshake: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    let written: Latch
    let stopReading: Bool

    init(written: Latch, stopReading: Bool = false) {
        self.written = written
        self.stopReading = stopReading
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case TLSUserEvent.handshakeCompleted = event {
            var parameters = server
            if stopReading { parameters.maxIdleTimeout = 0 }
            context.writeAndFlush(wrapOutboundOut(ByteBuffer(bytes: record(parameters.encode()))))
                .whenComplete { [written] _ in written.open() }
            if stopReading {
                context.channel.setOption(ChannelOptions.autoRead, value: false).whenFailure { _ in }
            }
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

/// A TLS server on loopback that offers `protocols` by ALPN; with `stopReading`, one that reads
/// nothing from its connections after the handshake, through a small receive buffer.
func startTLSServer(
    _ certificates: TestCertificates, protocols: [String], written: Latch = Latch(), stopReading: Bool = false
) async throws -> any NIOCore.Channel {
    var configuration = TLSConfiguration.makeServerConfiguration(
        certificateChain: try NIOSSLCertificate.fromPEMFile(certificates.chain).map { .certificate($0) },
        privateKey: .privateKey(try NIOSSLPrivateKey(file: certificates.key, format: .pem)))
    configuration.applicationProtocols = protocols
    let context = try NIOSSLContext(configuration: configuration)
    var bootstrap = ServerBootstrap(group: .singletonMultiThreadedEventLoopGroup)
    if stopReading {
        // Accepted sockets inherit it, from before the handshake.
        bootstrap = bootstrap.serverChannelOption(ChannelOptions.socketOption(.so_rcvbuf), value: 4096)
    }
    return
        try await bootstrap
        .childChannelInitializer { channel in
            channel.eventLoop.makeCompletedFuture {
                try channel.pipeline.syncOperations.addHandlers(
                    NIOSSLServerHandler(context: context),
                    ParametersOnHandshake(written: written, stopReading: stopReading))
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

    @Test func aNegativeTCPUserTimeoutIsRefused() async throws {
        let server = try await startTLSServer(certificates, protocols: [qmuxALPN])
        defer { server.close(promise: nil) }
        let dialer = QMuxDialer(
            serverName: "localhost", trustRootsPath: certificates.ca, tcpUserTimeout: .seconds(-1))
        let error = await #expect(throws: RPCError.self) { _ = try await dialer.connect(to: target(server)) }
        #expect(error?.code == .invalidArgument)
        #expect(error?.message.contains("tcpUserTimeout") == true)
    }

    @Test func aNegativeIdleTimeoutStillDialsWithoutAUserTimeout() async throws {
        // The user timeout follows the idle timeout, which the dialer has never refused.
        let server = try await startTLSServer(certificates, protocols: [qmuxALPN])
        defer { server.close(promise: nil) }
        let dialer = QMuxDialer(
            serverName: "localhost", trustRootsPath: certificates.ca, idleTimeout: .seconds(-1))
        let connection = try await dialer.connect(to: target(server))
        defer { connection.close() }
        #if os(Linux)
            let channel = try #require(connection as? QMuxConnection).channel
            #expect(try await channel.getOption(userTimeoutSocketOption).get() == 0)
        #endif
    }

    @Test func theTCPUserTimeoutInTheOptionsUnits() {
        #expect(socketOptionValue(.seconds(30), perSecond: 1000) == 30000)
        #expect(socketOptionValue(.milliseconds(1500), perSecond: 1000) == 1500)
        // Rounded up: a timeout shorter than a unit still sets one.
        #expect(socketOptionValue(.microseconds(100), perSecond: 1000) == 1)
        #expect(socketOptionValue(.milliseconds(1500), perSecond: 1) == 2)
        // Capped, however long.
        #expect(socketOptionValue(.seconds(3_000_000), perSecond: 1000) == SocketOptionValue(CInt.max))
        #expect(socketOptionValue(.seconds(Int64(CInt.max)), perSecond: 1) == SocketOptionValue(CInt.max))
        for perSecond: Int64 in [1, 1000] {
            #expect(socketOptionValue(.seconds(Int64.max / 1000), perSecond: perSecond) == SocketOptionValue(CInt.max))
            #expect(
                socketOptionValue(.seconds(Int64.max) + .nanoseconds(1), perSecond: perSecond)
                    == SocketOptionValue(CInt.max))
        }
    }

    #if os(Linux)
        /// TCP_USER_TIMEOUT, to read it back.
        let userTimeoutSocketOption = ChannelOptions.Types.SocketOption(
            level: NIOBSDSocket.OptionLevel(rawValue: CInt(IPPROTO_TCP)),
            name: NIOBSDSocket.Option(rawValue: 18))

        /// The TCP_USER_TIMEOUT, in milliseconds, of the connection `dialer` makes to `server`.
        func userTimeout(_ dialer: QMuxDialer, _ server: any NIOCore.Channel) async throws -> Int {
            let connection = try await dialer.connect(to: target(server))
            defer { connection.close() }
            let channel = try #require(connection as? QMuxConnection).channel
            return try await channel.getOption(userTimeoutSocketOption).get()
        }

        @Test func theTCPUserTimeoutIsTheIdleTimeoutUnlessSet() async throws {
            let server = try await startTLSServer(certificates, protocols: [qmuxALPN])
            defer { server.close(promise: nil) }
            let dialer = QMuxDialer(serverName: "localhost", trustRootsPath: certificates.ca)
            #expect(try await userTimeout(dialer, server) == 30000)
            var idle = dialer
            idle.idleTimeout = .seconds(5)
            #expect(try await userTimeout(idle, server) == 5000)
            var set = idle
            set.tcpUserTimeout = .milliseconds(7500)
            #expect(try await userTimeout(set, server) == 7500)
            var kernels = dialer
            kernels.tcpUserTimeout = .zero
            #expect(try await userTimeout(kernels, server) == 0)
        }

        @Test func aServerThatTakesNoMoreDataEndsTheConnectionAfterTheTCPUserTimeout() async throws {
            // A server whose receive window stays shut: the kernel answers the client's window
            // probes, but none of its data is acknowledged. Without the bound, a connection whose
            // call keeps writing lasts as long as the server's does, its idle timer restarted by
            // every record the socket takes; with it, the kernel gives up after the user timeout,
            // as it does for a server that vanished.
            let server = try await startTLSServer(certificates, protocols: [qmuxALPN], stopReading: true)
            defer { server.close(promise: nil) }
            // No idle timeout on either end, which would end the connection too.
            let dialer = QMuxDialer(
                serverName: "localhost", trustRootsPath: certificates.ca, idleTimeout: .zero,
                tcpUserTimeout: .milliseconds(500))
            let connection = try await dialer.connect(to: target(server))
            defer { connection.close() }
            let stream = try await connection.openStream()
            let sending = Task { try await stream.write([UInt8](repeating: 0, count: 1 << 20), end: false) }
            defer { sending.cancel() }
            // The suite's time limit cannot stop a wait on the close, so a watchdog closes a
            // connection the kernel kept.
            let channel = try #require(connection as? QMuxConnection).channel
            let watchdog = channel.eventLoop.scheduleTask(in: .seconds(20)) { channel.close(promise: nil) }
            try await channel.closeFuture.get()
            watchdog.cancel()
            let kept = (try? await watchdog.futureResult.get()) != nil
            #expect(!kept, "the connection outlived its TCP user timeout")
            let open = connection.isOpen
            #expect(!open)
        }
    #endif
}
