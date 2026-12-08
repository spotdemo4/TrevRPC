// Native QUIC for TrevRPC channels, over swift-nio-quic.

public import Logging
import NIOCore
public import NIOPosix
import NIOQUIC
import NIOQUICHelpers
import Synchronization
public import TrevRPC

/// The ALPN of native TrevRPC over QUIC, wire version 1.
public let alpn = "trevrpc/1"

/// Connects channels over native QUIC with swift-nio-quic, one UDP socket per connection.
///
/// ```swift
/// let channel = try Channel(address: "example.com:443", dialer: QUICDialer())
/// ```
public struct QUICDialer: Dialer {
    /// The name to verify the server's certificate against and to send as SNI; the host by default.
    public var serverName: String?
    /// A PEM file of the certificates to trust instead of the system's.
    public var trustRootsPath: String?
    /// How long the connection may stay silent before it closes; 30 seconds by default.
    public var idleTimeout: Duration
    /// The event loops connections run on.
    public var eventLoopGroup: MultiThreadedEventLoopGroup
    /// Where swift-nio-quic logs; nowhere by default.
    public var logger: Logger

    public init(
        serverName: String? = nil,
        trustRootsPath: String? = nil,
        idleTimeout: Duration = .seconds(30),
        eventLoopGroup: MultiThreadedEventLoopGroup = .singletonMultiThreadedEventLoopGroup,
        logger: Logger = Logger(label: "trevrpc.quic", factory: { _ in SwiftLogNoOpLogHandler() })
    ) {
        self.serverName = serverName
        self.trustRootsPath = trustRootsPath
        self.idleTimeout = idleTimeout
        self.eventLoopGroup = eventLoopGroup
        self.logger = logger
    }

    public func connect(to target: DialTarget) async throws -> any ClientConnection {
        let remote: SocketAddress
        do {
            remote = try SocketAddress.makeAddressResolvingHost(target.host, port: target.port)
        } catch {
            throw RPCError(.unavailable, "transport unavailable: cannot resolve \(target.host): \(error)")
        }
        var configuration = QUICConfiguration.forClient(
            verificationConfiguration: .x509Certificates(trustRootsFilePath: trustRootsPath),
            applicationProtocols: [alpn]
        )
        configuration.maxIdleTimeout = idleTimeout
        configuration.initialMaxStreamDataBidiLocal = ReceiveWindows.stream(maxFrameSize: target.maxFrameSize)
        configuration.initialMaxData = ReceiveWindows.connection(maxFrameSize: target.maxFrameSize)
        // The server opens no bidirectional streams, and unidirectional ones only for message
        // streams, each with the window of a call's stream. Datagrams are on by default.
        configuration.initialMaxStreamsBidi = 0
        configuration.initialMaxStreamsUni = maxServerUnidirectionalStreams
        configuration.initialMaxStreamDataUni = ReceiveWindows.stream(maxFrameSize: target.maxFrameSize)
        let logger = logger
        let quicConfiguration = configuration
        let local = remote.protocol == .inet6 ? "::" : "0.0.0.0"
        let trustRootsPath = trustRootsPath
        let sink = FlowSink()
        let ops = StreamOps()
        let channel: any NIOCore.Channel
        do {
            channel = try await DatagramBootstrap(group: eventLoopGroup)
                .bind(host: local, port: 0)
                .flatMapThrowing { channel -> any NIOCore.Channel in
                    let verifier =
                        try trustRootsPath.map { try AsyncVerifier(trustRootsPath: $0, eventLoop: channel.eventLoop) }
                        ?? AsyncVerifier(eventLoop: channel.eventLoop)
                    let handler = QUICHandler<StreamConsumer>(
                        channel: channel,
                        quicConfiguration: quicConfiguration,
                        asyncVerifier: verifier,
                        authenticator: nil,
                        logger: logger,
                        makeConsumer: { connection in
                            ops.attach(connection)
                            return StreamConsumer(ops: ops, sink: sink)
                        }
                    )
                    try channel.pipeline.syncOperations.addHandler(handler)
                    return channel
                }
                .get()
        } catch {
            throw RPCError(.unavailable, "transport unavailable: \(error)")
        }
        do {
            let serverName = serverName ?? target.host
            // A dial that is cancelled, as the loser of a race to a fallback is, closes its socket
            // rather than waiting out a handshake nobody answers.
            let connection = try await withTaskCancellationHandler {
                try await channel.pipeline.handler(type: QUICHandler<StreamConsumer>.self)
                    .flatMap { $0.createOutboundConnection(serverName: serverName, remoteAddress: remote) }
                    .get()
            } onCancel: {
                channel.close(promise: nil)
            }
            // The connection's datagrams go to its calls' flows.
            let stats = try await connection.eventLoop.submit {
                try connection.channel.pipeline.syncOperations.addHandler(DatagramReader(sink: sink))
                return QUICStatsSource(channel: connection.channel)
            }.get()
            return QUICClientConnection(
                channel: channel, connection: connection, ops: ops, sink: sink, stats: stats)
        } catch {
            channel.close(promise: nil)
            if Task.isCancelled { throw CancellationError() }
            throw RPCError(.unavailable, "transport unavailable: \(error)")
        }
    }
}

/// One QUIC connection and the UDP socket it owns.
final class QUICClientConnection: ClientConnection {
    private let channel: any NIOCore.Channel
    let connection: QUICStreamConnection<StreamConsumer>
    /// Runs the operations of the connection's streams.
    let ops: StreamOps
    /// Where the connection's datagrams and the server's unidirectional streams go.
    let sink: FlowSink
    /// Where the connection's stats come from.
    let stats: QUICStatsSource
    private let open = Atomic(true)
    private let datagramsAccepted = Atomic(true)

    init(
        channel: any NIOCore.Channel, connection: QUICStreamConnection<StreamConsumer>, ops: StreamOps,
        sink: FlowSink, stats: QUICStatsSource
    ) {
        self.channel = channel
        self.connection = connection
        self.ops = ops
        self.sink = sink
        self.stats = stats
        // The connection's channel closes with the connection, by either side or on idle timeout.
        connection.channel.closeFuture.whenComplete { [weak self] _ in
            self?.markClosed()
        }
        channel.closeFuture.whenComplete { [weak self] _ in
            self?.markClosed()
        }
    }

    var kind: TransportKind { .quic }

    var isOpen: Bool { open.load(ordering: .acquiring) }

    /// Completes once the connection has closed. The stack reports a closed connection to its
    /// streams a little before the connection itself.
    var closed: EventLoopFuture<Void> { connection.channel.closeFuture }

    private func markClosed() {
        open.store(false, ordering: .releasing)
        sink.closed("connection closed")
    }

    /// Whether the server may accept datagrams: until a send found it advertised none.
    var peerAcceptsDatagrams: Bool { datagramsAccepted.load(ordering: .relaxed) }

    func refuseDatagrams() {
        datagramsAccepted.store(false, ordering: .relaxed)
    }

    /// Opens a stream and waits for the stack to give it an ID, which waits for the server's
    /// stream limit to allow another stream.
    /// swift-nio-quic has no stream priorities, so the stream's priority reaches only the server.
    func openStream(priority: Priority?) async throws -> any ClientStream {
        try await openStream(.clientInitiatedBidirectional)
    }

    /// Opens a stream of `type`, bidirectional for a call or unidirectional for a message stream.
    func openStream(_ type: QUICStreamType) async throws -> any ClientStream {
        guard isOpen else {
            throw RPCError(.unavailable, "connection closed")
        }
        let stream = QUICClientStream(ops: ops) { [weak self] in self?.markClosed() }
        do {
            let opened = try await connection.withStreams { streams -> Bool in
                stream.handle = try streams.open(type, state: stream)
                return true
            }.get()
            guard opened != nil else { throw QUICError.quicHandlerShutdown }
        } catch {
            if !channel.isActive || !connection.channel.isActive { markClosed() }
            throw RPCError(.unavailable, "cannot open a stream: \(error)")
        }
        // A call cancelled meanwhile, by its deadline among others, gives the stream up rather than
        // leaving it queued in the stack for a slot it no longer needs.
        do {
            try await withTaskCancellationHandler {
                try await stream.waitOpened()
            } onCancel: {
                stream.abandon(CancellationError())
            }
            // An open that succeeded as the call was cancelled leaves a stream already given up.
            try Task.checkCancellation()
        } catch {
            stream.abandon(error)
            if error is CancellationError { throw error }
            throw RPCError(.unavailable, "cannot open a stream: \(error)")
        }
        return stream
    }

    func connectionStats() async -> ConnectionStats {
        await stats.read(open: isOpen)
    }

    func load() -> ConnectionLoad? {
        ConnectionLoad(bytes: ops.bytesMoved, smoothedRTT: stats.smoothedRTT())
    }

    func close() {
        markClosed()
        channel.close(promise: nil)
    }

    deinit {
        channel.close(promise: nil)
    }
}
