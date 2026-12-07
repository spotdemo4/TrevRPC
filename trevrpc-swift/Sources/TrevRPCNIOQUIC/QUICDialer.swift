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
        // streams, which this client does not offer.
        configuration.initialMaxStreamsBidi = 0
        let logger = logger
        let quicConfiguration = configuration
        let local = remote.protocol == .inet6 ? "::" : "0.0.0.0"
        let (channel, multiplexer): (any NIOCore.Channel, QUICHandler<QUICStreamChannels>.ConnectionMultiplexer<Void>)
        do {
            (channel, multiplexer) = try await DatagramBootstrap(group: eventLoopGroup)
                .bind(host: local, port: 0) { channel in
                    channel.eventLoop.makeCompletedFuture {
                        let (handler, multiplexer) = try QUICHandler.makeHandlerAndConnectionMultiplexer(
                            channel: channel,
                            quicConfiguration: quicConfiguration,
                            logger: logger,
                            inboundStreamChannelInitializer: { stream in
                                stream.close(promise: nil)
                                return stream.eventLoop.makeSucceededVoidFuture()
                            }
                        )
                        try channel.pipeline.syncOperations.addHandler(handler)
                        return (channel, multiplexer)
                    }
                }
        } catch {
            throw RPCError(.unavailable, "transport unavailable: \(error)")
        }
        do {
            let connection = try await multiplexer.createNewConnection(
                serverName: serverName ?? target.host,
                remoteAddress: remote,
                inboundStreamInitializer: { stream in
                    // Server-initiated streams carry only message streams, which this client never
                    // accepted.
                    stream.close(promise: nil)
                    return stream.eventLoop.makeSucceededVoidFuture()
                }
            )
            return QUICClientConnection(channel: channel, connection: connection)
        } catch {
            channel.close(promise: nil)
            throw RPCError(.unavailable, "transport unavailable: \(error)")
        }
    }
}

/// One QUIC connection and the UDP socket it owns.
final class QUICClientConnection: ClientConnection {
    private let channel: any NIOCore.Channel
    private let connection: QUICConnection<Void>
    private let open = Atomic(true)

    init(channel: any NIOCore.Channel, connection: QUICConnection<Void>) {
        self.channel = channel
        self.connection = connection
        // The connection's inbound streams end when it closes.
        Task { [connection, weak self] in
            for await _ in connection.inboundStreams {}
            self?.markClosed()
        }
        channel.closeFuture.whenComplete { [weak self] _ in
            self?.markClosed()
        }
    }

    var kind: TransportKind { .quic }

    var isOpen: Bool { open.load(ordering: .acquiring) }

    private func markClosed() {
        open.store(false, ordering: .releasing)
    }

    func openStream() async throws -> any ClientStream {
        guard isOpen else {
            throw RPCError(.unavailable, "connection closed")
        }
        let closed: @Sendable () -> Void = { [weak self] in self?.markClosed() }
        do {
            return try await connection.createBidirectionalStream { parameters in
                parameters.channel.eventLoop.makeCompletedFuture {
                    let stream = QUICClientStream(channel: parameters.channel, connectionClosed: closed)
                    try parameters.channel.pipeline.syncOperations.addHandler(QUICStreamHandler(stream))
                    try parameters.channel.syncOptions?.setOption(.autoRead, value: false)
                    try parameters.channel.syncOptions?.setOption(.halfCloseOnStopSending, value: true)
                    return stream
                }
            }
        } catch {
            if !channel.isActive { markClosed() }
            throw RPCError(.unavailable, "cannot open a stream: \(error)")
        }
    }

    func close() {
        markClosed()
        channel.close(promise: nil)
    }

    deinit {
        channel.close(promise: nil)
    }
}
