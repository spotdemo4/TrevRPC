// QMux over TLS for TrevRPC channels: the TCP fallback for networks that block UDP.

public import NIOCore
public import NIOPosix
import NIOSSL
import NIOTLS
import Synchronization
public import TrevRPC

#if canImport(Glibc)
    import Glibc
#elseif canImport(Darwin)
    import Darwin
#endif

/// Connects channels over QMux over TLS (ALPN `qmux-02.trevrpc-1`) on the server's TCP listener.
///
/// ```swift
/// // QMux alone:
/// let channel = try Channel(address: "example.com:443", dialer: QMuxDialer())
/// // QUIC, falling back to QMux where UDP is blocked:
/// let dialer = FallbackDialer(primary: QUICDialer(), fallback: QMuxDialer())
/// ```
public struct QMuxDialer: Dialer {
    /// The server's TCP listener as `host:port`; the channel's address by default.
    public var address: String?
    /// The name to verify the server's certificate against and to send as SNI; the host by default.
    public var serverName: String?
    /// A PEM file of the certificates to trust instead of the system's.
    public var trustRootsPath: String?
    /// How long the connection may stay silent before it closes; 30 seconds by default.
    public var idleTimeout: Duration
    /// How long data sent on the connection may stay unacknowledged before the kernel drops it
    /// (`TCP_USER_TIMEOUT` on Linux, `TCP_RXT_CONNDROPTIME`, in whole seconds, on Darwin), so that a
    /// server that vanishes is noticed: QMux restarts its idle timeout on every record sent. `nil`,
    /// the default, is ``idleTimeout``; zero leaves it to the kernel.
    public var tcpUserTimeout: Duration?
    /// How long a dial may take, from the TCP connect to the server's transport parameters; 10
    /// seconds by default.
    public var handshakeTimeout: Duration
    /// The event loops connections run on.
    public var eventLoopGroup: MultiThreadedEventLoopGroup
    /// Runs once the TCP connection is up, for tests that stretch the dial.
    var afterConnect: (@Sendable (any NIOCore.Channel) async -> Void)?

    public init(
        address: String? = nil,
        serverName: String? = nil,
        trustRootsPath: String? = nil,
        idleTimeout: Duration = .seconds(30),
        tcpUserTimeout: Duration? = nil,
        handshakeTimeout: Duration = .seconds(10),
        eventLoopGroup: MultiThreadedEventLoopGroup = .singletonMultiThreadedEventLoopGroup
    ) {
        self.address = address
        self.serverName = serverName
        self.trustRootsPath = trustRootsPath
        self.idleTimeout = idleTimeout
        self.tcpUserTimeout = tcpUserTimeout
        self.handshakeTimeout = handshakeTimeout
        self.eventLoopGroup = eventLoopGroup
    }

    public func connect(to target: DialTarget) async throws -> any ClientConnection {
        var host = target.host
        var port = target.port
        if let address {
            guard let colon = address.lastIndex(of: ":"), let parsed = Int(address[address.index(after: colon)...])
            else {
                throw RPCError(.invalidArgument, "address \"\(address)\" is not host:port")
            }
            host = String(address[..<colon])
            if host.hasPrefix("[") && host.hasSuffix("]") { host = String(host.dropFirst().dropLast()) }
            port = parsed
        }
        var tls = TLSConfiguration.makeClientConfiguration()
        tls.applicationProtocols = [qmuxALPN]
        tls.minimumTLSVersion = .tlsv12
        if let trustRootsPath {
            do {
                tls.trustRoots = .certificates(try NIOSSLCertificate.fromPEMFile(trustRootsPath))
            } catch {
                throw RPCError(.invalidArgument, "cannot load trust roots from \(trustRootsPath): \(error)")
            }
        }
        let context: NIOSSLContext
        do {
            context = try NIOSSLContext(configuration: tls)
        } catch {
            throw RPCError(.invalidArgument, "TLS configuration: \(error)")
        }
        let name = serverName ?? host
        if let tcpUserTimeout, tcpUserTimeout < .zero {
            throw RPCError(.invalidArgument, "tcpUserTimeout \(tcpUserTimeout) is negative")
        }
        let userTimeout = tcpUserTimeout ?? idleTimeout
        let parameters = Parameters.client(maxFrameSize: target.maxFrameSize, idleTimeout: idleTimeout)
        let maxFrameSize = target.maxFrameSize
        let dial = DialAttempt()
        let timeout = handshakeTimeout
        let afterConnect = afterConnect
        // One cancellation handler and one deadline cover the whole dial, from the TCP connect to the
        // server's transport parameters: a server that accepts the connection and then says nothing
        // would otherwise hold the dial, and its socket, forever.
        return try await withTaskCancellationHandler {
            let channel: any NIOCore.Channel
            let session: QMuxSession
            do {
                let bootstrap = ClientBootstrap(group: eventLoopGroup)
                    .connectTimeout(TimeAmount(timeout))
                    .channelInitializer { channel in
                        channel.eventLoop.makeCompletedFuture {
                            try dial.adopt(channel, deadline: timeout)
                            // Verifying the name of an IP address is up to the certificate's SANs,
                            // which NIOSSL matches against the address it was given as the name.
                            let ssl = try NIOSSLClientHandler(
                                context: context, serverHostname: name.isIPAddress ? nil : name)
                            // Everything goes in before the handshake can complete: the server sends
                            // its transport parameters the moment it does, and a session added after
                            // would miss them. What the session writes first waits in the TLS handler
                            // until the handshake is done.
                            let session = QMuxSession(
                                eventLoop: channel.eventLoop, parameters: parameters, maxFrameSize: maxFrameSize)
                            try channel.pipeline.syncOperations.addHandlers(
                                ssl, ALPNWaiter(promise: channel.eventLoop.makePromise()), session)
                        }
                    }
                channel = try await bootstrap.connect(host: host, port: port).get()
                limitUnsent(channel)
                boundUnacknowledged(channel, userTimeout)
                await afterConnect?(channel)
                // The server must have negotiated QMux; one that did not is not a TrevRPC listener.
                let negotiated = try await channel.pipeline.handler(type: ALPNWaiter.self)
                    .flatMap { $0.negotiated }.get()
                guard negotiated == qmuxALPN else {
                    channel.close(promise: nil)
                    throw RPCError(
                        .unavailable,
                        "transport unavailable: server negotiated ALPN \(negotiated ?? "none") instead of \(qmuxALPN)")
                }
                session = try await channel.pipeline.handler(type: QMuxSession.self).get()
                try await session.handshake.futureResult.get()
                try dial.finish()
            } catch {
                dial.abandon()
                throw dial.failure(error, host: host, port: port, timeout: timeout)
            }
            return QMuxConnection(channel: channel, session: session)
        } onCancel: {
            dial.cancel()
        }
    }
}

/// The channel of one dial, which a cancel or the dial's deadline closes whichever stage it is at.
private final class DialAttempt: Sendable {
    private struct State {
        var channel: (any NIOCore.Channel)?
        var deadline: Scheduled<Void>?
        var cancelled = false
        var timedOut = false
        var finished = false
    }

    private let state = Mutex(State())

    /// Takes the dial's channel as it is created, and closes it at the deadline unless the dial
    /// finished by then.
    func adopt(_ channel: any NIOCore.Channel, deadline timeout: Duration) throws {
        let deadline = channel.eventLoop.scheduleTask(in: TimeAmount(timeout)) { [self] in
            let expired = state.withLock { state -> Bool in
                guard !state.finished else { return false }
                state.timedOut = true
                return true
            }
            if expired { channel.close(promise: nil) }
        }
        let cancelled = state.withLock { state -> Bool in
            state.channel = channel
            state.deadline = deadline
            return state.cancelled
        }
        if cancelled {
            deadline.cancel()
            throw CancellationError()
        }
    }

    /// The dial connected: the deadline no longer applies. A dial cancelled meanwhile fails.
    func finish() throws {
        let (deadline, cancelled) = state.withLock { state in
            state.finished = true
            return (state.deadline.take(), state.cancelled)
        }
        deadline?.cancel()
        if cancelled { throw CancellationError() }
    }

    func cancel() {
        let channel = state.withLock { state -> (any NIOCore.Channel)? in
            state.cancelled = true
            return state.finished ? nil : state.channel
        }
        channel?.close(promise: nil)
    }

    /// The dial failed: its channel closes.
    func abandon() {
        let (channel, deadline) = state.withLock { state in
            state.finished = true
            return (state.channel, state.deadline.take())
        }
        deadline?.cancel()
        channel?.close(promise: nil)
    }

    /// What a dial that failed with `error` throws.
    func failure(_ error: any Error, host: String, port: Int, timeout: Duration) -> any Error {
        let (cancelled, timedOut) = state.withLock { ($0.cancelled, $0.timedOut) }
        if cancelled { return CancellationError() }
        if timedOut {
            return RPCError(
                .unavailable, "transport unavailable: no QMux handshake with \(host):\(port) within \(timeout)")
        }
        if let error = error as? RPCError { return error }
        if let error = error as? ChannelError, case .connectTimeout = error {
            return RPCError(
                .unavailable, "transport unavailable: no TCP connection to \(host):\(port) within \(timeout)")
        }
        return RPCError(.unavailable, "transport unavailable: \(error)")
    }
}

/// Waits for the TLS handshake's completion event and reports the negotiated ALPN.
private final class ALPNWaiter: ChannelInboundHandler, Sendable {
    typealias InboundIn = NIOAny
    private let promise: EventLoopPromise<String?>

    init(promise: EventLoopPromise<String?>) {
        self.promise = promise
    }

    var negotiated: EventLoopFuture<String?> { promise.futureResult }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        context.fireChannelRead(data)
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case TLSUserEvent.handshakeCompleted(let negotiatedProtocol) = event {
            promise.succeed(negotiatedProtocol)
        }
        context.fireUserInboundEventTriggered(event)
    }

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        promise.fail(error)
        context.fireErrorCaught(error)
    }

    func channelInactive(context: ChannelHandlerContext) {
        promise.fail(ChannelError.ioOnClosedChannel)
        context.fireChannelInactive()
    }

    /// A channel that never connected goes without channelInactive.
    func handlerRemoved(context: ChannelHandlerContext) {
        promise.fail(ChannelError.ioOnClosedChannel)
    }
}

/// Caps the bytes the kernel holds unsent at 16 KiB, where the platform has TCP_NOTSENT_LOWAT, so
/// what the session sends next by priority does not wait behind a full send buffer of one call's
/// data. A socket that refuses it stays as it was.
private func limitUnsent(_ channel: any NIOCore.Channel) {
    #if os(Linux) || canImport(Darwin)
        #if os(Linux)
            let option = 25  // TCP_NOTSENT_LOWAT
        #else
            let option = 0x201  // TCP_NOTSENT_LOWAT
        #endif
        let lowWater = ChannelOptions.Types.SocketOption(
            level: NIOBSDSocket.OptionLevel(rawValue: CInt(IPPROTO_TCP)),
            name: NIOBSDSocket.Option(rawValue: CInt(option)))
        channel.setOption(lowWater, value: 16 * 1024).whenFailure { _ in }
    #endif
}

/// The socket option that bounds how long sent data may stay unacknowledged before the kernel drops
/// the connection, and how many of its units a second holds: Linux's TCP_USER_TIMEOUT, in
/// milliseconds, and Darwin's TCP_RXT_CONNDROPTIME, in seconds. Elsewhere there is none.
#if os(Linux)
    let userTimeoutOption: (name: CInt, perSecond: Int64)? = (18, 1000)  // TCP_USER_TIMEOUT
#elseif canImport(Darwin)
    let userTimeoutOption: (name: CInt, perSecond: Int64)? = (0x80, 1)  // TCP_RXT_CONNDROPTIME
#else
    let userTimeoutOption: (name: CInt, perSecond: Int64)? = nil
#endif

/// A positive `timeout` in units of which a second holds `perSecond` (at most 1000), rounded up so
/// that a timeout shorter than a unit still sets one, and capped at the largest value the socket
/// option holds. Seconds past that cap are capped before they are converted, so that no duration
/// overflows the arithmetic. In NIO's socket option value type, which is Int on Linux and CInt on
/// Apple's platforms.
func socketOptionValue(_ timeout: Duration, perSecond: Int64) -> SocketOptionValue {
    let (seconds, attoseconds) = timeout.components
    guard seconds < Int64(CInt.max) else { return SocketOptionValue(CInt.max) }
    let attosecondsPerUnit = 1_000_000_000_000_000_000 / perSecond
    let total = seconds * perSecond + (attoseconds + attosecondsPerUnit - 1) / attosecondsPerUnit
    return SocketOptionValue(CInt(clamping: total))
}

/// Has the kernel drop the connection once data sent on it stays unacknowledged for `timeout`,
/// where the platform has the option; zero leaves it to the kernel. QMux restarts its idle timeout
/// on every record sent (draft-ietf-quic-qmux-02 section 7.1), so while a call keeps writing to a
/// server that vanished without closing the connection, the session would otherwise last until TCP
/// gives up retransmitting: on Linux, 15 to 30 minutes. A socket that refuses it stays as it was.
private func boundUnacknowledged(_ channel: any NIOCore.Channel, _ timeout: Duration) {
    #if os(Linux) || canImport(Darwin)
        guard let option = userTimeoutOption, timeout > .zero else { return }
        let userTimeout = ChannelOptions.Types.SocketOption(
            level: NIOBSDSocket.OptionLevel(rawValue: CInt(IPPROTO_TCP)),
            name: NIOBSDSocket.Option(rawValue: option.name))
        channel.setOption(userTimeout, value: socketOptionValue(timeout, perSecond: option.perSecond))
            .whenFailure { _ in }
    #endif
}

extension String {
    fileprivate var isIPAddress: Bool {
        (try? SocketAddress(ipAddress: self, port: 0)) != nil
    }
}

/// One QMux session and the TCP connection it owns.
final class QMuxConnection: ClientConnection {
    let channel: any NIOCore.Channel
    private let session: QMuxSession
    private let open = Atomic(true)

    init(channel: any NIOCore.Channel, session: QMuxSession) {
        self.channel = channel
        self.session = session
        channel.closeFuture.whenComplete { [weak self] _ in self?.markClosed() }
        let marked: @Sendable () -> Void = { [weak self] in self?.markClosed() }
        channel.eventLoop.execute {
            session.onClose = marked
            if session.error != nil { marked() }
        }
    }

    var kind: TransportKind { .qmux }

    var isOpen: Bool { open.load(ordering: .acquiring) }

    private func markClosed() {
        open.store(false, ordering: .releasing)
    }

    func openStream(priority: Priority?) async throws -> any ClientStream {
        guard isOpen else { throw RPCError(.unavailable, "connection closed") }
        return try await session.openStream(priority: priority)
    }

    /// The stats of the TCP connection under the session's TLS, as this end sees them.
    func connectionStats() async -> ConnectionStats {
        guard isOpen else { return ConnectionStats(transport: .qmux) }
        return await tcpStats(channel)
    }

    func close() {
        markClosed()
        channel.eventLoop.execute { [session] in session.close() }
    }

    deinit {
        channel.eventLoop.execute { [session] in session.close() }
    }
}
