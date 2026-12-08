// Channels: a connection to one server, which generated clients make calls on.

import SwiftProtobuf
import Synchronization

/// How a channel connects.
public struct ChannelOptions: Sendable {
    /// Largest frame accepted or sent, in bytes; 4 MiB by default.
    public var maxFrameSize: Int
    /// How long a connection attempt may take; 10 seconds by default.
    public var connectTimeout: Duration
    /// Request metadata for every call of the channel, such as a bearer token. Each connection
    /// carries it until the server confirms it stored it, and calls refer to it after that. A
    /// call's own metadata wins for a key both have. ``Channel/setConnectionMetadata(_:)`` replaces
    /// it.
    public var connectionMetadata: Metadata
    /// Dictionaries to compress messages with, and the zstd level. Compression without a
    /// dictionary and stream compression, on the methods whose schema allows them, need none:
    /// without settings they run at level 1.
    public var compression: Compression?
    /// The memory, in bytes, that stream compression may hold for the channel's calls: about 350
    /// KiB for a direction it decodes and 585 KiB for one it compresses, and the requests an
    /// optimistic call keeps until the server answers, up to 1 MiB per call. Calls beyond it
    /// compress per message. 64 MiB by default; a negative value turns stream compression off.
    public var streamCompressionMemory: Int

    public init(
        maxFrameSize: Int = defaultMaxFrameSize,
        connectTimeout: Duration = .seconds(10),
        connectionMetadata: Metadata = [:],
        compression: Compression? = nil,
        streamCompressionMemory: Int = defaultStreamCompressionMemory
    ) {
        self.maxFrameSize = maxFrameSize
        self.connectTimeout = connectTimeout
        self.connectionMetadata = connectionMetadata
        self.compression = compression
        self.streamCompressionMemory = streamCompressionMemory
    }
}

/// A connection to one server, opened when first needed and again after it fails. A call never
/// moves between connections: one that was running when its connection failed fails too.
///
/// Generated clients take a channel; its ``unary(_:_:options:)``, ``serverStream(_:_:options:)``,
/// ``clientStream(_:options:)`` and ``bidiStream(_:options:)`` methods are what they call.
public final class Channel: Sendable {
    /// A connection and what the channel knows about it.
    struct Connection: Sendable {
        let transport: any ClientConnection
        let metadataState: ConnectionMetadataState
        /// The connection's flows, on a transport with datagrams and unidirectional streams.
        let flows: FlowTable?
        let compression = ConnectionCompression()
    }

    private struct State {
        var connection: Connection?
        var dialing: Task<Connection, any Error>?
        var closed = false
    }

    let options: ChannelOptions
    let connectionMetadata: ConnectionMetadataSource
    let compression: Compression
    /// The budget of stream compression, or `nil` when it is off.
    let streamBudget: StreamBudget?
    private let host: String
    private let port: Int
    private let dialer: any Dialer
    private let state = Mutex(State())

    /// Creates a channel to `address`, the server's `host:port`, which connects through `dialer` at
    /// the first call. Throws `INVALID_ARGUMENT` for an address or options it cannot use.
    public init(address: String, dialer: any Dialer, options: ChannelOptions = ChannelOptions()) throws(RPCError) {
        (host, port) = try parseAddress(address)
        guard options.maxFrameSize > 0 else {
            throw RPCError(.invalidArgument, "maxFrameSize must be positive")
        }
        self.dialer = dialer
        self.options = options
        connectionMetadata = try ConnectionMetadataSource(options.connectionMetadata)
        compression = options.compression ?? .standard
        streamBudget = options.streamCompressionMemory < 0 ? nil : StreamBudget(limit: options.streamCompressionMemory)
    }

    /// The transport of the current connection, or `nil` while there is none.
    public var transport: TransportKind? {
        guard let connection = state.withLock({ $0.connection }), connection.transport.isOpen else {
            return nil
        }
        return connection.transport.kind
    }

    /// A snapshot of the stats of the current connection, read now: its round-trip time, congestion
    /// window and loss, as the client sees them (see ``ConnectionStats``), or `nil` while there is
    /// none. It reads them on the connection's event loop, a few fields over QUIC or one getsockopt
    /// call over QMux. Each read is a hop onto that event loop, which over QUIC is also the one that
    /// carries every call's packets and can be the connection's bottleneck under load, so sample on a
    /// timer rather than for every message.
    public func connectionStats() async -> ConnectionStats? {
        guard let connection = state.withLock({ $0.connection }), connection.transport.isOpen else {
            return nil
        }
        return await connection.transport.connectionStats()
    }

    /// The DATAGRAM frames the current connection received, for diagnostics; `0` without one.
    public var datagramsReceived: Int {
        state.withLock { $0.connection }?.flows?.datagramsReceived ?? 0
    }

    /// Replaces the channel's connection metadata, for example when a token is refreshed; empty
    /// metadata removes it. Calls that start afterwards carry the new set, which each connection
    /// offers until its server confirms it, and calls in flight keep theirs. Throws
    /// `INVALID_ARGUMENT` for metadata that breaks the limits of request metadata.
    public func setConnectionMetadata(_ metadata: Metadata) throws(RPCError) {
        try connectionMetadata.set(metadata)
    }

    /// Connects now instead of at the first call; throws an `UNAVAILABLE` ``RPCError`` if the
    /// server cannot be reached.
    public func connect() async throws(RPCError) {
        do {
            _ = try await connection()
        } catch {
            throw streamFailure(error)
        }
    }

    /// Closes the connection; calls still running fail.
    public func close() {
        let (connection, dialing) = state.withLock { state in
            state.closed = true
            defer {
                state.connection = nil
                state.dialing = nil
            }
            return (state.connection, state.dialing)
        }
        dialing?.cancel()
        connection?.transport.close()
    }

    deinit {
        let (connection, dialing) = state.withLock { ($0.connection, $0.dialing) }
        dialing?.cancel()
        connection?.transport.close()
    }

    /// The current connection, dialing one when there is none.
    func connection() async throws -> Connection {
        enum Next {
            case ready(Connection)
            case dialing(Task<Connection, any Error>)
        }
        let next = try state.withLock { state throws(RPCError) -> Next in
            if state.closed {
                throw RPCError(.cancelled, "channel closed")
            }
            if let connection = state.connection, connection.transport.isOpen {
                return .ready(connection)
            }
            if let dialing = state.dialing {
                return .dialing(dialing)
            }
            let dialing = Task { try await self.dial() }
            state.dialing = dialing
            return .dialing(dialing)
        }
        let dialing: Task<Connection, any Error>
        switch next {
        case .ready(let connection): return connection
        case .dialing(let task): dialing = task
        }
        do {
            let connection = try await dialing.value
            return connection
        } catch {
            state.withLock { state in
                if state.dialing == dialing { state.dialing = nil }
            }
            throw error
        }
    }

    private func dial() async throws -> Connection {
        let target = DialTarget(host: host, port: port, maxFrameSize: options.maxFrameSize)
        let timeout = options.connectTimeout
        let transport = try await withThrowingTaskGroup(of: (any ClientConnection)?.self) { group in
            group.addTask { try await self.dialer.connect(to: target) }
            group.addTask {
                try await Task.sleep(for: timeout)
                return nil
            }
            defer { group.cancelAll() }
            guard let first = try await group.next(), let transport = first else {
                throw RPCError(
                    .unavailable, "transport unavailable: no connection to \(self.host):\(self.port) within \(timeout)")
            }
            return transport
        }
        let connection = Connection(
            transport: transport, metadataState: ConnectionMetadataState(),
            flows: transport.flowTransport.map(FlowTable.init))
        let closed = state.withLock { state -> Bool in
            state.dialing = nil
            if state.closed { return true }
            state.connection = connection
            return false
        }
        if closed {
            transport.close()
            throw RPCError(.cancelled, "channel closed")
        }
        return connection
    }

    // MARK: Calls, which generated clients make

    /// Sends one request and returns the response.
    public func unary<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, _ request: Request, options: CallOptions = CallOptions()
    ) async throws(RPCError) -> Response {
        try checkKind(method.kind, .unary, method.path)
        let core = CallCore(
            channel: self, path: method.path, traits: CompressionTraits(method), options: options,
            defaultPriority: method.priority, first: try serialize(request))
        return try await withTaskCancellationHandler { () async throws(RPCError) -> Response in
            _ = try await core.status()
            guard let payload = try await core.receive() else {
                throw RPCError(.internal, "OK status without a response message")
            }
            return try deserialize(payload)
        } onCancel: {
            core.cancel()
        }
    }

    /// Sends one request and returns the stream of responses.
    public func serverStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, _ request: Request, options: CallOptions = CallOptions()
    ) -> ServerStreamingCall<Response> {
        ServerStreamingCall(start(method, .serverStreaming, options) { () throws(RPCError) in try serialize(request) })
    }

    /// Starts a call that sends a stream of requests and receives one response.
    public func clientStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, options: CallOptions = CallOptions()
    ) -> ClientStreamingCall<Request, Response> {
        ClientStreamingCall(start(method, .clientStreaming, options, first: nil))
    }

    /// Starts a call that sends and receives streams of messages.
    public func bidiStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, options: CallOptions = CallOptions()
    ) -> BidiStreamingCall<Request, Response> {
        BidiStreamingCall(start(method, .bidiStreaming, options, first: nil))
    }

    private func start<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, _ kind: MethodKind, _ options: CallOptions,
        first: (() throws(RPCError) -> [UInt8])?
    ) -> CallCore {
        var encoded: [UInt8]?
        var failure: RPCError?
        do throws(RPCError) {
            try checkKind(method.kind, kind, method.path)
            encoded = try first?()
        } catch {
            failure = error
        }
        return CallCore(
            channel: self, path: method.path, traits: CompressionTraits(method), options: options,
            defaultPriority: method.priority, first: kind.streamsRequests ? nil : (encoded ?? []), failure: failure,
            requestDelivery: method.requestDelivery,
            responseDelivery: method.responseDelivery)
    }
}

private func checkKind(_ actual: MethodKind, _ expected: MethodKind, _ path: String) throws(RPCError) {
    guard actual == expected else {
        throw RPCError(.invalidArgument, "\(path) is \(actual), not \(expected)")
    }
}

/// A request message's bytes.
func serialize(_ message: some SwiftProtobuf.Message) throws(RPCError) -> [UInt8] {
    do {
        return try message.serializedBytes()
    } catch {
        throw RPCError(.invalidArgument, "failed to encode request message: \(error)")
    }
}

/// A response message from its bytes.
func deserialize<Response: SwiftProtobuf.Message>(_ payload: [UInt8]) throws(RPCError) -> Response {
    do {
        return try Response(serializedBytes: payload)
    } catch {
        throw RPCError(.internal, "failed to decode response message: \(error)")
    }
}

/// Splits `host:port` or `[ipv6]:port`.
func parseAddress(_ address: String) throws(RPCError) -> (String, Int) {
    guard let colon = address.lastIndex(of: ":") else {
        throw RPCError(.invalidArgument, "address \"\(address)\" is not host:port")
    }
    var host = String(address[..<colon])
    let portText = address[address.index(after: colon)...]
    guard !host.isEmpty, let port = Int(portText), portText.allSatisfy(\.isASCII), 0 < port && port < 65536 else {
        throw RPCError(.invalidArgument, "address \"\(address)\" is not host:port")
    }
    if host.hasPrefix("[") && host.hasSuffix("]") {
        host = String(host.dropFirst().dropLast())
    } else if host.contains(":") {
        throw RPCError(.invalidArgument, "address \"\(address)\": put an IPv6 host in brackets")
    }
    return (host, port)
}
