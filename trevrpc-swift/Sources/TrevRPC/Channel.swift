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
    /// compress per message. 64 MiB by default; a negative value turns stream compression and field
    /// compression off.
    public var streamCompressionMemory: Int
    /// Whether calls to `COMPRESSION_STREAM` methods also offer field compression, which encodes each
    /// streamed direction's messages field by field against its earlier ones, in the same memory
    /// budget (up to about 250 KiB for a direction it decodes, and what the state of one it
    /// compresses holds, usually a few KiB, in steps of 32 KiB). Zstd is not needed. On by default.
    public var fieldCompression: Bool
    /// The most native QUIC connections the channel spreads its calls over while it works them hard
    /// (see ``Channel``); half the processors online, from one to four, by default. One keeps a
    /// single connection.
    public var maxQUICConnections: Int
    /// The QUIC connections the channel keeps open from the start and spreads every call over,
    /// whatever the load; 1 by default. Each brings its own congestion controller, which takes a
    /// larger share of a slow or lossy link than one connection would.
    public var minQUICConnections: Int
    /// The calls per second, per connection, at which the channel spreads its calls and adds
    /// connections; 5,000 by default.
    public var quicConnectionCallRate: Int
    /// The bytes per second, per connection, at which the channel spreads its calls and adds
    /// connections; 20 MB/s by default.
    public var quicConnectionByteRate: Int
    /// How long a streaming call that finds every connection crowded waits for the connection the
    /// channel dials; 100 ms by default, and zero never waits.
    public var quicCrowdedDialWait: Duration
    /// How long a connection the channel added may go unused before it closes; 30 s by default.
    public var quicConnectionIdleTimeout: Duration
    /// Checks every request message before it is sent, such as `TrevRPCProtoValidate`'s
    /// `ProtoValidateValidator()` for `buf.validate` rules. A request it rejects is not sent: a
    /// unary or server-streaming call fails with its error, and `send(_:)` of a client-streaming or
    /// bidirectional call throws it while the call goes on. The channel asks it for each request
    /// type's check the first time a call sends the type, in the task that starts the call, which
    /// waits for it. `nil` by default.
    public var validator: (any RequestValidator)?
    /// Waits until a call's deadline on the continuous clock; tests replace it to pass deadlines
    /// when they choose.
    var deadlineSleep: @Sendable (ContinuousClock.Instant) async throws -> Void = { deadline in
        try await Task.sleep(until: deadline, clock: .continuous)
    }

    public init(
        maxFrameSize: Int = defaultMaxFrameSize,
        connectTimeout: Duration = .seconds(10),
        connectionMetadata: Metadata = [:],
        compression: Compression? = nil,
        streamCompressionMemory: Int = defaultStreamCompressionMemory,
        fieldCompression: Bool = true,
        maxQUICConnections: Int = defaultMaxQUICConnections(),
        minQUICConnections: Int = 1,
        quicConnectionCallRate: Int = defaultQUICConnectionCallRate,
        quicConnectionByteRate: Int = defaultQUICConnectionByteRate,
        quicCrowdedDialWait: Duration = defaultQUICCrowdedDialWait,
        quicConnectionIdleTimeout: Duration = defaultQUICConnectionIdleTimeout,
        validator: (any RequestValidator)? = nil
    ) {
        self.maxFrameSize = maxFrameSize
        self.connectTimeout = connectTimeout
        self.connectionMetadata = connectionMetadata
        self.compression = compression
        self.streamCompressionMemory = streamCompressionMemory
        self.fieldCompression = fieldCompression
        self.maxQUICConnections = maxQUICConnections
        self.minQUICConnections = minQUICConnections
        self.quicConnectionCallRate = quicConnectionCallRate
        self.quicConnectionByteRate = quicConnectionByteRate
        self.quicCrowdedDialWait = quicCrowdedDialWait
        self.quicConnectionIdleTimeout = quicConnectionIdleTimeout
        self.validator = validator
    }
}

/// A connection to one server, opened when first needed and again after it fails. A call never
/// moves between connections: one that was running when its connection failed fails too.
///
/// Over native QUIC, a channel that starts calls faster than ``ChannelOptions/quicConnectionCallRate``
/// or moves bytes faster than ``ChannelOptions/quicConnectionByteRate`` spreads its calls over
/// several connections, up to ``ChannelOptions/maxQUICConnections``: each connection runs on one
/// event loop thread, which such a load saturates. Below both rates every call goes to the
/// channel's own connection, and the others close once idle. Streaming calls stay on the
/// connection they start on, so a connection whose streams could make round trips faster than the
/// call rate counts as busy too: over loopback a few streams do, over a 20 ms round trip even 64 do
/// not. QMux over TLS always uses one connection.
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
        /// The current generation: the channel's own connection and those it spreads calls over.
        var pool: ConnectionPool?
        var dialing: Task<ConnectionPool, any Error>?
        var closed = false
    }

    let options: ChannelOptions
    let connectionMetadata: ConnectionMetadataSource
    let compression: Compression
    /// The budget of stream compression, or `nil` when it is off.
    let streamBudget: StreamBudget?
    /// Checks request messages with ``ChannelOptions/validator``, if there is one.
    let validator: MessageValidator?
    private let host: String
    private let port: Int
    private let dialer: any Dialer
    private let poolSettings: PoolSettings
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
        poolSettings = PoolSettings(options)
        validator = options.validator.map(MessageValidator.init)
    }

    /// The current generation's own connection, while it is open.
    private var current: Connection? {
        guard let connection = state.withLock({ $0.pool?.primary.connection }), connection.transport.isOpen else {
            return nil
        }
        return connection
    }

    /// The transport of the current connection, or `nil` while there is none.
    public var transport: TransportKind? {
        current?.transport.kind
    }

    /// A snapshot of the stats of the channel's own connection, read now: its round-trip time, congestion
    /// window and loss, as the client sees them (see ``ConnectionStats``), or `nil` while there is
    /// none. It reads them on the connection's event loop, a few fields over QUIC or one getsockopt
    /// call over QMux. Each read is a hop onto that event loop, which over QUIC is also the one that
    /// carries every call's packets and can be the connection's bottleneck under load, so sample on a
    /// timer rather than for every message.
    public func connectionStats() async -> ConnectionStats? {
        await current?.transport.connectionStats()
    }

    /// The DATAGRAM frames the channel's own connection received, for diagnostics; `0` without one.
    /// Calls with datagram messages always use that connection.
    public var datagramsReceived: Int {
        state.withLock { $0.pool }?.primary.connection.flows?.datagramsReceived ?? 0
    }

    /// The open connections of the current generation, the channel's own first, for tests.
    var connections: [Connection] {
        state.withLock { $0.pool }?.connections.filter { $0.transport.isOpen } ?? []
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
            _ = try await pool()
        } catch {
            throw streamFailure(error)
        }
    }

    /// Closes the connections; calls still running fail.
    public func close() {
        let (pool, dialing) = state.withLock { state in
            state.closed = true
            defer {
                state.pool = nil
                state.dialing = nil
            }
            return (state.pool, state.dialing)
        }
        dialing?.cancel()
        pool?.close()
    }

    deinit {
        let (pool, dialing) = state.withLock { ($0.pool, $0.dialing) }
        dialing?.cancel()
        pool?.close()
    }

    /// Places a new call on a connection of the current generation, dialing one when there is
    /// none; the call counts against it until it releases the lease. See `ConnectionPool.place`.
    func place(streaming: Bool, primaryOnly: Bool) async throws -> ConnectionLease {
        try await pool().place(streaming: streaming, primaryOnly: primaryOnly)
    }

    /// The current generation, dialing a new one when there is none or its own connection closed.
    private func pool() async throws -> ConnectionPool {
        enum Next {
            case ready(ConnectionPool)
            case dialing(Task<ConnectionPool, any Error>)
        }
        let (next, ended) = try state.withLock { state throws(RPCError) -> (Next, ConnectionPool?) in
            if state.closed {
                throw RPCError(.cancelled, "channel closed")
            }
            if let pool = state.pool, pool.primary.transport.isOpen {
                return (.ready(pool), nil)
            }
            // A generation lives as long as its own connection.
            let ended = state.pool
            state.pool = nil
            if let dialing = state.dialing {
                return (.dialing(dialing), ended)
            }
            let dialing = Task { try await self.dial() }
            state.dialing = dialing
            return (.dialing(dialing), ended)
        }
        ended?.retire()
        let dialing: Task<ConnectionPool, any Error>
        switch next {
        case .ready(let pool): return pool
        case .dialing(let task): dialing = task
        }
        do {
            return try await dialing.value
        } catch {
            state.withLock { state in
                if state.dialing == dialing { state.dialing = nil }
            }
            throw error
        }
    }

    /// Dials a new generation: its own connection, then the rest of its minimum.
    private func dial() async throws -> ConnectionPool {
        let target = DialTarget(host: host, port: port, maxFrameSize: options.maxFrameSize)
        let connection = try await connection(to: target) { try await $0.connect(to: $1) }
        let pool = ConnectionPool(primary: connection, settings: poolSettings) { [weak self] in
            guard let self else { throw RPCError(.cancelled, "channel closed") }
            return try await self.connection(to: target) { try await $0.connectAnother(to: $1) }
        }
        await pool.fillMinimum()
        let closed = state.withLock { state -> Bool in
            state.dialing = nil
            if state.closed { return true }
            state.pool = pool
            return false
        }
        if closed {
            pool.close()
            throw RPCError(.cancelled, "channel closed")
        }
        return pool
    }

    /// Connects to `target` with `connect`, within the connect timeout.
    private func connection(
        to target: DialTarget,
        _ connect: @escaping @Sendable (any Dialer, DialTarget) async throws -> any ClientConnection
    ) async throws -> Connection {
        let timeout = options.connectTimeout
        let transport = try await withThrowingTaskGroup(of: (any ClientConnection)?.self) { group in
            group.addTask { try await connect(self.dialer, target) }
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
        return Connection(
            transport: transport, metadataState: ConnectionMetadataState(),
            flows: transport.flowTransport.map(FlowTable.init))
    }

    // MARK: Calls, which generated clients make

    /// Sends one request and returns the response. Cancelling the task cancels the call unless it
    /// already finished; a task cancelled once it finished still gets the response.
    public func unary<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, _ request: Request, options: CallOptions = CallOptions()
    ) async throws(RPCError) -> Response {
        try checkKind(method.kind, .unary, method.path)
        let first = try encode(request, validateFunc(for: method))
        let core = CallCore(
            channel: self, path: method.path, traits: CompressionTraits(method), options: options,
            defaultPriority: method.priority, first: first)
        return try deserialize(try await core.response())
    }

    /// Sends one request and returns the stream of responses.
    public func serverStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, _ request: Request, options: CallOptions = CallOptions()
    ) -> ServerStreamingCall<Response> {
        let validate = validateFunc(for: method)
        return ServerStreamingCall(
            start(method, .serverStreaming, options) { () throws(RPCError) in try encode(request, validate) })
    }

    /// Starts a call that sends a stream of requests and receives one response.
    public func clientStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, options: CallOptions = CallOptions()
    ) -> ClientStreamingCall<Request, Response> {
        ClientStreamingCall(start(method, .clientStreaming, options, first: nil), validate: validateFunc(for: method))
    }

    /// Starts a call that sends and receives streams of messages.
    public func bidiStream<Request, Response>(
        _ method: MethodDescriptor<Request, Response>, options: CallOptions = CallOptions()
    ) -> BidiStreamingCall<Request, Response> {
        BidiStreamingCall(start(method, .bidiStreaming, options, first: nil), validate: validateFunc(for: method))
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

extension Channel {
    /// The function that checks `method`'s requests, `nil` without a validator or for a type it
    /// does not check.
    fileprivate func validateFunc<Request, Response>(for method: MethodDescriptor<Request, Response>) -> ValidateFunc? {
        validator?.validateFunc(for: method)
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

/// A request message's bytes, once `validate`, if any, found it valid.
func encode(_ message: some SwiftProtobuf.Message, _ validate: ValidateFunc?) throws(RPCError) -> [UInt8] {
    let encoded = try serialize(message)
    try validate?(message, encoded)
    return encoded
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
