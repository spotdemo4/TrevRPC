// What the protocol needs of a transport: connections that open bidirectional streams, with the
// reset semantics of QUIC. TrevRPCNIOQUIC implements them over native QUIC.

/// The transport a connection uses: native QUIC, or QMux over TLS.
public enum TransportKind: String, Sendable, Hashable {
    case quic
    case qmux
}

/// How a channel's dialer reaches a server.
public struct DialTarget: Sendable, Hashable {
    /// The host to connect to: a name or an IP address.
    public var host: String
    public var port: Int
    /// The largest frame the channel accepts, which sizes the connection's stream receive windows.
    public var maxFrameSize: Int

    public init(host: String, port: Int, maxFrameSize: Int) {
        self.host = host
        self.port = port
        self.maxFrameSize = maxFrameSize
    }
}

/// Opens connections for a channel.
public protocol Dialer: Sendable {
    /// Connects to `target`. Throws an `UNAVAILABLE` ``RPCError`` when the server cannot be
    /// reached.
    func connect(to target: DialTarget) async throws -> any ClientConnection
    /// Connects another connection of the transport the channel's connection uses, which the
    /// channel spreads its calls over (see ``ChannelOptions/maxQUICConnections``); what `connect`
    /// does by default. A dialer that races transports dials only its primary one here.
    func connectAnother(to target: DialTarget) async throws -> any ClientConnection
}

extension Dialer {
    public func connectAnother(to target: DialTarget) async throws -> any ClientConnection {
        try await connect(to: target)
    }
}

/// What a connection carried, and its round trip, which a channel reads to spread its calls over
/// several connections.
public struct ConnectionLoad: Sendable, Hashable {
    /// The bytes the connection's streams sent and received so far.
    public var bytes: Int
    /// The connection's smoothed round-trip time, as last measured; `nil` while unmeasured.
    public var smoothedRTT: Duration?

    public init(bytes: Int, smoothedRTT: Duration?) {
        self.bytes = bytes
        self.smoothedRTT = smoothedRTT
    }
}

/// One connection to a server, on which calls open streams.
public protocol ClientConnection: AnyObject, Sendable {
    var kind: TransportKind { get }
    /// Whether the connection can still open streams.
    var isOpen: Bool { get }
    /// Opens a bidirectional stream for a call of `priority`, which a transport that schedules its
    /// streams itself sends it by; `nil` ranks as urgency 3, incremental. Throws an `UNAVAILABLE`
    /// ``RPCError`` once the connection has closed.
    func openStream(priority: Priority?) async throws -> any ClientStream
    /// Closes the connection; its streams fail.
    func close()
    /// The connection's datagrams and unidirectional streams, `nil` on a transport without them.
    var flowTransport: (any FlowTransport)? { get }
    /// A snapshot of what the transport knows about the connection, read now; only its transport
    /// on a transport that keeps no stats, and once the connection has closed.
    func connectionStats() async -> ConnectionStats
    /// What the connection carried so far, read without waiting, once per 100 ms by a channel that
    /// works its connections hard; `nil` on a transport whose channels keep one connection.
    func load() -> ConnectionLoad?
}

extension ClientConnection {
    /// No datagrams or unidirectional streams, as over QMux.
    public var flowTransport: (any FlowTransport)? { nil }

    /// Only the transport, on a transport that keeps no stats.
    public func connectionStats() async -> ConnectionStats {
        ConnectionStats(transport: kind)
    }

    /// Nothing, on a transport whose channels keep one connection.
    public func load() -> ConnectionLoad? { nil }

    /// Opens a bidirectional stream for a call without a priority.
    public func openStream() async throws -> any ClientStream {
        try await openStream(priority: nil)
    }
}

/// Why a stream operation failed.
public enum StreamError: Error, Sendable, Hashable {
    /// The peer reset its send side (QUIC RESET_STREAM) with this code.
    case reset(code: UInt64)
    /// The peer stopped reading (QUIC STOP_SENDING) with this code.
    case stopped(code: UInt64)
    /// The connection closed.
    case connectionClosed(String)
}

/// One bidirectional stream. One task reads and one task writes at a time.
public protocol ClientStream: AnyObject, Sendable {
    /// Writes `data`, and the end of the send side with `end`, and returns once the transport has
    /// taken it, which the peer's flow control paces: a call's sends wait while the peer has no
    /// room, and a stream holds no more than the write in progress. Throws ``StreamError``.
    func write(_ data: [UInt8], end: Bool) async throws
    /// The next bytes received, or `nil` at the end of the receive side. Throws ``StreamError``.
    func read() async throws -> [UInt8]?
    /// Resets the send side (QUIC RESET_STREAM) with `code`, unless it has ended.
    func resetSend(code: UInt64)
    /// Stops the receive side (QUIC STOP_SENDING) with `code`, unless it has ended.
    func stopReceiving(code: UInt64)
    /// Releases the stream once the call is done with it.
    func close()
    /// Sends what the stream has not sent yet by `priority`, where the transport schedules its
    /// streams itself; others ignore it. Never blocks.
    func prioritize(_ priority: Priority)
    /// Starts stamping the reads that bring the stream's bytes, for ``readTimed()``. A call that
    /// times its messages asks before any byte can arrive; others never ask, and pay nothing.
    func recordArrivals()
    /// The next bytes received, as ``read()`` returns them, with when the transport's reads that
    /// brought them returned (see ``MessageTiming``). Throws ``StreamError``.
    func readTimed() async throws -> TimedBytes?
}

extension ClientStream {
    /// A transport without stream priorities ignores a call's priority.
    public func prioritize(_ priority: Priority) {}
}

/// The stream error code of a cancelled call.
let cancelCode: UInt64 = 1
