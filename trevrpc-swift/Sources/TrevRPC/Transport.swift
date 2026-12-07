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
}

/// One connection to a server, on which calls open streams.
public protocol ClientConnection: AnyObject, Sendable {
    var kind: TransportKind { get }
    /// Whether the connection can still open streams.
    var isOpen: Bool { get }
    /// Opens a bidirectional stream for one call. Throws an `UNAVAILABLE` ``RPCError`` once the
    /// connection has closed.
    func openStream() async throws -> any ClientStream
    /// Closes the connection; its streams fail.
    func close()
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
    /// taken it. A transport should pace this by the peer's flow control, so that a call's sends
    /// wait while the peer has no room; TrevRPCNIOQUIC does not yet, as swift-nio-quic's stream
    /// channels take every write into the QUIC stack's send buffer at once. Throws ``StreamError``.
    func write(_ data: [UInt8], end: Bool) async throws
    /// The next bytes received, or `nil` at the end of the receive side. Throws ``StreamError``.
    func read() async throws -> [UInt8]?
    /// Resets the send side (QUIC RESET_STREAM) with `code`, unless it has ended.
    func resetSend(code: UInt64)
    /// Stops the receive side (QUIC STOP_SENDING) with `code`, unless it has ended.
    func stopReceiving(code: UInt64)
    /// Releases the stream once the call is done with it.
    func close()
}

/// The stream error code of a cancelled call.
let cancelCode: UInt64 = 1
