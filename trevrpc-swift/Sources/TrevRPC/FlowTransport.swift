// What datagram messages and message streams need of a transport: QUIC datagrams (RFC 9221) and
// unidirectional streams. Native QUIC has both; QMux has neither, so its connections report none
// and calls keep every message on their stream.

/// The datagrams and unidirectional streams of a connection, which carry the messages of droppable
/// and unreliable methods.
///
/// A unidirectional stream is a ``ClientStream`` of which one side works: the client's own streams
/// are written, ``ClientStream/write(_:end:)`` returning once the stack took the data and its end,
/// and the server's are read.
public protocol FlowTransport: AnyObject, Sendable {
    /// The largest datagram the connection sends, as a payload of a DATAGRAM frame that fits a
    /// packet; `0` while the server accepts none.
    var maxDatagramSize: Int { get }

    /// Hands `datagram` to the stack, without waiting for room to send it. Returns `false` when the
    /// stack refused it: the server accepts no datagrams, it is too large, or the connection
    /// closed.
    func sendDatagram(_ datagram: [UInt8]) async -> Bool

    /// Opens a unidirectional stream for a call of `priority`, waiting for the server's stream
    /// credit; cancelling the waiting task gives the stream up. Throws an `UNAVAILABLE`
    /// ``RPCError`` once the connection has closed.
    func openUnidirectionalStream(priority: Priority?) async throws -> any ClientStream

    /// Delivers the connection's datagrams and the server's unidirectional streams to `receiver`
    /// from now on, and the end of the connection. The connection keeps it until it closes.
    func setReceiver(_ receiver: any FlowReceiver)
}

/// What a ``FlowTransport`` delivers to.
public protocol FlowReceiver: AnyObject, Sendable {
    /// A datagram the server sent. It must not block: the transport calls it on its own thread.
    func receiveDatagram(_ datagram: [UInt8])

    /// A unidirectional stream the server opened, which the receiver reads and stops.
    func receiveStream(_ stream: any ClientStream)

    /// The connection closed: no more datagrams or streams arrive.
    func connectionClosed(_ reason: String)
}
