// What a channel can learn about its connection: its round-trip time, congestion window and loss,
// as `Channel.connectionStats()` reads them.

/// A snapshot of what the transport knows about a channel's connection, as the client sees it.
/// Every TrevRPC runtime reports the same fields (see the wiki's Connection Stats section); a field
/// the transport does not know is `nil`.
///
/// Over native QUIC they come from SwiftNetwork, swift-nio-quic's QUIC implementation, which gives
/// the RTTs and the congestion window but no counts of what was sent or lost. Over QMux over TLS
/// they come from the kernel: `TCP_INFO` on Linux, which has every field but the latest RTT, and
/// `TCP_CONNECTION_INFO` on Apple platforms, which has every field but the minimum RTT, in whole
/// milliseconds. Once the connection has closed, only the transport is known.
public struct ConnectionStats: Sendable, Hashable {
    /// The transport of the connection, the same as ``Channel/transport``.
    public var transport: TransportKind
    /// The smoothed round-trip time (RFC 9002, Section 5.3; on TCP, the kernel's srtt).
    public var smoothedRTT: Duration?
    /// The smallest round-trip time seen on the connection's path.
    public var minRTT: Duration?
    /// The most recent round-trip time sample; over QUIC, less the ACK delay the server reported.
    public var latestRTT: Duration?
    /// The variation of the round-trip time samples (RFC 9002's rttvar; on TCP, the kernel's
    /// rttvar).
    public var rttVariation: Duration?
    /// The client's congestion window toward the server, in bytes: how much it may have in flight.
    public var congestionWindow: Int?
    /// The bytes the client sent on the connection, retransmissions included: TCP payload bytes.
    public var bytesSent: Int?
    /// The TCP segments the client sent, lost ones included.
    public var packetsSent: Int?
    /// The bytes sent that were declared lost: on TCP, the bytes retransmitted, which also counts
    /// spurious retransmissions.
    public var bytesLost: Int?
    /// The packets sent that were declared lost: on TCP, the segments retransmitted, which also
    /// counts spurious retransmissions.
    public var packetsLost: Int?

    public init(
        transport: TransportKind,
        smoothedRTT: Duration? = nil,
        minRTT: Duration? = nil,
        latestRTT: Duration? = nil,
        rttVariation: Duration? = nil,
        congestionWindow: Int? = nil,
        bytesSent: Int? = nil,
        packetsSent: Int? = nil,
        bytesLost: Int? = nil,
        packetsLost: Int? = nil
    ) {
        self.transport = transport
        self.smoothedRTT = smoothedRTT
        self.minRTT = minRTT
        self.latestRTT = latestRTT
        self.rttVariation = rttVariation
        self.congestionWindow = congestionWindow
        self.bytesSent = bytesSent
        self.packetsSent = packetsSent
        self.bytesLost = bytesLost
        self.packetsLost = packetsLost
    }
}
