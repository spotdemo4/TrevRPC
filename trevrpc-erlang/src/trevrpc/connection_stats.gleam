//// What the transport knows about a connection: its round-trip time,
//// congestion window, and what this end sent and lost. `handler.connection_stats`
//// reads them for the connection a server call runs on, and
//// `channel.connection_stats` for a channel's current connection. Every
//// TrevRPC runtime reports the same fields.

import gleam/option.{type Option}
import trevrpc/transport.{type Transport}

/// A snapshot of the stats of a connection, as this end sees them. RTTs are
/// in microseconds, and a field the transport does not know is `None`.
///
/// Native QUIC, HTTP/3 and WebTransport connections read their QUIC
/// connection's stats, which have the RTTs (in whole milliseconds, so one
/// under a millisecond reads 0), the congestion window and the packets sent,
/// but neither the bytes sent nor any loss. The TCP fallbacks (QMux over TLS,
/// HTTP/2 and QMux over WebSocket) read the kernel's `TCP_INFO` on Linux,
/// which has every field but the latest RTT, and counts the bytes and
/// segments retransmitted as lost; elsewhere they report only the
/// transport. On a server behind a trusted proxy the stats describe the
/// connection from the proxy, not from the client.
pub type ConnectionStats {
  ConnectionStats(
    /// The transport of the connection, as `handler.transport` or
    /// `channel.transport`.
    transport: Transport,
    /// The smoothed round-trip time (RFC 9002, Section 5.3; on TCP, the
    /// kernel's srtt).
    smoothed_rtt: Option(Int),
    /// The smallest round-trip time seen on the connection's path.
    min_rtt: Option(Int),
    /// The most recent round-trip time sample.
    latest_rtt: Option(Int),
    /// The variation of the round-trip time samples (rttvar).
    rtt_variation: Option(Int),
    /// This end's congestion window toward the peer, in bytes.
    congestion_window: Option(Int),
    /// The bytes this end sent on the connection, retransmissions included.
    bytes_sent: Option(Int),
    /// The QUIC packets or TCP segments this end sent, lost ones included.
    packets_sent: Option(Int),
    /// The bytes sent that were declared lost.
    bytes_lost: Option(Int),
    /// The packets sent that were declared lost.
    packets_lost: Option(Int),
  )
}
