//! The transport attributes of spans and measurements.

use trevrpc::TransportKind;

/// The standard attribute for the transport protocol under a call: `quic` or `tcp`.
pub(crate) const NETWORK_TRANSPORT: &str = "network.transport";

/// The attribute for the name of the `TrevRPC` transport, which tells apart the transports that
/// share a `network.transport`: the six names of [`TransportKind::as_str`].
pub(crate) const TREVRPC_TRANSPORT: &str = "trevrpc.transport";

/// Returns the `network.transport` of `transport`, the transport protocol it runs over: `quic` for
/// native QUIC, HTTP/3 and `WebTransport`, `tcp` for the fallbacks that use the TCP listener
/// ([`TransportKind::is_tcp_fallback`]).
///
/// The semantic conventions list `quic` and `tcp` as well-known values. The mapping lives here,
/// rather than on [`TransportKind`], because `network.transport` is an `OpenTelemetry` name for
/// it; the core already says which transports are the TCP ones.
pub(crate) const fn network_transport(transport: TransportKind) -> &'static str {
    if transport.is_tcp_fallback() {
        "tcp"
    } else {
        "quic"
    }
}

#[cfg(test)]
mod tests {
    use trevrpc::TransportKind::{Http2, Http3, Qmux, Quic, WebSocket, WebTransport};

    use super::network_transport;

    #[test]
    fn network_transport_is_quic_unless_the_transport_is_a_tcp_fallback() {
        for (transport, expected) in [
            (Quic, "quic"),
            (Http3, "quic"),
            (WebTransport, "quic"),
            (Qmux, "tcp"),
            (Http2, "tcp"),
            (WebSocket, "tcp"),
        ] {
            assert_eq!(network_transport(transport), expected, "{transport}");
        }
    }
}
