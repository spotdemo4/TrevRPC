use std::fmt;

/// The transport a call travels over, with the names every `TrevRPC` runtime uses for it.
///
/// A [`crate::client::Channel`] reports the transport of its connection with
/// [`Channel::transport`](crate::client::Channel::transport), which is only ever [`Quic`] or
/// [`Qmux`]. A handler reports the transport of the call it serves with
/// [`RequestContext::transport`](crate::server::RequestContext::transport), which can be any of
/// them.
///
/// The enum is deliberately not `#[non_exhaustive]`: the six transports are the vocabulary the
/// runtimes share (see [`TransportKind::as_str`]), so a new one is a change to the protocol and
/// to every match on it, which the compiler should point out.
///
/// [`Quic`]: TransportKind::Quic
/// [`Qmux`]: TransportKind::Qmux
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TransportKind {
    /// Native `TrevRPC` over QUIC ([`crate::ALPN`]).
    Quic,
    /// Native `TrevRPC` over `QMux` over TLS ([`crate::QMUX_ALPN`]), on the TCP listener.
    Qmux,
    /// The HTTP mapping (`POST /trevrpc`) over HTTP/3.
    Http3,
    /// The HTTP mapping (`POST /trevrpc`) over HTTP/2, on the TCP listener.
    Http2,
    /// `WebTransport` over HTTP/3.
    WebTransport,
    /// `QMux` over `WebSocket`, on the TCP listener.
    WebSocket,
}

impl TransportKind {
    /// Returns the name of the transport, the same in every runtime: `quic`, `qmux`, `http3`,
    /// `http2`, `webtransport` or `websocket`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Quic => "quic",
            Self::Qmux => "qmux",
            Self::Http3 => "http3",
            Self::Http2 => "http2",
            Self::WebTransport => "webtransport",
            Self::WebSocket => "websocket",
        }
    }

    /// Returns whether the transport is a TCP fallback for networks that block UDP: `QMux` over
    /// TLS, HTTP/2 and `QMux` over `WebSocket`. The others run over QUIC.
    #[must_use]
    pub const fn is_tcp_fallback(self) -> bool {
        match self {
            Self::Qmux | Self::Http2 | Self::WebSocket => true,
            Self::Quic | Self::Http3 | Self::WebTransport => false,
        }
    }
}

impl fmt::Display for TransportKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::TransportKind::{self, Http2, Http3, Qmux, Quic, WebSocket, WebTransport};

    #[test]
    fn names_and_fallbacks_follow_the_shared_vocabulary() {
        let expected: [(TransportKind, &str, bool); 6] = [
            (Quic, "quic", false),
            (Qmux, "qmux", true),
            (Http3, "http3", false),
            (Http2, "http2", true),
            (WebTransport, "webtransport", false),
            (WebSocket, "websocket", true),
        ];
        for (kind, name, tcp_fallback) in expected {
            assert_eq!(kind.as_str(), name);
            assert_eq!(kind.to_string(), name);
            assert_eq!(kind.is_tcp_fallback(), tcp_fallback, "{name}");
        }
    }
}
