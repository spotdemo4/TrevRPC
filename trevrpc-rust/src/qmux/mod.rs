//! `QMux` (draft-ietf-quic-qmux-02): QUIC's bidirectional streams and flow control carried over a
//! reliable byte stream such as TLS over TCP, or over WebSocket messages
//! (draft-lcurley-qmux-websocket).
//!
//! `TrevRPC` uses it for its TCP fallbacks, QMux over TLS for native clients and QMux over
//! WebSocket for browsers. It implements the part of `QMux` `TrevRPC` needs, as its Go, JavaScript,
//! Erlang and Python implementations do the parts theirs need, and all of them are checked against
//! the same golden vectors (`testdata/qmux-golden-vectors.txt`):
//!
//! - draft-02 only, with the application protocol negotiated out of band, by TLS ALPN or as the
//!   WebSocket subprotocol;
//! - bidirectional streams only: the endpoint advertises no unidirectional streams and refuses a
//!   peer's;
//! - no datagrams, 0-RTT or `RESET_STREAM_AT`, none of which is advertised.
//!
//! Streams are scheduled by an `i32` priority, highest first, as quinn schedules QUIC streams.
//! Every record sent or received restarts the idle timeout (draft-02 section 7.1), and
//! [`Config::keep_alive`] sends `QX_PING`s to keep a quiet session open.
//!
//! The module is public for `TrevRPC`'s own tests, which drive a server with raw sessions. It is
//! not part of the crate's stable API.

mod error;
mod frame;
mod params;
pub mod record;
mod sched;
mod session;
mod stream;

pub use error::{Error, TransportError, TransportErrorCode};
pub use params::{DEFAULT_MAX_RECORD_SIZE, Parameters};
pub use session::{Config, Role, Session};
pub use stream::{RecvStream, SendStream};

use tokio::io::{AsyncBufRead, AsyncRead, AsyncWrite};
use tokio_tungstenite::WebSocketStream;

impl Session {
    /// Starts a session over a byte stream, such as a TLS connection, with Size-prefixed records.
    ///
    /// # Errors
    ///
    /// As [`Session::new`].
    /// The stream reads through its own buffer, as a TLS stream does: wrap one that has none,
    /// such as a TCP stream, in a [`record::Buffered`].
    pub async fn over_stream<T>(io: T, role: Role, config: Config) -> Result<Self, Error>
    where
        T: AsyncBufRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (reader, writer) = record::stream(io, config.parameters.record_size());
        Self::new(reader, writer, role, config).await
    }

    /// Starts a session over an upgraded WebSocket connection, one record per binary message.
    ///
    /// # Errors
    ///
    /// As [`Session::new`].
    pub async fn over_websocket<S>(
        socket: WebSocketStream<S>,
        role: Role,
        config: Config,
    ) -> Result<Self, Error>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (reader, writer) = record::websocket(socket, config.parameters.record_size());
        Self::new(reader, writer, role, config).await
    }
}

#[cfg(test)]
mod tests;
