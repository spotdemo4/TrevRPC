//! Quinn helpers shared by the native client and the server.

use std::future::Future;
use std::net::SocketAddr;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;

use crate::connection_stats::StatsSource;
use crate::datagram::{DatagramTransport, Unsent};
use crate::framed::Chunked;
use crate::message_flow::StreamLink;
use crate::mux::{CANCELLED_STREAM_CODE, MuxConnection, MuxRecvStream, MuxSendStream};
use crate::request_pump::{RESET_PROBE_INTERVAL, RequestTransportEvent};
use crate::server::canonical_addr;
use crate::udp::{ProxiedClients, ProxiedPeer};
use crate::{Error, Result, TransportKind};

/// The longest `TrevRPC` frame header: a type and a length, each a QUIC variable-length integer
/// of at most eight bytes.
const FRAME_HEADER_LEN: u64 = 16;

/// The stream receive window that fits one maximum-size frame and its header.
pub fn frame_receive_window(max_frame_size: usize) -> u64 {
    saturating_usize_to_u64(max_frame_size).saturating_add(FRAME_HEADER_LEN)
}

/// The largest connection receive window derived from stream windows, unless a smaller bound
/// applies.
pub const MAX_CONNECTION_RECEIVE_WINDOW: u64 = 16 * 1024 * 1024;

/// The connection receive window for `streams` concurrent streams with `stream_window` each: their
/// sum, at most `bound`, and never less than one stream window.
pub fn connection_receive_window(stream_window: u64, streams: u64, bound: u64) -> u64 {
    stream_window
        .saturating_mul(streams)
        .min(bound)
        .max(stream_window)
}

/// How many streams' windows a client's connection receive window holds, as far as
/// [`MAX_CONNECTION_RECEIVE_WINDOW`] allows.
///
/// One stream must not be able to take all of the connection's credit. A stream that may hold a
/// whole frame unread otherwise fills the connection window by itself, and then every other
/// response on the connection waits for credit: Quinn admits a write against the connection's
/// credit before it applies stream priorities, so a server writing a bulk response keeps winning
/// the credit each `MAX_DATA` frame brings, and the other calls' responses wait for as long as it
/// runs.
const CLIENT_RECEIVE_STREAMS: u64 = 64;

/// The stream and connection receive windows of a client connection, QUIC or `QMux`, whose largest
/// frame is `max_frame_size`.
pub fn client_receive_windows(max_frame_size: usize) -> (u64, u64) {
    let stream_window = frame_receive_window(max_frame_size);
    let connection_window = connection_receive_window(
        stream_window,
        CLIENT_RECEIVE_STREAMS,
        MAX_CONNECTION_RECEIVE_WINDOW,
    );
    (stream_window, connection_window)
}

pub fn saturating_usize_to_u64(value: usize) -> u64 {
    value.try_into().unwrap_or(u64::MAX)
}

pub fn varint(value: u64) -> quinn::VarInt {
    quinn::VarInt::from_u64(value).unwrap_or(quinn::VarInt::MAX)
}

/// Returns the ALPN protocol the TLS handshake negotiated for `connection`.
pub fn negotiated_protocol(connection: &quinn::Connection) -> Option<Vec<u8>> {
    connection
        .handshake_data()
        .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|data| data.protocol)
}

/// Returns the server name (SNI) the client sent in the TLS handshake of `connection`, if any.
pub fn server_name(connection: &quinn::Connection) -> Option<String> {
    connection
        .handshake_data()
        .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|data| data.server_name)
}

impl MuxConnection for quinn::Connection {
    type SendStream = QuicSendStream;
    type RecvStream = Chunked<quinn::RecvStream>;
    type Datagrams = Self;

    async fn accept_stream(&self) -> Option<(QuicSendStream, Chunked<quinn::RecvStream>)> {
        let (send, recv) = self.accept_bi().await.ok()?;
        Some((QuicSendStream::new(send), Chunked::new(recv)))
    }

    async fn open_stream(&self) -> Result<(QuicSendStream, Chunked<quinn::RecvStream>)> {
        let (send, recv) = self.open_bi().await.map_err(Error::transport)?;
        Ok((QuicSendStream::new(send), Chunked::new(recv)))
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        // Read for every call: the client may have migrated since the connection was accepted.
        Some(canonical_addr(self.remote_address()))
    }

    fn transport(&self) -> TransportKind {
        TransportKind::Quic
    }

    fn connection_stats(&self) -> Option<StatsSource> {
        Some(StatsSource::Quic(self.clone()))
    }

    fn close_connection(&self, reason: &'static [u8]) {
        self.close(0_u32.into(), reason);
    }

    async fn connection_lost(&self) -> Error {
        Error::transport(self.closed().await)
    }

    fn datagrams(&self) -> Option<Self> {
        Some(self.clone())
    }

    fn message_streams(&self) -> Option<StreamLink> {
        Some(StreamLink::native(self.clone(), CANCELLED_STREAM_CODE))
    }
}

/// A connection the server accepted, which knows the clients that the trusted proxies in front of
/// its endpoint name.
#[derive(Clone)]
pub struct ServerConnection {
    connection: quinn::Connection,
    /// The client behind a trusted proxy, or `None` when the endpoint trusts none.
    proxied: Option<Arc<ProxiedPeer>>,
}

impl ServerConnection {
    /// Wraps `connection` and looks up its client among `clients`. A connection behind trusted
    /// proxies has completed its handshake; another may still carry 0-RTT early data.
    pub fn new(connection: quinn::Connection, clients: Option<Arc<ProxiedClients>>) -> Self {
        let proxied = clients.map(|clients| Arc::new(ProxiedPeer::new(clients, &connection)));
        Self {
            connection,
            proxied,
        }
    }

    /// The client's address (see [`crate::server::RequestContext::remote_addr`]). Read it for
    /// every call: the client may have migrated since the connection was accepted.
    pub fn client_addr(&self) -> SocketAddr {
        match &self.proxied {
            Some(proxied) => proxied.client_addr(&self.connection),
            None => canonical_addr(self.connection.remote_address()),
        }
    }

    /// Where the stats of the connection come from; see
    /// [`crate::server::RequestContext::connection_stats`].
    pub fn stats(&self) -> StatsSource {
        StatsSource::Quic(self.connection.clone())
    }
}

impl Deref for ServerConnection {
    type Target = quinn::Connection;

    fn deref(&self) -> &quinn::Connection {
        &self.connection
    }
}

impl MuxConnection for ServerConnection {
    type SendStream = QuicSendStream;
    type RecvStream = Chunked<quinn::RecvStream>;
    type Datagrams = quinn::Connection;

    fn accept_stream(
        &self,
    ) -> impl Future<Output = Option<(QuicSendStream, Chunked<quinn::RecvStream>)>> + Send {
        MuxConnection::accept_stream(&self.connection)
    }

    fn open_stream(
        &self,
    ) -> impl Future<Output = Result<(QuicSendStream, Chunked<quinn::RecvStream>)>> + Send {
        MuxConnection::open_stream(&self.connection)
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        Some(self.client_addr())
    }

    fn transport(&self) -> TransportKind {
        TransportKind::Quic
    }

    fn connection_stats(&self) -> Option<StatsSource> {
        Some(self.stats())
    }

    fn close_connection(&self, reason: &'static [u8]) {
        MuxConnection::close_connection(&self.connection, reason);
    }

    fn connection_lost(&self) -> impl Future<Output = Error> + Send {
        MuxConnection::connection_lost(&self.connection)
    }

    fn datagrams(&self) -> Option<quinn::Connection> {
        Some(self.connection.clone())
    }

    fn message_streams(&self) -> Option<StreamLink> {
        Some(StreamLink::native(
            self.connection.clone(),
            CANCELLED_STREAM_CODE,
        ))
    }
}

/// Native QUIC datagrams: DATAGRAM frames whose payload is the whole datagram.
impl DatagramTransport for quinn::Connection {
    fn max_size(&self) -> Option<usize> {
        self.max_datagram_size()
    }

    async fn send(&self, datagram: Bytes) -> std::result::Result<(), Unsent> {
        self.send_datagram_wait(datagram).await.map_err(|_| Unsent)
    }

    async fn recv(&self) -> Option<Bytes> {
        self.read_datagram().await.ok()
    }
}

/// The datagrams of one `WebTransport` session, framed by this crate on the raw QUIC connection.
///
/// A `WebTransport` datagram is a QUIC DATAGRAM frame that starts with the session's quarter
/// stream ID (RFC 9297). This crate adds and checks that prefix itself instead of using the h3
/// crates' datagram support, so that one [`crate::datagram::Demux`] serves native QUIC and
/// `WebTransport` alike and no h3 buffer sits between Quinn and a call.
///
/// Quinn's `read_datagram` has a single consumer, so nothing else may read this connection's
/// datagrams: the HTTP/3 and `WebTransport` code must never call the session's
/// `datagram_reader()` or `datagram_sender()`.
pub struct SessionDatagrams {
    connection: quinn::Connection,
    /// The session's quarter stream ID as a variable-length integer.
    prefix: Bytes,
}

impl SessionDatagrams {
    /// The datagrams of the session whose CONNECT request is stream `session_id`.
    pub fn new(connection: quinn::Connection, session_id: u64) -> Option<Self> {
        Some(Self {
            connection,
            prefix: quarter_stream_id(session_id)?,
        })
    }
}

/// The quarter stream ID that starts the datagrams of the session whose CONNECT request is stream
/// `session_id`: the stream ID divided by four, as a variable-length integer (RFC 9297,
/// section 2.1).
fn quarter_stream_id(session_id: u64) -> Option<Bytes> {
    let mut prefix = bytes::BytesMut::with_capacity(crate::varint::MAX_LEN);
    crate::varint::push(&mut prefix, session_id / 4).ok()?;
    Some(prefix.freeze())
}

impl DatagramTransport for SessionDatagrams {
    fn prefix(&self) -> &[u8] {
        &self.prefix
    }

    fn max_size(&self) -> Option<usize> {
        self.connection.max_datagram_size()
    }

    async fn send(&self, datagram: Bytes) -> std::result::Result<(), Unsent> {
        self.connection
            .send_datagram_wait(datagram)
            .await
            .map_err(|_| Unsent)
    }

    async fn recv(&self) -> Option<Bytes> {
        self.connection.read_datagram().await.ok()
    }
}

type Stopped = Pin<
    Box<
        dyn Future<Output = std::result::Result<Option<quinn::VarInt>, quinn::StoppedError>> + Send,
    >,
>;

/// The sending half of a native QUIC stream.
///
/// It keeps the future that waits for the peer's `STOP_SENDING` across calls to
/// [`MuxSendStream::peer_stopped`]: a server selects on that for every response frame its handler
/// is not ready with, and each new Quinn `stopped()` future takes the connection lock when first
/// polled, while one that is already waiting takes none.
pub struct QuicSendStream {
    pub(crate) stream: quinn::SendStream,
    stopped: Option<Stopped>,
}

impl QuicSendStream {
    const fn new(stream: quinn::SendStream) -> Self {
        Self {
            stream,
            stopped: None,
        }
    }
}

impl MuxSendStream for QuicSendStream {
    async fn peer_stopped(&mut self) -> Result<()> {
        let stream = &self.stream;
        let stopped = self
            .stopped
            .get_or_insert_with(|| Box::pin(stream.stopped()));
        let result = stopped.as_mut().await;
        // Quinn keeps the outcome with the stream, so a later call resolves just as fast.
        self.stopped = None;
        result.map(|_| ()).map_err(Error::transport)
    }

    fn reset_stream(&mut self, code: u32) {
        let _ = self.stream.reset(code.into());
    }

    fn finish_stream(&mut self) -> Result<()> {
        self.stream.finish().map_err(Error::transport)
    }

    fn set_priority(&mut self, priority: i32) {
        // Fails only on a stream that has ended, whose priority no longer matters.
        let _ = self.stream.set_priority(priority);
    }
}

impl MuxRecvStream for Chunked<quinn::RecvStream> {
    fn stop_stream(&mut self, code: u32) {
        let _ = self.source.stop(code.into());
    }

    /// Waits for the peer to reset the stream without consuming any of its data.
    ///
    /// This deliberately avoids `quinn::RecvStream::received_reset`. Quinn 0.11.12 registers the
    /// stream's blocked-reader waker from it and clears that waker only on the next stream event,
    /// a blocked read, or a drop before EOF. When the whole stream has already arrived, nothing
    /// clears it: reading to EOF then leaves a stale waker, which trips the `debug_assert!` in
    /// `RecvStream::drop` and, in release builds, keeps the pump task allocated until the
    /// connection closes. Fixed on quinn's main branch by commit cdd7940 ("cleanup stale wakers
    /// in `blocked_readers`"), which no release includes yet.
    ///
    /// A zero-length chunk read is the one public probe that only registers a waker when the
    /// stream is genuinely blocked, and such a waker is cleared by the data or FIN that unblocks
    /// it. It returns a reset at once, and an empty chunk when unread data is buffered. A reset
    /// discards buffered data, so a buffered stream has not been reset yet, but it cannot wake
    /// this probe when it is. That case is re-checked on a timer instead.
    async fn peer_reset(&mut self) -> Option<RequestTransportEvent> {
        loop {
            match self.source.read_chunk(0, true).await {
                Ok(Some(_)) => tokio::time::sleep(RESET_PROBE_INTERVAL).await,
                Err(quinn::ReadError::Reset(code)) => {
                    return Some(RequestTransportEvent::peer_reset(code.into_inner()));
                }
                Err(
                    error @ (quinn::ReadError::ConnectionLost(_)
                    | quinn::ReadError::ZeroRttRejected),
                ) => {
                    return Some(RequestTransportEvent::connection_lost(error));
                }
                // The request ended cleanly, was stopped locally, or cannot be probed: the reads
                // that follow report whatever remains.
                Ok(None)
                | Err(quinn::ReadError::ClosedStream | quinn::ReadError::IllegalOrderedRead) => {
                    return std::future::pending().await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{client_receive_windows, quarter_stream_id};

    #[test]
    fn a_client_connection_window_holds_many_frames_up_to_16_mib() {
        // The default 4 MiB frames: four of them fill the 16 MiB bound.
        assert_eq!(
            client_receive_windows(4 * 1024 * 1024),
            (4 * 1024 * 1024 + 16, 16 * 1024 * 1024)
        );
        // Small frames: 64 of them.
        assert_eq!(client_receive_windows(1024), (1040, 64 * 1040));
        // A frame larger than the bound still fits.
        assert_eq!(
            client_receive_windows(32 * 1024 * 1024),
            (32 * 1024 * 1024 + 16, 32 * 1024 * 1024 + 16)
        );
        assert_eq!(client_receive_windows(usize::MAX), (u64::MAX, u64::MAX));
    }

    #[test]
    fn a_session_prefix_is_its_stream_id_divided_by_four() {
        assert_eq!(quarter_stream_id(0).as_deref(), Some(&[0x00][..]));
        // The second request stream of a connection, and the first one that is not stream 0.
        assert_eq!(quarter_stream_id(4).as_deref(), Some(&[0x01][..]));
        assert_eq!(quarter_stream_id(8).as_deref(), Some(&[0x02][..]));
        // Past six bits the integer takes two bytes.
        assert_eq!(
            quarter_stream_id(4 * 64).as_deref(),
            Some(&[0x40, 0x40][..])
        );
        // Stream IDs are below 2^62, so their quarters always fit.
        assert!(quarter_stream_id((1 << 62) - 4).is_some());
    }
}
