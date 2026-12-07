//! `QMux` (draft-ietf-quic-qmux-02) sessions as multiplexed connections, so native `TrevRPC` runs
//! over TLS and WebSocket unchanged.

use bytes::Bytes;
use std::future::pending;
use std::net::SocketAddr;

use crate::connection_stats::StatsSource;
use crate::datagram::NoDatagrams;
use crate::framed::{ChunkSource, Chunked, FrameWrite};
use crate::mux::{MuxConnection, MuxRecvStream, MuxSendStream};
use crate::qmux::{self, Parameters};
use crate::request_pump::RequestTransportEvent;
use crate::serve::{stream_credit_limit, transport_limits};
use crate::server::ServerOptions;
use crate::{Error, Result, TransportKind};

/// The largest `QMux` record a `TrevRPC` endpoint accepts.
pub const MAX_RECORD_SIZE: u64 = 64 * 1024;

/// The `QMux` configuration of a server, mirroring its QUIC limits: like its QUIC connections, it
/// opens no streams and sends keep-alives at half the idle timeout.
pub fn server_config(options: &ServerOptions) -> qmux::Config {
    let limits = transport_limits(options);
    let idle = options.connection_idle_timeout();
    qmux::Config {
        parameters: Parameters {
            max_idle_timeout: idle.unwrap_or_default(),
            initial_max_data: limits.connection_receive_window,
            initial_max_stream_data_bidi_remote: limits.stream_receive_window,
            initial_max_streams_bidi: stream_credit_limit(
                options.max_concurrent_streams_per_connection(),
            ),
            max_record_size: MAX_RECORD_SIZE,
            ..Parameters::default()
        },
        keep_alive: idle.and_then(|idle| idle.checked_div(2)),
        ..qmux::Config::default()
    }
}

/// The `QMux` configuration of a client: it has the receive windows of a QUIC client and accepts
/// no streams from the server, whose idle timeout and keep-alives govern the connection.
pub fn client_config(max_frame_size: usize) -> qmux::Config {
    let (stream_window, connection_window) = crate::quic::client_receive_windows(max_frame_size);
    qmux::Config {
        parameters: Parameters {
            initial_max_data: connection_window,
            initial_max_stream_data_bidi_local: stream_window,
            max_record_size: MAX_RECORD_SIZE,
            ..Parameters::default()
        },
        ..qmux::Config::default()
    }
}

/// A `QMux` session as a [`MuxConnection`].
///
/// Streams hold the session, as QUIC streams do, so it stays open while any of them is in use.
#[derive(Clone)]
pub struct QmuxConnection {
    session: qmux::Session,
    /// The client's address, on the server side.
    remote_addr: Option<SocketAddr>,
    /// What carries the session: [`TransportKind::Qmux`] or [`TransportKind::WebSocket`].
    transport: TransportKind,
    /// Where the stats of the TCP connection under the session come from, when they are known.
    stats: Option<StatsSource>,
}

impl QmuxConnection {
    /// Wraps `session`, whose client is at `remote_addr` when it is known, which runs over
    /// `transport`: [`TransportKind::Qmux`] (TLS) or [`TransportKind::WebSocket`], and whose TCP
    /// connection's stats come from `stats` when they are known.
    pub const fn new(
        session: qmux::Session,
        remote_addr: Option<SocketAddr>,
        transport: TransportKind,
        stats: Option<StatsSource>,
    ) -> Self {
        Self {
            session,
            remote_addr,
            transport,
            stats,
        }
    }
}

fn halves((send, recv): (qmux::SendStream, qmux::RecvStream)) -> (QmuxSendStream, QmuxRecvStream) {
    (QmuxSendStream(send), Chunked::new(QmuxRecvSource(recv)))
}

impl MuxConnection for QmuxConnection {
    type SendStream = QmuxSendStream;
    type RecvStream = QmuxRecvStream;
    type Datagrams = NoDatagrams;

    async fn accept_stream(&self) -> Option<(QmuxSendStream, QmuxRecvStream)> {
        self.session.accept_stream().await.ok().map(halves)
    }

    async fn open_stream(&self) -> Result<(QmuxSendStream, QmuxRecvStream)> {
        self.session
            .open_stream()
            .await
            .map(halves)
            .map_err(Error::transport)
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        self.remote_addr
    }

    fn transport(&self) -> TransportKind {
        self.transport
    }

    fn connection_stats(&self) -> Option<StatsSource> {
        self.stats.clone()
    }

    fn close_connection(&self, reason: &'static [u8]) {
        self.session.close(0, &String::from_utf8_lossy(reason));
    }

    async fn connection_lost(&self) -> Error {
        Error::transport(self.session.closed().await)
    }

    /// `QMux` advertises no `max_datagram_frame_size`: it has no datagrams.
    fn datagrams(&self) -> Option<NoDatagrams> {
        None
    }
}

/// The sending half of a stream of a [`QmuxConnection`].
pub struct QmuxSendStream(qmux::SendStream);

impl MuxSendStream for QmuxSendStream {
    async fn peer_stopped(&mut self) -> Result<()> {
        // Never resolves once the stream has finished or been reset: the peer can no longer stop
        // it.
        self.0.stopped().await.map(drop).map_err(Error::transport)
    }

    fn reset_stream(&mut self, code: u32) {
        self.0.reset(code.into());
    }

    fn finish_stream(&mut self) -> Result<()> {
        self.0.finish().map_err(Error::transport)
    }

    fn set_priority(&mut self, priority: i32) {
        self.0.set_priority(priority);
    }
}

impl FrameWrite for QmuxSendStream {
    /// Queues the chunks without copying them. The session frames them, joining small ones into
    /// one STREAM frame.
    async fn write_frame_chunks(&mut self, chunks: &mut [Bytes]) -> Result<()> {
        self.0.write_chunks(chunks).await.map_err(Error::transport)
    }

    fn set_stream_priority(&mut self, priority: i32) {
        MuxSendStream::set_priority(self, priority);
    }
}

/// The receiving half of a stream of a [`QmuxConnection`], read as frames.
pub type QmuxRecvStream = Chunked<QmuxRecvSource>;

/// The chunks of a stream of a [`QmuxConnection`].
pub struct QmuxRecvSource(qmux::RecvStream);

impl MuxRecvStream for QmuxRecvStream {
    fn stop_stream(&mut self, code: u32) {
        self.source.0.stop(code.into());
    }

    /// `RecvStream::closed` reads nothing and is cancel-safe.
    async fn peer_reset(&mut self) -> Option<RequestTransportEvent> {
        match self.source.0.closed().await {
            Err(qmux::Error::StreamReset { code, remote: true }) => {
                Some(RequestTransportEvent::peer_reset(code))
            }
            // The request ended cleanly or was stopped locally: the reads that follow report it.
            Ok(()) | Err(qmux::Error::StreamStopped { .. }) => pending().await,
            Err(error) => Some(RequestTransportEvent::connection_lost(error)),
        }
    }
}

impl ChunkSource for QmuxRecvSource {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>> {
        self.0.read_chunk().await.map_err(Error::transport)
    }

    async fn read_into(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        self.0.read(bytes).await.map_err(Error::transport)
    }
}

#[cfg(test)]
mod tests {
    use crate::server::ServerOptions;

    use super::{client_config, server_config};

    #[test]
    fn client_windows_match_the_quic_client() {
        let parameters = client_config(1024).parameters;
        assert_eq!(parameters.initial_max_stream_data_bidi_local, 1040);
        assert_eq!(parameters.initial_max_data, 64 * 1040);
    }

    #[test]
    fn server_streams_match_the_quic_credit() {
        let limited = ServerOptions::new().with_max_concurrent_streams_per_connection(Some(10));
        assert_eq!(
            server_config(&limited).parameters.initial_max_streams_bidi,
            40
        );

        let unlimited = ServerOptions::new().with_max_concurrent_streams_per_connection(None);
        assert_eq!(
            server_config(&unlimited)
                .parameters
                .initial_max_streams_bidi,
            1 << 60
        );
    }
}
