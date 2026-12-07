//! Native `TrevRPC` over `QMux` over TLS: the fallback for networks that block UDP.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::connection_stats::StatsStream;
use crate::framing::DEFAULT_MAX_FRAME_SIZE;
use crate::mux::MuxConnection as _;
use crate::qmux_conn::{QmuxConnection, client_config};
use crate::{
    BoxStream, ConnectionStats, Error, ResponseEnvelope, ResponseFrame, Result, RpcRequest, Status,
    TransportKind,
};

use bytes::Bytes;

use super::native::NativeTransport;
use super::{CallInfo, RpcTransport, StreamingRpcTransport};

/// Bounds connecting, the TLS handshake and the `QMux` handshake, so a server that accepts TCP but
/// never answers cannot stall a reconnect.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// A native `TrevRPC` transport over one `QMux` over TLS connection ([`crate::QMUX_ALPN`]).
///
/// The transport never reconnects. Most applications should use [`super::Channel`], which
/// falls back to it when QUIC is unavailable.
#[derive(Clone)]
pub struct QmuxTransport(Arc<NativeTransport<QmuxConnection>>);

impl QmuxTransport {
    /// Connects to the TCP listener of a `TrevRPC` server with the default maximum frame size.
    ///
    /// `tls` verifies the server; its ALPN list is replaced with [`crate::QMUX_ALPN`].
    pub async fn connect(
        remote_addr: SocketAddr,
        server_name: &str,
        tls: quinn::rustls::ClientConfig,
    ) -> Result<Self> {
        Self::connect_with_max_frame_size(remote_addr, server_name, tls, DEFAULT_MAX_FRAME_SIZE)
            .await
    }

    /// Connects like [`QmuxTransport::connect`] with a maximum `TrevRPC` frame size in bytes.
    pub async fn connect_with_max_frame_size(
        remote_addr: SocketAddr,
        server_name: &str,
        tls: quinn::rustls::ClientConfig,
        max_frame_size: usize,
    ) -> Result<Self> {
        Self::connect_with_options(
            remote_addr,
            server_name,
            tls,
            max_frame_size,
            Some(crate::tcp::DEFAULT_CLIENT_USER_TIMEOUT),
        )
        .await
    }

    /// Connects like [`QmuxTransport::connect_with_max_frame_size`] with `user_timeout` as the TCP
    /// connection's `TCP_USER_TIMEOUT`; see [`ChannelConfig::with_tcp_user_timeout`].
    ///
    /// [`ChannelConfig::with_tcp_user_timeout`]: super::ChannelConfig::with_tcp_user_timeout
    pub(crate) async fn connect_with_options(
        remote_addr: SocketAddr,
        server_name: &str,
        tls: quinn::rustls::ClientConfig,
        max_frame_size: usize,
        user_timeout: Option<Duration>,
    ) -> Result<Self> {
        tokio::time::timeout(
            CONNECT_TIMEOUT,
            Self::connect_unbounded(remote_addr, server_name, tls, max_frame_size, user_timeout),
        )
        .await
        .map_err(|_| {
            Error::from(Status::unavailable(
                "transport unavailable: QMux over TLS connection timed out",
            ))
        })?
    }

    async fn connect_unbounded(
        remote_addr: SocketAddr,
        server_name: &str,
        mut tls: quinn::rustls::ClientConfig,
        max_frame_size: usize,
        user_timeout: Option<Duration>,
    ) -> Result<Self> {
        tls.alpn_protocols = vec![crate::QMUX_ALPN.to_vec()];
        let server_name = quinn::rustls::pki_types::ServerName::try_from(server_name.to_owned())
            .map_err(|_| Error::from(Status::invalid_argument("invalid TLS server name")))?;
        let stream = crate::tcp::connect(remote_addr, user_timeout)
            .await
            .map_err(Error::transport)?;
        let (stream, stats) = StatsStream::new(stream);
        let stream = tokio_rustls::TlsConnector::from(Arc::new(tls))
            .connect(server_name, stream)
            .await
            .map_err(Error::transport)?;
        if stream.get_ref().1.alpn_protocol() != Some(crate::QMUX_ALPN) {
            return Err(Error::from(Status::unavailable(
                "transport unavailable: server did not negotiate TrevRPC over QMux",
            )));
        }
        let session = crate::qmux::Session::over_stream(
            stream,
            crate::qmux::Role::Client,
            client_config(max_frame_size),
        )
        .await
        .map_err(Error::transport)?;
        Ok(Self(Arc::new(NativeTransport::new(
            QmuxConnection::new(session, None, TransportKind::Qmux, Some(stats)),
            max_frame_size,
        ))))
    }

    /// Lets messages travel compressed with the dictionaries of `compression`; see
    /// [`Compression`](crate::Compression). Fails when they are invalid. Call it on a transport
    /// that was just connected, before it is cloned.
    pub fn with_compression(self, compression: &crate::Compression) -> Result<Self> {
        Ok(self.with_compression_config(
            crate::compression::CompressionConfig::new(compression).map(Some)?,
        ))
    }

    /// Gives a transport that was just connected the dictionaries of `config`.
    pub(crate) fn with_compression_config(
        mut self,
        config: Option<Arc<crate::compression::CompressionConfig>>,
    ) -> Self {
        if let Some(transport) = Arc::get_mut(&mut self.0) {
            transport.set_compression(config);
        }
        self
    }

    /// Makes a transport that was just connected carry the connection metadata of `source`.
    pub(crate) fn with_connection_metadata(
        mut self,
        source: Arc<crate::connection_metadata::ConnectionMetadataSource>,
    ) -> Self {
        if let Some(transport) = Arc::get_mut(&mut self.0) {
            transport.set_connection_metadata(source);
        }
        self
    }

    /// Makes a transport that was just connected hold stream compression memory from `budget`.
    pub(crate) fn with_stream_budget(
        mut self,
        budget: Option<Arc<crate::compression::StreamBudget>>,
    ) -> Self {
        if let Some(transport) = Arc::get_mut(&mut self.0) {
            transport.set_stream_budget(budget);
        }
        self
    }

    /// Returns the maximum `TrevRPC` frame size in bytes.
    #[must_use]
    pub fn max_frame_size(&self) -> usize {
        self.0.max_frame_size
    }

    /// Returns a snapshot of the stats of the connection, as the client sees them; see
    /// [`ConnectionStats`]. They come from the kernel's `TCP_INFO` on Linux, which has no latest
    /// RTT sample; elsewhere only the transport is known.
    #[must_use]
    pub fn connection_stats(&self) -> ConnectionStats {
        ConnectionStats::read(
            Some(TransportKind::Qmux),
            self.0.connection.connection_stats().as_ref(),
        )
    }

    /// Resolves with the reason once the connection has ended.
    pub async fn closed(&self) -> Error {
        self.0.connection.connection_lost().await
    }

    /// Closes the connection.
    pub fn close(&self) {
        self.0.connection.close_connection(b"client closed");
    }
}

#[crate::async_trait]
impl RpcTransport for QmuxTransport {
    async fn call(&self, request: RpcRequest, body: Vec<u8>) -> Result<ResponseEnvelope<Bytes>> {
        self.0.call(request, body).await
    }

    async fn call_with_info(
        &self,
        request: RpcRequest,
        body: Vec<u8>,
        info: CallInfo,
    ) -> Result<ResponseEnvelope<Bytes>> {
        self.0.call_with_info(request, body, info).await
    }
}

#[crate::async_trait]
impl StreamingRpcTransport for QmuxTransport {
    async fn streaming_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.0.streaming_call(request, request_body).await
    }

    async fn streaming_call_with_info(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        // `QMux` has no datagrams: the call keeps every message on its stream.
        self.0
            .streaming_call_with_info(request, request_body, info)
            .await
    }
}
