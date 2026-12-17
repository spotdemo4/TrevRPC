//! Native QUIC call transport over one established Quinn connection.

use std::future::Future;
use std::sync::Arc;

use futures_util::StreamExt as _;

use crate::connection_stats::StatsSource;
use crate::early_data::{EarlyHandshake, EarlyOutcome, rejected_early};
use crate::framing::DEFAULT_MAX_FRAME_SIZE;
use crate::{
    BoxStream, ConnectionStats, ResponseEnvelope, ResponseFrame, Result, RpcKind, RpcRequest,
    TransportKind,
};

use bytes::Bytes;

use super::native::NativeTransport;
use super::{CallInfo, RpcTransport, StreamingRpcTransport};

/// A native `TrevRPC` transport over one established Quinn connection.
///
/// The transport never reconnects. Most applications should use [`super::Channel`], which
/// supervises a fresh `QuicTransport` for every connection generation.
#[derive(Clone)]
pub struct QuicTransport {
    inner: NativeTransport<quinn::Connection>,
    /// The handshake of a connection that holds 0-RTT keys, `None` for one that completed its
    /// handshake before the transport was made.
    early: Option<EarlyHandshake>,
}

impl QuicTransport {
    /// Creates a transport over an established connection with the default maximum frame size.
    #[must_use]
    pub fn new(connection: quinn::Connection) -> Self {
        Self {
            inner: NativeTransport::new(connection, DEFAULT_MAX_FRAME_SIZE),
            early: None,
        }
    }

    /// Sets the maximum `TrevRPC` frame size in bytes.
    #[must_use]
    pub const fn with_max_frame_size(mut self, max_frame_size: usize) -> Self {
        self.inner.max_frame_size = max_frame_size;
        self
    }

    /// Lets messages travel compressed with the dictionaries of `compression`; see
    /// [`Compression`](crate::Compression). Fails when they are invalid.
    pub fn with_compression(self, compression: &crate::Compression) -> Result<Self> {
        Ok(self.with_compression_config(
            crate::compression::CompressionConfig::new(compression).map(Some)?,
        ))
    }

    pub(crate) fn with_compression_config(
        mut self,
        config: Option<Arc<crate::compression::CompressionConfig>>,
    ) -> Self {
        self.inner.set_compression(config);
        self
    }

    pub(crate) fn with_connection_metadata(
        mut self,
        source: Arc<crate::connection_metadata::ConnectionMetadataSource>,
    ) -> Self {
        self.inner.set_connection_metadata(source);
        self
    }

    pub(crate) fn with_stream_budget(
        mut self,
        budget: Option<Arc<crate::compression::StreamBudget>>,
    ) -> Self {
        self.inner.set_stream_budget(budget);
        self
    }

    /// Gives the transport the handshake of its connection, which holds 0-RTT keys.
    pub(crate) fn with_early_handshake(mut self, early: Option<EarlyHandshake>) -> Self {
        self.early = early;
        self
    }

    /// Returns the handshake of the connection while it has yet to settle and a call of `kind`
    /// may go as early data: a unary or server-streaming call marked for it,
    /// whose request is complete when it is sent, without a datagram flow or priority changes,
    /// which the connection could not carry again after a rejection. Any other call waits until
    /// the handshake settles.
    async fn sends_early(&self, kind: RpcKind, info: &CallInfo) -> Result<Option<&EarlyHandshake>> {
        match &self.early {
            Some(early) if early.pending() => {
                let complete = match kind {
                    RpcKind::Unary => true,
                    RpcKind::ServerStreaming => {
                        !info.delivery.uses_flow() && info.priority_changes.is_none()
                    }
                    _ => false,
                };
                if complete && info.early_data {
                    return Ok(Some(early));
                }
                early.wait().await?;
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    /// Returns the established connection.
    #[must_use]
    pub const fn connection(&self) -> &quinn::Connection {
        &self.inner.connection
    }

    /// Returns the maximum `TrevRPC` frame size in bytes.
    #[must_use]
    pub const fn max_frame_size(&self) -> usize {
        self.inner.max_frame_size
    }

    /// Returns a snapshot of the stats of the connection, as the client sees them; see
    /// [`ConnectionStats`]. quinn has no latest RTT sample or RTT variation.
    #[must_use]
    pub fn connection_stats(&self) -> ConnectionStats {
        quic_connection_stats(&self.inner.connection)
    }
}

/// The response of a call sent as early data. When it fails before its first frame because the
/// server rejected 0-RTT, which discards the call before the server sees it, it is the response
/// of the call sent again by `resend` instead.
fn resend_if_rejected<F>(
    mut frames: BoxStream<ResponseFrame>,
    early: EarlyHandshake,
    resend: F,
) -> BoxStream<ResponseFrame>
where
    F: Future<Output = Result<BoxStream<ResponseFrame>>> + Send + 'static,
{
    Box::pin(
        futures_util::stream::once(async move {
            match frames.next().await {
                Some(Err(error))
                    if rejected_early(&error)
                        && early.settled().await == EarlyOutcome::Rejected =>
                {
                    match resend.await {
                        Ok(frames) => frames,
                        Err(error) => Box::pin(futures_util::stream::iter([Err(error)])),
                    }
                }
                first => Box::pin(futures_util::stream::iter(first).chain(frames)),
            }
        })
        .flatten(),
    )
}

/// Reads a snapshot of the stats of a client's QUIC connection.
pub(crate) fn quic_connection_stats(connection: &quinn::Connection) -> ConnectionStats {
    ConnectionStats::read(
        Some(TransportKind::Quic),
        Some(&StatsSource::Quic(connection.clone())),
    )
}

#[crate::async_trait]
impl RpcTransport for QuicTransport {
    async fn call(&self, request: RpcRequest, body: Vec<u8>) -> Result<ResponseEnvelope<Bytes>> {
        self.call_with_info(request, body, CallInfo::default())
            .await
    }

    async fn call_with_info(
        &self,
        request: RpcRequest,
        body: Vec<u8>,
        info: CallInfo,
    ) -> Result<ResponseEnvelope<Bytes>> {
        let Some(early) = self.sends_early(RpcKind::Unary, &info).await? else {
            return self.inner.call_with_info(request, body, info).await;
        };
        // A rejection of 0-RTT discards the call before the server sees it, so the connection
        // carries it again once its handshake completes.
        let (resend, resend_body, resend_info) = (request.clone(), body.clone(), info.clone());
        match self.inner.call_with_info(request, body, info).await {
            Err(error)
                if rejected_early(&error) && early.settled().await == EarlyOutcome::Rejected =>
            {
                self.inner
                    .call_with_info(resend, resend_body, resend_info)
                    .await
            }
            result => result,
        }
    }
}

#[crate::async_trait]
impl StreamingRpcTransport for QuicTransport {
    async fn streaming_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.streaming_call_with_info(request, request_body, CallInfo::default())
            .await
    }

    async fn streaming_call_with_info(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        let Some(early) = self.sends_early(request.rpc_kind(), &info).await?.cloned() else {
            return self
                .inner
                .streaming_call_with_info(request, request_body, info)
                .await;
        };
        // The request of a server-streaming call is its one message, which a resend needs again.
        let mut request_body = request_body;
        let message = request_body.next().await.transpose()?;
        let body = move || -> BoxStream<Vec<u8>> {
            Box::pin(futures_util::stream::iter(message.clone().map(Ok)))
        };
        let resend = {
            let (transport, request, info, body) = (
                self.inner.clone(),
                request.clone(),
                info.clone(),
                body.clone(),
            );
            async move {
                transport
                    .streaming_call_with_info(request, body(), info)
                    .await
            }
        };
        match self
            .inner
            .streaming_call_with_info(request, body(), info)
            .await
        {
            Err(error)
                if rejected_early(&error) && early.settled().await == EarlyOutcome::Rejected =>
            {
                resend.await
            }
            Err(error) => Err(error),
            Ok(frames) => Ok(resend_if_rejected(frames, early, resend)),
        }
    }
}
