//! Native `TrevRPC` (ALPN `trevrpc/1` over QUIC, and `QMux`): one RPC per bidirectional stream.

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use crate::connection_metadata::ConnectionMetadataStore;
use crate::datagram::Demux;
use crate::early_data::HandshakeGate;
use crate::framed::{self, FrameRead, ResponseCodec};
use crate::mux::{CANCELLED_STREAM_CODE, MuxConnection, MuxRecvStream, MuxSendStream};
use crate::priority::{PriorityOrder, StreamPriority};
use crate::request_pump::{RequestPumpReader, RequestTransportEvent};
use crate::serve::{drain_streams, log_task_error, unless_shutting_down};
use crate::server::Server;
use crate::server_transport::{
    self, IncomingRequest, Permit, ResponseWriter, open_flow, reject_unreadable,
    resolve_connection_metadata, try_acquire_permit,
};
use crate::{Error, Priority, ResponseFrame, Result, Status};

struct NativeResponseWriter<S> {
    send: S,
    max_frame_size: usize,
    codec: ResponseCodec,
    /// Maps the priorities of the connection's responses onto its stream priorities.
    order: Arc<PriorityOrder>,
    /// The stream priority the response was last given, which its message streams take too.
    priority: Option<i32>,
}

impl<S: MuxSendStream> NativeResponseWriter<S> {
    fn new(send: S, max_frame_size: usize, order: Arc<PriorityOrder>) -> Self {
        Self {
            send,
            max_frame_size,
            codec: ResponseCodec::default(),
            order,
            priority: None,
        }
    }
}

impl<S: MuxSendStream> ResponseWriter for NativeResponseWriter<S> {
    async fn write_frames(&mut self, frames: &mut Vec<ResponseFrame>) -> Result<()> {
        framed::write_response_frames(&mut self.send, frames, self.max_frame_size, &mut self.codec)
            .await
    }

    fn codec(&mut self) -> &mut ResponseCodec {
        &mut self.codec
    }

    async fn stopped(&mut self) -> Result<()> {
        self.send.peer_stopped().await
    }

    fn reset(&mut self) {
        self.send.reset_stream(CANCELLED_STREAM_CODE);
    }

    fn finish(&mut self) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(self.send.finish_stream())
    }

    fn prioritizes(&self) -> bool {
        true
    }

    fn set_priority(&mut self, priority: Priority) {
        let order = self.order.order(priority);
        self.priority = Some(order);
        self.send.set_priority(order);
    }

    fn stream_priority(&self) -> Option<StreamPriority> {
        // Also while the response has none, which a message with an urgency of its own ranks
        // against as an incremental call.
        Some(StreamPriority::new(self.priority, Arc::clone(&self.order)))
    }
}

struct NativePumpReader<C: MuxConnection> {
    recv: C::RecvStream,
    connection: C,
}

impl<C: MuxConnection> NativePumpReader<C> {
    const fn new(recv: C::RecvStream, connection: C) -> Self {
        Self { recv, connection }
    }
}

impl<C: MuxConnection> FrameRead for NativePumpReader<C> {
    async fn read_frame_bytes(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        self.recv.read_frame_bytes(bytes).await
    }

    async fn read_payload_bytes(&mut self, len: usize) -> Result<Bytes> {
        self.recv.read_payload_bytes(len).await
    }
}

impl<C: MuxConnection> RequestPumpReader for NativePumpReader<C> {
    fn stop_trevrpc(&mut self) {
        self.recv.stop_stream(CANCELLED_STREAM_CODE);
    }

    async fn backpressure_event(&mut self) -> Option<RequestTransportEvent> {
        tokio::select! {
            biased;
            event = self.recv.peer_reset() => event,
            error = self.connection.connection_lost() => {
                Some(RequestTransportEvent::ConnectionLost(error.into_status()))
            }
        }
    }

    fn validate_transport_end(&mut self) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

/// Serves one native connection until it closes or the server shuts down. `handshake` is the
/// gate of a QUIC connection that may still carry 0-RTT early data, for which the calls of routes
/// that do not take early data wait; `None` once the handshake completed.
pub async fn handle_connection<C: MuxConnection>(
    server: Server,
    connection: C,
    request_limit: Option<Arc<Semaphore>>,
    mut shutdown: watch::Receiver<bool>,
    mut handshake: Option<HandshakeGate>,
) {
    let stream_limit = server
        .options()
        .max_concurrent_streams_per_connection()
        .map(|limit| Arc::new(Semaphore::new(limit)));
    let mut stream_tasks = JoinSet::new();
    let demux = connection.datagrams().map(|transport| {
        Arc::new(Demux::server(
            transport,
            connection.message_streams(),
            server.options().max_concurrent_streams_per_connection(),
            server.max_frame_size(),
        ))
    });
    let connection_metadata = Arc::new(ConnectionMetadataStore::default());
    let order = Arc::new(PriorityOrder::default());

    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            accepted = connection.accept_stream(), if !*shutdown.borrow() => {
                let Some((send, recv)) = accepted else {
                    break;
                };
                // Once the handshake completed, no stream needs the gate.
                if handshake.as_ref().is_some_and(HandshakeGate::is_completed) {
                    handshake = None;
                }

                let Some(stream_permit) = try_acquire_permit(stream_limit.as_ref()) else {
                    stream_tasks.spawn(reject_stream(
                        server.clone(),
                        connection.clone(),
                        Arc::clone(&connection_metadata),
                        Arc::clone(&order),
                        send,
                        recv,
                        shutdown.clone(),
                    ));
                    continue;
                };

                let server = server.clone();
                let stream_connection = connection.clone();
                let request_limit = request_limit.clone();
                let shutdown = shutdown.clone();
                stream_tasks.spawn(handle_stream(
                    server,
                    stream_connection,
                    handshake.clone(),
                    demux.clone(),
                    Arc::clone(&connection_metadata),
                    Arc::clone(&order),
                    request_limit,
                    stream_permit,
                    send,
                    recv,
                    shutdown,
                ));
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            result = stream_tasks.join_next(), if !stream_tasks.is_empty() => {
                log_task_error(result, "native stream task failed");
            }
        }
    }

    drain_streams(
        &mut stream_tasks,
        server.options().graceful_shutdown_timeout(),
        || connection.close_connection(b"server stream drain timed out"),
    )
    .await;

    if *shutdown.borrow() {
        connection.close_connection(b"server drained connection");
    }
}

/// Reads the initial request frame, resolves its connection metadata against the connection's
/// `connection_metadata` and opens its datagram flow on `demux`, replying with the failure status
/// when any of them fails. The stream slot is released before that reply.
#[allow(clippy::too_many_arguments)]
async fn read_request<C: MuxConnection>(
    server: &Server,
    stream_permit: &mut Permit,
    connection: C,
    handshake: Option<HandshakeGate>,
    demux: Option<&Demux>,
    connection_metadata: &ConnectionMetadataStore,
    order: &Arc<PriorityOrder>,
    send: C::SendStream,
    recv: C::RecvStream,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<(
    NativeResponseWriter<C::SendStream>,
    NativePumpReader<C>,
    IncomingRequest,
)> {
    let max_frame_size = server.max_frame_size();
    let remote_addr = connection.remote_addr();
    let transport = connection.transport();
    let stats = connection.connection_stats();
    let mut recv = NativePumpReader::new(recv, connection);
    let incoming = server_transport::read_initial_request(server, &mut recv.recv, shutdown).await;
    // A call that may have arrived as 0-RTT early data, which can be a replay, runs only once the
    // handshake completes, unless its route takes early data. Before it, the server only read
    // the request.
    let mut early_data = false;
    let incoming = match (incoming, handshake) {
        (Ok(incoming), Some(mut gate)) if !gate.is_completed() => {
            if server.route_early_data(incoming.request.method.as_str()) {
                // It runs from early data, before the handshake completed.
                early_data = true;
                Ok(incoming)
            } else {
                tracing::debug!(
                    method = incoming.request.method.as_str(),
                    "call held until the handshake completes"
                );
                unless_shutting_down(shutdown, gate.completed())
                    .await
                    .unwrap_or_else(|| {
                        Err(Error::from(Status::unavailable("server is shutting down")))
                    })
                    .map(|()| incoming)
            }
        }
        (incoming, _) => incoming,
    };
    let incoming = incoming.and_then(|mut incoming| {
        incoming.remote_addr = remote_addr;
        incoming.transport = Some(transport);
        incoming.stats = stats;
        incoming.early_data = early_data;
        resolve_connection_metadata(Some(connection_metadata), &mut incoming)?;
        open_flow(server, demux, &mut incoming)?;
        Ok(incoming)
    });
    match incoming {
        Ok(incoming) => Some((
            NativeResponseWriter::new(send, max_frame_size, Arc::clone(order)),
            recv,
            incoming,
        )),
        Err(error) => {
            recv.stop_trevrpc();
            // Boxed: the rare failure keeps its room out of every stream's future.
            Box::pin(reject_unreadable(
                server,
                stream_permit,
                NativeResponseWriter::new(send, max_frame_size, Arc::clone(order)),
                Some(transport),
                error,
            ))
            .await;
            None
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_stream<C: MuxConnection>(
    server: Server,
    connection: C,
    handshake: Option<HandshakeGate>,
    demux: Option<Arc<Demux>>,
    connection_metadata: Arc<ConnectionMetadataStore>,
    order: Arc<PriorityOrder>,
    request_limit: Option<Arc<Semaphore>>,
    mut stream_permit: Permit,
    send: C::SendStream,
    recv: C::RecvStream,
    mut shutdown: watch::Receiver<bool>,
) {
    // The call's future is made in a block, so that what `read_request` returned is not kept
    // beside it in this future.
    let call = {
        let Some((send, recv, incoming)) = read_request(
            &server,
            &mut stream_permit,
            connection,
            handshake,
            demux.as_deref(),
            &connection_metadata,
            &order,
            send,
            recv,
            &mut shutdown,
        )
        .await
        else {
            return;
        };
        server_transport::handle_stream(
            server,
            request_limit,
            stream_permit,
            send,
            recv,
            incoming,
            shutdown,
        )
    };
    call.await;
}

async fn reject_stream<C: MuxConnection>(
    server: Server,
    connection: C,
    connection_metadata: Arc<ConnectionMetadataStore>,
    order: Arc<PriorityOrder>,
    send: C::SendStream,
    recv: C::RecvStream,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut no_permit = Permit::none();
    if let Some((send, recv, incoming)) = read_request(
        &server,
        &mut no_permit,
        connection,
        None,
        None,
        &connection_metadata,
        &order,
        send,
        recv,
        &mut shutdown,
    )
    .await
    {
        server_transport::reject_stream(server, send, recv, incoming).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::NativeResponseWriter;
    use crate::Priority;
    use crate::framing::DEFAULT_MAX_FRAME_SIZE;
    use crate::mux::MuxConnection;
    use crate::priority::PriorityOrder;
    use crate::server_transport::ResponseWriter;

    /// A response writer gives its QUIC stream the transport priority of each priority it is
    /// given, as the connection's order maps it.
    #[tokio::test]
    async fn the_response_stream_takes_the_mapped_priority() {
        let (_client, _server, connection, _server_connection) = crate::test_io::quic_pair().await;
        let (send, _recv) = MuxConnection::open_stream(&connection)
            .await
            .expect("a stream");
        let mut writer = NativeResponseWriter::new(send, DEFAULT_MAX_FRAME_SIZE, Arc::default());
        assert!(writer.prioritizes());
        assert_eq!(writer.send.stream.priority().ok(), Some(0));

        // Without a priority of its own, the response still gives its message streams a
        // mapping, for the messages that have an urgency of their own.
        let streams = writer.stream_priority().expect("a stream priority");
        assert_eq!(streams.of_message(None), None);
        assert_eq!(
            streams.of_message(Some(2)),
            Some(PriorityOrder::default().order(Priority::new(2, true)))
        );

        let expected = PriorityOrder::default();
        for priority in [
            Priority::new(6, true),
            Priority::new(0, false),
            Priority::new(5, false),
        ] {
            writer.set_priority(priority);
            let order = expected.order(priority);
            let streams = writer.stream_priority().expect("a stream priority");
            assert_eq!(streams.of_message(None), Some(order));
            assert_eq!(
                writer.send.stream.priority().ok(),
                Some(order),
                "{priority:?}"
            );
        }
    }
}
