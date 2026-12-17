//! The server accept loop: one Quinn endpoint serving native QUIC, HTTP/3 and `WebTransport`, and
//! optionally one TCP listener serving the fallbacks.

use std::future::{Future, IntoFuture, pending};
use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::HeaderValue;
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, watch};
use tokio::task::{JoinError, JoinSet};

use crate::early_data::HandshakeGate;
use crate::quic::{
    MAX_CONNECTION_RECEIVE_WINDOW, ServerConnection, connection_receive_window,
    frame_receive_window, negotiated_protocol, saturating_usize_to_u64, varint,
};
use crate::server::{Server, ServerOptions};
use crate::server_transport::try_acquire_permit;
use crate::shards::Shards;
use crate::tcp::TcpFallback;
use crate::udp::{QuicEndpoint, RetryPolicy};
use crate::{Error, Result};
use crate::{http3, native, tcp};

/// Pause after a TCP accept failure, such as running out of file descriptors.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// How many times the per-connection RPC limit a peer may open as QUIC, `WebTransport`, or `QMux`
/// streams. These transports grant stream credit cumulatively, and a stream's credit comes back to
/// the client about two round trips after it opened the stream: the call takes one, Quinn frees
/// the stream only once the client acknowledges its last data, half a round trip later, and the
/// `MAX_STREAMS` frame takes another half to arrive. Quinn also announces credit only once an eighth
/// of the limit is free. A client with as many one-round-trip calls in flight as the RPC limit
/// therefore needs more than twice the limit: with exactly twice, 64 unary calls over a 20 ms
/// round trip waited up to another 17 ms for credit, and ran 6% fewer calls than over Go's server
/// or `QMux`. Four times leaves room for that, and for an acknowledgement that a loss delays. The
/// spare streams cost per-stream state only: the connection receive window still bounds buffered
/// data, and the per-connection RPC limit still rejects an RPC beyond it with a status.
const STREAM_CREDIT_FACTOR: u64 = 4;

/// The largest stream count QUIC and `QMux` can express.
const MAX_STREAM_COUNT: u64 = 1 << 60;

/// The QUIC stream of the long-lived `WebTransport` CONNECT request, beyond the RPC streams.
const WEBTRANSPORT_CONNECT_STREAMS: u64 = 1;

/// How many bidirectional streams a peer may open on one `QMux` session, or as RPC streams on one
/// QUIC connection, for a per-connection RPC limit of `max_streams` (`None` for no limit).
pub fn stream_credit_limit(max_streams: Option<usize>) -> u64 {
    max_streams.map_or(MAX_STREAM_COUNT, |max_streams| {
        saturating_usize_to_u64(max_streams)
            .saturating_mul(STREAM_CREDIT_FACTOR)
            .min(MAX_STREAM_COUNT)
    })
}

impl Server {
    /// Builds the Quinn server configuration for an endpoint served by [`Server::serve`].
    ///
    /// The configuration advertises [`crate::ALPN`] for native `TrevRPC`, and [`crate::HTTP3_ALPN`]
    /// only when [`ServerOptions::http_enabled`], [`ServerOptions::webtransport_enabled`] or
    /// [`ServerOptions::http_fallback`] is set, replacing any ALPN list already on `tls`. When the
    /// development certificate option is set, it also replaces the certificate resolver on `tls`
    /// while keeping its other settings. It sizes the QUIC stream and connection
    /// windows from the server's [`ServerOptions`], so call it after the options are final.
    ///
    /// Datagrams (the messages of [`crate::Delivery::Unreliable`] directions) are not flow controlled, so the configuration
    /// bounds what the transport buffers for the datagram reader of each connection: 128 KiB,
    /// after which the oldest datagrams are dropped. A server therefore uses at most that much
    /// memory per connection for datagrams waiting to be read, plus the 64 datagrams and 64 KiB
    /// it holds for calls whose request has not arrived yet.
    pub fn quic_config(&self, mut tls: quinn::rustls::ServerConfig) -> Result<quinn::ServerConfig> {
        self.check_compression()?;
        #[cfg(feature = "dev-certificate")]
        if let Some(certificate) = self.options().development_certificate() {
            tls.cert_resolver = Arc::new(certificate.clone());
        }
        tls.alpn_protocols = vec![crate::ALPN.to_vec()];
        if self.options().serves_http() {
            tls.alpn_protocols.push(crate::HTTP3_ALPN.to_vec());
        }
        // QUIC allows no other limit on early data than none at all.
        tls.max_early_data_size = if self.options().early_data() {
            u32::MAX
        } else {
            0
        };
        let crypto =
            quinn::crypto::rustls::QuicServerConfig::try_from(tls).map_err(Error::transport)?;
        let mut config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
        let mut transport = quinn::TransportConfig::default();
        transport.congestion_controller_factory(crate::congestion::factory());
        apply_transport_limits(&mut transport, self.options());
        config.transport_config(Arc::new(transport));
        Ok(config)
    }

    /// Serves `TrevRPC` on a Quinn endpoint until the endpoint stops accepting connections.
    ///
    /// The endpoint is a [`quinn::Endpoint`], or a [`QuicEndpoint`] behind trusted UDP load
    /// balancers.
    ///
    /// Fails at once when the configured [`Compression`](crate::Compression) is invalid.
    ///
    /// Connections are dispatched on their negotiated ALPN: [`crate::ALPN`] runs native `TrevRPC`,
    /// and [`crate::HTTP3_ALPN`] runs the enabled HTTP/3 `POST` RPCs and `WebTransport` sessions,
    /// and the HTTP fallback.
    pub async fn serve(self, endpoint: impl Into<QuicEndpoint>) -> Result<()> {
        self.serve_with_shutdown(endpoint, pending::<()>()).await
    }

    /// Serves `TrevRPC` on a Quinn endpoint until the shutdown future completes, then cancels
    /// in-flight RPCs: their handler futures are dropped, their streams are reset, and their
    /// finish functions and metrics see `Unavailable`. The server then waits up to the configured
    /// graceful shutdown timeout for their tasks before it closes the endpoint.
    pub async fn serve_with_shutdown<S>(
        self,
        endpoint: impl Into<QuicEndpoint>,
        shutdown: S,
    ) -> Result<()>
    where
        S: Future<Output = ()> + Send,
    {
        self.serve_sources(endpoint.into(), None, shutdown).await
    }

    /// Serves `TrevRPC` on a Quinn endpoint and a TCP listener until the shutdown future
    /// completes, then cancels in-flight RPCs as [`Server::serve_with_shutdown`] does and waits up
    /// to the configured graceful shutdown timeout for their tasks.
    ///
    /// The TCP listener serves clients that cannot use UDP: `QMux` over TLS ([`crate::QMUX_ALPN`])
    /// always, HTTP/2 `POST` RPCs when HTTP is enabled, and `QMux` over WebSocket browser
    /// sessions when `WebTransport` is enabled. HTTP/2 and HTTP/1.1 also serve the HTTP fallback,
    /// when one is set. Both share the connection and request limits.
    pub async fn serve_with_tcp<S>(
        self,
        endpoint: impl Into<QuicEndpoint>,
        tcp: TcpFallback,
        shutdown: S,
    ) -> Result<()>
    where
        S: Future<Output = ()> + Send,
    {
        self.serve_sources(endpoint.into(), Some(tcp), shutdown)
            .await
    }

    #[allow(clippy::too_many_lines)]
    async fn serve_sources<S>(
        self,
        endpoint: QuicEndpoint,
        mut tcp: Option<TcpFallback>,
        shutdown: S,
    ) -> Result<()>
    where
        S: Future<Output = ()> + Send,
    {
        self.check_compression()?;
        let (endpoint, clients) = endpoint.into_parts();
        // HTTP/2 RPC and HTTP fallback responses advertise HTTP/3 on the endpoint's port, unless
        // the TCP fallback names another.
        let alt_svc = if self.options().serves_http2() {
            tcp.as_ref()
                .and_then(|tcp| tcp.alt_svc_port)
                .map(NonZeroU16::get)
                .or_else(|| endpoint.local_addr().ok().map(|addr| addr.port()))
                .and_then(|port| HeaderValue::try_from(format!("h3=\":{port}\"; ma=86400")).ok())
        } else {
            None
        };
        let connection_limit = self
            .options()
            .max_concurrent_connections()
            .map(|limit| Arc::new(Semaphore::new(limit)));
        let request_limit = self
            .options()
            .max_concurrent_requests()
            .map(|limit| Arc::new(Semaphore::new(limit)));
        let mut retry = RetryPolicy::new(self.options().address_validation(), Instant::now());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut connection_tasks = JoinSet::new();
        let shards = Shards::start(self.options().connection_threads())?;

        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                incoming = endpoint.accept() => {
                    let Some(incoming) = incoming else {
                        break;
                    };
                    let incoming = if !incoming.remote_address_validated()
                        && retry.should_retry(Instant::now())
                    {
                        match incoming.retry() {
                            Ok(()) => continue,
                            Err(error) => error.into_incoming(),
                        }
                    } else {
                        incoming
                    };

                    let Some(connection_permit) = try_acquire_permit(connection_limit.as_ref()) else {
                        incoming.refuse();
                        continue;
                    };

                    let server = self.clone();
                    let request_limit = request_limit.clone();
                    let shutdown = shutdown_rx.clone();
                    let clients = clients.clone();
                    // Accepting creates the connection's driver on the runtime that accepts it.
                    let shard = shards.pick();
                    let (shard_handle, shard_guard) = shard.unzip();
                    let mut shutdown = shutdown;
                    let connection_task = async move {
                        let _shard_guard = shard_guard;
                        let log = ConnectionLog::opened("quic", incoming.remote_address());
                        let early_data = server.options().early_data();
                        // A handshake abandoned at shutdown closes its connection when dropped.
                        let Some(Ok((connection, mut handshake))) =
                            unless_shutting_down(&mut shutdown, accept(incoming, early_data)).await
                        else {
                            return;
                        };
                        let protocol = negotiated_protocol(&connection);
                        // Only native calls run from early data. The client behind a trusted
                        // proxy is looked up once the handshake completes.
                        if let Some(gate) = handshake.as_mut()
                            && (protocol.as_deref() != Some(crate::ALPN) || clients.is_some())
                        {
                            if !matches!(
                                unless_shutting_down(&mut shutdown, gate.completed()).await,
                                Some(Ok(()))
                            ) {
                                return;
                            }
                            handshake = None;
                        }
                        let connection = ServerConnection::new(connection, clients);
                        let _connection_permit = connection_permit;
                        log.negotiated(connection.client_addr(), protocol.as_deref());
                        match protocol.as_deref() {
                            Some(crate::ALPN) => {
                                native::handle_connection(
                                    server,
                                    connection,
                                    request_limit,
                                    shutdown,
                                    handshake,
                                )
                                .await;
                            }
                            Some(crate::HTTP3_ALPN) if server.options().serves_http() =>
                            {
                                Box::pin(http3::handle_connection(
                                    server,
                                    connection,
                                    request_limit,
                                    shutdown,
                                ))
                                .await;
                            }
                            _ => connection.close(0_u32.into(), b"unsupported ALPN"),
                        }
                    };
                    match shard_handle {
                        Some(handle) => {
                            connection_tasks.spawn_on(connection_task, handle);
                        }
                        None => {
                            connection_tasks.spawn(connection_task);
                        }
                    }
                }
                accepted = accept_tcp(tcp.as_ref(), self.options().tcp_user_timeout()) => {
                    let (stream, peer, fallback) = match accepted {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            tracing::warn!(%error, "TCP accept failed");
                            tokio::time::sleep(ACCEPT_BACKOFF).await;
                            continue;
                        }
                    };
                    let Some(connection_permit) = try_acquire_permit(connection_limit.as_ref()) else {
                        continue;
                    };
                    let tls = fallback.tls.clone();
                    let connection = tcp::handle_connection(
                        self.clone(),
                        stream,
                        peer,
                        fallback.trusts(peer.ip()),
                        tls,
                        alt_svc.clone(),
                        request_limit.clone(),
                        shutdown_rx.clone(),
                    );
                    connection_tasks.spawn(async move {
                        let _connection_permit = connection_permit;
                        connection.await;
                    });
                }
                () = &mut shutdown => {
                    break;
                }
                result = connection_tasks.join_next(), if !connection_tasks.is_empty() => {
                    log_task_error(result, "connection task failed");
                }
            }
        }

        // Stop accepting TCP connections; the endpoint keeps refusing QUIC ones while draining.
        drop(tcp.take());
        tracing::debug!(
            target: CONNECTIONS_TARGET,
            connections = connection_tasks.len(),
            "shutting down; draining connections"
        );
        let _ = shutdown_tx.send(true);
        drain_connections(
            &mut connection_tasks,
            self.options().graceful_shutdown_timeout(),
            &endpoint,
        )
        .await;
        drop(shards);

        Ok(())
    }
}

/// Accepts the next TCP connection, with `user_timeout` as its `TCP_USER_TIMEOUT`, or never when
/// TCP is disabled.
async fn accept_tcp(
    tcp: Option<&TcpFallback>,
    user_timeout: Option<Duration>,
) -> std::io::Result<(TcpStream, SocketAddr, &TcpFallback)> {
    match tcp {
        Some(fallback) => tcp::accept(&fallback.listener, user_timeout)
            .await
            .map(|(stream, peer)| (stream, peer, fallback)),
        None => pending().await,
    }
}

/// Flow-control limits derived from a server's [`ServerOptions`], shared by QUIC and `QMux`.
#[derive(Debug, Eq, PartialEq)]
pub struct TransportLimits {
    pub(crate) stream_receive_window: u64,
    pub(crate) connection_receive_window: u64,
    max_concurrent_bidi_streams: Option<u64>,
}

/// Aligns the QUIC windows and stream limits with the server's `TrevRPC` limits.
pub fn transport_limits(options: &ServerOptions) -> TransportLimits {
    let stream_receive_window = frame_receive_window(options.max_frame_size());
    TransportLimits {
        stream_receive_window,
        connection_receive_window: server_connection_receive_window(options, stream_receive_window),
        max_concurrent_bidi_streams: options.max_concurrent_streams_per_connection().map(
            |max_streams| {
                stream_credit_limit(Some(max_streams))
                    .saturating_add(WEBTRANSPORT_CONNECT_STREAMS)
                    .min(MAX_STREAM_COUNT)
            },
        ),
    }
}

fn apply_transport_limits(config: &mut quinn::TransportConfig, options: &ServerOptions) {
    let limits = transport_limits(options);
    config.stream_receive_window(varint(limits.stream_receive_window));
    config.receive_window(varint(limits.connection_receive_window));
    config.datagram_receive_buffer_size(Some(crate::datagram::DATAGRAM_RECEIVE_BUFFER));
    if let Some(idle) = options.connection_idle_timeout() {
        // An idle timeout too large for QUIC leaves Quinn's default.
        if let Ok(timeout) = quinn::IdleTimeout::try_from(idle) {
            config.max_idle_timeout(Some(timeout));
            config.keep_alive_interval(idle.checked_div(2));
        }
    }
    if let Some(max_streams) = limits.max_concurrent_bidi_streams {
        config.max_concurrent_bidi_streams(varint(max_streams));
    }
    // Unidirectional streams carry the message streams of calls (native QUIC and `WebTransport`)
    // and HTTP/3's three control streams. The credit is Quinn's default, stated here because it
    // bounds how many streams a client can have open at once; the connection window bounds what
    // they can buffer.
    config.max_concurrent_uni_streams(crate::message_flow::INCOMING_STREAM_CREDIT.into());
}

/// Bounds the data a peer may have in flight across the streams of one connection: a frame on
/// every stream, at most [`MAX_CONNECTION_RECEIVE_WINDOW`] or the stream body limit when that is
/// smaller, and never less than one frame.
fn server_connection_receive_window(options: &ServerOptions, stream_receive_window: u64) -> u64 {
    let streams = options
        .max_concurrent_streams_per_connection()
        .map_or(1, saturating_usize_to_u64);
    let bound = options
        .max_stream_body_size()
        .map_or(MAX_CONNECTION_RECEIVE_WINDOW, |max_body_size| {
            MAX_CONNECTION_RECEIVE_WINDOW.min(saturating_usize_to_u64(max_body_size))
        });
    connection_receive_window(stream_receive_window, streams, bound)
}

/// Waits for `tasks` to finish, aborting them if `timeout` elapses first. Returns whether they all
/// finished in time.
pub async fn drain_tasks(tasks: &mut JoinSet<()>, timeout: Option<Duration>) -> bool {
    let drain = async {
        while let Some(result) = tasks.join_next().await {
            log_task_error(Some(result), "task failed while draining");
        }
    };
    let finished = if let Some(timeout) = timeout {
        tokio::time::timeout(timeout, drain).await.is_ok()
    } else {
        drain.await;
        true
    };
    if !finished {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
    finished
}

/// Accepts `incoming`. With `early_data`, the connection is returned as soon as the server has
/// read the client's `ClientHello`, so that it can serve calls from 0-RTT early data, with the gate
/// of its handshake; otherwise once the handshake completes.
async fn accept(
    incoming: quinn::Incoming,
    early_data: bool,
) -> std::result::Result<(quinn::Connection, Option<HandshakeGate>), quinn::ConnectionError> {
    if !early_data {
        return incoming.await.map(|connection| (connection, None));
    }
    let mut connecting = incoming.accept()?;
    // The application protocol is known once the whole ClientHello arrived, which may take more
    // than one packet.
    connecting.handshake_data().await?;
    match connecting.into_0rtt() {
        Ok((connection, handshake)) => {
            let gate = HandshakeGate::new(&connection, handshake);
            Ok((connection, Some(gate)))
        }
        Err(connecting) => connecting.await.map(|connection| (connection, None)),
    }
}

/// Drains a connection's stream tasks, calling `close` to end the connection if they overrun
/// `timeout`.
pub async fn drain_streams(
    stream_tasks: &mut JoinSet<()>,
    timeout: Option<Duration>,
    close: impl FnOnce(),
) {
    if !drain_tasks(stream_tasks, timeout).await {
        close();
    }
}

/// Drains connection tasks, refusing new connections meanwhile, then closes the endpoint.
async fn drain_connections(
    connection_tasks: &mut JoinSet<()>,
    timeout: Option<Duration>,
    endpoint: &quinn::Endpoint,
) {
    let refuse_new_connections = async {
        while let Some(incoming) = endpoint.accept().await {
            incoming.refuse();
        }
        pending::<bool>().await
    };
    let finished = tokio::select! {
        finished = drain_tasks(connection_tasks, timeout) => finished,
        never = refuse_new_connections => never,
    };
    if finished {
        tracing::debug!(target: CONNECTIONS_TARGET, "connections drained");
        endpoint.close(0_u32.into(), b"server shutdown complete");
    } else {
        tracing::warn!("graceful shutdown timed out; closed the connections still open");
        endpoint.close(0_u32.into(), b"server graceful shutdown timed out");
    }
}

/// The `tracing` target of connection lifecycle events. No module path starts with it, so a
/// subscriber can enable it alone, without the per-RPC events of `trevrpc::server`.
const CONNECTIONS_TARGET: &str = "trevrpc::connections";

/// Logs at DEBUG when a connection opens, what it negotiates, and when its task ends, however it
/// ends, so that a connection that holds up a shutdown shows in the log as one that never closed.
pub struct ConnectionLog {
    transport: &'static str,
    peer: SocketAddr,
}

impl ConnectionLog {
    pub fn opened(transport: &'static str, peer: SocketAddr) -> Self {
        tracing::debug!(target: CONNECTIONS_TARGET, transport, %peer, "connection opened");
        Self { transport, peer }
    }

    /// Logs the application protocol of the handshake, and the client a proxy named, if any.
    pub fn negotiated(&self, remote_addr: SocketAddr, alpn: Option<&[u8]>) {
        tracing::debug!(
            target: CONNECTIONS_TARGET,
            transport = self.transport,
            peer = %self.peer,
            %remote_addr,
            alpn = ?String::from_utf8_lossy(alpn.unwrap_or_default()),
            "connection negotiated"
        );
    }
}

impl Drop for ConnectionLog {
    fn drop(&mut self) {
        tracing::debug!(
            target: CONNECTIONS_TARGET,
            transport = self.transport,
            peer = %self.peer,
            "connection closed"
        );
    }
}

/// Runs `future` until it completes or the server begins shutting down, whichever comes first,
/// and returns `None` on shutdown, including one that began before the call.
///
/// For the waits before a connection or stream carries an RPC, such as handshakes and the initial
/// request frame: they have nothing to drain, so they must not hold a shutdown until they time out.
pub async fn unless_shutting_down<F: IntoFuture>(
    shutdown: &mut watch::Receiver<bool>,
    future: F,
) -> Option<F::Output> {
    tokio::select! {
        biased;
        output = future => Some(output),
        // A dropped sender means the server is gone, as after a shutdown.
        _ = shutdown.wait_for(|&shutting_down| shutting_down) => None,
    }
}

pub fn log_task_error(result: Option<std::result::Result<(), JoinError>>, message: &'static str) {
    if let Some(Err(error)) = result {
        tracing::warn!(%error, "{message}");
    }
}

#[cfg(test)]
mod tests {
    use crate::server::ServerOptions;

    use super::{TransportLimits, stream_credit_limit, transport_limits};

    #[test]
    fn stream_credit_covers_streams_whose_credit_is_still_returning() {
        assert_eq!(stream_credit_limit(Some(10)), 40);
        assert_eq!(stream_credit_limit(Some(usize::MAX)), 1 << 60);
        assert_eq!(stream_credit_limit(None), 1 << 60);
    }

    #[test]
    fn transport_limits_align_with_trevrpc_limits() {
        let options = ServerOptions::new()
            .with_max_frame_size(1024)
            .with_max_stream_body_size(Some(4096))
            .with_max_concurrent_streams_per_connection(Some(10));

        assert_eq!(
            transport_limits(&options),
            TransportLimits {
                stream_receive_window: 1040,
                connection_receive_window: 4096,
                max_concurrent_bidi_streams: Some(41),
            }
        );
    }

    #[test]
    fn connection_window_stays_bounded_without_a_stream_body_limit() {
        let small = ServerOptions::new()
            .with_max_frame_size(1024)
            .with_max_concurrent_streams_per_connection(Some(10));
        assert_eq!(
            transport_limits(&small).connection_receive_window,
            10 * 1040
        );

        let defaults = transport_limits(&ServerOptions::new());
        assert_eq!(defaults.connection_receive_window, 16 * 1024 * 1024);
    }

    #[test]
    fn transport_limit_calculation_saturates() {
        let options = ServerOptions::new()
            .with_max_frame_size(usize::MAX)
            .with_max_stream_body_size(None)
            .with_max_concurrent_streams_per_connection(Some(usize::MAX));

        let limits = transport_limits(&options);

        assert_eq!(limits.stream_receive_window, u64::MAX);
        assert_eq!(limits.connection_receive_window, u64::MAX);
        assert_eq!(limits.max_concurrent_bidi_streams, Some(1 << 60));
    }
}
