use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{broadcast, watch};

use super::pool::{
    DEFAULT_BYTE_RATE, DEFAULT_CALL_RATE, DEFAULT_CROWDED_DIAL_WAIT, DEFAULT_IDLE_TIMEOUT,
    default_max_connections,
};
use super::race::{
    DEFAULT_FALLBACK_DELAY, DEFAULT_REPROBE_INTERVAL, Dialer, GenerationTransport, TcpDialer,
    TransportPolicy,
};
use super::resolve::{Route, Target};
use super::{CallInfo, RpcTransport, StreamingRpcTransport};
use crate::compression::{Compression, CompressionConfig, DEFAULT_CLIENT_MEMORY, StreamBudget};
use crate::connection_metadata::ConnectionMetadataSource;
use crate::sync::MutexExt as _;
use bytes::Bytes;

use crate::{
    BoxStream, ConnectionStats, Error, Metadata, ResponseEnvelope, ResponseFrame, Result,
    RpcRequest, Status, TransportKind,
};

const EVENT_CAPACITY: usize = 32;
const CLOSE_REASON: &[u8] = b"channel closed";

static NEXT_BACKOFF_SEED: AtomicU64 = AtomicU64::new(0x6a09_e667_f3bc_c909);

/// Supplies the delay before a channel makes a reconnect attempt.
///
/// Attempts start at one for the first redial after a connection is lost. Implementations must
/// return promptly and must not block.
pub trait ReconnectBackoff: Send + Sync + 'static {
    fn delay(&self, attempt: u32) -> Duration;
}

/// Bounded exponential reconnect backoff with deterministic per-attempt jitter.
#[derive(Clone, Debug)]
pub struct ExponentialBackoff {
    initial_delay: Duration,
    max_delay: Duration,
    jitter_ratio: f64,
    seed: u64,
}

impl ExponentialBackoff {
    /// Creates a backoff capped at `max_delay`.
    #[must_use]
    pub fn new(initial_delay: Duration, max_delay: Duration) -> Self {
        Self {
            initial_delay,
            max_delay: max_delay.max(initial_delay),
            jitter_ratio: 0.2,
            seed: NEXT_BACKOFF_SEED.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Sets the maximum proportional jitter in either direction.
    #[must_use]
    pub const fn with_jitter_ratio(mut self, jitter_ratio: f64) -> Self {
        self.jitter_ratio = if jitter_ratio.is_nan() {
            0.0
        } else {
            jitter_ratio.clamp(0.0, 1.0)
        };
        self
    }

    /// Sets the deterministic jitter seed, primarily for reproducible tests.
    #[must_use]
    pub const fn with_seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    fn base_delay(&self, attempt: u32) -> Duration {
        let exponent = attempt.saturating_sub(1).min(31);
        self.initial_delay
            .saturating_mul(1_u32 << exponent)
            .min(self.max_delay)
    }
}

impl Default for ExponentialBackoff {
    fn default() -> Self {
        Self::new(Duration::from_millis(100), Duration::from_secs(30))
    }
}

impl ReconnectBackoff for ExponentialBackoff {
    fn delay(&self, attempt: u32) -> Duration {
        let base = self.base_delay(attempt);
        if base.is_zero() || self.jitter_ratio == 0.0 {
            return base;
        }

        let random = splitmix64(self.seed ^ u64::from(attempt));
        // The top 32 bits give the jitter far finer resolution than a retry delay needs.
        let [a, b, c, d, ..] = random.to_be_bytes();
        let unit = f64::from(u32::from_be_bytes([a, b, c, d])) / f64::from(u32::MAX);
        let jitter = unit.mul_add(2.0, -1.0) * self.jitter_ratio;
        let delay = if jitter.is_sign_negative() {
            base.saturating_sub(base.mul_f64(-jitter))
        } else {
            base.saturating_add(base.mul_f64(jitter))
        };
        delay.min(self.max_delay)
    }
}

const fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// Configuration shared by every connection generation of a [`Channel`].
#[derive(Clone)]
pub struct ChannelConfig {
    max_frame_size: usize,
    reconnect_backoff: Arc<dyn ReconnectBackoff>,
    policy: TransportPolicy,
    tcp_tls: Option<quinn::rustls::ClientConfig>,
    tcp_addr: Option<SocketAddr>,
    fallback_delay: Duration,
    reprobe_interval: Duration,
    connect_timeout: Option<Duration>,
    compression: Compression,
    stream_compression_memory: usize,
    field_compression: bool,
    connection_metadata: Metadata,
    max_quic_connections: usize,
    min_quic_connections: usize,
    quic_idle_timeout: Duration,
    quic_call_rate: u64,
    quic_byte_rate: u64,
    quic_crowded_dial_wait: Duration,
    tcp_user_timeout: Option<Duration>,
    early_data: bool,
}

impl ChannelConfig {
    /// Creates the default channel configuration.
    #[must_use]
    pub fn new() -> Self {
        Self {
            max_frame_size: crate::framing::DEFAULT_MAX_FRAME_SIZE,
            reconnect_backoff: Arc::new(ExponentialBackoff::default()),
            policy: TransportPolicy::Auto,
            tcp_tls: None,
            tcp_addr: None,
            fallback_delay: DEFAULT_FALLBACK_DELAY,
            reprobe_interval: DEFAULT_REPROBE_INTERVAL,
            connect_timeout: None,
            compression: Compression::new(),
            stream_compression_memory: DEFAULT_CLIENT_MEMORY,
            field_compression: true,
            connection_metadata: Metadata::new(),
            max_quic_connections: default_max_connections(),
            min_quic_connections: 1,
            quic_idle_timeout: DEFAULT_IDLE_TIMEOUT,
            quic_call_rate: DEFAULT_CALL_RATE,
            quic_byte_rate: DEFAULT_BYTE_RATE,
            quic_crowded_dial_wait: DEFAULT_CROWDED_DIAL_WAIT,
            tcp_user_timeout: Some(crate::tcp::DEFAULT_CLIENT_USER_TIMEOUT),
            early_data: false,
        }
    }

    /// Lets QUIC connections that resume a session send calls as 0-RTT early data, a round
    /// trip before the handshake completes, when the server accepts it
    /// ([`ServerOptions::with_early_data`](crate::server::ServerOptions::with_early_data)); off by
    /// default. [`ChannelConfig::quic_config`] then enables early data in the TLS configuration.
    /// Anyone on the path can replay early data, so only calls marked
    /// [`Call::early_data`](super::Call::early_data) go early, as generated clients mark the
    /// methods with the `early_data` method option, and only unary and server-streaming ones
    /// without datagram messages, message streams or priority updates; the others wait for the
    /// handshake. A resumed connection counts as ready once it can send early, and a call sent
    /// early whose server rejects 0-RTT is sent again once the handshake completes: the server
    /// never saw it.
    /// Early data is not forward secret, and that includes connection metadata. `QMux` over TLS
    /// never sends early data.
    #[must_use]
    pub const fn with_early_data(mut self, early_data: bool) -> Self {
        self.early_data = early_data;
        self
    }

    /// Lets messages travel compressed with the dictionaries of `compression`; see
    /// [`Compression`]. Each connection negotiates them afresh. Connecting fails when they are
    /// invalid.
    #[must_use]
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Sets how much memory the zstd contexts of stream compression ([`crate::CompressStream`])
    /// may hold at once across the channel's calls, in bytes. Calls that would exceed it fall
    /// back to per-message compression. The default is 64 MiB; zero disables stream compression.
    #[must_use]
    pub const fn with_stream_compression_memory(mut self, bytes: usize) -> Self {
        self.stream_compression_memory = bytes;
        self
    }

    /// Sets metadata that joins every call's own, such as a bearer token. Each connection sends
    /// it once, in the first calls until the server confirms it, instead of in every REQUEST; a
    /// call's own value wins for a key both have. Connecting fails when it is invalid. See
    /// [`Channel::set_connection_metadata`] to change it.
    #[must_use]
    pub fn with_connection_metadata(mut self, metadata: Metadata) -> Self {
        self.connection_metadata = metadata;
        self
    }

    /// Returns how much memory stream compression may hold, in bytes.
    #[must_use]
    pub const fn stream_compression_memory(&self) -> usize {
        self.stream_compression_memory
    }

    /// Sets whether stream compression ([`crate::CompressStream`]) may also encode messages
    /// field by field against the call's earlier ones (`FIELD_MESSAGE`), with servers that take
    /// it. On by default; off, the channel stream-compresses with zstd alone, as clients without
    /// field compression do.
    #[must_use]
    pub const fn with_field_compression(mut self, enabled: bool) -> Self {
        self.field_compression = enabled;
        self
    }

    /// Returns whether stream compression may also encode messages field by field.
    #[must_use]
    pub const fn field_compression(&self) -> bool {
        self.field_compression
    }

    /// Sets the most QUIC connections the channel spreads its calls over, which keeps calls on many
    /// threads from waiting on each other inside Quinn and lets large messages use more than one
    /// core. The channel starts with one. While it starts calls faster than
    /// [`Self::with_quic_connection_call_rate`] or moves bytes faster than
    /// [`Self::with_quic_connection_byte_rate`], it places each call on the connection with the
    /// fewest in flight, and dials another when every connection carries one of those rates. It
    /// does the same while streaming calls crowd its connections: while they could each make a
    /// round trip faster than the call rate allows, at the connection's round trip time, as a few
    /// do over loopback but even 64 over a 20 ms round trip do not. A call stays on the connection
    /// it started on, so a streaming call that finds every connection crowded waits for the one the
    /// channel dials, up to [`Self::with_quic_crowded_dial_wait`]. The default is half the available parallelism, from one to
    /// four; one disables it. `QMux` over TLS always uses one connection.
    #[must_use]
    pub const fn with_max_quic_connections(mut self, connections: usize) -> Self {
        self.max_quic_connections = if connections == 0 { 1 } else { connections };
        self
    }

    /// Returns the most QUIC connections the channel spreads its calls over.
    #[must_use]
    pub const fn max_quic_connections(&self) -> usize {
        self.max_quic_connections
    }

    /// Sets how many QUIC connections the channel keeps open and spreads every call over from the
    /// start, for clients whose many busy streams the channel would not count as crowding one, such
    /// as streams on a slow link that still need more than one connection's share of it (see
    /// [`Self::with_max_quic_connections`]). The default is one.
    ///
    /// With more than one, the channel dials them all in parallel when it connects, is ready once
    /// they are up (a failed extra one does not hold it up), places each call on the one with the
    /// fewest in flight, never closes them for being idle, and dials again when one is lost. It
    /// still grows beyond them, up to the maximum, as the call and byte rates and crowding streams
    /// ask. Every connection has its own congestion controller, so over a slow or lossy link they
    /// take a larger share than one would. `QMux` over TLS always uses one connection.
    #[must_use]
    pub const fn with_min_quic_connections(mut self, connections: usize) -> Self {
        self.min_quic_connections = if connections == 0 { 1 } else { connections };
        self
    }

    /// Returns how many QUIC connections the channel keeps open from the start.
    #[must_use]
    pub const fn min_quic_connections(&self) -> usize {
        self.min_quic_connections
    }

    /// Sets how many calls per second, per connection, the channel spreads its QUIC calls and dials
    /// more connections at (see [`Self::with_max_quic_connections`]). Below it, every call goes to
    /// the first connection, so a slow link with many calls waiting keeps one connection. The
    /// default is 5,000.
    #[must_use]
    pub const fn with_quic_connection_call_rate(mut self, calls_per_second: u64) -> Self {
        self.quic_call_rate = calls_per_second;
        self
    }

    /// Sets how many bytes per second, per connection, the channel spreads its QUIC calls and
    /// dials more connections at, counting what its connections send and receive (see
    /// [`Self::with_max_quic_connections`]). The default is 100 MB/s, eight times what a 100 Mbit/s
    /// link carries.
    #[must_use]
    pub const fn with_quic_connection_byte_rate(mut self, bytes_per_second: u64) -> Self {
        self.quic_byte_rate = bytes_per_second;
        self
    }

    /// Sets how long a streaming call that finds every QUIC connection crowded waits for the
    /// connection the channel dials before it joins the least crowded one (see
    /// [`Self::with_max_quic_connections`]). Only a short round trip crowds a connection, where a
    /// handshake takes a few milliseconds, so the default is 100 ms; zero never waits.
    #[must_use]
    pub const fn with_quic_crowded_dial_wait(mut self, wait: Duration) -> Self {
        self.quic_crowded_dial_wait = wait;
        self
    }

    /// Sets how long a QUIC connection the channel added (see
    /// [`Self::with_max_quic_connections`]) may go unused before it closes. The default is 30
    /// seconds; the generation's own connection never closes for being idle.
    #[must_use]
    pub const fn with_quic_connection_idle_timeout(mut self, timeout: Duration) -> Self {
        self.quic_idle_timeout = timeout;
        self
    }

    /// Enables `QMux` over TLS to the server's TCP listener, the fallback for networks that block
    /// UDP. `tls` verifies the server; its ALPN list is replaced with [`crate::QMUX_ALPN`]. The
    /// TCP address defaults to the channel's remote address, or to the addresses its host name
    /// resolves to (see [`Channel::builder`]).
    #[must_use]
    pub fn with_tcp_fallback(mut self, tls: quinn::rustls::ClientConfig) -> Self {
        self.tcp_tls = Some(tls);
        self
    }

    /// Sets how long data sent on the `QMux` over TLS connection may stay unacknowledged before
    /// the kernel drops it (`TCP_USER_TIMEOUT`, on Linux and Android; elsewhere it is not set), so
    /// that a server that vanishes is noticed: `QMux` restarts its idle timeout on every record
    /// sent, keep-alives included. The default is 30 seconds, the server's default connection idle
    /// timeout; `None` leaves it to the kernel.
    #[must_use]
    pub const fn with_tcp_user_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.tcp_user_timeout = timeout;
        self
    }

    /// Sets the address of the server's TCP listener when it differs from the remote address.
    #[must_use]
    pub const fn with_tcp_addr(mut self, addr: SocketAddr) -> Self {
        self.tcp_addr = Some(addr);
        self
    }

    /// Selects which transports the channel connects with. The default is
    /// [`TransportPolicy::Auto`].
    #[must_use]
    pub const fn with_transport_policy(mut self, policy: TransportPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Sets how long QUIC may take to connect before `QMux` over TLS is tried in parallel. The
    /// default is 300 milliseconds.
    #[must_use]
    pub const fn with_fallback_delay(mut self, delay: Duration) -> Self {
        self.fallback_delay = delay;
        self
    }

    /// Sets how long reconnects keep using `QMux` over TLS after it won a race, before QUIC is
    /// tried again. The default is five minutes.
    #[must_use]
    pub const fn with_reprobe_interval(mut self, interval: Duration) -> Self {
        self.reprobe_interval = interval;
        self
    }

    /// Bounds how long each connection attempt may take, the initial connect and every reconnect,
    /// after which it fails with `Unavailable`. It covers resolving the host name and every
    /// transport and address tried. The default is no bound beyond the transports' own: QUIC
    /// gives up when its idle timeout passes, and `QMux` over TLS after 10 seconds.
    #[must_use]
    pub const fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Sets the maximum `TrevRPC` frame size for every connection generation.
    #[must_use]
    pub const fn with_max_frame_size(mut self, max_frame_size: usize) -> Self {
        self.max_frame_size = max_frame_size;
        self
    }

    /// Replaces the bounded exponential reconnect backoff.
    #[must_use]
    pub fn with_reconnect_backoff(mut self, reconnect_backoff: impl ReconnectBackoff) -> Self {
        self.reconnect_backoff = Arc::new(reconnect_backoff);
        self
    }
}

impl ChannelConfig {
    /// Builds the Quinn client configuration for an endpoint used by a [`Channel`].
    ///
    /// The configuration advertises [`crate::ALPN`] and sizes the QUIC receive windows for this
    /// configuration's maximum frame size: one frame per stream, and 64 frames per connection, up
    /// to 16 MiB but never less than one frame, so that a stream that fills its window does not
    /// hold back the other calls on the connection. Native clients never accept peer-initiated
    /// bidirectional streams, so that limit is zero; the server may open unidirectional streams,
    /// which carry the response message streams of the calls that use
    /// [`Delivery::Droppable`](crate::Delivery::Droppable) or
    /// [`Delivery::Unreliable`](crate::Delivery::Unreliable) responses, up to 100 at once.
    ///
    /// The configuration also bounds the datagrams the transport buffers for the connection's
    /// datagram reader, which datagram messages of methods with [`crate::Delivery::Unreliable`] messages bypass flow
    /// control for: 128 KiB, after which the oldest datagrams are dropped.
    pub fn quic_config(&self, mut tls: quinn::rustls::ClientConfig) -> Result<quinn::ClientConfig> {
        tls.alpn_protocols = vec![crate::ALPN.to_vec()];
        tls.enable_early_data = self.early_data;
        let crypto =
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).map_err(Error::transport)?;
        let mut config = quinn::ClientConfig::new(Arc::new(crypto));
        let mut transport = quinn::TransportConfig::default();
        transport.congestion_controller_factory(crate::congestion::factory());
        let (stream_window, connection_window) =
            crate::quic::client_receive_windows(self.max_frame_size);
        transport.stream_receive_window(crate::quic::varint(stream_window));
        transport.receive_window(crate::quic::varint(connection_window));
        transport.datagram_receive_buffer_size(Some(crate::datagram::DATAGRAM_RECEIVE_BUFFER));
        transport.max_concurrent_bidi_streams(0_u8.into());
        transport.max_concurrent_uni_streams(crate::message_flow::INCOMING_STREAM_CREDIT.into());
        config.transport_config(Arc::new(transport));
        Ok(config)
    }

    /// Enables `QMux` over TLS with `tls` unless it is enabled already.
    pub(crate) fn with_default_tcp_fallback(mut self, tls: quinn::rustls::ClientConfig) -> Self {
        self.tcp_tls.get_or_insert(tls);
        self
    }
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// High-level lifecycle phase of a channel.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChannelPhase {
    Ready,
    Reconnecting,
    Closed,
}

/// Latest observable channel lifecycle state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChannelState {
    phase: ChannelPhase,
    generation: u64,
    reconnect_attempt: Option<u32>,
}

impl ChannelState {
    /// Returns the current lifecycle phase.
    #[must_use]
    pub const fn phase(self) -> ChannelPhase {
        self.phase
    }

    /// Returns the most recently established connection generation.
    #[must_use]
    pub const fn generation(self) -> u64 {
        self.generation
    }

    /// Returns the pending reconnect attempt number while reconnecting.
    #[must_use]
    pub const fn reconnect_attempt(self) -> Option<u32> {
        self.reconnect_attempt
    }

    /// Returns whether calls can currently snapshot a connection.
    #[must_use]
    pub const fn is_ready(self) -> bool {
        matches!(self.phase, ChannelPhase::Ready)
    }
}

/// Metrics-friendly channel lifecycle event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChannelEvent {
    ConnectionLost {
        generation: u64,
    },
    ReconnectAttempt {
        generation: u64,
        attempt: u32,
    },
    ReconnectFailed {
        generation: u64,
        attempt: u32,
    },
    Ready {
        generation: u64,
        /// [`TransportKind::Quic`] or [`TransportKind::Qmux`].
        transport: TransportKind,
    },
    Closed {
        generation: u64,
    },
}

/// A reconnecting native channel for generated clients: QUIC, with `QMux` over TLS as the
/// optional fallback when UDP is blocked (see [`ChannelConfig::with_tcp_fallback`]).
///
/// Each RPC snapshots exactly one established connection generation. RPCs are never retried or
/// replayed. Calls started before connection loss receive the stream or connection error, while
/// calls made during reconnection fail immediately with `Unavailable`.
///
/// The channel retains one Quinn endpoint for every redial, preserving the rustls TLS
/// session-resumption cache. It awaits a complete handshake before becoming ready, unless
/// [`ChannelConfig::with_early_data`] lets a resumed connection send the calls of methods that
/// take it as 0-RTT early data; a call that went early and that the server rejected, and so
/// never saw, is sent again on the same connection.
#[derive(Clone)]
pub struct Channel {
    inner: Arc<Inner>,
}

struct Inner {
    dialer: Dialer,
    shared: Arc<Shared>,
    shutdown: watch::Sender<bool>,
}

struct Shared {
    slot: Mutex<Slot>,
    state_tx: watch::Sender<ChannelState>,
    event_tx: broadcast::Sender<ChannelEvent>,
}

struct Slot {
    state: ChannelState,
    transport: Option<GenerationTransport>,
}

impl Channel {
    /// Establishes an initial connection and starts its reconnect supervisor.
    ///
    /// Build the endpoint's client configuration with [`ChannelConfig::quic_config`]. The returned
    /// future covers the complete initial handshake and may be bounded or cancelled with the
    /// caller's normal future, task, or request-context deadline semantics.
    pub async fn connect(
        endpoint: quinn::Endpoint,
        remote_addr: SocketAddr,
        server_name: impl Into<String>,
    ) -> Result<Self> {
        Self::connect_with_config(endpoint, remote_addr, server_name, ChannelConfig::new()).await
    }

    /// Establishes an initial connection with explicit channel configuration.
    pub async fn connect_with_config(
        endpoint: quinn::Endpoint,
        remote_addr: SocketAddr,
        server_name: impl Into<String>,
        config: ChannelConfig,
    ) -> Result<Self> {
        let route = Route {
            addr: remote_addr,
            endpoint: Some(endpoint.clone()),
        };
        let target = Target::Addr {
            endpoint,
            addr: remote_addr,
        };
        Self::connect_to(target, route, server_name.into(), config).await
    }

    /// Establishes an initial connection to `target`. `route` stands for the channel's connection
    /// until it has one.
    pub(crate) async fn connect_to(
        target: Target,
        route: Route,
        server_name: String,
        config: ChannelConfig,
    ) -> Result<Self> {
        let dialer = Dialer {
            target,
            route: Arc::new(Mutex::new(route)),
            server_name,
            compression: Some(CompressionConfig::new(&config.compression)?),
            stream_budget: StreamBudget::new(
                config.stream_compression_memory,
                config.field_compression,
            ),
            connection_metadata: ConnectionMetadataSource::new(config.connection_metadata.clone())?,
            max_frame_size: config.max_frame_size,
            policy: config.policy,
            tcp: config.tcp_tls.clone().map(|tls| TcpDialer {
                addr: config.tcp_addr,
                tls,
                user_timeout: config.tcp_user_timeout,
            }),
            fallback_delay: config.fallback_delay,
            reprobe_interval: config.reprobe_interval,
            connect_timeout: config.connect_timeout,
            max_quic_connections: config.max_quic_connections.max(config.min_quic_connections),
            min_quic_connections: config.min_quic_connections,
            quic_idle_timeout: config.quic_idle_timeout,
            quic_call_rate: config.quic_call_rate,
            quic_byte_rate: config.quic_byte_rate,
            quic_crowded_dial_wait: config.quic_crowded_dial_wait,
            quic_failed_at: Arc::default(),
            early_data: config.early_data,
        };
        let transport = dialer.dial().await?;
        let initial_state = ChannelState {
            phase: ChannelPhase::Ready,
            generation: 1,
            reconnect_attempt: None,
        };
        let (state_tx, _) = watch::channel(initial_state);
        let (event_tx, _) = broadcast::channel(EVENT_CAPACITY);
        let shared = Arc::new(Shared {
            slot: Mutex::new(Slot {
                state: initial_state,
                transport: Some(transport.clone()),
            }),
            state_tx,
            event_tx,
        });
        let (shutdown, shutdown_rx) = watch::channel(false);

        tokio::spawn(supervise(
            dialer.clone(),
            config,
            Arc::clone(&shared),
            shutdown_rx,
            transport,
        ));

        Ok(Self {
            inner: Arc::new(Inner {
                dialer,
                shared,
                shutdown,
            }),
        })
    }

    /// Replaces the connection metadata (see [`ChannelConfig::with_connection_metadata`]) for the
    /// calls that start from now on; empty metadata removes it. Calls in flight keep the set they
    /// started with, replays included.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` when `metadata` is invalid, which leaves the connection metadata as it
    /// was.
    pub fn set_connection_metadata(&self, metadata: Metadata) -> Result<()> {
        self.inner.dialer.connection_metadata.set(metadata)
    }

    /// Returns the latest lifecycle state.
    #[must_use]
    pub fn state(&self) -> ChannelState {
        self.inner.shared.state()
    }

    /// Returns the transport of the current connection, or `None` while not ready. A channel
    /// connects over [`TransportKind::Quic`] or, as the TCP fallback, [`TransportKind::Qmux`];
    /// the other kinds are for servers (see [`crate::server::RequestContext::transport`]).
    #[must_use]
    pub fn transport(&self) -> Option<TransportKind> {
        self.snapshot().ok().map(|transport| transport.kind())
    }

    /// Returns a snapshot of the stats of the current connection, read when it is called: its
    /// round-trip time, congestion window and loss, as the client sees them; see
    /// [`ConnectionStats`]. Like
    /// [`RequestContext::connection_stats`](crate::server::RequestContext::connection_stats), it
    /// reads a few counters, or makes one `getsockopt` call over `QMux`, so it is cheap enough to
    /// call for every message.
    ///
    /// Over QUIC it reads the generation's own connection. With
    /// [`ChannelConfig::with_max_quic_connections`] above 1, calls may also run on the others of
    /// [`Self::quic_connections`], whose [`quinn::Connection::stats`] tell about each. While the
    /// channel is not ready, every field, the transport included, is `None`.
    #[must_use]
    pub fn connection_stats(&self) -> ConnectionStats {
        self.snapshot()
            .map(|transport| transport.connection_stats())
            .unwrap_or_default()
    }

    /// Returns the current generation's QUIC connection, or `None` while not ready or when the
    /// channel is connected over `QMux`.
    ///
    /// It is for diagnostics, such as [`quinn::Connection::stats`]. Calls may also run on the
    /// other connections of [`Self::quic_connections`]. Closing it ends the channel's generation
    /// like any lost connection.
    #[must_use]
    pub fn quic_connection(&self) -> Option<quinn::Connection> {
        match self.snapshot().ok()? {
            GenerationTransport::Quic(pool) => Some(pool.primary().clone()),
            GenerationTransport::Qmux(_) => None,
        }
    }

    /// Returns every QUIC connection the channel currently spreads its calls over, the
    /// generation's own first (see [`ChannelConfig::with_max_quic_connections`]), or none while
    /// not ready or when connected over `QMux`. It is for diagnostics.
    #[must_use]
    pub fn quic_connections(&self) -> Vec<quinn::Connection> {
        match self.snapshot() {
            Ok(GenerationTransport::Quic(pool)) => pool.connections(),
            _ => Vec::new(),
        }
    }

    /// Returns whether a connection can currently be snapshotted for a new RPC.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.state().is_ready()
    }

    /// Waits for this client to become ready and returns the established generation.
    pub async fn wait_until_ready(&self) -> Result<u64> {
        let mut states = self.subscribe_state();
        loop {
            let state = *states.borrow_and_update();
            match state.phase {
                ChannelPhase::Ready => return Ok(state.generation),
                ChannelPhase::Closed => {
                    return Err(unavailable("channel is closed"));
                }
                ChannelPhase::Reconnecting => {}
            }
            states
                .changed()
                .await
                .map_err(|_| unavailable("channel lifecycle observation stopped"))?;
        }
    }

    /// Observes the latest state. The initial value is the state at subscription time.
    #[must_use]
    pub fn subscribe_state(&self) -> watch::Receiver<ChannelState> {
        self.inner.shared.state_tx.subscribe()
    }

    /// Observes lifecycle transitions suitable for counters and structured telemetry.
    ///
    /// A lagging receiver reports [`broadcast::error::RecvError::Lagged`]; callers should use
    /// [`Self::state`] to resynchronize.
    #[must_use]
    pub fn subscribe_events(&self) -> broadcast::Receiver<ChannelEvent> {
        self.inner.shared.event_tx.subscribe()
    }

    /// Stops reconnecting and closes this channel's current connection.
    pub fn close(&self) {
        let (closed, transport) = self.inner.shared.close();
        if closed {
            let _ = self.inner.shutdown.send(true);
            if let Some(transport) = transport {
                transport.close(CLOSE_REASON);
            }
        }
    }

    /// Waits until the channel's Quinn endpoints have no connections left, for example after
    /// [`Self::close`], so the server learns of the close before the process exits. An endpoint
    /// given to [`Self::connect_with_config`] may also carry other connections, which this waits
    /// for too.
    pub async fn wait_idle(&self) {
        self.inner.dialer.target.wait_idle().await;
    }

    /// Returns the address of the channel's current or most recent connection: the remote address
    /// it was given, the TCP address of a `QMux` over TLS connection, or the address its host name
    /// resolved to that answered (see [`Channel::builder`]).
    #[must_use]
    pub fn remote_addr(&self) -> SocketAddr {
        self.inner.dialer.route.lock_unpoisoned().addr
    }

    /// Returns the local address of the channel's Quinn endpoint: for a channel that resolves a
    /// host name, the endpoint of its most recent QUIC connection.
    ///
    /// # Errors
    ///
    /// `NotConnected` when a channel that resolves a host name has only connected over `QMux`.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.endpoint()?.local_addr()
    }

    /// Switches the UDP socket used by the channel's Quinn endpoint, for example after a network
    /// change: for a channel that resolves a host name, the endpoint of its most recent QUIC
    /// connection.
    ///
    /// Rebinding is endpoint-wide and does not itself change the channel generation.
    ///
    /// # Errors
    ///
    /// `NotConnected` when a channel that resolves a host name has only connected over `QMux`.
    pub fn rebind(&self, socket: UdpSocket) -> std::io::Result<()> {
        self.endpoint()?.rebind(socket)
    }

    fn endpoint(&self) -> std::io::Result<quinn::Endpoint> {
        self.inner
            .dialer
            .route
            .lock_unpoisoned()
            .endpoint
            .clone()
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::NotConnected,
                    "the channel has no QUIC connection",
                )
            })
    }

    fn snapshot(&self) -> Result<GenerationTransport> {
        self.inner.shared.snapshot()
    }
}

#[crate::async_trait]
impl RpcTransport for Channel {
    async fn call(&self, request: RpcRequest, body: Vec<u8>) -> Result<ResponseEnvelope<Bytes>> {
        self.snapshot()?.call(request, body).await
    }

    async fn call_with_info(
        &self,
        request: RpcRequest,
        body: Vec<u8>,
        info: CallInfo,
    ) -> Result<ResponseEnvelope<Bytes>> {
        self.snapshot()?.call_with_info(request, body, info).await
    }
}

#[crate::async_trait]
impl StreamingRpcTransport for Channel {
    async fn streaming_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.snapshot()?.streaming_call(request, request_body).await
    }

    async fn streaming_call_with_info(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.snapshot()?
            .streaming_call_with_info(request, request_body, info)
            .await
    }
}

impl Shared {
    fn state(&self) -> ChannelState {
        self.slot.lock_unpoisoned().state
    }

    fn snapshot(&self) -> Result<GenerationTransport> {
        let slot = self.slot.lock_unpoisoned();
        match slot.state.phase {
            ChannelPhase::Ready => slot
                .transport
                .clone()
                .ok_or_else(|| unavailable("channel has no ready connection")),
            ChannelPhase::Reconnecting => Err(unavailable("channel is reconnecting")),
            ChannelPhase::Closed => Err(unavailable("channel is closed")),
        }
    }

    fn begin_reconnect(&self) -> Option<u64> {
        let state = {
            let mut slot = self.slot.lock_unpoisoned();
            if matches!(slot.state.phase, ChannelPhase::Closed) {
                return None;
            }
            slot.transport = None;
            slot.state.phase = ChannelPhase::Reconnecting;
            slot.state.reconnect_attempt = Some(1);
            slot.state
        };
        self.state_tx.send_replace(state);
        let _ = self.event_tx.send(ChannelEvent::ConnectionLost {
            generation: state.generation,
        });
        Some(state.generation)
    }

    fn reconnect_attempt(&self, generation: u64, attempt: u32) -> bool {
        let state = {
            let mut slot = self.slot.lock_unpoisoned();
            if !matches!(slot.state.phase, ChannelPhase::Reconnecting)
                || slot.state.generation != generation
            {
                return false;
            }
            slot.state.reconnect_attempt = Some(attempt);
            slot.state
        };
        self.state_tx.send_replace(state);
        true
    }

    fn reconnect_failed(&self, generation: u64, attempt: u32) {
        let _ = self.event_tx.send(ChannelEvent::ReconnectFailed {
            generation,
            attempt,
        });
    }

    fn install(&self, previous_generation: u64, transport: GenerationTransport) -> Option<u64> {
        let kind = transport.kind();
        let state = {
            let mut slot = self.slot.lock_unpoisoned();
            if !matches!(slot.state.phase, ChannelPhase::Reconnecting)
                || slot.state.generation != previous_generation
            {
                return None;
            }
            slot.state = ChannelState {
                phase: ChannelPhase::Ready,
                generation: previous_generation.saturating_add(1),
                reconnect_attempt: None,
            };
            slot.transport = Some(transport);
            slot.state
        };
        self.state_tx.send_replace(state);
        let _ = self.event_tx.send(ChannelEvent::Ready {
            generation: state.generation,
            transport: kind,
        });
        Some(state.generation)
    }

    fn close(&self) -> (bool, Option<GenerationTransport>) {
        let (state, transport) = {
            let mut slot = self.slot.lock_unpoisoned();
            if matches!(slot.state.phase, ChannelPhase::Closed) {
                return (false, None);
            }
            let transport = slot.transport.take();
            slot.state.phase = ChannelPhase::Closed;
            slot.state.reconnect_attempt = None;
            (slot.state, transport)
        };
        self.state_tx.send_replace(state);
        let _ = self.event_tx.send(ChannelEvent::Closed {
            generation: state.generation,
        });
        (true, transport)
    }
}

async fn supervise(
    dialer: Dialer,
    config: ChannelConfig,
    shared: Arc<Shared>,
    mut shutdown: watch::Receiver<bool>,
    mut transport: GenerationTransport,
) {
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => return,
            () = transport.closed() => {}
        }

        let Some(generation) = shared.begin_reconnect() else {
            return;
        };
        let mut attempt = 1;

        loop {
            if !shared.reconnect_attempt(generation, attempt) {
                return;
            }
            let delay = config.reconnect_backoff.delay(attempt);
            tokio::select! {
                biased;
                _ = shutdown.changed() => return,
                () = tokio::time::sleep(delay) => {}
            }
            let _ = shared.event_tx.send(ChannelEvent::ReconnectAttempt {
                generation,
                attempt,
            });

            let connected = tokio::select! {
                biased;
                _ = shutdown.changed() => return,
                connected = dialer.dial() => connected,
            };
            if let Ok(new_transport) = connected {
                if shared.install(generation, new_transport.clone()).is_none() {
                    new_transport.close(CLOSE_REASON);
                    return;
                }
                transport = new_transport;
                break;
            }
            shared.reconnect_failed(generation, attempt);
            attempt = attempt.saturating_add(1);
        }
    }
}

fn unavailable(message: &'static str) -> Error {
    Error::from(Status::unavailable(message))
}

#[cfg(test)]
mod tests {
    use super::{ExponentialBackoff, ReconnectBackoff};
    use std::time::Duration;

    #[test]
    fn exponential_backoff_is_bounded_and_reproducible() {
        let backoff = ExponentialBackoff::new(Duration::from_millis(10), Duration::from_millis(50))
            .with_jitter_ratio(0.25)
            .with_seed(7);
        let same = backoff.clone();

        for attempt in 1..=64 {
            assert_eq!(backoff.delay(attempt), same.delay(attempt));
            assert!(backoff.delay(attempt) <= Duration::from_millis(50));
        }
    }

    #[test]
    fn exponential_backoff_jitters_in_both_directions() {
        let base = Duration::from_secs(1);
        let mut below = false;
        let mut above = false;

        for seed in 0..64 {
            let delay = ExponentialBackoff::new(base, Duration::from_secs(2))
                .with_jitter_ratio(0.25)
                .with_seed(seed)
                .delay(1);
            below |= delay < base;
            above |= delay > base;
        }

        assert!(below, "expected at least one delay below the base");
        assert!(above, "expected at least one delay above the base");
    }

    #[test]
    fn exponential_backoff_treats_nan_jitter_as_disabled() {
        let base = Duration::from_millis(10);
        let delay = ExponentialBackoff::new(base, Duration::from_secs(1))
            .with_jitter_ratio(f64::NAN)
            .delay(1);

        assert_eq!(delay, base);
    }

    #[test]
    fn exponential_backoff_jitter_saturates_at_duration_max() {
        for seed in 0..64 {
            let delay = ExponentialBackoff::new(Duration::MAX, Duration::MAX)
                .with_jitter_ratio(1.0)
                .with_seed(seed)
                .delay(1);
            assert!(delay <= Duration::MAX);
        }
    }
}
