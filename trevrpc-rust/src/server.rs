use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_core::Stream;
use tokio::sync::watch;
use tracing::Instrument as _;

use crate::call_completion::{CallCompletion, CompletedFrames};
use crate::client::MessageTypes;
use crate::compression::{
    self, Accept, CompressMessages, CompressStream, Compression, CompressionConfig,
    DEFAULT_SERVER_MEMORY, Inflater, ServerStream, StreamBudget,
};
use crate::connection_stats::StatsSource;
use crate::datagram::{Announced, MessageCount};
use crate::fallback::HttpFallback;
use crate::framing::DEFAULT_MAX_FRAME_SIZE;
use crate::http_admission::{normalize_origin, parse_origin};
use crate::limits::{SharedTally, Tally};
use crate::message_flow::{Failure, Supersede};
use crate::message_options::{MessageOptions, SupersedeFilter};
use crate::priority::{PriorityUpdates, SharedPriority};
use crate::response::ResponseMetadata;
use crate::wire::{
    normalize_metadata_key, split_method_path, validate_metadata, validate_method_path,
};
use crate::{
    BoxStream, Code, Error, Metadata, MethodDelivery, Priority, ResponseEnvelope, ResponseFrame,
    Result, RpcKind, RpcRequest, Status,
};

pub use crate::TransportKind;
pub use crate::bearer::bearer_token;
pub use crate::connection_stats::ConnectionStats;
#[cfg(feature = "dev-certificate")]
pub use crate::dev_certificate::DevelopmentCertificate;
pub use crate::rate_limit::{
    DEFAULT_IPV6_PREFIX, DEFAULT_MAX_BUCKETS, RateLimit, RateLimitOptions, RatePolicy,
};

type UnaryHandlerFuture = Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'static>>;
type UnaryHandler =
    Arc<dyn Fn(RequestContext, Bytes) -> UnaryHandlerFuture + Send + Sync + 'static>;
type StreamingHandlerFuture =
    Pin<Box<dyn Future<Output = Result<BoxStream<Vec<u8>>>> + Send + 'static>>;
type StreamingHandler =
    Arc<dyn Fn(RequestContext, Bytes, BoxStream<Bytes>) -> StreamingHandlerFuture + Send + Sync>;
/// Routes keyed by the full method path, `/<service>/<method>`.
type RouteMap = HashMap<String, Route>;

#[derive(Clone)]
enum Route {
    Unary {
        handler: UnaryHandler,
        options: RouteOptions,
    },
    Streaming {
        kind: RpcKind,
        handler: StreamingHandler,
        options: RouteOptions,
    },
}

/// Settings of a route beyond its handler.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RouteOptions {
    delivery: MethodDelivery,
    message_types: Option<MessageTypes>,
    compress_stream: CompressStream,
    compress: CompressMessages,
    method_options: Option<&'static [u8]>,
    priority: Option<Priority>,
    early_data: bool,
}

impl RouteOptions {
    /// Creates route options with every setting at its default: reliable delivery, without message types
    /// or stream compression.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            delivery: MethodDelivery::RELIABLE,
            message_types: None,
            compress_stream: CompressStream::NONE,
            compress: CompressMessages::NONE,
            method_options: None,
            priority: None,
            early_data: false,
        }
    }

    /// Lets a server with [`ServerOptions::with_early_data`] run the route's calls as they arrive
    /// in 0-RTT early data, where a replay can run them again, from any source address; see the
    /// `early_data` method option. Calls of every other route wait until the handshake of their
    /// connection completes. Only unary and server-streaming routes can take it: registering a
    /// client-streaming or bidirectional one with it panics. Generated code passes the method's
    /// schema option.
    #[must_use]
    pub const fn with_early_data(mut self) -> Self {
        self.early_data = true;
        self
    }

    /// Returns whether the route's calls may run from 0-RTT early data.
    #[must_use]
    pub const fn early_data(&self) -> bool {
        self.early_data
    }

    /// Gives the route's responses `priority` on calls whose request carries none; see
    /// [`Priority`]. Generated code passes the method's schema default.
    #[must_use]
    pub const fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Returns the priority of the route's responses on calls whose request carries none.
    #[must_use]
    pub const fn priority(&self) -> Option<Priority> {
        self.priority
    }

    /// Gives the route the encoded `google.protobuf.MethodOptions` of its method, which
    /// authorizers, interceptors and the handler read as [`AuthorizationRequest::method_options`]
    /// and [`RequestContext::method_options`], for example to read the options an application
    /// defines on its methods. Generated code passes them exactly as they appear in the
    /// descriptor, extensions included, empty for a method without options.
    #[must_use]
    pub const fn with_method_options(mut self, options: &'static [u8]) -> Self {
        self.method_options = Some(options);
        self
    }

    /// Returns the encoded options of the route's method, if it was given them.
    #[must_use]
    pub const fn method_options(&self) -> Option<&'static [u8]> {
        self.method_options
    }

    /// Lets the route's messages be compressed without a dictionary in the directions
    /// `directions` sets; see [`CompressMessages`]. Generated code passes it for
    /// `COMPRESSION_MESSAGE` and `COMPRESSION_STREAM`. Requests compressed so are accepted on
    /// every route whatever this says; it decides which responses may be.
    #[must_use]
    pub const fn with_compress(mut self, directions: CompressMessages) -> Self {
        self.compress = directions;
        self
    }

    /// Returns the directions that may be compressed without a dictionary.
    #[must_use]
    pub const fn compress(&self) -> CompressMessages {
        self.compress
    }

    /// Lets the route's streamed messages be compressed with one zstd context per call in the
    /// directions `directions` sets; see [`CompressStream`]. Generated code passes it for
    /// `COMPRESSION_STREAM`. Directions the route's kind does not stream are ignored.
    ///
    /// When the requests direction is set, the route streams requests and they are not
    /// unreliable, calls get the server's ANSWER at dispatch, before the handler runs, so the
    /// client can start compressing while it streams.
    #[must_use]
    pub const fn with_compress_stream(mut self, directions: CompressStream) -> Self {
        self.compress_stream = directions;
        self
    }

    /// Returns the directions that may use stream compression.
    #[must_use]
    pub const fn compress_stream(&self) -> CompressStream {
        self.compress_stream
    }

    /// Names the route's request and response message types, which pick the dictionary of
    /// [compressed](crate::Compression) response messages. Generated code passes them; a route
    /// without them sends its responses uncompressed.
    #[must_use]
    pub const fn with_message_types(
        mut self,
        request: &'static str,
        response: &'static str,
    ) -> Self {
        self.message_types = Some(MessageTypes::new(request, response));
        self
    }

    /// Returns the route's message types, if they were named.
    #[must_use]
    pub const fn message_types(&self) -> Option<MessageTypes> {
        self.message_types
    }

    /// Sets the delivery of the route's streamed messages: for each direction, the less reliable
    /// of the delivery set already and `delivery`. See "Delivery" in the
    /// [protocol specification](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#delivery).
    ///
    /// The server sends the messages of a streaming response as datagrams, when the client's
    /// connection carries them and gave the call a datagram flow, only if `delivery.responses` is
    /// [`Delivery::Unreliable`](crate::Delivery::Unreliable). It accepts request datagrams on any
    /// call with a flow, so `delivery.requests` changes nothing on the server.
    ///
    /// The server sends each message of a response that is [`Delivery::Droppable`](crate::Delivery::Droppable)
    /// on a message stream of its own, and one of an unreliable response that fits no datagram,
    /// when the call has a flow and its REQUEST asked for message streams, which only calls over
    /// native QUIC and `WebTransport` do. Otherwise they travel in order on the call's stream.
    /// It accepts request message streams on any such call whose requests stream, and answers so
    /// at dispatch. A handler abandons the response streams that have gone stale with
    /// [`RequestContext::supersede_responses`]. Droppable and unreliable directions are never
    /// stream-compressed, and the delivery of a direction the route's kind does not stream is
    /// ignored.
    #[must_use]
    pub const fn with_delivery(mut self, delivery: MethodDelivery) -> Self {
        self.delivery = self.delivery.union(delivery);
        self
    }

    /// Returns the delivery of the route's streamed messages.
    #[must_use]
    pub const fn delivery(&self) -> MethodDelivery {
        self.delivery
    }
}

/// A server's routes and settings. It is cheap to clone: every connection and stream holds one,
/// and they share its state.
#[derive(Clone, Default)]
pub struct Server {
    inner: Arc<ServerState>,
}

/// What a [`Server`] shares between its clones; the setters copy it when it is shared.
#[derive(Clone)]
struct ServerState {
    routes: Arc<RouteMap>,
    options: ServerOptions,
    authorizer: Option<Arc<dyn Authorizer>>,
    /// Run in order around every handler.
    interceptors: Arc<[Arc<dyn Interceptor>]>,
    metrics: Arc<dyn Metrics>,
    /// The digested dictionaries of `options`, or why they are invalid, which serving reports.
    compression: std::result::Result<Option<Arc<CompressionConfig>>, Status>,
    /// The memory stream compression contexts may hold, `None` when it is disabled.
    stream_budget: Option<Arc<StreamBudget>>,
}

/// What a call's handler context reports beyond its REQUEST frame: the counters of its request
/// messages, the client's address and the transport.
#[derive(Clone, Debug, Default)]
pub(crate) struct CallInfo {
    /// The request messages that arrived as datagrams.
    pub(crate) datagrams: MessageCount,
    /// The request messages that arrived on message streams.
    pub(crate) message_streams: MessageCount,
    /// The `STREAM_COUNT` the request stream ended with, for a call that takes request message
    /// streams.
    pub(crate) stream_count: Announced,
    /// The request messages that arrived stream- or field-compressed.
    pub(crate) stream_compressed: MessageCount,
    /// The request messages that arrived field-compressed.
    pub(crate) field_compressed: MessageCount,
    /// The request messages that arrived compressed without a dictionary.
    pub(crate) plain_compressed: MessageCount,
    /// The client's address, `None` for a call that did not arrive over a connection.
    pub(crate) remote_addr: Option<SocketAddr>,
    /// The transport the call arrived over, `None` for a call that did not arrive over one.
    pub(crate) transport: Option<TransportKind>,
    /// Where the stats of the call's connection come from, `None` without a connection or stats.
    pub(crate) stats: Option<StatsSource>,
    /// Whether the call runs from 0-RTT early data; see [`RequestContext::early_data`].
    pub(crate) early_data: bool,
    /// The priority of the call's response stream, `None` where the transport has no stream
    /// priorities.
    pub(crate) priority: Option<SharedPriority>,
    /// The priority the client gave the call, which its `PRIORITY_UPDATE` frames change; `None`
    /// for a call that takes none, whose priority is the one its request carries.
    pub(crate) client_priority: Option<SharedPriority>,
    /// Abandons the call's response message streams, `None` for a call that sends none.
    pub(crate) supersede: Option<Supersede>,
}

/// Returns `addr` with an IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) as plain IPv4, so that a
/// client has the same address over every transport, dual-stack sockets included.
pub(crate) fn canonical_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
            Some(v4) => SocketAddr::new(v4.into(), v6.port()),
            None => addr,
        },
        SocketAddr::V4(_) => addr,
    }
}

/// Identifies the first lifecycle event that cancelled an RPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancellationSource {
    /// The effective RPC deadline elapsed.
    Deadline,
    /// The peer reset or stopped the RPC stream.
    PeerReset,
    /// The underlying transport connection was lost.
    ConnectionLost,
    /// The server began shutting down before the RPC completed.
    ServerShutdown,
}

#[derive(Debug)]
struct CancellationState {
    source: watch::Sender<Option<CancellationSource>>,
}

/// A cloneable, first-writer-wins RPC cancellation signal.
#[derive(Debug, Clone)]
pub struct CancellationToken {
    state: Arc<CancellationState>,
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationToken {
    /// Creates an uncancelled token.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Arc::new(CancellationState {
                source: watch::channel(None).0,
            }),
        }
    }

    /// Returns the cancellation source once cancellation has been observed.
    #[must_use]
    pub fn source(&self) -> Option<CancellationSource> {
        *self.state.source.borrow()
    }

    /// Returns whether the RPC has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.source().is_some()
    }

    /// Waits until cancellation and returns its source.
    pub async fn cancelled(&self) -> CancellationSource {
        let mut source = self.subscribe();
        loop {
            let cancelled = *source.borrow_and_update();
            if let Some(source) = cancelled {
                return source;
            }
            if source.changed().await.is_err() {
                // `self` retains the sender, so disconnection is unreachable while this
                // future is alive. Preserve the API's wait-until-cancelled contract if
                // that invariant ever changes instead of panicking or spinning.
                std::future::pending::<()>().await;
            }
        }
    }

    fn subscribe(&self) -> watch::Receiver<Option<CancellationSource>> {
        self.state.source.subscribe()
    }

    pub(crate) fn cancel(&self, source: CancellationSource) -> bool {
        self.state.source.send_if_modified(|current| {
            if current.is_some() {
                false
            } else {
                *current = Some(source);
                true
            }
        })
    }
}

#[derive(Debug, Clone)]
pub struct RequestContext {
    /// The method path, `/<service>/<method>`.
    path: Arc<str>,
    /// Byte length of the service name, or `None` when `path` is not a well-formed method path.
    service_len: Option<usize>,
    kind: RpcKind,
    metadata: Metadata,
    deadline: Option<Instant>,
    cancellation: CancellationToken,
    datagrams: MessageCount,
    /// Counts the request messages that arrived on message streams.
    message_streams: MessageCount,
    /// The `STREAM_COUNT` the request stream ended with.
    stream_count: Announced,
    /// Counts the request messages that arrived stream- or field-compressed.
    stream_compressed: MessageCount,
    /// Counts the request messages that arrived field-compressed.
    field_compressed: MessageCount,
    /// Counts the request messages that arrived compressed without a dictionary.
    plain_compressed: MessageCount,
    remote_addr: Option<SocketAddr>,
    transport: Option<TransportKind>,
    /// Where the stats of the call's connection come from.
    stats: Option<StatsSource>,
    /// Whether the call runs from 0-RTT early data.
    early_data: bool,
    /// The priority the request carries.
    request_priority: Option<Priority>,
    /// The priority the client gave the call, as its `PRIORITY_UPDATE` frames change it; `None`
    /// for a call that takes none.
    client_priority: Option<SharedPriority>,
    /// The priority of the response stream, `None` where the transport has no stream priorities.
    response_priority: Option<SharedPriority>,
    /// Abandons the call's response message streams, `None` for a call that sends none.
    supersede: Option<Supersede>,
    /// The encoded options of the method, if its route was registered with them.
    method_options: Option<&'static [u8]>,
    /// The response metadata the handler sets, shared by every clone of the context.
    response: ResponseMetadata,
    /// Values the authorizer and interceptors pass to the handler, such as a database handle.
    extensions: http::Extensions,
    /// The span later interceptors, the handler and its response stream run in.
    span: tracing::Span,
}

impl RequestContext {
    /// Builds the context of a call of `request`, with its method path and metadata, for calling a
    /// handler directly, as a test does. The response metadata the handler sets is readable with
    /// [`RequestContext::response_headers`] and [`RequestContext::response_metadata`].
    #[must_use]
    pub fn new(request: &RpcRequest, deadline: Option<Instant>) -> Self {
        Self::from_parts(
            Arc::from(request.method.as_str()),
            request.rpc_kind(),
            request.metadata.clone(),
            request.priority(),
            deadline,
            CancellationToken::new(),
            CallInfo::default(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn from_parts(
        path: Arc<str>,
        kind: RpcKind,
        metadata: Metadata,
        request_priority: Option<Priority>,
        deadline: Option<Instant>,
        cancellation: CancellationToken,
        info: CallInfo,
        method_options: Option<&'static [u8]>,
    ) -> Self {
        let service_len = split_method_path(&path).map(|(service, _)| service.len());
        Self {
            path,
            service_len,
            kind,
            metadata,
            deadline,
            cancellation,
            datagrams: info.datagrams,
            message_streams: info.message_streams,
            stream_count: info.stream_count,
            stream_compressed: info.stream_compressed,
            field_compressed: info.field_compressed,
            plain_compressed: info.plain_compressed,
            remote_addr: info.remote_addr,
            transport: info.transport,
            stats: info.stats,
            early_data: info.early_data,
            request_priority,
            client_priority: info.client_priority,
            response_priority: info.priority,
            supersede: info.supersede,
            method_options,
            response: ResponseMetadata::default(),
            extensions: http::Extensions::new(),
            span: tracing::Span::none(),
        }
    }

    /// Sets the client's address [`RequestContext::remote_addr`] returns, for tests of handlers.
    #[must_use]
    pub const fn with_remote_addr(mut self, remote_addr: SocketAddr) -> Self {
        self.remote_addr = Some(remote_addr);
        self
    }

    /// Sets the transport [`RequestContext::transport`] returns, for tests of handlers.
    #[must_use]
    pub const fn with_transport(mut self, transport: TransportKind) -> Self {
        self.transport = Some(transport);
        self
    }

    /// Sets the flag [`RequestContext::early_data`] returns, for tests of handlers.
    #[must_use]
    pub const fn with_early_data(mut self, early_data: bool) -> Self {
        self.early_data = early_data;
        self
    }

    /// Sets the options [`RequestContext::method_options`] returns, for tests of handlers.
    #[must_use]
    pub const fn with_method_options(mut self, options: &'static [u8]) -> Self {
        self.method_options = Some(options);
        self
    }

    /// Returns the encoded `google.protobuf.MethodOptions` of the method, as they appear in the
    /// descriptor of its `.proto` file, extensions included, so the options an application
    /// defines on its methods can be read from them (see the wiki's Rust Guide for an example).
    /// An empty slice is a method without options.
    ///
    /// `None` for a route registered by hand without
    /// [`RouteOptions::with_method_options`]; generated registration always gives them. An
    /// [`Authorizer`] gets them too, as [`AuthorizationRequest::method_options`].
    #[must_use]
    pub const fn method_options(&self) -> Option<&'static [u8]> {
        self.method_options
    }

    /// Sets a response header of the call, sent in a HEADERS frame ahead of the first response
    /// message as soon as the handler returns. A failed call sends no headers.
    ///
    /// The key is lowercased (see [`normalize_metadata_key`]). Clients read the headers from
    /// `ResponseEnvelope::headers` or the `headers` of a response stream.
    ///
    /// # Errors
    ///
    /// Returns an `INTERNAL` status when the key, or the headers with this entry, are invalid,
    /// and once the headers have been sent.
    pub fn set_response_header(
        &self,
        key: &str,
        value: impl Into<Vec<u8>>,
    ) -> std::result::Result<(), Status> {
        self.response.set_header(key, value.into())
    }

    /// Sets trailing metadata of the call, sent with the final `OK` status: when a unary or
    /// client-streaming handler returns, and when the response stream of a streaming handler ends,
    /// so a clone of the context held by the stream may still set it until then. A failed call
    /// sends the metadata of its [`Status`] instead.
    ///
    /// The key is lowercased (see [`normalize_metadata_key`]). Clients read the metadata from
    /// `ResponseEnvelope::metadata` or the terminal status of a response stream.
    ///
    /// # Errors
    ///
    /// Returns an `INTERNAL` status when the key, or the metadata with this entry, are invalid,
    /// and once the final status has been sent.
    pub fn set_response_metadata(
        &self,
        key: &str,
        value: impl Into<Vec<u8>>,
    ) -> std::result::Result<(), Status> {
        self.response.set_metadata(key, value.into())
    }

    /// Returns a copy of the response headers set with [`RequestContext::set_response_header`]
    /// that the server has not sent yet, which is all of them until the handler returns. A test
    /// that calls a handler directly with a context from [`RequestContext::new`] reads them back
    /// with it.
    #[must_use]
    pub fn response_headers(&self) -> Metadata {
        self.response.headers()
    }

    /// Returns a copy of the trailing metadata set with [`RequestContext::set_response_metadata`]
    /// that the server has not sent yet, which is all of it until the response ends. It does not
    /// include the metadata of a failed call's [`Status`]. A test that calls a handler directly
    /// with a context from [`RequestContext::new`] reads it back with it.
    #[must_use]
    pub fn response_metadata(&self) -> Metadata {
        self.response.metadata()
    }

    /// Values the [`Authorizer`] (see [`Authorizer::authorize_with_extensions`]) and the
    /// [`Interceptor`]s passed to the handler, such as the authenticated user or a database
    /// handle. A clone of the context copies them.
    #[must_use]
    pub const fn extensions(&self) -> &http::Extensions {
        &self.extensions
    }

    /// Values to pass to the handler; see [`RequestContext::extensions`].
    pub const fn extensions_mut(&mut self) -> &mut http::Extensions {
        &mut self.extensions
    }

    /// The span the call runs in; see [`RequestContext::set_span`]. It is [`tracing::Span::none`]
    /// until an interceptor sets one.
    #[must_use]
    pub const fn span(&self) -> &tracing::Span {
        &self.span
    }

    /// Runs the rest of the call in `span`: the interceptors after this one, the handler, and the
    /// response stream it returns, so the events and spans they record belong to it. An
    /// [`Interceptor`] sets it to trace each call; a span a later interceptor sets is created
    /// inside this one, and replaces it for the rest of the call.
    pub fn set_span(&mut self, span: tracing::Span) {
        self.span = span;
    }

    /// Returns the fully-qualified service name, such as `example.greeter.Greeter`.
    ///
    /// Empty when the context was built from a request with a malformed method path, which the
    /// server never dispatches.
    #[must_use]
    pub fn service(&self) -> &str {
        self.service_len
            .and_then(|len| self.path.get(1..len.saturating_add(1)))
            .unwrap_or_default()
    }

    /// Returns the method name, such as `SayHello`.
    ///
    /// Empty when the context was built from a request with a malformed method path, which the
    /// server never dispatches.
    #[must_use]
    pub fn method(&self) -> &str {
        self.service_len
            .and_then(|len| self.path.get(len.saturating_add(2)..))
            .unwrap_or_default()
    }

    /// Returns the full method path, `/<service>/<method>`.
    #[must_use]
    pub fn full_method(&self) -> &str {
        &self.path
    }

    #[must_use]
    pub const fn kind(&self) -> RpcKind {
        self.kind
    }

    #[must_use]
    pub const fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// Returns the client's address: the QUIC connection's remote address for native QUIC,
    /// HTTP/3 and `WebTransport` calls, and for calls on the TCP listener the TCP peer's address,
    /// or the client address in the PROXY header of a trusted proxy (see
    /// [`crate::tcp::TcpFallback::trusted_proxies`]). An IPv4 client's address is always IPv4,
    /// even on a dual-stack socket.
    ///
    /// `None` for a call that did not arrive over a connection, such as one passed to
    /// [`Server::handle_request`].
    #[must_use]
    pub const fn remote_addr(&self) -> Option<SocketAddr> {
        self.remote_addr
    }

    /// Returns the transport the call arrived over, so that a handler, interceptor or authorizer
    /// can tell native QUIC from a TCP fallback (see [`TransportKind::is_tcp_fallback`]):
    ///
    /// | Transport | Served by |
    /// | --- | --- |
    /// | [`TransportKind::Quic`] | native QUIC, ALPN [`crate::ALPN`] |
    /// | [`TransportKind::Qmux`] | the TCP listener, `QMux` over TLS |
    /// | [`TransportKind::Http3`] | HTTP/3, `POST /trevrpc` |
    /// | [`TransportKind::Http2`] | the TCP listener, `POST /trevrpc` over HTTP/2 |
    /// | [`TransportKind::WebTransport`] | `WebTransport` over HTTP/3 |
    /// | [`TransportKind::WebSocket`] | the TCP listener, `QMux` over `WebSocket` |
    ///
    /// `None` for a call that did not arrive over a transport, such as one passed to
    /// [`Server::handle_request`], or a context from [`RequestContext::new`] unless
    /// [`RequestContext::with_transport`] set one.
    #[must_use]
    pub const fn transport(&self) -> Option<TransportKind> {
        self.transport
    }

    /// Returns whether the call runs from 0-RTT early data, before the handshake of its
    /// connection completed, so that anyone on the path could have replayed it, from any source
    /// address. Only the calls of routes with [`RouteOptions::with_early_data`] run so, on a
    /// server with [`ServerOptions::with_early_data`]; every other call waits for the handshake.
    /// False for a call after the handshake, on a server that rejected 0-RTT, or over a
    /// transport other than native QUIC.
    #[must_use]
    pub const fn early_data(&self) -> bool {
        self.early_data
    }

    /// Returns a snapshot of the stats of the connection the call runs on, read when it is
    /// called: its round-trip time, congestion window, and bytes and packets sent and lost (see
    /// [`ConnectionStats`] for what each transport reports). It reads a few counters, or makes
    /// one `getsockopt` call over TCP, so it is cheap enough to call for every message.
    ///
    /// A call that did not arrive over a connection, or a context from [`RequestContext::new`],
    /// reports only its [`RequestContext::transport`].
    #[must_use]
    pub fn connection_stats(&self) -> ConnectionStats {
        ConnectionStats::read(self.transport, self.stats.as_ref())
    }

    /// Returns the priority the client gave the call: the latest one it sent while the call runs,
    /// or else the one its request carries, or `None` when it gave none.
    #[must_use]
    pub fn request_priority(&self) -> Option<Priority> {
        self.client_priority
            .as_ref()
            .map_or(self.request_priority, SharedPriority::get)
    }

    /// Changes the priority of the call's response stream; see [`Priority`]. It starts as the
    /// priority the request carries, or else the route's
    /// [default](RouteOptions::with_priority), or else the transport's default. The change
    /// applies to the response data written after it, so it matters to streaming responses, and
    /// it may be made any number of times. The client may change it too while the call runs, and
    /// the latest change wins.
    ///
    /// It has no effect on transports without stream priorities: HTTP/1.1, HTTP/2, and contexts
    /// made with [`RequestContext::new`].
    pub fn set_priority(&self, priority: Priority) {
        if let Some(response) = &self.response_priority {
            response.set(priority);
        }
    }

    /// Abandons the response messages that the runtime took from the handler and has not
    /// finished a message stream for, so that a receiver that has fallen behind does not wait for
    /// messages that a newer one has made stale. It is for a method whose response delivery is
    /// [`Delivery::Droppable`](crate::Delivery::Droppable) or
    /// [`Delivery::Unreliable`](crate::Delivery::Unreliable), on a call whose client accepts
    /// message streams. Call it before returning the newer message.
    ///
    /// The runtime holds a message back while the call's streams that are finished and not yet
    /// acknowledged add up to about two congestion windows: quinn would take it into its buffer at
    /// once, and its stream could not be abandoned any more however long it then waited there. A
    /// message that is held back, or waits for stream credit, is dropped, and the stream of one
    /// being written, which flow control may hold up, is reset with the cancelled code. Neither
    /// counts in the response's `STREAM_COUNT`. A message whose stream was finished arrives,
    /// however long it takes, and stays counted, since the receiver may have read it already: the
    /// receiver never ends the responses before the newest message.
    ///
    /// Messages still in the handler's own stream, which the runtime has not taken yet, are not
    /// affected, and neither is any message the handler returns after this call, nor datagrams,
    /// which cannot be taken back; but see [`Self::supersede_responses_matching`] for what
    /// [`SupersedeFilter::before_group`] does to the messages. It does nothing for a call without
    /// response message streams: reliable responses, a client or transport that has none (`QMux`, HTTP, a peer that predates
    /// them), and contexts made with [`RequestContext::new`].
    pub fn supersede_responses(&self) {
        self.supersede_responses_matching(&[]);
    }

    /// Abandons only the response messages that [`Self::supersede_responses`] would and that
    /// any of `filters` selects by the [`MessageOptions`] they were sent with (see
    /// [`Self::set_message_options`]), such as the older groups of pictures with
    /// [`SupersedeFilter::before_group`], or the frames that no other frame needs with
    /// [`SupersedeFilter::from_layer`]. With no filter it abandons every one, as
    /// [`Self::supersede_responses`] does.
    ///
    /// A message that no filter selects is not affected, whether the runtime has it waiting,
    /// being written or finished.
    ///
    /// [`SupersedeFilter::before_group`] lasts, unlike the other filter: the call keeps the
    /// highest group it was given, and drops every message of a lower group that the runtime
    /// takes for a message stream afterwards, with no stream and no count, as if it went out. That
    /// reaches the messages of the older groups that the runtime had already taken from the
    /// handler's response stream into the batch it was writing, which can be up to 32 frames, and
    /// those the handler returns after the supersede. A call that supersedes by group should
    /// therefore tag every message (see [`Self::set_message_options`]): an untagged one is group
    /// 0, which any `before_group` above 0 drops. A supersede with
    /// [`SupersedeFilter::from_layer`], or with no filter, sets no such floor.
    pub fn supersede_responses_matching(&self, filters: &[SupersedeFilter]) {
        if let Some(supersede) = &self.supersede {
            supersede.supersede_matching(filters);
        }
    }

    /// Gives the response messages that the runtime takes from the handler's response stream from
    /// now on `options`, until the next call: a tag, so that
    /// [`Self::supersede_responses_matching`] can abandon the unfinished ones by it, and an
    /// urgency of their own for their message streams, if `options` has one.
    ///
    /// The runtime takes a message right when the stream yields it, in the task that polls the
    /// stream, so a stream that sets the options right before it yields a message tags exactly
    /// that message:
    ///
    /// ```ignore
    /// async_stream::stream! {
    ///     while let Some(frame) = frames.recv().await {
    ///         if frame.keyframe {
    ///             group += 1;
    ///             context.supersede_responses_matching(&[SupersedeFilter::before_group(group)]);
    ///         }
    ///         context.set_message_options(MessageOptions::new().with_group(group).with_layer(frame.layer));
    ///         yield Ok(frame);
    ///     }
    /// }
    /// ```
    ///
    /// A stream that is fed from another task, such as one that reads a channel which the
    /// handler writes to, has no such order, and its messages may take options set for a later
    /// one.
    ///
    /// Options matter only to the messages that go on message streams, as
    /// [`Self::supersede_responses`] describes: it does nothing for a call without response
    /// message streams, and for contexts made with [`RequestContext::new`]. A message with an
    /// urgency of its own (see [`MessageOptions::with_urgency`]) goes on a stream of that urgency
    /// with the response's incremental flag, and keeps it when the response's priority changes,
    /// by [`Self::set_priority`] or the client's; only the messages without one follow the
    /// response. It has an effect only on transports that schedule streams by priority.
    pub fn set_message_options(&self, options: MessageOptions) {
        if let Some(supersede) = &self.supersede {
            supersede.set_message_options(options);
        }
    }

    #[must_use]
    pub const fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    #[must_use]
    pub fn time_remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }

    #[must_use]
    pub fn deadline_expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| deadline <= Instant::now())
    }

    /// Returns how many of the call's request messages have arrived as datagrams so far.
    ///
    /// Zero for every call without a datagram flow, such as over `QMux` or HTTP.
    #[must_use]
    pub fn datagram_requests_received(&self) -> u64 {
        self.datagrams.get()
    }

    /// Returns how many of the call's request messages have arrived on message streams so far,
    /// that is, delivered to the call from streams the client opened for them.
    ///
    /// Zero for every call without request message streams, such as over `QMux` or HTTP, or from
    /// a client that sends its requests on the call's stream.
    #[must_use]
    pub fn message_stream_requests_received(&self) -> u64 {
        self.message_streams.get()
    }

    /// Resolves, with its value, once the request stream has ended with a `STREAM_COUNT`: the
    /// client has finished its requests on the call's stream, and the message streams that the
    /// count announces may still be on their way. Never, for a call that does not take request
    /// message streams, or whose requests end without a count.
    ///
    /// This is a hook for tests of message streams, not part of the API.
    #[doc(hidden)]
    pub async fn request_stream_count(&self) -> u64 {
        self.stream_count.recorded().await
    }

    /// Returns how many of the call's request messages have arrived stream-compressed so far:
    /// `ZSTD_STREAM_MESSAGE`, `FIELD_MESSAGE` and `ZSTD_FIELD_MESSAGE` frames; see
    /// [`CompressStream`].
    #[must_use]
    pub fn stream_compressed_requests_received(&self) -> u64 {
        self.stream_compressed.get()
    }

    /// Returns how many of the call's request messages have arrived field-compressed
    /// (`FIELD_MESSAGE` and `ZSTD_FIELD_MESSAGE` frames) so far; see [`CompressStream`].
    #[must_use]
    pub fn field_compressed_requests_received(&self) -> u64 {
        self.field_compressed.get()
    }

    /// Returns how many of the call's request messages have arrived compressed without a
    /// dictionary (`ZSTD_MESSAGE` frames without a `Dictionary_ID`) so far; see
    /// [`CompressMessages`].
    #[must_use]
    pub fn plain_compressed_requests_received(&self) -> u64 {
        self.plain_compressed.get()
    }

    /// Returns the call's cloneable cancellation token.
    #[must_use]
    pub const fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// Returns the first cancellation source, if cancellation was observed.
    #[must_use]
    pub fn cancellation_source(&self) -> Option<CancellationSource> {
        if self.cancellation.source().is_none() && self.deadline_expired() {
            self.cancellation.cancel(CancellationSource::Deadline);
        }
        self.cancellation.source()
    }

    /// Returns whether the call was cancelled or its deadline elapsed.
    #[must_use]
    pub fn cancelled(&self) -> bool {
        self.cancellation_source().is_some()
    }

    /// Waits until the call is cancelled and returns the first cancellation source.
    pub async fn cancelled_signal(&self) -> CancellationSource {
        if let Some(source) = self.cancellation_source() {
            return source;
        }

        let Some(deadline) = self.deadline else {
            return self.cancellation.cancelled().await;
        };
        let deadline = tokio::time::Instant::from_std(deadline);

        tokio::select! {
            biased;
            source = self.cancellation.cancelled() => source,
            () = tokio::time::sleep_until(deadline) => {
                self.cancellation.cancel(CancellationSource::Deadline);
                self.cancellation.cancelled().await
            }
        }
    }
}

#[derive(Clone, Copy)]
pub struct AdmissionHeader<'a> {
    pub name: &'a str,
    pub value: &'a [u8],
}

#[derive(Clone, Copy)]
pub struct WebTransportAdmissionRequest<'a> {
    /// The client's address; see [`RequestContext::remote_addr`].
    pub remote_addr: SocketAddr,
    pub path: &'a str,
    pub authority: Option<&'a str>,
    pub origin: Option<&'a str>,
    pub secure: bool,
    pub headers: &'a [AdmissionHeader<'a>],
}

#[derive(Clone, Copy)]
pub struct HttpAdmissionRequest<'a> {
    pub request: &'a http::Request<()>,
    /// The client's address; see [`RequestContext::remote_addr`].
    pub remote_addr: SocketAddr,
    pub path: &'a str,
    pub authority: Option<&'a str>,
    pub secure: bool,
    pub headers: &'a [AdmissionHeader<'a>],
}

/// Defines an admission callback type: a shared function of a request type that returns whether
/// to accept the request.
macro_rules! admission {
    ($(#[$meta:meta])* $name:ident, $request:ident) => {
        $(#[$meta])*
        #[derive(Clone)]
        pub struct $name(Arc<dyn for<'a> Fn(&$request<'a>) -> bool + Send + Sync>);

        impl $name {
            /// Wraps `admit`, which returns whether to accept a request. It may capture
            /// configuration, such as an allowlist.
            pub fn new<F>(admit: F) -> Self
            where
                F: for<'a> Fn(&$request<'a>) -> bool + Send + Sync + 'static,
            {
                Self(Arc::new(admit))
            }

            /// Returns whether to accept `request`.
            #[must_use]
            pub fn admits(&self, request: &$request<'_>) -> bool {
                (self.0)(request)
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($name), "(..)"))
            }
        }
    };
}

admission!(
    /// Decides whether to accept an otherwise valid HTTP RPC request; see
    /// [`ServerOptions::with_http_admission`].
    HttpAdmission,
    HttpAdmissionRequest
);

admission!(
    /// Decides whether to accept a browser session, over `WebTransport` or WebSocket; see
    /// [`ServerOptions::with_webtransport_admission`].
    WebTransportAdmission,
    WebTransportAdmissionRequest
);

impl WebTransportAdmission {
    /// Creates an admission for a server that serves its own web app. It admits:
    ///
    /// - requests without an `Origin` header, which do not come from a web page, so cross-site
    ///   WebSocket hijacking does not apply to them;
    /// - pages from the server's own origin: an `Origin` whose scheme is `https` (`http` when the
    ///   request is not secure) and whose host and port are the request's authority;
    /// - pages from `allowed_origins`, such as `http://localhost:3000` for a development server.
    ///
    /// Origins compare as browsers serialize them: the scheme and host ignore case, and a default
    /// port (443 for `https`, 80 for `http`) equals no port. The opaque origin `null` is never
    /// admitted.
    ///
    /// # Errors
    ///
    /// An invalid-argument status when an allowed origin is not of the form
    /// `scheme://host[:port]`.
    pub fn same_origin<I, S>(allowed_origins: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let allowed = allowed_origins
            .into_iter()
            .map(|origin| {
                let origin = origin.as_ref();
                parse_origin(origin).ok_or_else(|| {
                    Error::from(Status::invalid_argument(format!(
                        "invalid origin {origin:?}"
                    )))
                })
            })
            .collect::<Result<std::collections::HashSet<_>>>()?;
        Ok(Self::new(move |request| {
            let Some(origin) = request.origin.filter(|origin| !origin.is_empty()) else {
                return true;
            };
            let Some(origin) = parse_origin(origin) else {
                return false;
            };
            let scheme = if request.secure { "https" } else { "http" };
            request
                .authority
                .and_then(|authority| normalize_origin(scheme, authority))
                .is_some_and(|own| own == origin)
                || allowed.contains(&origin)
        }))
    }
}

/// The `TCP_USER_TIMEOUT` of the TCP listener's connections; see
/// [`ServerOptions::with_tcp_user_timeout`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TcpUserTimeout {
    /// The connection idle timeout, the default.
    ConnectionIdleTimeout,
    Set(Duration),
    Disabled,
}

/// Server limits, timeouts, and the HTTP and browser session transports.
///
/// A stream has no message-count, cumulative-body, or idle limit by default, so long-lived and
/// quiet streams work; set them with [`ServerOptions::with_max_stream_messages`],
/// [`ServerOptions::with_max_stream_body_size`], and [`ServerOptions::with_stream_idle_timeout`].
/// The connection idle timeout (30 s by default) closes a connection whose peer stopped answering
/// and sends keep-alives at half of it, so quiet streams on a live connection are not affected.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)] // Options: each flag is a setting of its own.
pub struct ServerOptions {
    frame_size: usize,
    connections: Option<usize>,
    streams_per_connection: Option<usize>,
    requests: Option<usize>,
    shutdown_timeout: Option<Duration>,
    initial_request_timeout: Option<Duration>,
    stream_messages: Option<usize>,
    stream_body_size: Option<usize>,
    stream_idle_timeout: Option<Duration>,
    connection_idle_timeout: Option<Duration>,
    tcp_user_timeout: TcpUserTimeout,
    http_enabled: bool,
    http_path: String,
    http_admission: Option<HttpAdmission>,
    webtransport_enabled: bool,
    webtransport_allowed_authorities: Vec<String>,
    webtransport_allowed_origins: Vec<String>,
    webtransport_admission: Option<WebTransportAdmission>,
    http_fallback: Option<HttpFallback>,
    misdirected_request_check: bool,
    #[cfg(feature = "dev-certificate")]
    development_certificate: Option<DevelopmentCertificate>,
    compression: Compression,
    stream_compression_memory: usize,
    field_compression: bool,
    connection_threads: usize,
    address_validation: AddressValidation,
    early_data: bool,
}

/// When the QUIC endpoint asks a client to prove its address with a Retry packet before the
/// server keeps any state for its connection, which costs the client a round trip.
///
/// Only attempts from addresses QUIC has not validated are asked: a client that kept an address
/// validation token from an earlier connection skips it. Once a connection completes its handshake
/// its address is proven either way, so [`RequestContext::remote_addr`] is a sound key for
/// per-client limits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AddressValidation {
    /// Never ask. The default.
    #[default]
    Off,
    /// Ask every attempt.
    Always,
    /// Ask once more attempts arrive than this many a second, as in a flood of handshakes from
    /// spoofed addresses. Bursts of up to a second's worth pass.
    AboveRate(std::num::NonZeroU32),
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            frame_size: DEFAULT_MAX_FRAME_SIZE,
            connections: Some(256),
            streams_per_connection: Some(64),
            requests: Some(1024),
            shutdown_timeout: Some(Duration::from_secs(30)),
            initial_request_timeout: Some(Duration::from_secs(10)),
            stream_messages: None,
            stream_body_size: None,
            stream_idle_timeout: None,
            connection_idle_timeout: Some(Duration::from_secs(30)),
            tcp_user_timeout: TcpUserTimeout::ConnectionIdleTimeout,
            http_enabled: false,
            http_path: "/trevrpc".to_owned(),
            http_admission: None,
            webtransport_enabled: false,
            webtransport_allowed_authorities: Vec::new(),
            webtransport_allowed_origins: Vec::new(),
            webtransport_admission: None,
            http_fallback: None,
            misdirected_request_check: true,
            #[cfg(feature = "dev-certificate")]
            development_certificate: None,
            compression: Compression::new(),
            stream_compression_memory: DEFAULT_SERVER_MEMORY,
            field_compression: true,
            connection_threads: 0,
            address_validation: AddressValidation::Off,
            early_data: false,
        }
    }
}

impl ServerOptions {
    /// Creates server options with the default limits and `WebTransport` settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Lets messages travel compressed with the dictionaries of `compression`; see
    /// [`Compression`]. Serving fails when they are invalid.
    #[must_use]
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Returns the dictionaries for compressed messages.
    #[must_use]
    pub const fn compression(&self) -> &Compression {
        &self.compression
    }

    /// Sets how much memory the zstd contexts of stream compression ([`CompressStream`]) may hold
    /// at once, in bytes. Calls that would exceed it fall back to per-message compression. The
    /// default is 256 MiB; zero disables stream compression.
    #[must_use]
    pub const fn with_stream_compression_memory(mut self, bytes: usize) -> Self {
        self.stream_compression_memory = bytes;
        self
    }

    /// Returns how much memory stream compression may hold, in bytes.
    #[must_use]
    pub const fn stream_compression_memory(&self) -> usize {
        self.stream_compression_memory
    }

    /// Sets whether stream compression ([`CompressStream`]) may also encode messages field by
    /// field against the call's earlier ones (`FIELD_MESSAGE`), for clients that offer it. On
    /// by default; off, the server stream-compresses with zstd alone, as servers without field
    /// compression do.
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

    /// Returns the maximum `TrevRPC` frame size in bytes.
    #[must_use]
    pub const fn max_frame_size(&self) -> usize {
        self.frame_size
    }

    /// Returns the maximum number of concurrent transport connections.
    #[must_use]
    pub const fn max_concurrent_connections(&self) -> Option<usize> {
        self.connections
    }

    /// Returns the maximum number of concurrent streams per connection.
    #[must_use]
    pub const fn max_concurrent_streams_per_connection(&self) -> Option<usize> {
        self.streams_per_connection
    }

    /// Returns the maximum number of concurrent RPC requests.
    #[must_use]
    pub const fn max_concurrent_requests(&self) -> Option<usize> {
        self.requests
    }

    /// Returns whether the QUIC endpoint accepts 0-RTT early data; see
    /// [`ServerOptions::with_early_data`].
    #[must_use]
    pub const fn early_data(&self) -> bool {
        self.early_data
    }

    /// Accepts 0-RTT early data on QUIC connections that resume a session; off by default.
    /// [`Server::quic_config`] then sets the TLS configuration's `max_early_data_size`. Anyone on
    /// the path can replay early data, so a native call that arrives before the handshake
    /// completes runs at once only when its route has [`RouteOptions::with_early_data`], as
    /// generated code gives methods with the `early_data` method option; every other call
    /// waits until the handshake completes, which a replay never does. HTTP/3 and `WebTransport`
    /// connections, and connections behind trusted UDP load balancers, are served only once their
    /// handshake completes. A call that runs from early data runs before the client proved its
    /// address: a replay can come from any source address, unless address validation made the
    /// client prove it first, so do not key its rate limits or authorization on
    /// [`RequestContext::remote_addr`]. rustls accepts early data only from the sessions it stores
    /// (`ServerConfig::session_storage`, in memory by default), never with a `ticketer`, and takes
    /// each session out of the store when a client resumes it, so a replayed flight is not
    /// resumed. Servers behind a load balancer need a shared session store for clients to resume
    /// on another server.
    #[must_use]
    pub const fn with_early_data(mut self, early_data: bool) -> Self {
        self.early_data = early_data;
        self
    }

    /// Returns how long shutdown waits for the tasks of the calls it cancelled, and for
    /// connections to close, before it closes them.
    #[must_use]
    pub const fn graceful_shutdown_timeout(&self) -> Option<Duration> {
        self.shutdown_timeout
    }

    /// Returns the timeout allowed for receiving the initial request frame.
    #[must_use]
    pub const fn initial_request_timeout(&self) -> Option<Duration> {
        self.initial_request_timeout
    }

    /// Returns the maximum number of messages allowed on a stream.
    #[must_use]
    pub const fn max_stream_messages(&self) -> Option<usize> {
        self.stream_messages
    }

    /// Returns the maximum total body bytes allowed on a stream.
    #[must_use]
    pub const fn max_stream_body_size(&self) -> Option<usize> {
        self.stream_body_size
    }

    /// Returns the maximum time the request or response side of a stream may be quiet.
    #[must_use]
    pub const fn stream_idle_timeout(&self) -> Option<Duration> {
        self.stream_idle_timeout
    }

    /// Returns the time after which a connection whose peer stopped answering is closed. Keep-alives
    /// are sent at half of it.
    #[must_use]
    pub const fn connection_idle_timeout(&self) -> Option<Duration> {
        self.connection_idle_timeout
    }

    /// Returns how long data sent on a TCP connection may stay unacknowledged before the kernel
    /// drops the connection (`TCP_USER_TIMEOUT`, on Linux and Android): the connection idle
    /// timeout unless [`ServerOptions::with_tcp_user_timeout`] set another.
    #[must_use]
    pub const fn tcp_user_timeout(&self) -> Option<Duration> {
        match self.tcp_user_timeout {
            TcpUserTimeout::ConnectionIdleTimeout => self.connection_idle_timeout,
            TcpUserTimeout::Set(timeout) => Some(timeout),
            TcpUserTimeout::Disabled => None,
        }
    }

    /// Returns whether ordinary HTTP/3 POST requests are accepted. Off by default.
    #[must_use]
    pub const fn http_enabled(&self) -> bool {
        self.http_enabled
    }

    /// Returns the path shared by HTTP/3 `POST` RPCs and `WebTransport` sessions, `/trevrpc` by
    /// default.
    #[must_use]
    pub fn http_path(&self) -> &str {
        &self.http_path
    }

    /// Returns the HTTP/3 POST admission callback, if configured.
    #[must_use]
    pub const fn http_admission(&self) -> Option<&HttpAdmission> {
        self.http_admission.as_ref()
    }

    /// Returns whether `WebTransport` sessions are accepted. Off by default: every `WebTransport`
    /// CONNECT is answered with 404.
    #[must_use]
    pub const fn webtransport_enabled(&self) -> bool {
        self.webtransport_enabled
    }

    /// Returns the allowed `WebTransport` authorities, or an empty list to allow any authority.
    #[must_use]
    pub fn webtransport_allowed_authorities(&self) -> &[String] {
        &self.webtransport_allowed_authorities
    }

    /// Returns the allowed `WebTransport` origins. A request that carries an `Origin` header, as
    /// every browser does, is rejected unless its origin is listed here or an admission callback
    /// admits it; requests without an `Origin` are not affected.
    #[must_use]
    pub fn webtransport_allowed_origins(&self) -> &[String] {
        &self.webtransport_allowed_origins
    }

    /// Returns the `WebTransport` admission callback, if configured. When set, it replaces the
    /// authority and origin allowlists; the shared path is always checked first.
    #[must_use]
    pub const fn webtransport_admission(&self) -> Option<&WebTransportAdmission> {
        self.webtransport_admission.as_ref()
    }

    /// Returns the service for the HTTP requests `TrevRPC` does not claim, if configured.
    #[must_use]
    pub const fn http_fallback(&self) -> Option<&HttpFallback> {
        self.http_fallback.as_ref()
    }

    /// Returns whether HTTP requests for another name than their connection's TLS server name are
    /// answered with 421 Misdirected Request. On by default.
    #[must_use]
    pub const fn misdirected_request_check(&self) -> bool {
        self.misdirected_request_check
    }

    /// Returns the development certificate whose hashes the server publishes, if configured.
    #[cfg(feature = "dev-certificate")]
    #[must_use]
    pub const fn development_certificate(&self) -> Option<&DevelopmentCertificate> {
        self.development_certificate.as_ref()
    }

    /// Returns whether the server speaks HTTP: HTTP/3 on the endpoint and HTTP/2 or HTTP/1.1 on
    /// the TCP listener.
    pub(crate) const fn serves_http(&self) -> bool {
        self.http_enabled || self.webtransport_enabled || self.http_fallback.is_some()
    }

    /// Returns whether the TCP listener serves HTTP/2: RPCs, or the HTTP fallback.
    pub(crate) const fn serves_http2(&self) -> bool {
        self.http_enabled || self.http_fallback.is_some()
    }

    /// Returns whether the TCP listener serves HTTP/1.1: WebSocket sessions, or the HTTP fallback.
    pub(crate) const fn serves_http1(&self) -> bool {
        self.webtransport_enabled || self.http_fallback.is_some()
    }

    /// Returns whether `TrevRPC`, rather than the HTTP fallback, serves HTTP requests for `path`.
    pub(crate) fn claims_path(&self, path: &str) -> bool {
        (self.http_enabled || self.webtransport_enabled) && path == self.http_path
    }

    /// Answers a request with `method` for `path` when it is for the certificate hashes: the
    /// hashes of the development certificate, or a 404 without one, instead of passing the request
    /// to the HTTP fallback. `None` for every other path.
    pub(crate) fn certificate_hashes_response(
        &self,
        method: &http::Method,
        path: &str,
    ) -> Option<http::Response<crate::fallback::ResponseBody>> {
        let base = path.strip_suffix(crate::fallback::CERTIFICATE_HASHES_SUFFIX)?;
        if base != self.http_path.trim_end_matches('/') {
            return None;
        }
        #[cfg(feature = "dev-certificate")]
        if let Some(certificate) = &self.development_certificate {
            use http_body_util::BodyExt as _;
            return Some(
                certificate
                    .hashes_response(method)
                    .map(|body| body.map_err(|never| match never {}).boxed_unsync()),
            );
        }
        let _ = method;
        Some(crate::fallback::certificate_hashes_not_found())
    }

    /// Sets the maximum `TrevRPC` frame size in bytes.
    #[must_use]
    pub const fn with_max_frame_size(mut self, max_frame_size: usize) -> Self {
        self.frame_size = max_frame_size;
        self
    }

    /// Runs QUIC connections on `threads` threads of their own, each connection wholly on one of
    /// them, instead of on the runtime that serves; 0, the default, turns this off.
    ///
    /// Every operation on a Quinn stream takes its connection's lock, so one connection whose
    /// streams run on many threads spends much of its time handing that lock between them: on the
    /// bench host, a QUIC connection carrying 64 busy streams did 146k round trips per second on
    /// one thread and 110k on eight. Each of these threads runs a single-threaded Tokio runtime
    /// that owns whole connections, native and HTTP/3: their drivers, their streams, and the
    /// handlers of their calls, together with whatever those spawn. New connections go to the
    /// thread with the fewest.
    ///
    /// Handlers then share their connection's thread with every other connection on it: one that
    /// blocks or computes for long stalls them all, and `tokio::task::block_in_place` panics.
    /// Move such work to `tokio::task::spawn_blocking` or another runtime. When serving ends,
    /// tasks that handlers spawned on these threads are cancelled. `QMux`, HTTP/2 and WebSocket
    /// connections stay on the serving runtime. Starting the threads fails serving if the system
    /// refuses them.
    #[must_use]
    pub const fn with_connection_threads(mut self, threads: usize) -> Self {
        self.connection_threads = threads;
        self
    }

    /// Returns how many threads of their own QUIC connections run on; see
    /// [`ServerOptions::with_connection_threads`].
    #[must_use]
    pub const fn connection_threads(&self) -> usize {
        self.connection_threads
    }

    /// Returns when the QUIC endpoint validates client addresses; see [`AddressValidation`].
    #[must_use]
    pub const fn address_validation(&self) -> AddressValidation {
        self.address_validation
    }

    /// Sets when the QUIC endpoint validates client addresses; see [`AddressValidation`].
    #[must_use]
    pub const fn with_address_validation(mut self, address_validation: AddressValidation) -> Self {
        self.address_validation = address_validation;
        self
    }

    /// Sets the maximum number of concurrent transport connections.
    #[must_use]
    pub const fn with_max_concurrent_connections(
        mut self,
        max_concurrent_connections: Option<usize>,
    ) -> Self {
        self.connections = max_concurrent_connections;
        self
    }

    /// Sets the maximum number of concurrent streams per connection.
    #[must_use]
    pub const fn with_max_concurrent_streams_per_connection(
        mut self,
        max_concurrent_streams_per_connection: Option<usize>,
    ) -> Self {
        self.streams_per_connection = max_concurrent_streams_per_connection;
        self
    }

    /// Sets the maximum number of concurrent RPC requests.
    #[must_use]
    pub const fn with_max_concurrent_requests(
        mut self,
        max_concurrent_requests: Option<usize>,
    ) -> Self {
        self.requests = max_concurrent_requests;
        self
    }

    /// Sets how long shutdown waits for the tasks of the calls it cancelled, and for connections
    /// to close, before it closes them.
    #[must_use]
    pub const fn with_graceful_shutdown_timeout(
        mut self,
        graceful_shutdown_timeout: Option<Duration>,
    ) -> Self {
        self.shutdown_timeout = graceful_shutdown_timeout;
        self
    }

    /// Sets the timeout allowed for receiving the initial request frame.
    #[must_use]
    pub const fn with_initial_request_timeout(
        mut self,
        initial_request_timeout: Option<Duration>,
    ) -> Self {
        self.initial_request_timeout = initial_request_timeout;
        self
    }

    /// Sets the maximum number of messages allowed on a stream (none by default).
    #[must_use]
    pub const fn with_max_stream_messages(mut self, max_stream_messages: Option<usize>) -> Self {
        self.stream_messages = max_stream_messages;
        self
    }

    /// Sets the maximum total body bytes allowed on a stream (none by default).
    #[must_use]
    pub const fn with_max_stream_body_size(mut self, max_stream_body_size: Option<usize>) -> Self {
        self.stream_body_size = max_stream_body_size;
        self
    }

    /// Sets the maximum time the request or response side of a stream may be quiet before the call
    /// fails with `Unavailable` (none by default).
    #[must_use]
    pub const fn with_stream_idle_timeout(mut self, stream_idle_timeout: Option<Duration>) -> Self {
        self.stream_idle_timeout = stream_idle_timeout;
        self
    }

    /// Sets the time after which a QUIC or `QMux` connection whose peer stopped answering is
    /// closed (30 s by default); keep-alives are sent at half of it. `None` leaves the transports'
    /// own defaults.
    #[must_use]
    pub const fn with_connection_idle_timeout(
        mut self,
        connection_idle_timeout: Option<Duration>,
    ) -> Self {
        self.connection_idle_timeout = connection_idle_timeout;
        self
    }

    /// Sets how long data sent on a connection of the TCP listener may stay unacknowledged before
    /// the kernel drops the connection (`TCP_USER_TIMEOUT`, on Linux and Android; elsewhere it is
    /// not set), or `None` to leave it to the kernel.
    ///
    /// `QMux` restarts its idle timeout on every record sent, keep-alives included
    /// (draft-ietf-quic-qmux-02 section 7.1), so without it a client that vanishes while its
    /// connection still takes writes holds the connection until TCP gives up retransmitting, 15 to
    /// 30 minutes later on Linux. It defaults to the connection idle timeout (see
    /// [`ServerOptions::with_connection_idle_timeout`]), or none when that is disabled.
    #[must_use]
    pub const fn with_tcp_user_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.tcp_user_timeout = match timeout {
            Some(timeout) => TcpUserTimeout::Set(timeout),
            None => TcpUserTimeout::Disabled,
        };
        self
    }

    /// Enables or disables ordinary HTTP/3 `POST` RPCs (disabled by default).
    ///
    /// The `h3` ALPN is advertised by [`Server::quic_config`] only when HTTP/3, `WebTransport` or
    /// an HTTP fallback is enabled.
    #[must_use]
    pub const fn with_http_enabled(mut self, http_enabled: bool) -> Self {
        self.http_enabled = http_enabled;
        self
    }

    /// Sets the path shared by HTTP/3 `POST` RPCs and `WebTransport` sessions.
    #[must_use]
    pub fn with_http_path(mut self, http_path: impl Into<String>) -> Self {
        self.http_path = http_path.into();
        self
    }

    /// Sets the HTTP/3 POST admission callback.
    #[must_use]
    pub fn with_http_admission(mut self, http_admission: Option<HttpAdmission>) -> Self {
        self.http_admission = http_admission;
        self
    }

    /// Enables or disables `WebTransport` sessions (disabled by default).
    ///
    /// Enabled `WebTransport` still applies the shared path, then the authority and origin
    /// allowlists, or the admission callback when one is set. With no allowlists, requests that
    /// carry an `Origin` header (every browser) are denied, so browsers need an allowed origin or
    /// an admission callback.
    #[must_use]
    pub const fn with_webtransport_enabled(mut self, webtransport_enabled: bool) -> Self {
        self.webtransport_enabled = webtransport_enabled;
        self
    }

    /// Sets the `WebTransport` authorities allowed by the server.
    #[must_use]
    pub fn with_webtransport_allowed_authorities<I, S>(
        mut self,
        webtransport_allowed_authorities: I,
    ) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.webtransport_allowed_authorities = webtransport_allowed_authorities
            .into_iter()
            .map(Into::into)
            .collect();
        self
    }

    /// Sets the `WebTransport` origins allowed by the server, such as `https://app.example`.
    /// Origins compare as browsers serialize them: the scheme and host ignore case, and a default
    /// port equals no port. An entry that is not of the form `scheme://host[:port]`, such as
    /// `null`, matches nothing.
    #[must_use]
    pub fn with_webtransport_allowed_origins<I, S>(
        mut self,
        webtransport_allowed_origins: I,
    ) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.webtransport_allowed_origins = webtransport_allowed_origins
            .into_iter()
            .map(Into::into)
            .collect();
        self
    }

    /// Sets the `WebTransport` admission callback.
    #[must_use]
    pub fn with_webtransport_admission(
        mut self,
        webtransport_admission: Option<WebTransportAdmission>,
    ) -> Self {
        self.webtransport_admission = webtransport_admission;
        self
    }

    /// Sets the service for every HTTP request `TrevRPC` does not claim, such as the static
    /// content of a web application served from the same port.
    ///
    /// `TrevRPC` claims the HTTP path while HTTP RPCs or `WebTransport` are enabled; every other
    /// path, over HTTP/3, HTTP/2 and HTTP/1.1, goes to the fallback. Setting one serves those
    /// HTTP versions even when neither is enabled: [`Server::quic_config`] then advertises `h3`
    /// and [`Server::tcp_tls_config`] advertises `h2` and `http/1.1`. HTTP/1.1 and HTTP/2
    /// responses advertise HTTP/3 through `Alt-Svc` unless the service sets the header itself.
    ///
    /// A fallback request takes a stream slot of its connection like an RPC, so a connection at
    /// [`ServerOptions::max_concurrent_streams_per_connection`] answers it with 503. It does not
    /// count toward [`ServerOptions::max_concurrent_requests`], and admission does not apply to
    /// it. On shutdown the server waits for in-flight requests up to the graceful shutdown timeout.
    #[must_use]
    pub fn with_http_fallback(mut self, http_fallback: Option<HttpFallback>) -> Self {
        self.http_fallback = http_fallback;
        self
    }

    /// Enables or disables the misdirected request check (enabled by default).
    ///
    /// An HTTP request whose host is another name than the TLS server name (SNI) its client sent
    /// for the connection is answered with 421 Misdirected Request, over every HTTP version and
    /// whatever its path, before admission, RPCs, browser sessions, the certificate hashes or the
    /// HTTP fallback see it. Browsers send such requests when the certificate covers both names
    /// (connection coalescing), and retry them on a new connection after a 421, which a proxy that
    /// routes by SNI then sends to the right server. The port, a trailing dot and case do not
    /// count, and a connection without SNI, as a client opens to an IP address, or a request for
    /// an IP address is always served; an SNI that is an IP address counts as none. Each 421 is
    /// logged at debug level.
    ///
    /// Disable it to serve every host, as a server whose clients reach it through a proxy that
    /// terminates TLS and sends a server name of its own needs.
    #[must_use]
    pub const fn with_misdirected_request_check(mut self, enabled: bool) -> Self {
        self.misdirected_request_check = enabled;
        self
    }

    /// Sets the certificate of a local development server, whose hashes the server publishes for
    /// the JavaScript client's `fetchServerCertificateHashes` option: a web app mounts and proxies
    /// nothing.
    ///
    /// The server answers `GET` and `HEAD` requests for the HTTP path followed by
    /// `/certificate-hashes` with the hashes as JSON, over every HTTP version it speaks. The path
    /// is claimed whenever the server speaks HTTP. Without a certificate it answers 404, which tells the client that the browser trusts the
    /// certificate already, instead of passing the request to the HTTP fallback. Both responses
    /// allow any origin to read them.
    ///
    /// [`Server::quic_config`] and [`Server::tcp_tls_config`] replace the certificate resolver of
    /// their TLS configuration with this certificate, so that the server presents the certificate
    /// it publishes. The other TLS settings, such as client authentication and key logging, are
    /// left in place.
    #[cfg(feature = "dev-certificate")]
    #[must_use]
    pub fn with_development_certificate(
        mut self,
        development_certificate: Option<DevelopmentCertificate>,
    ) -> Self {
        self.development_certificate = development_certificate;
        self
    }
}

/// What an [`Authorizer`] decides on: the call's REQUEST frame, the client's address and the
/// transport.
#[derive(Clone, Copy, Debug)]
pub struct AuthorizationRequest<'a> {
    pub request: &'a RpcRequest,
    /// The client's address; see [`RequestContext::remote_addr`].
    pub remote_addr: Option<SocketAddr>,
    /// The transport the call arrived over; see [`RequestContext::transport`].
    pub transport: Option<TransportKind>,
    /// The encoded `google.protobuf.MethodOptions` of the method the call names; see
    /// [`RequestContext::method_options`]. `None` for a method the server does not have, and for
    /// a route registered by hand without options, so an authorizer that requires a session
    /// unless the options say otherwise treats unknown methods like every other method and does
    /// not tell callers which exist.
    pub method_options: Option<&'static [u8]>,
}

/// Authorizes calls before route lookup.
///
/// A call the server refuses for optimistic stream compression is replayed by the client and
/// authorized again, so an authorizer must not have side effects that a second authorization of
/// the same call would repeat: put those, such as counting calls against a rate limit, in an
/// [`Interceptor`], which runs once per handler invocation.
#[crate::async_trait]
pub trait Authorizer: Send + Sync + 'static {
    /// Authorizes a request after metadata validation but before route lookup.
    /// This intentionally avoids leaking method existence to unauthenticated callers.
    async fn authorize(
        &self,
        request: &AuthorizationRequest<'_>,
    ) -> std::result::Result<(), Status>;

    /// Authorizes a request like [`Authorizer::authorize`], and may add values for interceptors
    /// and the handler to `extensions`, which become the call's [`RequestContext::extensions`]:
    /// such as the user that verifying the request's session found, so that the handler need not
    /// look the session up again. The server calls this method, and by default it calls
    /// [`Authorizer::authorize`]. An authorizer that overrides it can implement `authorize` by
    /// calling it with empty extensions.
    ///
    /// A call the client replays after a refusal of optimistic stream compression is authorized
    /// again, with empty extensions, and its handler gets the extensions of that second
    /// authorization.
    ///
    /// # Errors
    ///
    /// A returned status rejects the call, and the server discards `extensions`.
    async fn authorize_with_extensions(
        &self,
        request: &AuthorizationRequest<'_>,
        extensions: &mut http::Extensions,
    ) -> std::result::Result<(), Status> {
        let _ = extensions;
        self.authorize(request).await
    }
}

/// Called once when a call that reached an [`Interceptor`] ends, with how it ended.
pub type Finish = Box<dyn FnOnce(&RpcFinished) + Send + 'static>;

/// Runs around the handler of every call, for what each call needs once, such as a tracing span,
/// a log line or a rate limit.
///
/// It runs after the authorizer, route lookup and the negotiation of stream compression,
/// immediately before the handler, so it runs once per handler invocation: a call the client
/// replays after a refusal of optimistic stream compression reaches it once, unlike the
/// [`Authorizer`]. It does not see request or response messages. Install interceptors with
/// [`Server::add_interceptor`].
#[crate::async_trait]
pub trait Interceptor: Send + Sync + 'static {
    /// Prepares the call, and returns a function the server calls once when the call ends, or
    /// `None`. It may add values for the handler to [`RequestContext::extensions_mut`].
    ///
    /// It runs on the call's task like the handler, so a call that ends while it runs drops it:
    /// at the call's deadline, when the client cancels the call or its connection closes, and
    /// when the server shuts down.
    ///
    /// # Errors
    ///
    /// A returned status ends the call instead, without running the handler or later
    /// interceptors. The finish functions of earlier interceptors still run.
    async fn intercept(
        &self,
        context: &mut RequestContext,
    ) -> std::result::Result<Option<Finish>, Status>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataValueAuthorizer {
    key: String,
    value: Vec<u8>,
}

impl MetadataValueAuthorizer {
    /// Creates an authorizer that accepts requests containing an exact metadata value.
    #[must_use]
    pub fn new(key: impl Into<String>, value: impl Into<Vec<u8>>) -> Self {
        let key = key.into();

        Self {
            key: normalize_metadata_key(&key),
            value: value.into(),
        }
    }

    /// Creates an authorizer that checks the `authorization` metadata for a bearer token. The token
    /// should be a `b64token`, so that a client can send it with [`bearer_metadata`].
    ///
    /// [`bearer_metadata`]: crate::bearer_metadata
    #[must_use]
    pub fn bearer(token: impl AsRef<str>) -> Self {
        Self::new(
            "authorization",
            format!("Bearer {}", token.as_ref()).into_bytes(),
        )
    }
}

#[crate::async_trait]
impl Authorizer for MetadataValueAuthorizer {
    async fn authorize(
        &self,
        request: &AuthorizationRequest<'_>,
    ) -> std::result::Result<(), Status> {
        if request
            .request
            .metadata
            .get(&self.key)
            .is_some_and(|value| constant_time_eq(value, &self.value))
        {
            Ok(())
        } else {
            Err(Status::unauthenticated("request is not authenticated"))
        }
    }
}

/// Runs authorizers in order, and authorizes a call only when every one of them does: the first
/// error ends the chain. [`Authorizer::authorize_with_extensions`] passes the same extensions to
/// each of them, so an authorizer sees the values the ones before it added.
#[derive(Clone, Default)]
pub struct AuthorizerChain(Vec<Arc<dyn Authorizer>>);

impl AuthorizerChain {
    /// Creates an empty chain, which authorizes every call.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends `authorizer`, which runs after those appended before it.
    #[must_use]
    pub fn with<A>(mut self, authorizer: A) -> Self
    where
        A: Authorizer,
    {
        self.0.push(Arc::new(authorizer));
        self
    }
}

impl std::fmt::Debug for AuthorizerChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AuthorizerChain({} authorizers)", self.0.len())
    }
}

#[crate::async_trait]
impl Authorizer for AuthorizerChain {
    async fn authorize(
        &self,
        request: &AuthorizationRequest<'_>,
    ) -> std::result::Result<(), Status> {
        self.authorize_with_extensions(request, &mut http::Extensions::new())
            .await
    }

    async fn authorize_with_extensions(
        &self,
        request: &AuthorizationRequest<'_>,
        extensions: &mut http::Extensions,
    ) -> std::result::Result<(), Status> {
        for authorizer in &self.0 {
            authorizer
                .authorize_with_extensions(request, extensions)
                .await?;
        }
        Ok(())
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let max_len = left.len().max(right.len());
    let mut diff = left.len() ^ right.len();

    for index in 0..max_len {
        let left = left.get(index).copied().unwrap_or(0);
        let right = right.get(index).copied().unwrap_or(0);
        diff |= usize::from(left ^ right);
    }

    diff == 0
}

pub trait Metrics: Send + Sync + 'static {
    /// Returns false to skip constructing metric events for metrics implementations that ignore them.
    fn enabled(&self) -> bool {
        true
    }

    /// Called inline on the RPC task. Implementations must not block. Panics are isolated.
    fn rpc_started(&self, _event: &RpcStarted) {}

    /// Called inline on the RPC task. Implementations must not block. Panics are isolated.
    fn rpc_finished(&self, _event: &RpcFinished) {}
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NoopMetrics;

impl Metrics for NoopMetrics {
    fn enabled(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcStarted {
    pub service: String,
    pub method: String,
    pub request_body_len: usize,
    /// Whether `service` and `method` name a method registered on the server. Otherwise they are
    /// whatever the client sent, unchecked, so metrics should not label measurements with them:
    /// the authorizer and other checks reject calls before the server looks up their method.
    pub registered: bool,
    /// The transport the call arrived over, as for [`RequestContext::transport`]: `None` for a
    /// call that did not arrive over one, such as one passed to [`Server::handle_request`].
    pub transport: Option<TransportKind>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcFinished {
    pub service: String,
    pub method: String,
    pub request_body_len: usize,
    pub response_body_len: usize,
    pub code: Code,
    pub elapsed: Duration,
    /// The status the call ended with, `None` when it succeeded: what the handler, an
    /// interceptor, the authorizer or a request or response stream failed with, or the status of
    /// a handler panic, before the server redacts it for the caller.
    ///
    /// Any `Internal` status, whether the handler returned it or the server made it of an error,
    /// reaches the caller as `Internal` with the message [`INTERNAL_SERVER_ERROR`]; this is the
    /// original, so a logging or tracing interceptor can say why the call failed. It stays on the
    /// server and is never sent, but it may contain what the caller must not see, so log it
    /// rather than return it. A status of another code is what the caller gets, and so is a call
    /// the server ends for another reason, such as an unknown method or a deadline.
    /// [`RpcFinished::code`] is its code.
    ///
    /// A call that ends without a status for the caller, because the caller cancelled it or the
    /// server ended it, is reported all the same: `Cancelled` when the caller reset or stopped
    /// the stream, `Unavailable` when the connection was lost or the server shut down, and
    /// `DeadlineExceeded` when the deadline passed while the response was being sent.
    pub error: Option<Status>,
    /// Whether `service` and `method` name a registered method, as for [`RpcStarted`].
    pub registered: bool,
    /// The transport the call arrived over, as for [`RpcStarted::transport`].
    pub transport: Option<TransportKind>,
}

/// The message of the `Internal` status a caller gets in place of every `Internal` status a call
/// ends with, whatever its message. The server keeps the original in [`RpcFinished::error`] and
/// logs it. Return the error that caused the failure with context, such as
/// `Status::unavailable(format!("load user: {error}"))` or a status of another code, rather than
/// an `Internal` status with a message for the caller.
pub const INTERNAL_SERVER_ERROR: &str = "internal server error";

/// The status to send a caller for a call that ended with `status`: an `Internal` status is
/// replaced by one that says nothing of its cause, as the Go server does.
pub(crate) fn wire_status(status: Status) -> Status {
    if status.code() == Code::Internal {
        Status::internal(INTERNAL_SERVER_ERROR)
    } else {
        status
    }
}

impl Default for ServerState {
    fn default() -> Self {
        Self {
            routes: Arc::new(HashMap::new()),
            options: ServerOptions::default(),
            authorizer: None,
            interceptors: Arc::new([]),
            metrics: Arc::new(NoopMetrics),
            compression: Ok(None),
            stream_budget: StreamBudget::new(DEFAULT_SERVER_MEMORY, true),
        }
    }
}

impl Server {
    /// Creates an empty server with default options.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The state to change, copied first if another clone shares it.
    fn state_mut(&mut self) -> &mut ServerState {
        Arc::make_mut(&mut self.inner)
    }

    /// Returns the maximum `TrevRPC` frame size in bytes.
    #[must_use]
    pub fn max_frame_size(&self) -> usize {
        self.inner.options.frame_size
    }

    /// Returns the server options.
    #[must_use]
    pub fn options(&self) -> &ServerOptions {
        &self.inner.options
    }

    /// Replaces all server options.
    pub fn set_options(&mut self, options: ServerOptions) -> &mut Self {
        let state = self.state_mut();
        state.compression = CompressionConfig::new(options.compression())
            .map(Some)
            .map_err(Error::into_status);
        state.stream_budget = StreamBudget::new(
            options.stream_compression_memory(),
            options.field_compression(),
        );
        state.options = options;
        self
    }

    /// The server's dictionaries, `None` before options set them, which means compression without
    /// a dictionary only.
    pub(crate) fn compression(&self) -> Option<&Arc<CompressionConfig>> {
        self.inner
            .compression
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
    }

    /// The memory stream compression may hold, `None` when it is disabled.
    pub(crate) fn stream_budget(&self) -> Option<&Arc<StreamBudget>> {
        self.inner.stream_budget.as_ref()
    }

    /// Fails when the configured compression is invalid; serving checks this first.
    pub(crate) fn check_compression(&self) -> Result<()> {
        self.inner
            .compression
            .as_ref()
            .map(|_| ())
            .map_err(|status| Error::from(status.clone()))
    }

    /// Installs an authorizer that runs before route lookup.
    pub fn set_authorizer<A>(&mut self, authorizer: A) -> &mut Self
    where
        A: Authorizer,
    {
        self.state_mut().authorizer = Some(Arc::new(authorizer));
        self
    }

    /// Removes any configured authorizer.
    pub fn clear_authorizer(&mut self) -> &mut Self {
        self.state_mut().authorizer = None;
        self
    }

    /// Adds an interceptor that runs around every handler, after those added before: the first
    /// added is the outermost, whose finish function runs last.
    pub fn add_interceptor<I>(&mut self, interceptor: I) -> &mut Self
    where
        I: Interceptor,
    {
        let state = self.state_mut();
        let mut interceptors = state.interceptors.to_vec();
        interceptors.push(Arc::new(interceptor));
        state.interceptors = interceptors.into();
        self
    }

    /// Removes every interceptor.
    pub fn clear_interceptors(&mut self) -> &mut Self {
        self.state_mut().interceptors = Arc::new([]);
        self
    }

    /// Installs metrics callbacks for RPC lifecycle events.
    pub fn set_metrics<M>(&mut self, metrics: M) -> &mut Self
    where
        M: Metrics,
    {
        self.state_mut().metrics = Arc::new(metrics);
        self
    }

    /// Returns the number of registered routes.
    #[must_use]
    pub fn route_count(&self) -> usize {
        self.inner.routes.len()
    }

    /// Registers a unary route handler for a method path, `/<service>/<method>`.
    ///
    /// # Panics
    ///
    /// Panics when `path` is not of the form `/<service>/<method>`.
    pub fn route<F, Fut>(&mut self, path: impl Into<String>, handler: F)
    where
        F: Fn(Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>>> + Send + 'static,
    {
        self.route_with_context(path, move |_context, body| handler(body));
    }

    /// Registers a unary route handler that receives request context, through which it may set
    /// response headers and trailing metadata.
    ///
    /// # Panics
    ///
    /// Panics when `path` is not of the form `/<service>/<method>`.
    pub fn route_with_context<F, Fut>(&mut self, path: impl Into<String>, handler: F)
    where
        F: Fn(RequestContext, Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>>> + Send + 'static,
    {
        self.route_with_options(path, RouteOptions::new(), handler);
    }

    /// Registers a unary route handler like [`Server::route_with_context`], with route options
    /// such as its message types.
    ///
    /// # Panics
    ///
    /// Panics when `path` is not of the form `/<service>/<method>`.
    pub fn route_with_options<F, Fut>(
        &mut self,
        path: impl Into<String>,
        options: RouteOptions,
        handler: F,
    ) where
        F: Fn(RequestContext, Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>>> + Send + 'static,
    {
        self.insert_route(
            path.into(),
            Route::Unary {
                handler: Arc::new(move |context, body| Box::pin(handler(context, body))),
                options,
            },
        );
    }

    /// Registers a streaming route handler for a method path, `/<service>/<method>`, and RPC kind.
    ///
    /// # Panics
    ///
    /// Panics when `path` is not of the form `/<service>/<method>`.
    pub fn route_streaming<F, Fut>(&mut self, path: impl Into<String>, kind: RpcKind, handler: F)
    where
        F: Fn(Bytes, BoxStream<Bytes>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<BoxStream<Vec<u8>>>> + Send + 'static,
    {
        self.route_streaming_with_context(path, kind, move |_context, body, stream| {
            handler(body, stream)
        });
    }

    /// Registers a streaming route handler that receives request context, through which it may set
    /// response headers before it returns and trailing metadata until its response stream ends.
    ///
    /// # Panics
    ///
    /// Panics when `path` is not of the form `/<service>/<method>`.
    pub fn route_streaming_with_context<F, Fut>(
        &mut self,
        path: impl Into<String>,
        kind: RpcKind,
        handler: F,
    ) where
        F: Fn(RequestContext, Bytes, BoxStream<Bytes>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<BoxStream<Vec<u8>>>> + Send + 'static,
    {
        self.route_streaming_with_options(path, kind, RouteOptions::new(), handler);
    }

    /// Registers a streaming route handler like [`Server::route_streaming_with_context`], with
    /// route options such as the [`MethodDelivery`] of its messages.
    ///
    /// # Panics
    ///
    /// Panics when `path` is not of the form `/<service>/<method>`, and when `options` let a
    /// client-streaming or bidirectional route take early data
    /// ([`RouteOptions::with_early_data`]).
    pub fn route_streaming_with_options<F, Fut>(
        &mut self,
        path: impl Into<String>,
        kind: RpcKind,
        options: RouteOptions,
        handler: F,
    ) where
        F: Fn(RequestContext, Bytes, BoxStream<Bytes>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<BoxStream<Vec<u8>>>> + Send + 'static,
    {
        self.insert_route(
            path.into(),
            Route::Streaming {
                kind,
                handler: Arc::new(move |context, body, stream| {
                    Box::pin(handler(context, body, stream))
                }),
                options,
            },
        );
    }

    /// Returns the delivery of the streaming route at `path`, or reliable when there is no such
    /// route.
    pub(crate) fn route_delivery(&self, path: &str) -> MethodDelivery {
        match self.inner.routes.get(path) {
            Some(Route::Streaming { kind, options, .. }) => options.delivery().effective(*kind),
            _ => MethodDelivery::RELIABLE,
        }
    }

    /// Whether calls to `path` get their ANSWER at dispatch, before the handler runs: those whose
    /// requests the server may stream-compress, so the client learns its answer while it still
    /// streams them.
    pub(crate) fn answers_at_dispatch(&self, path: &str) -> bool {
        self.route_compress_stream(path).requests
    }

    /// Whether the server refuses `request`, which [`Server::admit`] authorized: it is
    /// optimistic, but `stream`, what negotiation decided, does not decode its stream-compressed
    /// requests. A request for an unknown method, or of the wrong kind, gets that status instead,
    /// as without `optimistic`.
    pub(crate) fn refuses_optimistic(&self, request: &RpcRequest, stream: &ServerStream) -> bool {
        compression::refuses_optimistic(request, stream)
            && matches!(
                self.inner.routes.get(request.method.as_str()),
                Some(Route::Streaming { kind, .. }) if *kind == request.rpc_kind()
            )
    }

    /// The directions of the streaming route at `path` that may use stream compression, or none
    /// when there is no such route.
    pub(crate) fn route_compress_stream(&self, path: &str) -> CompressStream {
        match self.inner.routes.get(path) {
            Some(Route::Streaming { kind, options, .. }) => options
                .compress_stream()
                .effective(*kind)
                .without_unreliable_or_droppable(options.delivery()),
            _ => CompressStream::NONE,
        }
    }

    /// The priority of the responses of the route at `path` on calls whose request carries none.
    pub(crate) fn route_priority(&self, path: &str) -> Option<Priority> {
        match self.inner.routes.get(path) {
            Some(Route::Unary { options, .. } | Route::Streaming { options, .. }) => {
                options.priority()
            }
            None => None,
        }
    }

    /// Whether calls to `path` may run before the handshake of their connection completes: the
    /// route takes early data. False when there is no such route.
    pub(crate) fn route_early_data(&self, path: &str) -> bool {
        match self.inner.routes.get(path) {
            Some(Route::Unary { options, .. } | Route::Streaming { options, .. }) => {
                options.early_data()
            }
            None => false,
        }
    }

    /// The directions of the route at `path` that may be compressed without a dictionary, or none
    /// when there is no such route.
    pub(crate) fn route_compress(&self, path: &str) -> CompressMessages {
        match self.inner.routes.get(path) {
            Some(Route::Unary { options, .. } | Route::Streaming { options, .. }) => {
                options.compress()
            }
            None => CompressMessages::NONE,
        }
    }

    /// The encoded method options of the route at `path`, if it has them. Only an authorizer
    /// needs this lookup: the handler's route lookup yields the options of the call's context.
    fn route_method_options(&self, path: &str) -> Option<&'static [u8]> {
        match self.inner.routes.get(path)? {
            Route::Unary { options, .. } | Route::Streaming { options, .. } => {
                options.method_options()
            }
        }
    }

    /// The message types of the route at `path`, if it named them.
    pub(crate) fn route_message_types(&self, path: &str) -> Option<MessageTypes> {
        match self.inner.routes.get(path)? {
            Route::Unary { options, .. } | Route::Streaming { options, .. } => {
                options.message_types()
            }
        }
    }

    /// Inserts a route, replacing any earlier route for the same path.
    #[allow(clippy::panic)] // A malformed path is a programming error found at startup.
    fn insert_route(&mut self, path: String, route: Route) {
        if let Err(status) = validate_method_path(&path) {
            panic!("cannot register route: {}", status.message());
        }
        if let Route::Streaming { kind, options, .. } = &route
            && options.early_data()
            && kind.streams_requests()
        {
            panic!("cannot register route {path}: a {kind:?} route cannot take early data");
        }
        Arc::make_mut(&mut self.state_mut().routes).insert(path, route);
    }

    /// Handles a unary RPC request whose single message is `body`.
    ///
    /// Returns the response envelope on success, or the status the call failed with.
    pub async fn handle_request(
        &self,
        request: RpcRequest,
        body: Bytes,
    ) -> std::result::Result<ResponseEnvelope<Vec<u8>>, Status> {
        let cancellation = CancellationToken::new();
        let mut completion = self.start_call(&request, body.len(), &cancellation, false, None);
        self.handle_request_with_cancellation(
            request,
            body,
            cancellation,
            CallInfo::default(),
            &mut completion,
        )
        .await
    }

    /// Starts reporting a call of `request`, which `completion` ends however the call does, even
    /// when the caller drops the future that handles it.
    pub(crate) fn start_call(
        &self,
        request: &RpcRequest,
        request_body_len: usize,
        cancellation: &CancellationToken,
        streaming: bool,
        transport: Option<TransportKind>,
    ) -> CallCompletion {
        let completion = self.begin_call(
            request,
            request_body_len,
            Some(cancellation),
            streaming,
            transport,
        );
        let (service, method) = split_or_empty(&request.method);
        if streaming {
            tracing::info!(
                service,
                method,
                request_body_len,
                metadata_count = request.metadata.len(),
                kind = ?request.rpc_kind(),
                "streaming rpc started"
            );
        } else {
            tracing::info!(
                service,
                method,
                request_body_len,
                metadata_count = request.metadata.len(),
                "rpc started"
            );
        }
        completion
    }

    fn begin_call(
        &self,
        request: &RpcRequest,
        request_body_len: usize,
        cancellation: Option<&CancellationToken>,
        streaming: bool,
        transport: Option<TransportKind>,
    ) -> CallCompletion {
        CallCompletion::start(
            Arc::clone(&self.inner.metrics),
            Arc::from(request.method.as_str()),
            self.inner.routes.contains_key(request.method.as_str()),
            transport,
            streaming,
            request_body_len,
            cancellation.cloned(),
        )
    }

    /// Handles a unary call of `request`, reporting its end to `completion` before it returns.
    ///
    /// The call can end while this future runs, and then it is dropped: `completion` is the
    /// caller's, so the finish functions of the interceptors that ran by then are not lost.
    pub(crate) async fn handle_request_with_cancellation(
        &self,
        request: RpcRequest,
        body: Bytes,
        cancellation: CancellationToken,
        info: CallInfo,
        completion: &mut CallCompletion,
    ) -> std::result::Result<ResponseEnvelope<Vec<u8>>, Status> {
        let (deadline, extensions) = match self
            .admit(&request, info.remote_addr, info.transport, &cancellation)
            .await
        {
            Ok(Admitted {
                deadline,
                extensions,
            }) => (deadline, extensions),
            Err(status) => return completion.finish_response(Err(status)),
        };
        completion.set_deadline(deadline);

        let Some(Route::Unary { handler, options }) =
            self.inner.routes.get(request.method.as_str())
        else {
            return completion.finish_response(Err(Status::unimplemented(format!(
                "unknown RPC method {}",
                request.method
            ))));
        };
        let kind = request.rpc_kind();
        let request_priority = request.priority();
        let metadata = request.metadata;
        let mut context = RequestContext::from_parts(
            completion.path(),
            kind,
            metadata,
            request_priority,
            deadline,
            cancellation.clone(),
            info,
            options.method_options(),
        );
        context.extensions = extensions;
        let response_metadata = context.response.clone();
        if let Err(status) = self
            .intercept(&mut context, deadline, &cancellation, completion)
            .await
        {
            return completion.finish_response(Err(status));
        }

        let span = context.span.clone();
        let result = match span.in_scope(|| invoke_unary_handler(handler, context, body)) {
            Ok(future) => {
                match run_handler_with_deadline(
                    future.instrument(span.clone()),
                    deadline,
                    &cancellation,
                )
                .await
                {
                    Ok(Ok(message)) => {
                        // A message that cannot be framed fails the call here, while its end is
                        // still unreported, rather than at the write.
                        match crate::framing::validate_payload_len(
                            message.len(),
                            self.max_frame_size(),
                        ) {
                            Ok(()) => {
                                let headers = response_metadata.take_headers();
                                Ok(ResponseEnvelope::new(message)
                                    .with_headers(headers)
                                    .with_metadata(response_metadata.take_metadata()))
                            }
                            Err(error) => Err(error.into_status()),
                        }
                    }
                    Ok(Err(error)) => Err(error.into_status()),
                    Err(status) => Err(status),
                }
            }
            Err(status) => Err(status),
        };

        completion.finish_response(result)
    }

    /// Handles a streaming RPC request and returns response frames.
    ///
    /// `body` is the single request message of a server-streaming call and empty for the other
    /// kinds, whose messages arrive on `request_body`.
    pub async fn handle_streaming_request(
        &self,
        request: RpcRequest,
        body: Bytes,
        request_body: BoxStream<Bytes>,
    ) -> BoxStream<ResponseFrame> {
        let cancellation = CancellationToken::new();
        let mut completion = self.start_call(&request, body.len(), &cancellation, true, None);
        let frames = self
            .handle_streaming_request_with_cancellation(
                request,
                body,
                request_body,
                None,
                cancellation,
                CallInfo::default(),
                &mut completion,
            )
            .await;
        Box::pin(CompletedFrames::new(frames, completion))
    }

    /// Handles a streaming call of `request` and returns its response frames, unredacted.
    ///
    /// `admitted` is set for a call that [`Server::admit`] already validated and authorized;
    /// otherwise that happens here. Whoever sends the frames passes each through
    /// [`CallCompletion::frame`], which reports the end of the call as its terminal STATUS passes
    /// and redacts what it sends. A failure that ends the call before the handler runs is
    /// reported to `completion` already.
    #[expect(
        clippy::too_many_arguments,
        reason = "each is a part of the call that is moved into the handler or kept by the caller"
    )]
    pub(crate) async fn handle_streaming_request_with_cancellation(
        &self,
        request: RpcRequest,
        body: Bytes,
        request_body: BoxStream<Bytes>,
        admitted: Option<Admitted>,
        cancellation: CancellationToken,
        info: CallInfo,
        completion: &mut CallCompletion,
    ) -> BoxStream<ResponseFrame> {
        let admission = match admitted {
            Some(admitted) => Ok(admitted),
            None => {
                self.admit(&request, info.remote_addr, info.transport, &cancellation)
                    .await
            }
        };
        let (deadline, extensions) = match admission {
            Ok(Admitted {
                deadline,
                extensions,
            }) => (deadline, extensions),
            Err(status) => return finish_with_status(completion, status),
        };
        completion.set_deadline(deadline);
        let stream_limits = StreamLimits::from_options(self.options(), deadline);
        let request_body =
            limit_stream(request_body, stream_limits, "request", cancellation.clone());

        let Some(Route::Streaming {
            kind,
            handler,
            options,
        }) = self.inner.routes.get(request.method.as_str())
        else {
            let status =
                Status::unimplemented(format!("unknown streaming RPC method {}", request.method));
            return finish_with_status(completion, status);
        };

        let request_kind = request.rpc_kind();
        if request_kind != *kind {
            let status = Status::invalid_argument(format!(
                "streaming RPC kind mismatch for {}: expected {:?}, got {:?}",
                request.method, kind, request_kind
            ));
            return finish_with_status(completion, status);
        }

        let request_priority = request.priority();
        let metadata = request.metadata;
        let mut context = RequestContext::from_parts(
            completion.path(),
            request_kind,
            metadata,
            request_priority,
            deadline,
            cancellation.clone(),
            info,
            options.method_options(),
        );
        context.extensions = extensions;
        let response_metadata = context.response.clone();
        let intercepted = self
            .intercept(&mut context, deadline, &cancellation, completion)
            .await;
        let span = context.span.clone();
        let handler_result = match intercepted {
            Ok(()) => match span
                .in_scope(|| invoke_streaming_handler(handler, context, body, request_body))
            {
                Ok(future) => {
                    run_handler_with_deadline(
                        future.instrument(span.clone()),
                        deadline,
                        &cancellation,
                    )
                    .await
                }
                Err(status) => Err(status),
            },
            Err(status) => Err(status),
        };

        match handler_result {
            Err(status) => finish_with_status(completion, status),
            Ok(Ok(response_body)) => {
                let headers = response_metadata.take_headers();
                server_response_stream(
                    instrument_stream(response_body, span),
                    headers,
                    response_metadata,
                    stream_limits,
                    self.max_frame_size(),
                    cancellation,
                )
            }
            Ok(Err(error)) => finish_with_status(completion, error.into_status()),
        }
    }

    /// Runs the interceptors on `context`, the handler's, and adds the finish functions they
    /// return to `completion` as they do, so that they are kept if the call ends before the last
    /// one returns. Fails with the status that ends the call instead of the handler, if one did.
    async fn intercept(
        &self,
        context: &mut RequestContext,
        deadline: Option<Instant>,
        cancellation: &CancellationToken,
        completion: &mut CallCompletion,
    ) -> std::result::Result<(), Status> {
        for interceptor in self.inner.interceptors.iter() {
            let span = context.span.clone();
            let intercepted = with_deadline(
                CatchUnwindFuture::new(interceptor.intercept(context)).instrument(span),
                deadline,
            )
            .await;
            completion.set_span(context.span.clone());
            match intercepted {
                Ok(Ok(Ok(finish))) => {
                    if let Some(finish) = finish {
                        completion.add_finish(finish);
                    }
                }
                Ok(Ok(Err(status))) => return Err(status),
                Ok(Err(_)) => {
                    tracing::error!(method = context.full_method(), "RPC interceptor panicked");
                    return Err(Status::internal("RPC interceptor panicked"));
                }
                Err(status) => {
                    if status.code() == Code::DeadlineExceeded {
                        cancellation.cancel(CancellationSource::Deadline);
                    }
                    return Err(status);
                }
            }
        }
        Ok(())
    }

    /// Validates `request` from the client at `remote_addr`, which arrived over `transport`, and
    /// runs the authorizer.
    pub(crate) async fn admit(
        &self,
        request: &RpcRequest,
        remote_addr: Option<SocketAddr>,
        transport: Option<TransportKind>,
        cancellation: &CancellationToken,
    ) -> std::result::Result<Admitted, Status> {
        validate_metadata(&request.metadata)?;
        request.validate_protocol()?;
        let deadline = request_deadline(request)?;

        let mut extensions = http::Extensions::new();
        if let Some(authorizer) = &self.inner.authorizer {
            let authorization = AuthorizationRequest {
                request,
                remote_addr,
                transport,
                method_options: self.route_method_options(&request.method),
            };
            let authorized = authorizer.authorize_with_extensions(&authorization, &mut extensions);
            match with_deadline(authorized, deadline).await {
                Ok(result) => result?,
                Err(status) => {
                    if status.code() == Code::DeadlineExceeded {
                        cancellation.cancel(CancellationSource::Deadline);
                    }
                    return Err(status);
                }
            }
        }

        Ok(Admitted {
            deadline,
            extensions,
        })
    }

    /// Reports a call that arrived over `transport` and is refused before it is dispatched, which
    /// no handler or interceptor sees: it starts and ends with `status`.
    pub(crate) fn record_rejected_request(
        &self,
        request: &RpcRequest,
        request_body_len: usize,
        transport: Option<TransportKind>,
        status: &Status,
    ) {
        self.begin_call(request, request_body_len, None, true, transport)
            .finish(Some(status));
    }

    /// Reports a stream that arrived over `transport` and whose request cannot be read, which has
    /// no method.
    pub(crate) fn record_pre_handler_failure(
        &self,
        transport: Option<TransportKind>,
        status: &Status,
    ) {
        CallCompletion::start(
            Arc::clone(&self.inner.metrics),
            Arc::from(""),
            false,
            transport,
            true,
            0,
            None,
        )
        .finish(Some(status));
    }
}

/// Ends a streaming call that failed before it had a response with `status`, which is the only
/// frame of its response.
fn finish_with_status(completion: &mut CallCompletion, status: Status) -> BoxStream<ResponseFrame> {
    completion.conclude(Some(&status));
    status_stream(status)
}

/// A call that [`Server::admit`] validated and authorized.
#[derive(Clone, Debug)]
pub(crate) struct Admitted {
    /// The call's deadline, from its timeout.
    pub(crate) deadline: Option<Instant>,
    /// The values the authorizer passed to the handler; see
    /// [`Authorizer::authorize_with_extensions`].
    pub(crate) extensions: http::Extensions,
}

async fn with_deadline<T, F>(future: F, deadline: Option<Instant>) -> std::result::Result<T, Status>
where
    F: Future<Output = T>,
{
    match remaining_deadline(deadline)? {
        Some(timeout) => tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| Status::deadline_exceeded("RPC deadline exceeded")),
        None => Ok(future.await),
    }
}

fn invoke_unary_handler(
    handler: &UnaryHandler,
    context: RequestContext,
    body: Bytes,
) -> std::result::Result<UnaryHandlerFuture, Status> {
    catch_unwind(AssertUnwindSafe(|| handler(context, body)))
        .map_err(|_| Status::internal("RPC handler panicked"))
}

fn invoke_streaming_handler(
    handler: &StreamingHandler,
    context: RequestContext,
    body: Bytes,
    request_body: BoxStream<Bytes>,
) -> std::result::Result<StreamingHandlerFuture, Status> {
    catch_unwind(AssertUnwindSafe(|| handler(context, body, request_body)))
        .map_err(|_| Status::internal("RPC handler panicked"))
}

async fn run_handler_with_deadline<T, F>(
    future: F,
    deadline: Option<Instant>,
    cancellation: &CancellationToken,
) -> std::result::Result<T, Status>
where
    F: Future<Output = T> + Unpin,
{
    let result = with_deadline(CatchUnwindFuture::new(future), deadline).await;
    match result {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(_)) => Err(Status::internal("RPC handler panicked")),
        Err(status) => {
            if status.code() == Code::DeadlineExceeded {
                cancellation.cancel(CancellationSource::Deadline);
            }
            Err(status)
        }
    }
}

struct CatchUnwindFuture<F> {
    future: F,
}

impl<F> CatchUnwindFuture<F> {
    const fn new(future: F) -> Self {
        Self { future }
    }
}

impl<F> Future for CatchUnwindFuture<F>
where
    F: Future + Unpin,
{
    type Output = std::thread::Result<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let future = &mut self.future;

        match catch_unwind(AssertUnwindSafe(|| Pin::new(future).poll(cx))) {
            Ok(Poll::Ready(result)) => Poll::Ready(Ok(result)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

fn request_deadline(request: &RpcRequest) -> std::result::Result<Option<Instant>, Status> {
    if request.timeout_nanos == 0 {
        return Ok(None);
    }

    if request.timeout_nanos > i64::MAX.unsigned_abs() {
        return Err(Status::invalid_argument("RPC timeout is too large"));
    }

    Instant::now()
        .checked_add(Duration::from_nanos(request.timeout_nanos))
        .map(Some)
        .ok_or_else(|| Status::invalid_argument("RPC timeout overflowed"))
}

fn remaining_deadline(deadline: Option<Instant>) -> std::result::Result<Option<Duration>, Status> {
    let Some(deadline) = deadline else {
        return Ok(None);
    };

    deadline
        .checked_duration_since(Instant::now())
        .map(Some)
        .ok_or_else(|| Status::deadline_exceeded("RPC deadline exceeded"))
}

fn status_stream(status: Status) -> BoxStream<ResponseFrame> {
    crate::stream::from_iter([ResponseFrame::Status(status)])
}

#[derive(Clone, Copy)]
struct StreamLimits {
    max_messages: Option<usize>,
    max_body_size: Option<usize>,
    idle_timeout: Option<Duration>,
    deadline: Option<Instant>,
}

impl StreamLimits {
    const fn from_options(options: &ServerOptions, deadline: Option<Instant>) -> Self {
        Self {
            max_messages: options.max_stream_messages(),
            max_body_size: options.max_stream_body_size(),
            idle_timeout: options.stream_idle_timeout(),
            deadline,
        }
    }
}

struct LimitedStream {
    inner: BoxStream<Bytes>,
    limits: StreamLimits,
    timer: StreamTimer,
    direction: &'static str,
    cancellation: CancellationToken,
    messages: usize,
    body_size: usize,
    done: bool,
}

fn limit_stream(
    inner: BoxStream<Bytes>,
    limits: StreamLimits,
    direction: &'static str,
    cancellation: CancellationToken,
) -> BoxStream<Bytes> {
    Box::pin(LimitedStream {
        inner,
        limits,
        timer: StreamTimer::new(limits),
        direction,
        cancellation,
        messages: 0,
        body_size: 0,
        done: false,
    })
}

impl Stream for LimitedStream {
    type Item = Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        let polled = this
            .timer
            .poll_item(&mut this.inner, this.direction, &this.cancellation, cx);
        let body = match std::task::ready!(polled) {
            Ok(Some(body)) => body,
            Ok(None) => {
                this.done = true;
                return Poll::Ready(None);
            }
            Err(error) => {
                this.done = true;
                return Poll::Ready(Some(Err(error)));
            }
        };
        let checked = check_stream_limits(
            this.direction,
            this.limits,
            &mut this.messages,
            &mut this.body_size,
            body.len(),
        );
        if checked.is_err() {
            this.done = true;
        }
        Poll::Ready(Some(checked.map(|()| body)))
    }
}

/// The deadline and idle timeout of one direction of a streaming call.
///
/// The deadline's timer is made once and polled with every item, and the idle timer is armed only
/// when the stream has to wait, so an item that is ready reads no clock and arms no timer. Making
/// a timer for every item instead took a tenth of a server's time in a busy server-stream.
struct StreamTimer {
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    idle_timeout: Option<Duration>,
    idle: Option<Pin<Box<tokio::time::Sleep>>>,
    /// The stream returned `Pending` since it last yielded, which armed the idle timer.
    waiting: bool,
}

impl StreamTimer {
    fn new(limits: StreamLimits) -> Self {
        Self {
            deadline: limits.deadline.map(|deadline| {
                Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(
                    deadline,
                )))
            }),
            idle_timeout: limits.idle_timeout,
            idle: None,
            waiting: false,
        }
    }

    /// Polls `inner` for its next item, failing once the call's deadline passes or once the
    /// stream's idle timeout runs out while it waits.
    fn poll_item<T>(
        &mut self,
        inner: &mut BoxStream<T>,
        direction: &'static str,
        cancellation: &CancellationToken,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<T>>> {
        Poll::Ready(match std::task::ready!(self.poll_next(inner, cx)) {
            Ok(item) => item.transpose(),
            Err(reason) => {
                reason.cancel(cancellation);
                Err(Error::from(reason.status(direction)))
            }
        })
    }

    /// Polls `inner` for its next item, failing once the deadline passes or once the idle timeout
    /// runs out after `inner` returned `Pending`.
    fn poll_next<T>(
        &mut self,
        inner: &mut BoxStream<T>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<Option<Result<T>>, StreamTimeoutReason>> {
        if let Some(deadline) = &mut self.deadline
            && deadline.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(Err(StreamTimeoutReason::Deadline));
        }
        if let Poll::Ready(item) = inner.as_mut().poll_next(cx) {
            self.waiting = false;
            return Poll::Ready(Ok(item));
        }
        if let Some(timeout) = self.idle_timeout {
            let idle = self
                .idle
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
            if !self.waiting {
                self.waiting = true;
                let now = tokio::time::Instant::now();
                idle.as_mut().reset(now.checked_add(timeout).unwrap_or(now));
            }
            if idle.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(StreamTimeoutReason::Idle));
            }
        }
        Poll::Pending
    }
}

fn check_stream_limits(
    direction: &str,
    limits: StreamLimits,
    messages: &mut usize,
    body_size: &mut usize,
    item_len: usize,
) -> Result<()> {
    check_stream_message_body_limits(
        direction,
        limits.max_messages,
        limits.max_body_size,
        messages,
        body_size,
        item_len,
    )
}

pub(crate) fn check_stream_message_body_limits(
    direction: &str,
    max_messages: Option<usize>,
    max_body_size: Option<usize>,
    messages: &mut usize,
    body_size: &mut usize,
    item_len: usize,
) -> Result<()> {
    crate::limits::count_within(*messages, max_messages)
        .map_err(|max| crate::limits::too_many_messages(direction, max))?;

    *messages = messages.saturating_add(1);
    check_stream_body_limit(direction, max_body_size, body_size, item_len)
}

/// Adds `len` bytes to a stream's running body size and checks it against the limit.
pub(crate) fn check_stream_body_limit(
    direction: &str,
    max_body_size: Option<usize>,
    body_size: &mut usize,
    len: usize,
) -> Result<()> {
    *body_size = body_size.saturating_add(len);
    crate::limits::bytes_within(*body_size, max_body_size)
        .map_err(|max| crate::limits::body_too_large(direction, max))
}

/// What a request stream may still send: a count of messages and a total of bytes.
///
/// Frames of unknown type count toward the byte total, so they cannot hold a stream open for free.
/// The single message of a unary or server-streaming call is bounded by the frame size instead
/// and is not charged.
#[derive(Debug)]
pub struct RequestBudget {
    tally: Tally,
    /// The dictionaries compressed request messages may use.
    pub(crate) accept: Accept,
    /// The decompressing state of stream-compressed request messages, when the server enabled
    /// them.
    pub(crate) stream: Option<Inflater>,
    /// Where the request stream's `DATAGRAM_COUNT` is recorded, for a call that receives request
    /// datagrams.
    pub(crate) datagrams: Announced,
    /// Where the request stream's `STREAM_COUNT` is recorded, for a call that receives request
    /// message streams.
    pub(crate) streams: Announced,
    /// Set when a request message stream fails the call, for a call that receives them.
    pub(crate) stream_failure: Option<Failure>,
    /// Where the request stream's `PRIORITY_UPDATE` frames go, for a call that takes them.
    pub(crate) priority_updates: Option<PriorityUpdates>,
}

impl RequestBudget {
    pub(crate) const fn new(max_messages: Option<usize>, max_body_size: Option<usize>) -> Self {
        Self {
            tally: Tally::new(max_messages, max_body_size),
            accept: Accept::None,
            stream: None,
            datagrams: Announced::none(),
            streams: Announced::none(),
            stream_failure: None,
            priority_updates: None,
        }
    }

    pub(crate) const fn from_options(options: &ServerOptions) -> Self {
        Self::new(
            options.max_stream_messages(),
            options.max_stream_body_size(),
        )
    }

    /// Charges one streamed request message.
    pub(crate) fn charge_message(&mut self, len: usize) -> Result<()> {
        self.tally.charge_message("request", len)
    }

    /// Charges a skipped frame by its wire length.
    pub(crate) fn charge_skipped(&mut self, wire_len: usize) -> Result<()> {
        self.tally.charge_bytes("request", wire_len)
    }

    /// Shares the budget's counters with the tasks that read the call's request message streams,
    /// which charge them as the call's own reader does.
    pub(crate) fn share_tally(&mut self) -> SharedTally {
        self.tally.share("request")
    }
}

#[derive(Clone, Copy)]
enum StreamTimeoutReason {
    Deadline,
    Idle,
}

impl StreamTimeoutReason {
    fn status(self, direction: &str) -> Status {
        match self {
            Self::Deadline => Status::deadline_exceeded("RPC deadline exceeded"),
            Self::Idle => Status::unavailable(format!("{direction} stream idle timeout")),
        }
    }

    fn cancel(self, cancellation: &CancellationToken) {
        if matches!(self, Self::Deadline) {
            cancellation.cancel(CancellationSource::Deadline);
        }
    }
}

/// Produces the frames of a streaming call's response: its headers first, as soon as the handler
/// returns and before the first message is polled, then its messages, then the terminal status.
///
/// A failure ends the stream with an `Err`, and success with the `OK` status. The stream does not
/// report the end of the call or redact what fails it: whoever sends the frames passes them
/// through [`CallCompletion::frame`], so that the call ends in one place whatever stops it.
struct ServerResponseStream {
    inner: BoxStream<Vec<u8>>,
    /// Response headers still to send. Empty headers are never sent.
    headers: Option<Metadata>,
    /// Where the trailing metadata of the final `OK` status comes from.
    metadata: ResponseMetadata,
    response_body_len: usize,
    limits: StreamLimits,
    /// The largest message that fits a frame.
    max_frame_size: usize,
    timer: StreamTimer,
    cancellation: CancellationToken,
    messages: usize,
    done: bool,
}

impl ServerResponseStream {
    fn new(
        inner: BoxStream<Vec<u8>>,
        headers: Metadata,
        metadata: ResponseMetadata,
        limits: StreamLimits,
        max_frame_size: usize,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            inner,
            headers: (!headers.is_empty()).then_some(headers),
            metadata,
            response_body_len: 0,
            limits,
            max_frame_size,
            timer: StreamTimer::new(limits),
            cancellation,
            messages: 0,
            done: false,
        }
    }
}

/// Polls `stream` in `span`, unless it is [`tracing::Span::none`].
fn instrument_stream<T: Send + 'static>(stream: BoxStream<T>, span: tracing::Span) -> BoxStream<T> {
    if span.is_none() {
        return stream;
    }
    Box::pin(InstrumentedStream { stream, span })
}

/// A stream polled in a span.
struct InstrumentedStream<T> {
    stream: BoxStream<T>,
    span: tracing::Span,
}

impl<T> Stream for InstrumentedStream<T> {
    type Item = Result<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let _entered = this.span.enter();
        this.stream.as_mut().poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

/// Frames a handler's response stream; see [`ServerResponseStream`].
fn server_response_stream(
    inner: BoxStream<Vec<u8>>,
    headers: Metadata,
    metadata: ResponseMetadata,
    limits: StreamLimits,
    max_frame_size: usize,
    cancellation: CancellationToken,
) -> BoxStream<ResponseFrame> {
    Box::pin(ServerResponseStream::new(
        inner,
        headers,
        metadata,
        limits,
        max_frame_size,
        cancellation,
    ))
}

impl Stream for ServerResponseStream {
    type Item = Result<ResponseFrame>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if let Some(headers) = this.headers.take() {
            return Poll::Ready(Some(Ok(ResponseFrame::Headers(headers))));
        }
        let polled = this
            .timer
            .poll_item(&mut this.inner, "response", &this.cancellation, cx);
        let frame = match std::task::ready!(polled) {
            Ok(Some(body)) => {
                // A message that does not fit a frame ends the call here, where the writer has
                // not yet been given anything it cannot send, and the messages before it still go.
                let checked = crate::framing::validate_payload_len(body.len(), this.max_frame_size)
                    .and_then(|()| {
                        check_stream_limits(
                            "response",
                            this.limits,
                            &mut this.messages,
                            &mut this.response_body_len,
                            body.len(),
                        )
                    });
                match checked {
                    Ok(()) => Ok(ResponseFrame::message(body)),
                    Err(error) => {
                        this.done = true;
                        Err(error)
                    }
                }
            }
            Err(error) => {
                this.done = true;
                Err(error)
            }
            Ok(None) => {
                this.done = true;
                Ok(ResponseFrame::Status(
                    Status::ok().with_metadata(this.metadata.take_metadata()),
                ))
            }
        };
        Poll::Ready(Some(frame))
    }
}

/// Splits a method path for metrics and logs, yielding empty names for a malformed path.
pub(crate) fn split_or_empty(path: &str) -> (&str, &str) {
    split_method_path(path).unwrap_or_default()
}

/// What the metrics label a call with: its method path, whether the server registers it, and the
/// transport it arrived over.
#[derive(Clone, Copy)]
pub(crate) struct MetricsCall<'a> {
    pub(crate) path: &'a str,
    pub(crate) registered: bool,
    pub(crate) transport: Option<TransportKind>,
}

pub(crate) fn record_rpc_started(
    metrics: &dyn Metrics,
    call: MetricsCall<'_>,
    request_body_len: usize,
) {
    if !metrics.enabled() {
        return;
    }

    let (service, method) = split_or_empty(call.path);
    let event = RpcStarted {
        service: service.to_owned(),
        method: method.to_owned(),
        request_body_len,
        registered: call.registered,
        transport: call.transport,
    };
    let _ = catch_unwind(AssertUnwindSafe(|| metrics.rpc_started(&event)));
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures_util::StreamExt;

    use crate::{Code, Error, ResponseFrame, RpcKind, RpcRequest, Status};

    use crate::Metadata;

    use super::{
        Authorizer, CancellationSource, CancellationToken, MetadataValueAuthorizer, Metrics,
        RequestContext, RpcFinished, Server, ServerOptions, StreamLimits, check_stream_limits,
    };

    #[test]
    fn the_tcp_user_timeout_follows_the_idle_timeout_unless_set() {
        let options = ServerOptions::new();
        assert_eq!(options.tcp_user_timeout(), Some(Duration::from_secs(30)));
        let idle = options
            .clone()
            .with_connection_idle_timeout(Some(Duration::from_secs(5)));
        assert_eq!(idle.tcp_user_timeout(), Some(Duration::from_secs(5)));
        let no_idle = options.clone().with_connection_idle_timeout(None);
        assert_eq!(no_idle.tcp_user_timeout(), None);
        let set = no_idle.with_tcp_user_timeout(Some(Duration::from_secs(7)));
        assert_eq!(set.tcp_user_timeout(), Some(Duration::from_secs(7)));
        let disabled = options.with_tcp_user_timeout(None);
        assert_eq!(disabled.tcp_user_timeout(), None);
    }

    #[derive(Clone, Default)]
    struct TestMetrics {
        started: Arc<Mutex<usize>>,
        finished: Arc<Mutex<Vec<Code>>>,
    }

    impl Metrics for TestMetrics {
        fn rpc_started(&self, _event: &super::RpcStarted) {
            let mut started = self
                .started
                .lock()
                .expect("metrics lock should not be poisoned");
            *started = started.saturating_add(1);
        }

        fn rpc_finished(&self, event: &RpcFinished) {
            self.finished
                .lock()
                .expect("metrics lock should not be poisoned")
                .push(event.code);
        }
    }

    impl TestMetrics {
        fn started_count(&self) -> usize {
            *self
                .started
                .lock()
                .expect("metrics lock should not be poisoned")
        }

        fn finished_codes(&self) -> Vec<Code> {
            self.finished
                .lock()
                .expect("metrics lock should not be poisoned")
                .clone()
        }
    }

    struct PanickingMetrics;

    impl Metrics for PanickingMetrics {
        fn rpc_started(&self, _event: &super::RpcStarted) {
            panic!("started");
        }

        fn rpc_finished(&self, _event: &RpcFinished) {
            panic!("finished");
        }
    }

    struct PendingAuthorizer;

    #[crate::async_trait]
    impl Authorizer for PendingAuthorizer {
        async fn authorize(
            &self,
            _request: &super::AuthorizationRequest<'_>,
        ) -> std::result::Result<(), Status> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn metadata_authorizer_allows_matching_requests() {
        let metrics = TestMetrics::default();
        let finished = Arc::clone(&metrics.finished);
        let mut server = Server::new();
        server.set_authorizer(MetadataValueAuthorizer::new(
            "Authorization",
            b"ok".to_vec(),
        ));
        server.set_metrics(metrics);
        server.route("/example.Greeter/SayHello", |_| async {
            Ok(b"hello".to_vec())
        });

        let mut request = RpcRequest::new("/example.Greeter/SayHello");
        request
            .metadata
            .insert("authorization".to_owned(), b"ok".to_vec());

        let response = server
            .handle_request(request, bytes::Bytes::new())
            .await
            .expect("authorized request should succeed");

        assert_eq!(response.message(), b"hello");
        assert_eq!(
            *finished
                .lock()
                .expect("metrics lock should not be poisoned"),
            vec![Code::Ok]
        );
    }

    #[tokio::test]
    async fn metadata_authorizer_rejects_missing_metadata() {
        let mut server = Server::new();
        server.set_authorizer(MetadataValueAuthorizer::new(
            "authorization",
            b"ok".to_vec(),
        ));
        server.route("/example.Greeter/SayHello", |_| async {
            Ok(b"hello".to_vec())
        });

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("missing metadata should be rejected");

        assert_eq!(status.code(), Code::Unauthenticated);
    }

    #[tokio::test]
    async fn metrics_panics_do_not_fail_request() {
        let mut server = Server::new();
        server.set_metrics(PanickingMetrics);
        server.route("/example.Greeter/SayHello", |_| async {
            Ok(b"hello".to_vec())
        });

        let response = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect("request should succeed despite panicking metrics");

        assert_eq!(response.message(), b"hello");
    }

    #[tokio::test]
    async fn unary_completion_metrics_are_exactly_once_for_terminal_statuses() {
        expect_unary_completion(
            |server| {
                server.route("/example.Greeter/SayHello", |_| async {
                    Ok(b"hello".to_vec())
                });
            },
            RpcRequest::new("/example.Greeter/SayHello"),
            Code::Ok,
        )
        .await;

        expect_unary_completion(
            |server| {
                server.route("/example.Greeter/Denied", |_| async {
                    Err(Error::from(Status::new(Code::PermissionDenied, "denied")))
                });
            },
            RpcRequest::new("/example.Greeter/Denied"),
            Code::PermissionDenied,
        )
        .await;

        expect_unary_completion(
            |server| {
                server.route("/example.Greeter/Panic", |_| async {
                    panic!("boom");
                });
            },
            RpcRequest::new("/example.Greeter/Panic"),
            Code::Internal,
        )
        .await;

        expect_unary_completion(
            |server| {
                server.set_authorizer(MetadataValueAuthorizer::bearer("token"));
                server.route("/example.Greeter/SayHello", |_| async {
                    Ok(b"hello".to_vec())
                });
            },
            RpcRequest::new("/example.Greeter/SayHello"),
            Code::Unauthenticated,
        )
        .await;

        expect_unary_completion(
            |server| {
                server.route("/example.Greeter/Slow", |_| async {
                    std::future::pending::<crate::Result<Vec<u8>>>().await
                });
            },
            RpcRequest::new("/example.Greeter/Slow").with_timeout_nanos(1_000_000),
            Code::DeadlineExceeded,
        )
        .await;

        let mut invalid_metadata = RpcRequest::new("/example.Greeter/SayHello");
        invalid_metadata
            .metadata
            .insert("Authorization".to_owned(), b"ok".to_vec());
        expect_unary_completion(
            |server| {
                server.route("/example.Greeter/SayHello", |_| async {
                    Ok(b"hello".to_vec())
                });
            },
            invalid_metadata,
            Code::InvalidArgument,
        )
        .await;
    }

    async fn expect_unary_completion(
        configure: impl FnOnce(&mut Server),
        request: RpcRequest,
        expected: Code,
    ) {
        let metrics = TestMetrics::default();
        let observed = metrics.clone();
        let mut server = Server::new();
        server.set_metrics(metrics);
        configure(&mut server);

        let code = server
            .handle_request(request, bytes::Bytes::new())
            .await
            .map_or_else(|status| status.code(), |_| Code::Ok);

        assert_eq!(code, expected);
        assert_eq!(observed.started_count(), 1);
        assert_eq!(observed.finished_codes(), vec![expected]);
    }

    #[tokio::test]
    async fn unary_handler_panics_return_internal() {
        let mut server = Server::new();
        server.route("/example.Greeter/Panic", |_| async {
            panic!("boom");
        });

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/Panic"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("a panicking handler should fail");

        assert_eq!(status.code(), Code::Internal);
    }

    #[tokio::test]
    async fn unary_handler_panics_after_yield_return_internal() {
        let mut server = Server::new();
        server.route("/example.Greeter/Panic", |_| async {
            tokio::task::yield_now().await;
            panic!("boom");
        });

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/Panic"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("a panicking handler should fail");

        assert_eq!(status.code(), Code::Internal);
    }

    #[tokio::test]
    async fn streaming_handler_panics_return_internal_status() {
        let mut server = Server::new();
        server.route_streaming(
            "/example.Greeter/Panic",
            RpcKind::ServerStreaming,
            |_, _| async {
                panic!("boom");
            },
        );
        let request = RpcRequest::new("/example.Greeter/Panic").with_kind(RpcKind::ServerStreaming);

        let mut response = server
            .handle_streaming_request(request, bytes::Bytes::new(), crate::stream::empty())
            .await;
        let frame = response
            .next()
            .await
            .expect("status frame should be emitted")
            .expect("status frame should not be transport error");

        assert_eq!(status_code(&frame), Some(Code::Internal));
    }

    #[tokio::test]
    async fn authorizer_is_bounded_by_rpc_timeout() {
        let metrics = TestMetrics::default();
        let finished = Arc::clone(&metrics.finished);
        let mut server = Server::new();
        server.set_authorizer(PendingAuthorizer);
        server.set_metrics(metrics);
        server.route("/example.Greeter/SayHello", |_| async {
            Ok(b"hello".to_vec())
        });
        let request = RpcRequest::new("/example.Greeter/SayHello").with_timeout_nanos(1_000_000);

        let status = server
            .handle_request(request, bytes::Bytes::new())
            .await
            .expect_err("the authorizer should hit the deadline");

        assert_eq!(status.code(), Code::DeadlineExceeded);
        assert_eq!(
            *finished
                .lock()
                .expect("metrics lock should not be poisoned"),
            vec![Code::DeadlineExceeded]
        );
    }

    #[tokio::test]
    async fn invalid_metadata_is_rejected_before_authorization() {
        let metrics = TestMetrics::default();
        let finished = Arc::clone(&metrics.finished);
        let mut server = Server::new();
        server.set_authorizer(MetadataValueAuthorizer::new(
            "authorization",
            b"ok".to_vec(),
        ));
        server.set_metrics(metrics);
        server.route("/example.Greeter/SayHello", |_| async {
            Ok(b"hello".to_vec())
        });

        let mut request = RpcRequest::new("/example.Greeter/SayHello");
        request
            .metadata
            .insert("Authorization".to_owned(), b"ok".to_vec());

        let status = server
            .handle_request(request, bytes::Bytes::new())
            .await
            .expect_err("invalid metadata should be rejected");

        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            *finished
                .lock()
                .expect("metrics lock should not be poisoned"),
            vec![Code::InvalidArgument]
        );
    }

    #[tokio::test]
    async fn unauthenticated_requests_do_not_leak_unknown_methods() {
        let mut server = Server::new();
        server.set_authorizer(MetadataValueAuthorizer::new(
            "authorization",
            b"ok".to_vec(),
        ));

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/Missing"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("unauthenticated requests should be rejected");

        assert_eq!(status.code(), Code::Unauthenticated);
    }

    #[tokio::test]
    async fn malformed_method_paths_are_rejected_before_route_lookup() {
        let mut server = Server::new();
        server.route("/example.Greeter/SayHello", |_| async {
            Ok(b"hello".to_vec())
        });

        for path in [
            "",
            "/",
            "example.Greeter/SayHello",
            "/example.Greeter",
            "/example.Greeter/",
            "//SayHello",
            "/example.Greeter/SayHello/",
            "/example.Greeter/SayHello/Extra",
            "/example.Greeter//SayHello",
        ] {
            let status = server
                .handle_request(RpcRequest::new(path), bytes::Bytes::new())
                .await
                .expect_err("a malformed path should be rejected");
            assert_eq!(status.code(), Code::InvalidArgument, "{path:?}");

            assert_eq!(
                streaming_status_code(&server, path).await,
                Some(Code::InvalidArgument),
                "{path:?}"
            );
        }
    }

    #[tokio::test]
    async fn the_authorizer_runs_before_the_route_lookup_of_a_well_formed_path() {
        let mut server = Server::new();
        server.set_authorizer(MetadataValueAuthorizer::bearer("secret"));

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/Missing"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("an unauthenticated request should be rejected");

        assert_eq!(status.code(), Code::Unauthenticated);
    }

    #[tokio::test]
    async fn unknown_well_formed_methods_are_unimplemented() {
        let mut server = Server::new();
        server.route("/example.Greeter/SayHello", |_| async {
            Ok(b"hello".to_vec())
        });

        for path in [
            "/example.Greeter/Missing",
            "/other.Service/SayHello",
            "/example/Greeter",
        ] {
            let status = server
                .handle_request(RpcRequest::new(path), bytes::Bytes::new())
                .await
                .expect_err("an unknown method should fail");
            assert_eq!(status.code(), Code::Unimplemented, "{path:?}");

            assert_eq!(
                streaming_status_code(&server, path).await,
                Some(Code::Unimplemented),
                "{path:?}"
            );
        }
    }

    #[tokio::test]
    async fn request_context_exposes_the_service_method_and_path() {
        let mut server = Server::new();
        server.route_with_context("/example.Greeter/SayHello", |context, _| async move {
            Ok(format!(
                "{}|{}|{}",
                context.service(),
                context.method(),
                context.full_method()
            )
            .into_bytes())
        });

        let response = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect("the call should succeed");

        assert_eq!(
            response.message().as_slice(),
            b"example.Greeter|SayHello|/example.Greeter/SayHello"
        );
    }

    #[test]
    fn request_contexts_of_malformed_paths_have_empty_names() {
        let context = RequestContext::new(&RpcRequest::new("no-slash"), None);

        assert_eq!(context.service(), "");
        assert_eq!(context.method(), "");
        assert_eq!(context.full_method(), "no-slash");
    }

    #[test]
    fn request_contexts_built_for_tests_record_response_metadata() {
        let request = RpcRequest::new("/example.Auth/Logout")
            .with_metadata(headers_of("authorization", b"Bearer abc"));
        let context = RequestContext::new(&request, None);
        assert_eq!(
            context.metadata(),
            &headers_of("authorization", b"Bearer abc")
        );
        assert!(context.response_headers().is_empty());
        assert!(context.response_metadata().is_empty());

        // A clone the handler keeps sets the metadata of the same call.
        let clone = context.clone();
        clone
            .set_response_header("X-Header", b"h".to_vec())
            .expect("the header is valid");
        clone
            .set_response_metadata("x-trailer", b"t".to_vec())
            .expect("the metadata is valid");

        assert_eq!(context.response_headers(), headers_of("x-header", b"h"));
        assert_eq!(context.response_metadata(), headers_of("x-trailer", b"t"));
    }

    #[test]
    #[should_panic(expected = "cannot register route")]
    fn registering_a_malformed_path_panics() {
        let mut server = Server::new();
        server.route("example.Greeter/SayHello", |_| async { Ok(Vec::new()) });
    }

    #[tokio::test]
    async fn metrics_events_keep_the_service_and_method() {
        #[derive(Default)]
        struct NamedMetrics {
            names: Arc<Mutex<Vec<(String, String)>>>,
        }

        impl Metrics for NamedMetrics {
            fn rpc_started(&self, event: &super::RpcStarted) {
                self.names
                    .lock()
                    .expect("metrics lock should not be poisoned")
                    .push((event.service.clone(), event.method.clone()));
            }

            fn rpc_finished(&self, event: &RpcFinished) {
                self.names
                    .lock()
                    .expect("metrics lock should not be poisoned")
                    .push((event.service.clone(), event.method.clone()));
            }
        }

        let metrics = NamedMetrics::default();
        let names = Arc::clone(&metrics.names);
        let mut server = Server::new();
        server.set_metrics(metrics);
        server.route("/example.Greeter/SayHello", |_| async { Ok(Vec::new()) });

        server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect("the call should succeed");

        let expected = ("example.Greeter".to_owned(), "SayHello".to_owned());
        assert_eq!(
            *names.lock().expect("metrics lock should not be poisoned"),
            [expected.clone(), expected]
        );
    }

    #[tokio::test]
    async fn unsupported_rpc_kinds_are_rejected_before_route_lookup() {
        let server = Server::new();
        let mut request = RpcRequest::new("/example.Greeter/Missing");
        request.kind = 99;

        let status = server
            .handle_request(request, bytes::Bytes::new())
            .await
            .expect_err("the kind should be rejected");

        assert_eq!(status.code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn cancellation_token_is_cloneable_and_first_writer_wins() {
        let cancellation = CancellationToken::new();
        let observer = cancellation.clone();

        assert!(cancellation.cancel(CancellationSource::PeerReset));
        assert!(!observer.cancel(CancellationSource::ServerShutdown));
        assert_eq!(observer.source(), Some(CancellationSource::PeerReset));
        assert_eq!(observer.cancelled().await, CancellationSource::PeerReset);
    }

    #[tokio::test]
    async fn cancellation_subscription_retains_cancel_before_await() {
        let cancellation = CancellationToken::new();
        let mut observer = cancellation.subscribe();

        assert!(cancellation.cancel(CancellationSource::PeerReset));

        tokio::time::timeout(Duration::from_secs(1), observer.changed())
            .await
            .expect("subscribed cancellation must not be lost before await")
            .expect("cancellation sender is retained by the token");
        assert_eq!(*observer.borrow(), Some(CancellationSource::PeerReset));
    }

    #[tokio::test]
    async fn cancellation_token_wakes_all_subscribers_without_lost_notifications() {
        let cancellation = CancellationToken::new();
        let mut observers = Vec::new();
        for _ in 0..32 {
            let observer = cancellation.clone();
            observers.push(tokio::spawn(async move { observer.cancelled().await }));
        }
        tokio::task::yield_now().await;

        assert!(cancellation.cancel(CancellationSource::ConnectionLost));

        for observer in observers {
            let source = tokio::time::timeout(Duration::from_secs(1), observer)
                .await
                .expect("every cancellation subscriber should wake")
                .expect("cancellation subscriber should not panic");
            assert_eq!(source, CancellationSource::ConnectionLost);
        }
    }

    #[tokio::test]
    async fn cloned_request_context_observes_deadline_cancellation() {
        let request = RpcRequest::new("/example.Greeter/Watch").with_kind(RpcKind::ServerStreaming);
        let context = RequestContext::new(
            &request,
            Some(std::time::Instant::now() + Duration::from_millis(1)),
        );
        let observer = context.clone();

        let source = tokio::time::timeout(Duration::from_secs(1), observer.cancelled_signal())
            .await
            .expect("deadline cancellation should be observed promptly");

        assert_eq!(source, CancellationSource::Deadline);
        assert_eq!(
            context.cancellation_source(),
            Some(CancellationSource::Deadline)
        );
    }

    #[test]
    fn observing_an_expired_deadline_commits_the_first_source() {
        let request = RpcRequest::new("/example.Greeter/Watch").with_kind(RpcKind::ServerStreaming);
        let context = RequestContext::new(
            &request,
            Some(
                std::time::Instant::now()
                    .checked_sub(Duration::from_millis(1))
                    .expect("test deadline should be representable"),
            ),
        );

        assert_eq!(
            context.cancellation_source(),
            Some(CancellationSource::Deadline)
        );
        assert!(!context.cancellation().cancel(CancellationSource::PeerReset));
        assert_eq!(
            context.cancellation_source(),
            Some(CancellationSource::Deadline)
        );
    }

    #[test]
    fn certificate_hashes_path_follows_the_http_path() {
        let hashes_path = |options: &ServerOptions, path: &str| {
            options
                .certificate_hashes_response(&http::Method::GET, path)
                .map(|response| response.status())
        };
        let http = ServerOptions::new().with_http_enabled(true);
        // Without a development certificate, the path stays `TrevRPC`'s and answers 404 with CORS.
        assert_eq!(
            hashes_path(&http, "/trevrpc/certificate-hashes"),
            Some(http::StatusCode::NOT_FOUND)
        );
        let response = http
            .certificate_hashes_response(&http::Method::GET, "/trevrpc/certificate-hashes")
            .unwrap();
        assert_eq!(
            response.headers()[http::header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "*"
        );
        for path in [
            "/certificate-hashes",
            "/other/certificate-hashes",
            "/trevrpc/x-certificate-hashes",
            "/trevrpc",
        ] {
            assert_eq!(hashes_path(&http, path), None, "{path}");
        }
        // Even when HTTP RPCs and WebTransport are disabled, the hashes path is reserved.
        assert_eq!(
            hashes_path(&ServerOptions::new(), "/trevrpc/certificate-hashes"),
            Some(http::StatusCode::NOT_FOUND)
        );
        let webtransport = ServerOptions::new()
            .with_webtransport_enabled(true)
            .with_http_path("/api/rpc/");
        assert!(hashes_path(&webtransport, "/api/rpc/certificate-hashes").is_some());
        let root = ServerOptions::new()
            .with_http_enabled(true)
            .with_http_path("/");
        assert!(hashes_path(&root, "/certificate-hashes").is_some());
    }

    #[cfg(feature = "dev-certificate")]
    #[test]
    fn development_certificate_answers_the_hashes_path() {
        let certificate = crate::dev_certificate::DevelopmentCertificate::new().unwrap();
        let options = ServerOptions::new()
            .with_http_enabled(true)
            .with_development_certificate(Some(certificate));
        let response = options
            .certificate_hashes_response(&http::Method::GET, "/trevrpc/certificate-hashes")
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::OK);
        assert_eq!(
            response.headers()[http::header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "*"
        );
        let response = options
            .certificate_hashes_response(&http::Method::POST, "/trevrpc/certificate-hashes")
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::METHOD_NOT_ALLOWED);
        assert!(
            options
                .certificate_hashes_response(&http::Method::GET, "/certificate-hashes")
                .is_none()
        );
    }

    #[test]
    fn default_options_use_bounded_production_limits() {
        let options = ServerOptions::new();

        assert_eq!(options.max_frame_size(), 4 * 1024 * 1024);
        assert_eq!(options.max_concurrent_connections(), Some(256));
        assert_eq!(options.max_concurrent_streams_per_connection(), Some(64));
        assert_eq!(options.max_concurrent_requests(), Some(1024));
        assert_eq!(
            options.initial_request_timeout(),
            Some(Duration::from_secs(10))
        );
        assert_eq!(options.max_stream_messages(), None);
        assert_eq!(options.max_stream_body_size(), None);
        assert_eq!(options.stream_idle_timeout(), None);
        assert_eq!(
            options.connection_idle_timeout(),
            Some(Duration::from_secs(30))
        );
        {
            assert!(!options.http_enabled());
            assert!(!options.webtransport_enabled());
            assert_eq!(options.http_path(), "/trevrpc");
            assert!(options.http_admission().is_none());
        }
    }

    #[test]
    fn options_own_runtime_paths_and_allowlists() {
        let http_path = String::from("/owned-http3");
        let authority = String::from("rpc.example");
        let origin = String::from("https://app.example");
        let options = ServerOptions::new()
            .with_http_path(http_path.clone())
            .with_webtransport_allowed_authorities([authority.clone()])
            .with_webtransport_allowed_origins([origin.clone()]);
        drop((http_path, authority, origin));

        assert_eq!(options.http_path(), "/owned-http3");
        assert_eq!(options.webtransport_allowed_authorities(), ["rpc.example"]);
        assert_eq!(
            options.webtransport_allowed_origins(),
            ["https://app.example"]
        );
    }

    fn allow_any_webtransport(_request: &super::WebTransportAdmissionRequest<'_>) -> bool {
        true
    }

    #[test]
    fn webtransport_admission_callback_is_configurable() {
        let options = ServerOptions::new().with_webtransport_admission(Some(
            super::WebTransportAdmission::new(allow_any_webtransport),
        ));

        assert!(options.webtransport_admission().is_some());
    }

    #[test]
    fn stream_limit_boundary_cases_are_stable() {
        let limits = StreamLimits {
            max_messages: Some(1),
            max_body_size: Some(3),
            idle_timeout: None,
            deadline: None,
        };
        let mut messages = 0;
        let mut body_size = 0;
        check_stream_limits("response", limits, &mut messages, &mut body_size, 3)
            .expect("first message within limits should pass");
        assert_eq!(messages, 1);
        assert_eq!(body_size, 3);
        let status = check_stream_limits("response", limits, &mut messages, &mut body_size, 0)
            .expect_err("second message should exceed message limit")
            .into_status();
        assert_eq!(status.code(), Code::ResourceExhausted);

        let limits = StreamLimits {
            max_messages: None,
            max_body_size: Some(3),
            idle_timeout: None,
            deadline: None,
        };
        let mut messages = 0;
        let mut body_size = 0;
        check_stream_limits("response", limits, &mut messages, &mut body_size, 3)
            .expect("exact body size should pass");
        let status = check_stream_limits("response", limits, &mut messages, &mut body_size, 1)
            .expect_err("body size overflow should fail")
            .into_status();
        assert_eq!(status.code(), Code::ResourceExhausted);

        let limits = StreamLimits {
            max_messages: None,
            max_body_size: None,
            idle_timeout: None,
            deadline: None,
        };
        let mut messages = usize::MAX;
        let mut body_size = usize::MAX;
        check_stream_limits("response", limits, &mut messages, &mut body_size, 1)
            .expect("unbounded counters should saturate without panicking");
        assert_eq!(messages, usize::MAX);
        assert_eq!(body_size, usize::MAX);
    }

    #[tokio::test]
    async fn oversized_timeouts_are_rejected_before_route_lookup() {
        let server = Server::new();
        let mut request = RpcRequest::new("/example.Greeter/Missing");
        request.timeout_nanos = u64::MAX;

        let status = server
            .handle_request(request, bytes::Bytes::new())
            .await
            .expect_err("the timeout should be rejected");

        assert_eq!(status.code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn streaming_route_emits_messages_and_final_status() {
        let metrics = TestMetrics::default();
        let finished = Arc::clone(&metrics.finished);
        let mut server = Server::new();
        server.set_metrics(metrics);
        server.route_streaming(
            "/example.Greeter/StreamHello",
            RpcKind::ServerStreaming,
            |body, _requests| async move {
                assert_eq!(body, b"request".to_vec());
                Ok(crate::stream::from_iter([b"one".to_vec(), b"two".to_vec()]))
            },
        );

        let request =
            RpcRequest::new("/example.Greeter/StreamHello").with_kind(RpcKind::ServerStreaming);
        let mut response = server
            .handle_streaming_request(
                request,
                bytes::Bytes::from_static(b"request"),
                crate::stream::empty(),
            )
            .await;

        let first = response
            .next()
            .await
            .expect("stream should yield first frame")
            .expect("first frame should be ok");
        assert_eq!(first, ResponseFrame::message(&b"one"[..]));

        let second = response
            .next()
            .await
            .expect("stream should yield second frame")
            .expect("second frame should be ok");
        assert_eq!(second, ResponseFrame::message(&b"two"[..]));

        let status = response
            .next()
            .await
            .expect("stream should yield status frame")
            .expect("status frame should be ok");
        assert_eq!(status, ResponseFrame::Status(Status::ok()));
        assert!(response.next().await.is_none());
        assert_eq!(
            *finished
                .lock()
                .expect("metrics lock should not be poisoned"),
            vec![Code::Ok]
        );
    }

    #[tokio::test]
    async fn dropped_streaming_response_records_cancelled_once() {
        let metrics = TestMetrics::default();
        let observed = metrics.clone();
        let mut server = Server::new();
        server.set_metrics(metrics);
        server.route_streaming(
            "/example.Greeter/Download",
            RpcKind::ServerStreaming,
            |_body, _requests| async move {
                let stream: crate::BoxStream<Vec<u8>> = Box::pin(futures_util::stream::pending());
                Ok(stream)
            },
        );

        let request =
            RpcRequest::new("/example.Greeter/Download").with_kind(RpcKind::ServerStreaming);
        let response = server
            .handle_streaming_request(request, bytes::Bytes::new(), crate::stream::empty())
            .await;

        drop(response);

        assert_eq!(observed.started_count(), 1);
        assert_eq!(observed.finished_codes(), vec![Code::Cancelled]);
    }

    #[tokio::test]
    async fn request_stream_message_limit_returns_resource_exhausted() {
        let mut server = Server::new();
        server.set_options(ServerOptions::new().with_max_stream_messages(Some(1)));
        server.route_streaming(
            "/example.Greeter/Upload",
            RpcKind::ClientStreaming,
            |_body, mut requests| async move {
                while let Some(request) = requests.next().await {
                    request?;
                }

                Ok(crate::stream::empty())
            },
        );

        let request =
            RpcRequest::new("/example.Greeter/Upload").with_kind(RpcKind::ClientStreaming);
        let mut response = server
            .handle_streaming_request(
                request,
                bytes::Bytes::new(),
                crate::stream::from_iter([
                    bytes::Bytes::from_static(b"one"),
                    bytes::Bytes::from_static(b"two"),
                ]),
            )
            .await;

        let status = response
            .next()
            .await
            .expect("stream should yield status frame")
            .expect("status frame should be ok");
        assert_eq!(status_code(&status), Some(Code::ResourceExhausted));
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn response_stream_body_limit_returns_resource_exhausted() {
        let mut server = Server::new();
        server.set_options(ServerOptions::new().with_max_stream_body_size(Some(3)));
        server.route_streaming(
            "/example.Greeter/Download",
            RpcKind::ServerStreaming,
            |_body, _requests| async move { Ok(crate::stream::from_iter([b"four".to_vec()])) },
        );

        let request =
            RpcRequest::new("/example.Greeter/Download").with_kind(RpcKind::ServerStreaming);
        let mut response = server
            .handle_streaming_request(request, bytes::Bytes::new(), crate::stream::empty())
            .await;

        let status = response
            .next()
            .await
            .expect("stream should yield status frame")
            .expect("status frame should be ok");
        assert_eq!(status_code(&status), Some(Code::ResourceExhausted));
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn request_stream_idle_timeout_returns_unavailable() {
        let mut server = Server::new();
        server.set_options(
            ServerOptions::new()
                .with_max_stream_messages(None)
                .with_stream_idle_timeout(Some(Duration::from_millis(1))),
        );
        server.route_streaming(
            "/example.Greeter/Upload",
            RpcKind::ClientStreaming,
            |_body, mut requests| async move {
                while let Some(request) = requests.next().await {
                    request?;
                }

                Ok(crate::stream::empty())
            },
        );

        let request =
            RpcRequest::new("/example.Greeter/Upload").with_kind(RpcKind::ClientStreaming);
        let mut response = server
            .handle_streaming_request(
                request,
                bytes::Bytes::new(),
                Box::pin(futures_util::stream::pending()),
            )
            .await;

        let status = response
            .next()
            .await
            .expect("stream should yield status frame")
            .expect("status frame should be ok");
        assert_eq!(status_code(&status), Some(Code::Unavailable));
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn response_stream_errors_are_converted_to_status_frames() {
        let mut server = Server::new();
        server.route_streaming(
            "/example.Greeter/Download",
            RpcKind::ServerStreaming,
            |_body, _requests| async move {
                let stream: crate::BoxStream<Vec<u8>> =
                    Box::pin(futures_util::stream::iter([Err(Error::from(
                        crate::Status::unavailable("down"),
                    ))]));
                Ok(stream)
            },
        );

        let request =
            RpcRequest::new("/example.Greeter/Download").with_kind(RpcKind::ServerStreaming);
        let mut response = server
            .handle_streaming_request(request, bytes::Bytes::new(), crate::stream::empty())
            .await;

        let status = response
            .next()
            .await
            .expect("stream should yield status frame")
            .expect("status frame should be ok");
        assert_eq!(status_code(&status), Some(Code::Unavailable));
        assert!(matches!(&status, ResponseFrame::Status(status) if status.message() == "down"));
        assert!(response.next().await.is_none());
    }

    /// The code of the status a server-streaming call to `path` ends with, when it starts with one.
    async fn streaming_status_code(server: &Server, path: &str) -> Option<Code> {
        let request = RpcRequest::new(path).with_kind(RpcKind::ServerStreaming);
        let mut response = server
            .handle_streaming_request(request, bytes::Bytes::new(), crate::stream::empty())
            .await;
        let frame = response
            .next()
            .await
            .expect("a status frame should be emitted")
            .expect("a status frame should not be a transport error");
        status_code(&frame)
    }

    fn status_code(frame: &ResponseFrame) -> Option<Code> {
        match frame {
            ResponseFrame::Status(status) => Some(status.code()),
            ResponseFrame::Headers(_)
            | ResponseFrame::Message(_)
            | ResponseFrame::TimedMessage(..) => None,
        }
    }

    fn headers_of(key: &str, value: &[u8]) -> Metadata {
        Metadata::from([(key.to_owned(), value.to_vec())])
    }

    #[tokio::test]
    async fn unary_handlers_receive_the_request_message_and_return_headers() {
        let mut server = Server::new();
        server.route_with_context("/example.Greeter/SayHello", |context, body| async move {
            assert_eq!(body, &b"request"[..]);
            context.set_response_header("X-Header", b"h".to_vec())?;
            context.set_response_metadata("x-trailer", b"t".to_vec())?;
            Ok(b"reply".to_vec())
        });

        let response = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::from_static(b"request"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(response.message(), b"reply");
        assert_eq!(response.headers(), &headers_of("x-header", b"h"));
        assert_eq!(response.metadata(), &headers_of("x-trailer", b"t"));
    }

    struct LengthMetrics(TestMetrics, Arc<Mutex<Vec<usize>>>);

    impl Metrics for LengthMetrics {
        fn rpc_started(&self, event: &super::RpcStarted) {
            self.1
                .lock()
                .expect("lock should not be poisoned")
                .push(event.request_body_len);
            self.0.rpc_started(event);
        }
    }

    #[tokio::test]
    async fn metrics_see_the_request_message_length() {
        let metrics = TestMetrics::default();
        let started = Arc::new(Mutex::new(Vec::new()));
        let mut server = Server::new();
        server.set_metrics(LengthMetrics(metrics, Arc::clone(&started)));
        server.route("/example.Greeter/SayHello", |_| async {
            Ok(b"hello".to_vec())
        });

        server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::from_static(b"four"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(*started.lock().expect("lock should not be poisoned"), [4]);
    }

    #[tokio::test]
    async fn invalid_unary_header_or_trailing_metadata_is_internal() {
        let mut server = Server::new();
        server.route_with_context("/example.Greeter/SayHello", |context, _body| async move {
            for key in ["bad key", "trevrpc-reserved", ""] {
                let header = context.set_response_header(key, Vec::new());
                let trailer = context.set_response_metadata(key, Vec::new());
                for result in [header, trailer] {
                    assert_eq!(result.map_err(|status| status.code()), Err(Code::Internal));
                }
            }
            context.set_response_header("bad key", Vec::new())?;
            Ok(Vec::new())
        });

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("invalid metadata should fail the call");

        assert_eq!(status.code(), Code::Internal);
    }

    #[tokio::test]
    async fn a_failed_call_sends_the_metadata_of_its_status() {
        let mut server = Server::new();
        server.route_with_context("/example.Greeter/SayHello", |context, _body| async move {
            context.set_response_header("x-header", b"h".to_vec())?;
            context.set_response_metadata("x-trailer", b"t".to_vec())?;
            Err(Status::not_found("gone")
                .with_metadata(headers_of("x-status", b"s"))
                .into())
        });

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("the handler failed");

        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.metadata(), &headers_of("x-status", b"s"));
    }

    #[tokio::test]
    async fn streaming_response_metadata_is_taken_when_it_is_sent() {
        let late = Arc::new(Mutex::new(Vec::new()));
        let mut server = Server::new();
        let results = Arc::clone(&late);
        server.route_streaming_with_context(
            "/example.Greeter/Watch",
            RpcKind::ServerStreaming,
            move |context, _body, _requests| {
                let results = Arc::clone(&results);
                async move {
                    context.set_response_header("x-header", b"h".to_vec())?;
                    // The stream sets a header too late with its message, and trailing metadata
                    // before and after it ends.
                    let messages = futures_util::stream::unfold(0, move |step| {
                        let context = context.clone();
                        let results = Arc::clone(&results);
                        async move {
                            match step {
                                0 => {
                                    let late = context.set_response_header("x-late", Vec::new());
                                    results
                                        .lock()
                                        .expect("lock should not be poisoned")
                                        .push(late);
                                    Some((Ok(b"one".to_vec()), 1))
                                }
                                1 => {
                                    context
                                        .set_response_metadata("x-trailer", b"t".to_vec())
                                        .ok()?;
                                    None
                                }
                                _ => None,
                            }
                        }
                    });
                    let messages: crate::BoxStream<Vec<u8>> = Box::pin(messages);
                    Ok(messages)
                }
            },
        );

        let frames: Vec<_> = server
            .handle_streaming_request(watch_request(), bytes::Bytes::new(), crate::stream::empty())
            .await
            .map(|frame| frame.expect("frame should be ok"))
            .collect()
            .await;

        assert_eq!(
            frames,
            [
                ResponseFrame::Headers(headers_of("x-header", b"h")),
                ResponseFrame::message(&b"one"[..]),
                ResponseFrame::Status(Status::ok().with_metadata(headers_of("x-trailer", b"t"))),
            ]
        );
        let late = std::mem::take(&mut *late.lock().expect("lock should not be poisoned"));
        assert!(matches!(late.as_slice(), [Err(status)] if status.code() == Code::Internal));
    }

    fn headers_route(server: &mut Server, headers: Metadata, messages: crate::BoxStream<Vec<u8>>) {
        let messages = Arc::new(Mutex::new(Some(messages)));
        server.route_streaming_with_context(
            "/example.Greeter/Watch",
            RpcKind::ServerStreaming,
            move |context, _body, _requests| {
                let headers = headers.clone();
                let messages = Arc::clone(&messages);
                async move {
                    let messages = messages
                        .lock()
                        .expect("lock should not be poisoned")
                        .take()
                        .expect("route should be called once");
                    for (key, value) in headers {
                        context.set_response_header(&key, value)?;
                    }
                    context.set_response_metadata("x-trailer", b"t".to_vec())?;
                    Ok(messages)
                }
            },
        );
    }

    fn watch_request() -> RpcRequest {
        RpcRequest::new("/example.Greeter/Watch").with_kind(RpcKind::ServerStreaming)
    }

    #[tokio::test]
    async fn streaming_headers_precede_the_first_message_poll() {
        let mut server = Server::new();
        // The first message never becomes ready, yet the headers are available at once.
        headers_route(
            &mut server,
            headers_of("x-header", b"h"),
            Box::pin(futures_util::stream::pending()),
        );

        let mut response = server
            .handle_streaming_request(watch_request(), bytes::Bytes::new(), crate::stream::empty())
            .await;
        let first = response
            .next()
            .await
            .expect("headers should be the first frame")
            .expect("frame should be ok");

        assert_eq!(first, ResponseFrame::Headers(headers_of("x-header", b"h")));
    }

    #[tokio::test]
    async fn streaming_headers_message_and_trailers_are_framed_in_order() {
        let mut server = Server::new();
        headers_route(
            &mut server,
            headers_of("x-header", b"h"),
            crate::stream::from_iter([b"one".to_vec()]),
        );

        let frames: Vec<_> = server
            .handle_streaming_request(watch_request(), bytes::Bytes::new(), crate::stream::empty())
            .await
            .map(|frame| frame.expect("frame should be ok"))
            .collect()
            .await;

        assert_eq!(
            frames,
            [
                ResponseFrame::Headers(headers_of("x-header", b"h")),
                ResponseFrame::message(&b"one"[..]),
                ResponseFrame::Status(Status::ok().with_metadata(headers_of("x-trailer", b"t"))),
            ]
        );
    }

    #[tokio::test]
    async fn empty_streaming_headers_send_no_headers_frame() {
        let mut server = Server::new();
        headers_route(
            &mut server,
            Metadata::new(),
            crate::stream::from_iter([b"one".to_vec()]),
        );

        let frames: Vec<_> = server
            .handle_streaming_request(watch_request(), bytes::Bytes::new(), crate::stream::empty())
            .await
            .map(|frame| frame.expect("frame should be ok"))
            .collect()
            .await;

        assert!(matches!(frames.first(), Some(ResponseFrame::Message(_))));
        assert_eq!(frames.len(), 2);
    }

    #[tokio::test]
    async fn handlers_of_every_route_can_set_headers() {
        let mut server = Server::new();
        let options = super::RouteOptions::new();
        // Routes whose requests may be stream-compressed answer at dispatch, which leaves their
        // headers to the handler like any other route's.
        let routes = [
            (
                "/example.Uploads/Compressed",
                options.with_compress_stream(crate::CompressStream::REQUESTS),
            ),
            ("/example.Uploads/Plain", options),
            (
                "/example.Uploads/Responses",
                options.with_compress_stream(crate::CompressStream::RESPONSES),
            ),
        ];
        for (path, options) in routes {
            server.route_streaming_with_options(
                path,
                RpcKind::BidirectionalStreaming,
                options,
                |context, _body, _requests| async move {
                    // Deterministic from the start of the handler.
                    let set = context.set_response_header("x-header", b"h".to_vec());
                    let outcome = match set {
                        Ok(()) => "set".to_owned(),
                        Err(status) => status.message().to_owned(),
                    };
                    context.set_response_metadata("x-outcome", outcome)?;
                    Ok(crate::stream::empty())
                },
            );
        }

        for (path, _) in routes {
            let request = RpcRequest::new(path).with_kind(RpcKind::BidirectionalStreaming);
            let frames: Vec<_> = server
                .handle_streaming_request(request, bytes::Bytes::new(), crate::stream::empty())
                .await
                .map(|frame| frame.expect("frame should be ok"))
                .collect()
                .await;
            assert_eq!(frames.len(), 2, "{path}: {frames:?}");
            assert_eq!(
                frames.first(),
                Some(&ResponseFrame::Headers(headers_of("x-header", b"h"))),
                "{path}"
            );
            let Some(ResponseFrame::Status(status)) = frames.last() else {
                panic!("{path}: no status");
            };
            assert!(status.is_ok(), "{path}: {status:?}");
            assert_eq!(
                status.metadata().get("x-outcome").map(Vec::as_slice),
                Some(&b"set"[..]),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn invalid_streaming_headers_fail_the_call_with_a_lone_status() {
        let mut server = Server::new();
        headers_route(
            &mut server,
            headers_of("Bad Key", b"h"),
            crate::stream::from_iter([b"one".to_vec()]),
        );

        let frames: Vec<_> = server
            .handle_streaming_request(watch_request(), bytes::Bytes::new(), crate::stream::empty())
            .await
            .map(|frame| frame.expect("frame should be ok"))
            .collect()
            .await;

        assert_eq!(frames.len(), 1);
        assert_eq!(frames.first().and_then(status_code), Some(Code::Internal));
    }

    #[test]
    fn request_budget_charges_skipped_frames_to_the_body_limit() {
        let mut budget = super::RequestBudget::new(Some(2), Some(10));
        budget.charge_skipped(6).expect("within the limit");
        budget.charge_skipped(4).expect("exactly at the limit");
        let status = budget
            .charge_skipped(1)
            .expect_err("one byte over")
            .into_status();
        assert_eq!(status.code(), Code::ResourceExhausted);

        // Skipped frames are not messages.
        let mut budget = super::RequestBudget::new(Some(1), None);
        budget.charge_skipped(100).expect("no byte limit");
        budget.charge_message(5).expect("first message");
        assert!(budget.charge_message(5).is_err(), "second message is over");
    }

    /// Records what each interceptor saw and how each call it saw ended.
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<String>>>);

    impl Log {
        fn push(&self, entry: String) {
            self.0
                .lock()
                .expect("log lock should not be poisoned")
                .push(entry);
        }

        fn take(&self) -> Vec<String> {
            std::mem::take(&mut *self.0.lock().expect("log lock should not be poisoned"))
        }
    }

    /// A value interceptors pass to the handler: the names of those that ran, outermost first.
    #[derive(Clone, Debug)]
    struct Trail(String);

    /// Adds its name to the [`Trail`] and logs the end of each call, or fails the call with
    /// `fail`.
    struct NamedInterceptor {
        name: &'static str,
        log: Log,
        fail: Option<Code>,
    }

    #[crate::async_trait]
    impl super::Interceptor for NamedInterceptor {
        async fn intercept(
            &self,
            context: &mut RequestContext,
        ) -> std::result::Result<Option<super::Finish>, Status> {
            let trail = match context.extensions().get::<Trail>() {
                Some(Trail(outer)) => format!("{outer}>{}", self.name),
                None => self.name.to_owned(),
            };
            context.extensions_mut().insert(Trail(trail));
            let (name, log) = (self.name, self.log.clone());
            let finish: super::Finish = Box::new(move |event: &RpcFinished| {
                log.push(format!("{name} {} {:?}", event.method, event.code));
            });
            match self.fail {
                Some(code) => {
                    // A failing interceptor may still return nothing to finish.
                    drop(finish);
                    Err(Status::new(code, "intercepted"))
                }
                None => Ok(Some(finish)),
            }
        }
    }

    fn named(name: &'static str, log: &Log) -> NamedInterceptor {
        NamedInterceptor {
            name,
            log: log.clone(),
            fail: None,
        }
    }

    fn trail(context: &RequestContext) -> Vec<u8> {
        context
            .extensions()
            .get::<Trail>()
            .map(|Trail(trail)| trail.clone().into_bytes())
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn interceptors_wrap_unary_handlers_in_order() {
        let log = Log::default();
        let mut server = Server::new();
        server.add_interceptor(named("outer", &log));
        server.add_interceptor(named("inner", &log));
        server.route_with_context("/example.Greeter/SayHello", |context, _body| async move {
            Ok(trail(&context))
        });

        let response = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect("intercepted request should succeed");

        assert_eq!(response.message(), b"outer>inner");
        assert_eq!(log.take(), ["inner SayHello Ok", "outer SayHello Ok"]);
    }

    /// Logs the span it runs in, then runs the rest of the call in its own span.
    struct SpanInterceptor {
        name: &'static str,
        log: Log,
    }

    #[crate::async_trait]
    impl super::Interceptor for SpanInterceptor {
        async fn intercept(
            &self,
            context: &mut RequestContext,
        ) -> std::result::Result<Option<super::Finish>, Status> {
            self.log
                .push(format!("{} in {}", self.name, current_span_name()));
            context.set_span(if self.name == "outer" {
                tracing::info_span!("outer")
            } else {
                tracing::info_span!("inner")
            });
            Ok(None)
        }
    }

    fn current_span_name() -> &'static str {
        tracing::Span::current()
            .metadata()
            .map_or("none", |metadata| metadata.name())
    }

    #[tokio::test]
    async fn interceptor_spans_wrap_later_interceptors_the_handler_and_its_responses() {
        let _subscriber = tracing::subscriber::set_default(tracing_subscriber::registry());
        let log = Log::default();
        let mut server = Server::new();
        for name in ["outer", "inner"] {
            server.add_interceptor(SpanInterceptor {
                name,
                log: log.clone(),
            });
        }
        server.route_with_context("/example.Greeter/SayHello", |_context, _body| async move {
            Ok(current_span_name().as_bytes().to_vec())
        });
        server.route_streaming_with_context(
            "/example.Greeter/Watch",
            RpcKind::ServerStreaming,
            |_context, _body, _requests| async move {
                let handler = current_span_name().as_bytes().to_vec();
                // The second message is made when the server polls the stream.
                let polled = futures_util::stream::once(async {
                    Ok(current_span_name().as_bytes().to_vec())
                });
                let responses: crate::BoxStream<Vec<u8>> =
                    Box::pin(futures_util::stream::iter([Ok(handler)]).chain(polled));
                Ok(responses)
            },
        );

        let response = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect("unary call should succeed");
        assert_eq!(response.message(), b"inner");
        assert_eq!(log.take(), ["outer in none", "inner in outer"]);

        let frames: Vec<_> = server
            .handle_streaming_request(watch_request(), bytes::Bytes::new(), crate::stream::empty())
            .await
            .collect()
            .await;
        let messages: Vec<_> = frames
            .into_iter()
            .filter_map(|frame| match frame {
                Ok(ResponseFrame::Message(message)) => Some(message.to_vec()),
                _ => None,
            })
            .collect();
        assert_eq!(messages, [b"inner".to_vec(), b"inner".to_vec()]);
    }

    #[tokio::test]
    async fn metrics_report_whether_the_method_is_registered() {
        #[derive(Clone, Default)]
        struct RegisteredMetrics(Arc<Mutex<Vec<(bool, bool)>>>);

        impl Metrics for RegisteredMetrics {
            fn rpc_finished(&self, event: &RpcFinished) {
                self.0
                    .lock()
                    .expect("metrics lock should not be poisoned")
                    .push((true, event.registered));
            }

            fn rpc_started(&self, event: &super::RpcStarted) {
                self.0
                    .lock()
                    .expect("metrics lock should not be poisoned")
                    .push((false, event.registered));
            }
        }

        let metrics = RegisteredMetrics::default();
        let mut server = Server::new();
        server.set_metrics(metrics.clone());
        server.route_with_context("/example.Greeter/SayHello", |_context, _body| async move {
            Ok(Vec::new())
        });

        for path in ["/example.Greeter/SayHello", "/example.Greeter/Missing"] {
            let _ = server
                .handle_request(RpcRequest::new(path), bytes::Bytes::new())
                .await;
        }

        let events = metrics
            .0
            .lock()
            .expect("metrics lock should not be poisoned")
            .clone();
        assert_eq!(
            events,
            [(false, true), (true, true), (false, false), (true, false)]
        );
    }

    #[tokio::test]
    async fn interceptors_finish_streaming_calls_when_their_responses_end() {
        let log = Log::default();
        let mut server = Server::new();
        server.add_interceptor(named("outer", &log));
        server.add_interceptor(named("inner", &log));
        server.route_streaming_with_context(
            "/example.Greeter/Watch",
            RpcKind::ServerStreaming,
            |context, _body, _requests| async move {
                Ok(crate::stream::from_iter([trail(&context)]))
            },
        );

        let mut frames = server
            .handle_streaming_request(watch_request(), bytes::Bytes::new(), crate::stream::empty())
            .await;
        assert!(log.take().is_empty(), "the call is still streaming");
        let first = frames
            .next()
            .await
            .expect("a frame")
            .expect("frame should be ok");
        assert_eq!(first, ResponseFrame::message(b"outer>inner".to_vec()));
        let rest: Vec<_> = frames.collect().await;
        assert_eq!(rest.len(), 1, "the final status");
        assert_eq!(log.take(), ["inner Watch Ok", "outer Watch Ok"]);
    }

    #[tokio::test]
    async fn an_interceptor_error_ends_the_call_before_the_handler() {
        let log = Log::default();
        let handled = Arc::new(Mutex::new(0));
        let mut server = Server::new();
        server.add_interceptor(named("outer", &log));
        server.add_interceptor(NamedInterceptor {
            name: "limiter",
            log: log.clone(),
            fail: Some(Code::ResourceExhausted),
        });
        server.add_interceptor(named("never", &log));
        let count = Arc::clone(&handled);
        server.route("/example.Greeter/SayHello", move |_body| {
            *count.lock().expect("lock should not be poisoned") += 1;
            async { Ok(Vec::new()) }
        });

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("the interceptor should end the call");

        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(*handled.lock().expect("lock should not be poisoned"), 0);
        assert_eq!(log.take(), ["outer SayHello ResourceExhausted"]);

        let frames: Vec<_> = {
            let mut server = Server::new();
            server.add_interceptor(named("outer", &log));
            server.add_interceptor(NamedInterceptor {
                name: "limiter",
                log: log.clone(),
                fail: Some(Code::ResourceExhausted),
            });
            server.route_streaming(
                "/example.Greeter/Watch",
                RpcKind::ServerStreaming,
                |_body, _requests| async { Ok(crate::stream::empty()) },
            );
            server
                .handle_streaming_request(
                    watch_request(),
                    bytes::Bytes::new(),
                    crate::stream::empty(),
                )
                .await
                .collect()
                .await
        };
        assert!(matches!(
            frames.as_slice(),
            [Ok(ResponseFrame::Status(status))] if status.code() == Code::ResourceExhausted
        ));
        assert_eq!(log.take(), ["outer Watch ResourceExhausted"]);
    }

    struct PanickingInterceptor;

    #[crate::async_trait]
    impl super::Interceptor for PanickingInterceptor {
        async fn intercept(
            &self,
            _context: &mut RequestContext,
        ) -> std::result::Result<Option<super::Finish>, Status> {
            panic!("interceptor bug")
        }
    }

    struct PendingInterceptor;

    #[crate::async_trait]
    impl super::Interceptor for PendingInterceptor {
        async fn intercept(
            &self,
            _context: &mut RequestContext,
        ) -> std::result::Result<Option<super::Finish>, Status> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn an_interceptor_panic_is_internal_and_finishes_earlier_interceptors() {
        let log = Log::default();
        let mut server = Server::new();
        server.add_interceptor(named("outer", &log));
        server.add_interceptor(PanickingInterceptor);
        server.route("/example.Greeter/SayHello", |_body| async {
            Ok(Vec::new())
        });

        let status = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("the panic should end the call");

        assert_eq!(status.code(), Code::Internal);
        assert!(!status.message().contains("bug"), "{status:?}");
        assert_eq!(log.take(), ["outer SayHello Internal"]);
    }

    /// Records the status each finished call ended with, as the metrics and an interceptor's
    /// finish function got it.
    #[derive(Clone, Default)]
    struct FinishedErrors {
        metrics: Arc<Mutex<Vec<Option<Status>>>>,
        interceptor: Arc<Mutex<Vec<Option<Status>>>>,
    }

    impl FinishedErrors {
        /// The errors both observers recorded, which must agree.
        fn take(&self) -> Vec<Option<Status>> {
            let metrics = std::mem::take(&mut *self.metrics.lock().expect("lock"));
            let interceptor = std::mem::take(&mut *self.interceptor.lock().expect("lock"));
            assert_eq!(metrics, interceptor, "metrics and interceptors disagree");
            metrics
        }
    }

    impl Metrics for FinishedErrors {
        fn rpc_finished(&self, event: &RpcFinished) {
            assert_eq!(
                event.code,
                event.error.as_ref().map_or(Code::Ok, Status::code)
            );
            self.metrics.lock().expect("lock").push(event.error.clone());
        }
    }

    #[crate::async_trait]
    impl super::Interceptor for FinishedErrors {
        async fn intercept(
            &self,
            _context: &mut RequestContext,
        ) -> std::result::Result<Option<super::Finish>, Status> {
            let errors = Arc::clone(&self.interceptor);
            Ok(Some(Box::new(move |event: &RpcFinished| {
                errors.lock().expect("lock").push(event.error.clone());
            })))
        }
    }

    fn finished_errors_server() -> (Server, FinishedErrors) {
        let errors = FinishedErrors::default();
        let mut server = Server::new();
        server.set_metrics(errors.clone());
        server.add_interceptor(errors.clone());
        (server, errors)
    }

    #[tokio::test]
    async fn an_internal_status_reaches_the_caller_redacted_and_rpc_finished_keeps_it() {
        let (mut server, errors) = finished_errors_server();
        server.route("/example.Errors/Ok", |_body| async { Ok(Vec::new()) });
        server.route("/example.Errors/Internal", |_body| async {
            Err(Status::internal("load user: connection refused").into())
        });
        server.route("/example.Errors/NotFound", |_body| async {
            Err(Status::not_found("no such user").into())
        });
        server.route("/example.Errors/Panic", |_body| async { panic!("boom") });

        let call = |method: &'static str| {
            let server = server.clone();
            async move {
                server
                    .handle_request(
                        RpcRequest::new(format!("/example.Errors/{method}")),
                        bytes::Bytes::new(),
                    )
                    .await
            }
        };

        call("Ok").await.expect("the call should succeed");
        assert_eq!(errors.take(), [None]);

        for (method, original) in [
            ("Internal", "load user: connection refused"),
            ("Panic", "RPC handler panicked"),
        ] {
            let status = call(method).await.expect_err("the call should fail");
            assert_eq!(
                status,
                Status::internal(super::INTERNAL_SERVER_ERROR),
                "{method}"
            );
            assert_eq!(
                errors.take(),
                [Some(Status::internal(original))],
                "{method}"
            );
        }

        // A status of another code is what the caller gets.
        let status = call("NotFound").await.expect_err("the call should fail");
        assert_eq!(status, Status::not_found("no such user"));
        assert_eq!(errors.take(), [Some(Status::not_found("no such user"))]);

        // So is one the server ends the call with.
        let status = call("Missing").await.expect_err("the call should fail");
        assert_eq!(status.code(), Code::Unimplemented);
    }

    #[tokio::test]
    async fn an_internal_status_of_a_streaming_call_reaches_the_caller_redacted() {
        let (mut server, errors) = finished_errors_server();
        server.route_streaming(
            "/example.Errors/Before",
            RpcKind::ServerStreaming,
            |_body, _requests| async {
                Err(Status::internal("load user: connection refused").into())
            },
        );
        server.route_streaming(
            "/example.Errors/During",
            RpcKind::ServerStreaming,
            |_body, _requests| async {
                let response: super::BoxStream<Vec<u8>> = Box::pin(futures_util::stream::iter([
                    Ok(b"first".to_vec()),
                    Err(Error::from(Status::internal("stream broke"))),
                ]));
                Ok(response)
            },
        );

        let request = |method: &str| {
            RpcRequest::new(format!("/example.Errors/{method}")).with_kind(RpcKind::ServerStreaming)
        };
        let redacted = Status::internal(super::INTERNAL_SERVER_ERROR);

        let frames: Vec<_> = server
            .handle_streaming_request(
                request("Before"),
                bytes::Bytes::new(),
                crate::stream::empty(),
            )
            .await
            .collect()
            .await;
        assert_eq!(frames.len(), 1);
        assert_eq!(
            *frames[0].as_ref().expect("a frame"),
            ResponseFrame::Status(redacted.clone())
        );
        assert_eq!(
            errors.take(),
            [Some(Status::internal("load user: connection refused"))]
        );

        let frames: Vec<_> = server
            .handle_streaming_request(
                request("During"),
                bytes::Bytes::new(),
                crate::stream::empty(),
            )
            .await
            .collect()
            .await;
        assert_eq!(frames.len(), 2);
        assert_eq!(
            *frames[1].as_ref().expect("a frame"),
            ResponseFrame::Status(redacted)
        );
        assert_eq!(errors.take(), [Some(Status::internal("stream broke"))]);
    }

    #[tokio::test]
    async fn interceptors_are_bounded_by_the_rpc_timeout() {
        let log = Log::default();
        let mut server = Server::new();
        server.add_interceptor(named("outer", &log));
        server.add_interceptor(PendingInterceptor);
        server.route("/example.Greeter/SayHello", |_body| async {
            Ok(Vec::new())
        });
        let request = RpcRequest::new("/example.Greeter/SayHello").with_timeout_nanos(1_000_000);

        let status = server
            .handle_request(request, bytes::Bytes::new())
            .await
            .expect_err("the interceptor should hit the deadline");

        assert_eq!(status.code(), Code::DeadlineExceeded);
        assert_eq!(log.take(), ["outer SayHello DeadlineExceeded"]);
    }

    #[tokio::test]
    async fn clearing_interceptors_removes_them() {
        let log = Log::default();
        let mut server = Server::new();
        server.add_interceptor(named("outer", &log));
        server.clear_interceptors();
        server.route_with_context("/example.Greeter/SayHello", |context, _body| async move {
            Ok(trail(&context))
        });

        let response = server
            .handle_request(
                RpcRequest::new("/example.Greeter/SayHello"),
                bytes::Bytes::new(),
            )
            .await
            .expect("request should succeed");

        assert_eq!(response.message().as_slice(), b"");
        assert_eq!(log.take(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn authorizer_chain_runs_in_order_until_one_fails() {
        struct Recording {
            name: &'static str,
            result: Result<(), Status>,
            log: Arc<Mutex<Vec<&'static str>>>,
        }

        #[crate::async_trait]
        impl Authorizer for Recording {
            async fn authorize(
                &self,
                _request: &super::AuthorizationRequest<'_>,
            ) -> Result<(), Status> {
                self.log.lock().unwrap().push(self.name);
                self.result.clone()
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let recording = |name, result| Recording {
            name,
            result,
            log: Arc::clone(&log),
        };
        let request = RpcRequest::new("/service/method");
        let request = super::AuthorizationRequest {
            request: &request,
            remote_addr: None,
            transport: None,
            method_options: None,
        };

        let chain = super::AuthorizerChain::new()
            .with(recording("limiter", Ok(())))
            .with(recording("session", Err(Status::permission_denied("no"))))
            .with(recording("later", Ok(())));
        let status = chain.authorize(&request).await.unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied);
        assert_eq!(*log.lock().unwrap(), ["limiter", "session"]);

        log.lock().unwrap().clear();
        let chain = super::AuthorizerChain::new()
            .with(recording("a", Ok(())))
            .with(recording("b", Ok(())));
        assert_eq!(chain.authorize(&request).await, Ok(()));
        assert_eq!(*log.lock().unwrap(), ["a", "b"]);
        assert_eq!(
            super::AuthorizerChain::new().authorize(&request).await,
            Ok(())
        );
    }

    #[tokio::test]
    async fn authorizer_extensions_pass_along_the_chain_to_the_handler() {
        /// Appends its name to the [`Trail`] it finds.
        struct Appending(&'static str);

        #[crate::async_trait]
        impl Authorizer for Appending {
            async fn authorize(
                &self,
                request: &super::AuthorizationRequest<'_>,
            ) -> Result<(), Status> {
                self.authorize_with_extensions(request, &mut http::Extensions::new())
                    .await
            }

            async fn authorize_with_extensions(
                &self,
                _request: &super::AuthorizationRequest<'_>,
                extensions: &mut http::Extensions,
            ) -> Result<(), Status> {
                let trail = match extensions.get::<Trail>() {
                    Some(Trail(before)) => format!("{before}>{}", self.0),
                    None => self.0.to_owned(),
                };
                extensions.insert(Trail(trail));
                Ok(())
            }
        }

        // A plain authorizer in the chain leaves the extensions as they are.
        let chain = super::AuthorizerChain::new()
            .with(Appending("session"))
            .with(MetadataValueAuthorizer::bearer("token"))
            .with(Appending("user"));
        let mut server = Server::new();
        server.set_authorizer(chain);
        let log = Log::default();
        server.add_interceptor(named("interceptor", &log));
        server.route_with_context("/example.Greeter/SayHello", |context, _body| async move {
            Ok(trail(&context))
        });
        server.route_streaming_with_context(
            "/example.Greeter/Watch",
            RpcKind::ServerStreaming,
            |context, _body, _requests| async move {
                Ok(crate::stream::from_iter([trail(&context)]))
            },
        );

        let mut request = RpcRequest::new("/example.Greeter/SayHello");
        request
            .metadata
            .insert("authorization".to_owned(), b"Bearer token".to_vec());
        let response = server
            .handle_request(request, bytes::Bytes::new())
            .await
            .expect("authorized request should succeed");
        assert_eq!(response.message(), b"session>user>interceptor");

        let mut request = watch_request();
        request
            .metadata
            .insert("authorization".to_owned(), b"Bearer token".to_vec());
        let first = server
            .handle_streaming_request(request, bytes::Bytes::new(), crate::stream::empty())
            .await
            .next()
            .await
            .expect("a frame")
            .expect("frame should be ok");
        assert_eq!(
            first,
            ResponseFrame::message(b"session>user>interceptor".to_vec())
        );
    }

    /// The option an application defines on its methods, in a message that mirrors
    /// `google.protobuf.MethodOptions` with the option's field number as an ordinary field:
    /// `extend google.protobuf.MethodOptions { bool public = 50001; }`.
    #[derive(Clone, PartialEq, prost::Message)]
    struct AppMethodOptions {
        #[prost(bool, tag = "50001")]
        public: bool,
    }

    /// `option (public) = true;` encoded as the generated code hands it to the route.
    const PUBLIC: &[u8] = b"\x88\xb5\x18\x01";

    /// What an authorizer, an interceptor and a handler saw of a call: its full method, and
    /// whether its options said `public`, or `None` for a call without options.
    type SeenOptions = Arc<Mutex<Vec<(String, Option<bool>)>>>;

    fn is_public(options: Option<&'static [u8]>) -> Option<bool> {
        options.map(|options| {
            <AppMethodOptions as prost::Message>::decode(options)
                .expect("the options should decode")
                .public
        })
    }

    /// Records the options the authorizer is given.
    struct OptionsAuthorizer(SeenOptions);

    #[crate::async_trait]
    impl Authorizer for OptionsAuthorizer {
        async fn authorize(&self, request: &super::AuthorizationRequest<'_>) -> Result<(), Status> {
            self.0.lock().unwrap().push((
                request.request.method.clone(),
                is_public(request.method_options),
            ));
            Ok(())
        }
    }

    /// Records the options the interceptor finds in the context.
    struct OptionsInterceptor(SeenOptions);

    #[crate::async_trait]
    impl super::Interceptor for OptionsInterceptor {
        async fn intercept(
            &self,
            context: &mut RequestContext,
        ) -> std::result::Result<Option<super::Finish>, Status> {
            self.0.lock().unwrap().push((
                context.full_method().to_owned(),
                is_public(context.method_options()),
            ));
            Ok(None)
        }
    }

    #[tokio::test]
    async fn method_options_reach_the_authorizer_the_interceptors_and_the_handler() {
        let authorized = SeenOptions::default();
        let intercepted = SeenOptions::default();
        let handled = SeenOptions::default();
        let mut server = Server::new();
        server.set_authorizer(OptionsAuthorizer(Arc::clone(&authorized)));
        server.add_interceptor(OptionsInterceptor(Arc::clone(&intercepted)));
        let record = |handled: &SeenOptions| {
            let handled = Arc::clone(handled);
            move |context: RequestContext| {
                handled.lock().unwrap().push((
                    context.full_method().to_owned(),
                    is_public(context.method_options()),
                ));
            }
        };
        for (path, options) in [
            ("/example.Auth/Login", PUBLIC),
            ("/example.Auth/Account", b""),
        ] {
            let record = record(&handled);
            server.route_with_options(
                path,
                super::RouteOptions::new().with_method_options(options),
                move |context, _body| {
                    record(context);
                    async { Ok(Vec::new()) }
                },
            );
        }
        let streaming = record(&handled);
        server.route_streaming_with_options(
            "/example.Auth/Watch",
            RpcKind::ServerStreaming,
            super::RouteOptions::new().with_method_options(PUBLIC),
            move |context, _body, _requests| {
                streaming(context);
                async { Ok(crate::stream::empty()) }
            },
        );
        // A route registered by hand has no options.
        let by_hand = record(&handled);
        server.route_with_context("/example.Auth/ByHand", move |context, _body| {
            by_hand(context);
            async { Ok(Vec::new()) }
        });

        for path in [
            "/example.Auth/Login",
            "/example.Auth/Account",
            "/example.Auth/ByHand",
        ] {
            server
                .handle_request(RpcRequest::new(path), bytes::Bytes::new())
                .await
                .expect("the call should succeed");
        }
        let mut watch = RpcRequest::new("/example.Auth/Watch");
        watch.kind = RpcKind::ServerStreaming.into();
        let frames: Vec<_> = server
            .handle_streaming_request(watch, bytes::Bytes::new(), crate::stream::empty())
            .await
            .collect()
            .await;
        assert!(frames.iter().all(Result::is_ok), "{frames:?}");
        // The authorizer runs before the route lookup, so it sees an unknown method too, without
        // options, and the caller gets the usual status.
        let status = server
            .handle_request(
                RpcRequest::new("/example.Auth/Missing"),
                bytes::Bytes::new(),
            )
            .await
            .expect_err("an unknown method should fail");
        assert_eq!(status.code(), Code::Unimplemented);

        let expected = vec![
            ("/example.Auth/Login".to_owned(), Some(true)),
            ("/example.Auth/Account".to_owned(), Some(false)),
            ("/example.Auth/ByHand".to_owned(), None),
            ("/example.Auth/Watch".to_owned(), Some(true)),
        ];
        assert_eq!(*handled.lock().unwrap(), expected);
        assert_eq!(*intercepted.lock().unwrap(), expected);
        let mut expected = expected;
        expected.push(("/example.Auth/Missing".to_owned(), None));
        assert_eq!(*authorized.lock().unwrap(), expected);
    }

    #[test]
    fn a_context_built_for_a_test_has_the_options_it_was_given() {
        let request = RpcRequest::new("/example.Auth/Login");
        assert_eq!(RequestContext::new(&request, None).method_options(), None);
        let context = RequestContext::new(&request, None).with_method_options(PUBLIC);
        assert_eq!(is_public(context.method_options()), Some(true));
    }

    #[test]
    fn status_constructors_cover_every_code() {
        type Constructor = fn(&'static str) -> Status;
        let constructors: [(Code, Constructor); 16] = [
            (Code::Cancelled, Status::cancelled),
            (Code::Unknown, Status::unknown),
            (Code::InvalidArgument, Status::invalid_argument),
            (Code::DeadlineExceeded, Status::deadline_exceeded),
            (Code::NotFound, Status::not_found),
            (Code::AlreadyExists, Status::already_exists),
            (Code::PermissionDenied, Status::permission_denied),
            (Code::ResourceExhausted, Status::resource_exhausted),
            (Code::FailedPrecondition, Status::failed_precondition),
            (Code::Aborted, Status::aborted),
            (Code::OutOfRange, Status::out_of_range),
            (Code::Unimplemented, Status::unimplemented),
            (Code::Internal, Status::internal),
            (Code::Unavailable, Status::unavailable),
            (Code::DataLoss, Status::data_loss),
            (Code::Unauthenticated, Status::unauthenticated),
        ];
        for (code, constructor) in constructors {
            let status = constructor("message");
            assert_eq!((status.code(), status.message()), (code, "message"));
        }
    }

    #[test]
    fn same_origin_admission() {
        let admission = super::WebTransportAdmission::same_origin([
            "http://localhost:3000",
            "HTTPS://Partner.Example:443",
            "https://[::1]:8443",
        ])
        .unwrap();
        let admits = |origin: Option<&str>, authority: Option<&str>, secure: bool| {
            admission.admits(&super::WebTransportAdmissionRequest {
                remote_addr: "127.0.0.1:1".parse().unwrap(),
                path: "/trevrpc",
                authority,
                origin,
                secure,
                headers: &[],
            })
        };
        let host = Some("rpc.example");
        for (origin, authority, secure, want) in [
            (None, host, true, true),
            (Some(""), host, true, true),
            (Some("https://rpc.example"), host, true, true),
            (
                Some("https://rpc.example:8443"),
                Some("rpc.example:8443"),
                true,
                true,
            ),
            (Some("HTTPS://RPC.Example"), Some("rpc.EXAMPLE"), true, true),
            (Some("https://rpc.example:443"), host, true, true),
            (
                Some("https://rpc.example"),
                Some("rpc.example:443"),
                true,
                true,
            ),
            (Some("https://[::1]:9000"), Some("[::1]:9000"), true, true),
            (Some("http://rpc.example"), host, false, true),
            (Some("http://rpc.example"), host, true, false),
            (Some("https://rpc.example"), host, false, false),
            (Some("https://rpc.example"), None, true, false),
            (Some("https://rpc.example:8443"), host, true, false),
            (Some("https://evil.example"), host, true, false),
            (Some("https://rpc.example.evil"), host, true, false),
            (Some("null"), host, true, false),
            (Some("https://rpc.example/"), host, true, false),
            (Some("https://user@rpc.example"), host, true, false),
            (Some("https://rpc.example:"), host, true, false),
            (Some("https://rpc.example:+443"), host, true, false),
            (Some("http://localhost:3000"), host, true, true),
            (Some("http://localhost:3001"), host, true, false),
            (Some("https://localhost:3000"), host, true, false),
            (Some("https://partner.example"), host, true, true),
            (Some("https://[::1]:8443"), host, true, true),
            (Some("https://::1"), host, true, false),
        ] {
            assert_eq!(
                admits(origin, authority, secure),
                want,
                "origin {origin:?}, authority {authority:?}, secure {secure}"
            );
        }

        for origin in [
            "null",
            "localhost:3000",
            "https://",
            "https://host/path",
            "https://host:http",
        ] {
            let error = super::WebTransportAdmission::same_origin([origin]).unwrap_err();
            assert_eq!(
                error.into_status().code(),
                Code::InvalidArgument,
                "{origin}"
            );
        }
    }

    #[tokio::test]
    async fn a_handler_learns_when_the_requests_end_with_a_stream_count() {
        use crate::datagram::Expected;

        let expected = Expected::new(true);
        let info = super::CallInfo {
            stream_count: expected.announced_streams(),
            ..super::CallInfo::default()
        };
        let context = RequestContext::from_parts(
            std::sync::Arc::from("/svc/m"),
            crate::RpcKind::BidirectionalStreaming,
            crate::Metadata::new(),
            None,
            None,
            super::CancellationToken::new(),
            info,
            None,
        );
        let waiting = {
            let context = context.clone();
            tokio::spawn(async move { context.request_stream_count().await })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        expected.announced_streams().set(3);
        assert_eq!(waiting.await.unwrap(), 3);

        // A call that takes no request message streams never learns of a count.
        let plain = RequestContext::new(&crate::RpcRequest::new("/svc/m"), None);
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                plain.request_stream_count()
            )
            .await
            .is_err()
        );
    }
}
