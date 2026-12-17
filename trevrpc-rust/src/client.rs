use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use futures_util::StreamExt;

use crate::MessageTiming;
use crate::codec::{Decode, Encode, EncodeError, Prost};
use crate::datagram::ResponseLimits;
use crate::framing::DEFAULT_MAX_FRAME_SIZE;
use crate::message_flow::Supersede;
use crate::message_options::{MessageOptions, SupersedeFilter};
use crate::priority::PriorityChanges;
use crate::queue;
use crate::response_state::{
    ResponseEvent, ResponseState, ResponseStateFailure, UnaryResponse, require_end,
};
use crate::sync::MutexExt as _;
use crate::wire::{normalize_metadata_key, validate_metadata};
use crate::{
    BoxStream, CompressMessages, CompressStream, Error, Metadata, MethodDelivery, Priority,
    ResponseEnvelope, ResponseFrame, Result, RpcKind, RpcRequest, Status,
};
use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::time::Instant;

mod builder;
pub mod call;
mod call_end;
mod channel;
mod native;
mod pool;
mod qmux;
mod quic;
mod race;
pub(crate) mod replay;
mod request_check;
mod resolve;
mod upload;

pub use crate::{ConnectionStats, TransportKind};
pub use builder::ChannelBuilder;
pub use call::{Call, bidirectional_streaming, client_streaming, server_streaming, unary};
pub use channel::{
    Channel, ChannelConfig, ChannelEvent, ChannelPhase, ChannelState, ExponentialBackoff,
    ReconnectBackoff,
};
pub use qmux::QmuxTransport;
pub use quic::QuicTransport;
pub use race::TransportPolicy;
pub use request_check::RequestCheck;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallOptions {
    timeout: Option<Duration>,
    max_response_body_size: usize,
    max_response_messages: Option<usize>,
    max_response_stream_body_size: Option<usize>,
    stream_idle_timeout: Option<Duration>,
    metadata: Metadata,
    /// The delivery of the streamed messages, or `None` to leave it to the call; see
    /// [`Call::default_delivery`].
    delivery: Option<MethodDelivery>,
    /// The method's message types, which the call sets from [`Call::message_types`].
    message_types: Option<MessageTypes>,
    /// The directions that may use stream compression, which the call sets from
    /// [`Call::compress_stream`].
    compress_stream: CompressStream,
    /// The directions that may be compressed without a dictionary, which the call sets from
    /// [`Call::compress`].
    compress: CompressMessages,
    /// Checks the request messages before they are sent, which the call sets from
    /// [`Call::request_check`].
    request_check: Option<RequestCheck>,
    /// The call's priority, or `None` to leave it to the call; see [`Call::default_priority`].
    priority: Option<Priority>,
    /// Whether the call records when its response messages arrive; see
    /// [`CallOptions::with_message_timing`].
    message_timing: bool,
    /// Whether a server-streaming call holds its request side open for priority updates; see
    /// [`CallOptions::with_priority_updates`].
    priority_updates: bool,
    /// Whether the call may go as 0-RTT early data, which the call sets from
    /// [`Call::early_data`].
    early_data: bool,
}

/// The full protobuf names of a method's request and response message types.
///
/// Generated code passes them with [`Call::message_types`] and
/// [`RouteOptions::with_message_types`](crate::server::RouteOptions::with_message_types); they
/// pick the dictionaries of [compressed messages](crate::Compression).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageTypes {
    /// The request message type, such as `example.v1.HelloRequest`.
    pub request: &'static str,
    /// The response message type.
    pub response: &'static str,
}

impl MessageTypes {
    /// Names a method's request and response message types.
    #[must_use]
    pub const fn new(request: &'static str, response: &'static str) -> Self {
        Self { request, response }
    }
}

/// What the call layer knows about a call besides its request, for the transport that carries it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CallInfo {
    /// The delivery of the streamed messages; see [`StreamingRpcTransport::streaming_call_with_info`].
    pub delivery: MethodDelivery,
    /// The method's message types, when generated code passed them.
    pub message_types: Option<MessageTypes>,
    /// The directions that may use stream compression; see [`CompressStream`].
    pub compress_stream: CompressStream,
    /// The directions that may be compressed without a dictionary; see [`CompressMessages`].
    pub compress: CompressMessages,
    /// The limits on the response's messages that its message streams are charged to.
    pub(crate) limits: ResponseLimits,
    /// Abandons the call's request message streams, for the call's sender.
    pub(crate) supersede: Option<Supersede>,
    /// Whether the call records when its response messages arrive, which the transport hands on
    /// as [`ResponseFrame::TimedMessage`]; see [`CallOptions::with_message_timing`]. Only a
    /// transport of native QUIC or `QMux` does; others send plain messages.
    pub message_timing: bool,
    /// The priority changes the call's handles make while it runs, which a transport of native
    /// QUIC or `QMux` sends on the request stream, for a call that has such a handle.
    pub(crate) priority_changes: Option<PriorityChanges>,
    /// Whether a transport of native QUIC may send the call as 0-RTT early data; see
    /// [`Call::early_data`].
    pub early_data: bool,
}

impl CallInfo {
    /// Describes a call with this delivery and these message types.
    #[must_use]
    pub const fn new(delivery: MethodDelivery, message_types: Option<MessageTypes>) -> Self {
        Self {
            delivery,
            message_types,
            compress_stream: CompressStream::NONE,
            compress: CompressMessages::NONE,
            limits: ResponseLimits {
                max_messages: None,
                max_body_size: None,
            },
            supersede: None,
            message_timing: false,
            priority_changes: None,
            early_data: false,
        }
    }

    /// Makes the transport record when the call's response messages arrive.
    #[must_use]
    pub const fn with_message_timing(mut self) -> Self {
        self.message_timing = true;
        self
    }

    /// Counts the call's response message streams toward these limits of the response.
    #[must_use]
    pub(crate) const fn with_limits(
        mut self,
        max_messages: Option<usize>,
        max_body_size: Option<usize>,
    ) -> Self {
        self.limits = ResponseLimits {
            max_messages,
            max_body_size,
        };
        self
    }

    /// Lets the directions `directions` sets use stream compression.
    #[must_use]
    pub const fn with_compress_stream(mut self, directions: CompressStream) -> Self {
        self.compress_stream = directions;
        self
    }

    /// Lets the directions `directions` sets be compressed without a dictionary.
    #[must_use]
    pub const fn with_compress(mut self, directions: CompressMessages) -> Self {
        self.compress = directions;
        self
    }
}

impl Default for CallOptions {
    fn default() -> Self {
        Self {
            timeout: None,
            max_response_body_size: DEFAULT_MAX_FRAME_SIZE,
            max_response_messages: None,
            max_response_stream_body_size: None,
            stream_idle_timeout: None,
            metadata: Metadata::new(),
            delivery: None,
            message_types: None,
            compress_stream: CompressStream::NONE,
            compress: CompressMessages::NONE,
            request_check: None,
            priority: None,
            message_timing: false,
            priority_updates: false,
            early_data: false,
        }
    }
}

impl CallOptions {
    /// Creates call options with the defaults: no timeout, no metadata, a response message of at
    /// most the default frame size, and no limit on the number, total size, or spacing of the
    /// messages of a response stream.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the per-call timeout, if one is configured.
    #[must_use]
    pub const fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// Returns the maximum unary response body size in bytes.
    #[must_use]
    pub const fn max_response_body_size(&self) -> usize {
        self.max_response_body_size
    }

    /// Returns the maximum number of response messages allowed on a stream.
    #[must_use]
    pub const fn max_response_messages(&self) -> Option<usize> {
        self.max_response_messages
    }

    /// Returns the maximum response message body size allowed on a stream.
    #[must_use]
    pub const fn max_response_stream_body_size(&self) -> Option<usize> {
        self.max_response_stream_body_size
    }

    /// Returns the maximum idle time allowed while waiting for the next stream message.
    #[must_use]
    pub const fn stream_idle_timeout(&self) -> Option<Duration> {
        self.stream_idle_timeout
    }

    /// Returns the metadata sent with the request.
    #[must_use]
    pub const fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// Returns the delivery of the streamed messages, or `None` when the options leave it to the call
    /// (see [`Call::default_delivery`]).
    #[must_use]
    pub const fn delivery(&self) -> Option<MethodDelivery> {
        self.delivery
    }

    /// Returns the call's priority, or `None` when the options leave it to the call (see
    /// [`Call::default_priority`]).
    #[must_use]
    pub const fn priority(&self) -> Option<Priority> {
        self.priority
    }

    /// Returns whether the call records when its response messages arrive; see
    /// [`Self::with_message_timing`].
    #[must_use]
    pub const fn message_timing(&self) -> bool {
        self.message_timing
    }

    /// Makes the call record how its response messages arrive, which
    /// [`ResponseStream::recv_timed`] and [`ResponseStream::timed`] return with each one; see
    /// [`MessageTiming`]. Recording reads the clock once per read of the call's stream that
    /// returns bytes, which a call that does not use the times need not pay for. It has no effect
    /// on unary and client-streaming calls, whose responses have one message, or on calls over
    /// HTTP transports, which record nothing: their timed receive returns no timing.
    #[must_use]
    pub const fn with_message_timing(mut self) -> Self {
        self.message_timing = true;
        self
    }

    /// Sets how the call ranks against the other calls on its connection, replacing the call's
    /// default, which generated clients take from the schema (see [`Call::default_priority`]);
    /// see [`Priority`]. The client schedules the call's request stream by it, and the server
    /// its response stream.
    #[must_use]
    pub const fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Returns whether a server-streaming call holds its request side open for priority updates;
    /// see [`Self::with_priority_updates`].
    #[must_use]
    pub const fn priority_updates(&self) -> bool {
        self.priority_updates
    }

    /// Lets a server-streaming call change its priority while it runs, with
    /// [`ResponseStream::set_priority`]. The call holds its request side open until its response
    /// ends, so that the updates can reach the server, instead of finishing it with its message.
    /// That costs an open request stream for the life of the call, and on the server a reader of
    /// it. Servers of `TrevRPC` 1.14 and earlier wait for the end of the request side before they
    /// run a server-streaming call, so do not use it against them.
    ///
    /// It has no effect on other calls: client-streaming and bidirectional calls always take
    /// priority changes until they close their requests, and unary calls never do.
    #[must_use]
    pub const fn with_priority_updates(mut self) -> Self {
        self.priority_updates = true;
        self
    }

    /// Sets the per-call timeout.
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Clears the per-call timeout.
    #[must_use]
    pub const fn without_timeout(mut self) -> Self {
        self.timeout = None;
        self
    }

    /// Sets the maximum unary response body size in bytes.
    #[must_use]
    pub const fn with_max_response_body_size(mut self, max_response_body_size: usize) -> Self {
        self.max_response_body_size = max_response_body_size;
        self
    }

    /// Sets the maximum number of response messages allowed on a stream.
    #[must_use]
    pub const fn with_max_response_messages(
        mut self,
        max_response_messages: Option<usize>,
    ) -> Self {
        self.max_response_messages = max_response_messages;
        self
    }

    /// Sets the maximum response message body size allowed on a stream.
    #[must_use]
    pub const fn with_max_response_stream_body_size(
        mut self,
        max_response_stream_body_size: Option<usize>,
    ) -> Self {
        self.max_response_stream_body_size = max_response_stream_body_size;
        self
    }

    /// Sets the maximum idle time allowed while waiting for the next stream message.
    #[must_use]
    pub const fn with_stream_idle_timeout(mut self, stream_idle_timeout: Option<Duration>) -> Self {
        self.stream_idle_timeout = stream_idle_timeout;
        self
    }

    /// Sets the [`Delivery`](crate::Delivery) of the streamed messages of a call, replacing the
    /// call's default, which generated clients take from the schema (see
    /// [`Call::default_delivery`]). `MethodDelivery::RELIABLE` keeps every message on the stream.
    /// See "Delivery" in the [protocol specification](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#delivery).
    ///
    /// When the connection that carries the call supports datagrams or message streams, a call
    /// with an unreliable or droppable direction gets a flow, and the client sends its streamed
    /// requests as datagrams if `delivery.requests` is
    /// [`Delivery::Unreliable`](crate::Delivery::Unreliable), and on a message stream of their own
    /// each if it is [`Delivery::Droppable`](crate::Delivery::Droppable), or Unreliable and the
    /// message does not fit a datagram, once the server's ANSWER has accepted request message
    /// streams (until then, and where the server does not, they travel in order on the call's
    /// stream). Droppable and unreliable directions are never stream-compressed. The server
    /// decides on its own how to send its responses; the call receives datagrams and message
    /// streams either way. Over transports without them (`QMux`, HTTP), and for a direction that
    /// does not stream, the setting changes nothing. See
    /// [`RequestSender::supersede_requests`] to abandon request messages that have gone stale.
    #[must_use]
    pub const fn with_delivery(mut self, delivery: MethodDelivery) -> Self {
        self.delivery = Some(delivery);
        self
    }

    /// Adds request metadata after normalizing the metadata key.
    ///
    /// Every call copies its client's default call options, metadata included. Metadata that
    /// every call carries, such as a bearer token, costs less as connection metadata
    /// ([`ChannelConfig::with_connection_metadata`]): a connection sends it once, and calls refer
    /// to it without copying it.
    #[must_use]
    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<Vec<u8>>) -> Self {
        let key = key.into();
        self.metadata
            .insert(normalize_metadata_key(&key), value.into());
        self
    }

    /// Replaces the full metadata map sent with the request; see [`Self::with_metadata`] for
    /// metadata that every call carries.
    #[must_use]
    pub fn with_metadata_map(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }
}

#[crate::async_trait]
pub trait RpcTransport: Send + Sync + 'static {
    /// Sends a unary `TrevRPC` request whose single message is `body` and returns its response.
    ///
    /// A failed call, including a non-`OK` status from the server, is the error; the status keeps
    /// its trailing metadata.
    async fn call(&self, request: RpcRequest, body: Vec<u8>) -> Result<ResponseEnvelope<Bytes>>;

    /// Sends a unary request like [`RpcTransport::call`], with what the call layer knows about
    /// the call.
    ///
    /// A transport that compresses messages uses `info.message_types` to pick the dictionaries
    /// of the call. The default implementation ignores `info`.
    async fn call_with_info(
        &self,
        request: RpcRequest,
        body: Vec<u8>,
        info: CallInfo,
    ) -> Result<ResponseEnvelope<Bytes>> {
        let _ = info;
        self.call(request, body).await
    }
}

/// A transport with explicit support for streaming RPCs.
#[crate::async_trait]
pub trait StreamingRpcTransport: RpcTransport {
    /// Sends a streaming `TrevRPC` request and returns the frames of its response.
    ///
    /// The returned frames are the known frames the server sent, in order, ending with the
    /// terminal [`ResponseFrame::Status`] once the stream has ended cleanly. Frames of unknown type
    /// are skipped by the transport. The call layer checks that the frames follow the response
    /// grammar.
    ///
    /// When the transport reads the terminal STATUS while the request body is still uploading, it
    /// must stop the upload and drop `request_body`.
    async fn streaming_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
    ) -> Result<BoxStream<ResponseFrame>>;

    /// Sends a streaming request like [`StreamingRpcTransport::streaming_call`], with what the
    /// call layer knows about the call.
    ///
    /// A transport whose connection carries datagrams gives a call with an unreliable direction
    /// in `info.delivery` a datagram flow (`RpcRequest::datagram_flow`), and sends request
    /// messages as datagrams if `delivery.requests` is unreliable. A transport that compresses
    /// messages uses `info.message_types` to pick the dictionaries of the call. These decisions
    /// belong to the connection that carries the call, not to the caller: a channel may reach a
    /// different connection after the call began. The default implementation ignores `info`, so
    /// every message stays on the stream, uncompressed.
    async fn streaming_call_with_info(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        let _ = info;
        self.streaming_call(request, request_body).await
    }
}

#[crate::async_trait]
impl<T> RpcTransport for Arc<T>
where
    T: RpcTransport + ?Sized,
{
    async fn call(&self, request: RpcRequest, body: Vec<u8>) -> Result<ResponseEnvelope<Bytes>> {
        self.as_ref().call(request, body).await
    }

    async fn call_with_info(
        &self,
        request: RpcRequest,
        body: Vec<u8>,
        info: CallInfo,
    ) -> Result<ResponseEnvelope<Bytes>> {
        self.as_ref().call_with_info(request, body, info).await
    }
}

#[crate::async_trait]
impl<T> StreamingRpcTransport for Arc<T>
where
    T: StreamingRpcTransport + ?Sized,
{
    async fn streaming_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.as_ref().streaming_call(request, request_body).await
    }

    async fn streaming_call_with_info(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.as_ref()
            .streaming_call_with_info(request, request_body, info)
            .await
    }
}

/// Collects a unary response from the frames of a response stream.
///
/// This is the unary half of a [`StreamingRpcTransport`] for transports that implement
/// [`RpcTransport::call`] by opening a stream: the frames must be `[HEADERS] MESSAGE STATUS` and
/// the stream must end after the status. A non-`OK` status becomes the error.
pub async fn collect_unary_response(
    mut frames: BoxStream<ResponseFrame>,
) -> Result<ResponseEnvelope<Bytes>> {
    let mut response = UnaryResponse::default();
    while let Some(frame) = frames.next().await.transpose()? {
        if response.accept(frame).map_err(Error::from)? {
            require_end(frames.next().await)?;
            break;
        }
    }
    response.finish().map_err(Error::from)
}

/// Makes a unary call whose encoded request message is `body` and returns the decoded response
/// with the response headers and trailing metadata.
async fn unary_response<T, Res, C>(
    transport: &T,
    method: &str,
    body: std::result::Result<Vec<u8>, EncodeError>,
    options: CallOptions,
    codec: C,
) -> Result<ResponseEnvelope<Res>>
where
    T: RpcTransport + ?Sized,
    C: Decode<Res>,
{
    let body = body?;
    let CallOptions {
        timeout,
        max_response_body_size,
        max_response_messages: _,
        max_response_stream_body_size: _,
        stream_idle_timeout: _,
        metadata,
        delivery: _,
        message_types,
        compress_stream: _,
        compress,
        request_check,
        priority,
        message_timing: _,
        priority_updates: _,
        early_data,
    } = options;
    validate_metadata(&metadata).map_err(Error::from)?;
    let timeout_nanos = timeout_nanos(timeout)?;
    if let Some(check) = &request_check {
        check.check(&body)?;
    }

    let rpc_request = RpcRequest::new(method)
        .with_metadata(metadata)
        .with_timeout_nanos(timeout_nanos)
        .with_priority(priority);
    let mut info = CallInfo::new(MethodDelivery::RELIABLE, message_types).with_compress(compress);
    info.early_data = early_data;
    let response = if let Some(timeout) = timeout {
        tokio::time::timeout(timeout, transport.call_with_info(rpc_request, body, info))
            .await
            .map_err(|_| Error::from(Status::deadline_exceeded("RPC deadline exceeded")))??
    } else {
        transport.call_with_info(rpc_request, body, info).await?
    };

    validate_response_metadata(&response)?;

    if response.message().len() > max_response_body_size {
        return Err(Error::FrameTooLarge {
            len: response.message().len(),
            max: max_response_body_size,
        });
    }

    let (body, headers, metadata) = response.into_parts();
    let message = codec.decode(body)?;
    Ok(ResponseEnvelope::new(message)
        .with_headers(headers)
        .with_metadata(metadata))
}

/// Starts a server-streaming call whose encoded request message is `request`.
async fn start_server_streaming<T, Res, C>(
    transport: &T,
    method: &str,
    request: std::result::Result<Vec<u8>, EncodeError>,
    options: CallOptions,
    codec: C,
) -> Result<ResponseStream<Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Res: Send + 'static,
    C: Decode<Res>,
{
    let request = request?;
    let prepared = prepare_streaming_request(method, RpcKind::ServerStreaming, options)?;
    if let Some(check) = &prepared.request_check {
        check.check(&request)?;
    }
    open_response_stream(
        transport,
        prepared,
        crate::stream::from_iter([request]),
        None,
        codec,
    )
    .await
}

/// Starts a client-streaming call and returns its sendable call object.
async fn start_client_streaming<T, Req, Res, C>(
    transport: &T,
    method: &str,
    options: CallOptions,
    codec: C,
) -> Result<ClientStreamingCall<Req, Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    let mut prepared = prepare_streaming_request(method, RpcKind::ClientStreaming, options)?;
    let (mut sender, requests, call_end) = request_channel(
        codec.clone(),
        prepared.deadline,
        prepared.request_check.clone(),
    );
    prepared.attach_supersede(&sender.state);
    sender.priority = Some(prepared.reprioritizable());
    let response =
        open_response_stream(transport, prepared, requests, Some(call_end), codec).await?;

    Ok(ClientStreamingCall::new(sender, response))
}

/// Makes a client-streaming call that sends `requests` and returns its response with the
/// response headers and trailing metadata.
async fn client_streaming_send_all<T, Req, Res, C>(
    transport: &T,
    method: &str,
    requests: BoxStream<Req>,
    options: CallOptions,
    codec: C,
) -> Result<ResponseEnvelope<Res>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    let prepared = prepare_streaming_request(method, RpcKind::ClientStreaming, options)?;
    let requests =
        crate::stream::encode_checked(requests, codec.clone(), prepared.request_check.clone());
    let mut response = open_response_stream(transport, prepared, requests, None, codec).await?;

    read_unary_response_envelope_from_message_stream(&mut response).await
}

/// Starts a bidirectional-streaming call and returns its splittable call object.
async fn start_bidirectional_streaming<T, Req, Res, C>(
    transport: &T,
    method: &str,
    options: CallOptions,
    codec: C,
) -> Result<BidirectionalCall<Req, Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    let mut prepared = prepare_streaming_request(method, RpcKind::BidirectionalStreaming, options)?;
    let (mut sender, requests, call_end) = request_channel(
        codec.clone(),
        prepared.deadline,
        prepared.request_check.clone(),
    );
    prepared.attach_supersede(&sender.state);
    sender.priority = Some(prepared.reprioritizable());
    let response =
        open_response_stream(transport, prepared, requests, Some(call_end), codec).await?;

    Ok(BidirectionalCall::new(sender, response))
}

/// Starts a bidirectional-streaming call that sends `requests` and returns its response stream.
async fn bidirectional_streaming_send_all<T, Req, Res, C>(
    transport: &T,
    method: &str,
    requests: BoxStream<Req>,
    options: CallOptions,
    codec: C,
) -> Result<ResponseStream<Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    let mut prepared = prepare_streaming_request(method, RpcKind::BidirectionalStreaming, options)?;
    prepared.reprioritizable();
    let requests =
        crate::stream::encode_checked(requests, codec.clone(), prepared.request_check.clone());
    open_response_stream(transport, prepared, requests, None, codec).await
}

#[derive(Clone, Copy)]
enum RequestControl {
    Cancel,
}

/// An encoded request message in the sender's queue, with the options it was sent with.
struct Queued {
    body: Vec<u8>,
    options: MessageOptions,
}

struct RequestMessageStream {
    receiver: queue::Receiver<Queued>,
    /// Where the options of each message go as the stream yields it, for the writer to read right
    /// after.
    state: Arc<RequestSenderState>,
    control: mpsc::UnboundedReceiver<RequestControl>,
    cancelled: bool,
}

impl Stream for RequestMessageStream {
    type Item = Result<Vec<u8>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if !self.cancelled
            && matches!(
                self.control.poll_recv(cx),
                Poll::Ready(Some(RequestControl::Cancel))
            )
        {
            self.cancelled = true;
            return Poll::Ready(Some(Err(Error::from(Status::cancelled(
                "request sender was dropped before finish",
            )))));
        }
        if self.cancelled {
            return Poll::Ready(None);
        }
        self.receiver.poll_recv(cx).map(|item| {
            item.map(|queued| {
                // The writer polls this stream itself and reads the options of the message it
                // yields before it polls again; a call without message streams has no handle.
                if let Some(supersede) = self.state.supersede.get() {
                    supersede.set_message_options(queued.options);
                }
                Ok(queued.body)
            })
        })
    }
}

/// Creates the request half of a streaming call: the sender, and the stream of encoded messages
/// the transport uploads. The returned [`call_end::EndSender`] belongs to whoever reads the
/// response; it lets sends fail with the call's terminal status. A send of a message that
/// `request_check` rejects fails with the status it returns, without ending the call. The sender
/// encodes its messages with `codec`.
fn request_channel<T, C>(
    codec: C,
    deadline: Option<Instant>,
    request_check: Option<RequestCheck>,
) -> (RequestSender<T, C>, BoxStream<Vec<u8>>, call_end::EndSender) {
    let (sender, receiver) = queue::channel(queue::MESSAGES);
    let (control, control_rx) = mpsc::unbounded_channel();
    let (call_end, call_end_watch) = call_end::channel(deadline);
    let state = Arc::new(RequestSenderState {
        sender: Mutex::new(Some(sender)),
        call_end: call_end_watch,
        request_check,
        supersede: OnceLock::new(),
    });
    (
        RequestSender {
            state: Arc::clone(&state),
            control,
            priority: None,
            finished: false,
            codec,
            _messages: PhantomData,
        },
        Box::pin(RequestMessageStream {
            receiver,
            state,
            control: control_rx,
            cancelled: false,
        }),
        call_end,
    )
}

struct RequestSenderState {
    sender: Mutex<Option<queue::Sender<Queued>>>,
    call_end: call_end::EndWatch,
    /// Rejects the messages that break the rules of the request type before they are queued.
    request_check: Option<RequestCheck>,
    /// Abandons the call's request message streams. Made when the call gets message streams, so
    /// that a call without them allocates nothing for it.
    supersede: OnceLock<Supersede>,
}

/// The independently movable request half of a streaming call.
pub struct RequestSender<T, C = Prost> {
    state: Arc<RequestSenderState>,
    control: mpsc::UnboundedSender<RequestControl>,
    /// Changes the call's priority; see [`RequestSender::set_priority`].
    priority: Option<PriorityChanges>,
    finished: bool,
    /// Encodes the messages sent.
    codec: C,
    _messages: PhantomData<fn(T)>,
}

impl<T, C> RequestSender<T, C>
where
    C: Encode<T>,
{
    /// Sends one request message with bounded backpressure.
    ///
    /// The message is encoded when this is called and queued for upload; a few messages are
    /// queued ahead of the upload, and the send waits while the queue is full. Fails once the
    /// server has ended the call, without waiting for a peer that no longer reads: with the
    /// server's terminal status when it is not `OK`, and with `Cancelled` when the server
    /// completed the call before the request stream finished. A send after [`Self::finish`] or
    /// on a closed stream also fails with `Cancelled`. The status is known as soon as the server
    /// sends it, unless the caller is not reading a response that has more than a couple of
    /// messages queued ahead of it; sends then fail with `Cancelled` once the upload stops.
    ///
    /// On a call with a [`RequestCheck`], a message the check rejects is not sent: the send fails
    /// with the status the check returns, and the call stays open for the next message.
    pub fn send(
        &self,
        request: T,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
        send_message(&self.state, &self.codec, request, MessageOptions::default())
    }

    /// Sends one request message like [`Self::send`], with `options`: a tag, which
    /// [`Self::supersede_requests_matching`] can select it by, and an urgency of its own for its
    /// message stream (see [`MessageOptions::with_urgency`]). The options stay with the sender and
    /// are never sent; they matter only to a message that goes on a message stream, which is to
    /// say a call whose requests are droppable (or unreliable and too large for a datagram), over
    /// a connection and a server that accept message streams, and the urgency only on a transport
    /// that schedules streams by priority. A message that was sent after a
    /// [`SupersedeFilter::before_group`] above its group is dropped, and the send succeeds; tag
    /// every message of a call that supersedes by group.
    pub fn send_with(
        &self,
        request: T,
        options: MessageOptions,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
        send_message(&self.state, &self.codec, request, options)
    }
}

impl<T, C> RequestSender<T, C> {
    /// Abandons the request messages that the call's writer took and has not finished a message
    /// stream for, so that a server that has fallen behind does not wait for messages that a newer
    /// one has made stale. It is for a call whose [`CallOptions::with_delivery`] makes the
    /// requests droppable or unreliable, over a connection and a server that accept message
    /// streams. Call it before sending the newer message.
    ///
    /// The writer holds a message back while the call's streams that are finished and not yet
    /// acknowledged add up to about two congestion windows: quinn would take it into its buffer at
    /// once, and its stream could not be abandoned any more however long it then waited there. A
    /// message that is held back, or waits for stream credit, is dropped, and the stream of one
    /// being written, which flow control may hold up, is reset with the cancelled code. Neither
    /// counts in the request stream's `STREAM_COUNT`. A message whose stream was finished
    /// arrives, however long it takes, and stays counted, since the server may have read it
    /// already: the server never ends the requests before the newest message.
    ///
    /// A message still queued in the call, which the writer has not taken yet, is not affected,
    /// and neither is a message sent after this call, except for what
    /// [`SupersedeFilter::before_group`] does through [`Self::supersede_requests_matching`].
    /// Neither are messages that travel on the call's stream (before the server's ANSWER, or where it accepts no message streams) and
    /// datagrams, which cannot be taken back. It does nothing for a call without request message
    /// streams.
    pub fn supersede_requests(&self) {
        self.supersede_requests_matching(&[]);
    }

    /// Abandons only the request messages that [`Self::supersede_requests`] would and that any of
    /// `filters` selects by the [`MessageOptions`] they were sent with (see
    /// [`Self::send_with`]), such as the older groups of pictures with
    /// [`SupersedeFilter::before_group`], or the frames that no other frame needs with
    /// [`SupersedeFilter::from_layer`]. With no filter it abandons every one, as
    /// [`Self::supersede_requests`] does.
    ///
    /// A message that no filter selects is not affected, whether the call's writer has it
    /// waiting, being written or finished, and neither is a message sent after this call, with
    /// one exception: [`SupersedeFilter::before_group`] lasts. The call keeps the highest group
    /// it was given, and drops every message of a lower group that its writer takes for a
    /// message stream afterwards, with no stream and no count, and its send succeeds as if it
    /// went out. That reaches the messages of the older groups that were already queued in the
    /// call, or in the writer's batch, ahead of the supersede, and those sent after it. A call
    /// that supersedes by group should therefore tag every message (see [`Self::send_with`]): an
    /// untagged one is group 0, which any `before_group` above 0 drops. A supersede with
    /// [`SupersedeFilter::from_layer`], or with no filter, sets no such floor. Where the call
    /// has no message streams, which is until the server's ANSWER accepts them, nothing is
    /// abandoned and no floor is set.
    pub fn supersede_requests_matching(&self, filters: &[SupersedeFilter]) {
        if let Some(supersede) = self.state.supersede.get() {
            supersede.supersede_matching(filters);
        }
    }

    /// Changes the call's priority while it runs; see [`ResponseStream::set_priority`]. The
    /// changes end with the request side: after [`Self::finish`] they do nothing.
    pub fn set_priority(&self, priority: Priority) {
        if let Some(changes) = &self.priority {
            changes.set(priority);
        }
    }

    /// Gracefully finishes the request stream after all accepted messages.
    pub fn finish(mut self) -> Result<()> {
        self.finish_in_place();
        Ok(())
    }

    fn finish_in_place(&mut self) {
        self.finished = true;
        if let Some(changes) = &self.priority {
            changes.close();
        }
        self.state.sender.lock_unpoisoned().take();
    }
}

/// The outcome of trying to queue a message without waiting.
enum Attempt {
    Queued,
    Ended(Error),
    /// The upload stopped taking messages; the response says why.
    Stopped,
    /// The queue is full; the message is handed back with a sender to wait on.
    Full(Queued, queue::Sender<Queued>),
}

impl RequestSenderState {
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the sender is borrowed from the lock for the whole attempt, which saves a clone per send"
    )]
    fn try_send(&self, queued: Queued) -> Attempt {
        let guard = self.sender.lock_unpoisoned();
        let Some(sender) = guard.as_ref() else {
            return Attempt::Ended(Error::from(Status::cancelled("request stream is closed")));
        };
        if let Some(error) = self.call_end.error_if_ended() {
            return Attempt::Ended(error);
        }
        let size = queued.body.len();
        match sender.try_send(queued, size) {
            Ok(()) => Attempt::Queued,
            Err(queue::TrySendError::Full(queued)) => Attempt::Full(queued, sender.clone()),
            Err(queue::TrySendError::Closed(_)) => Attempt::Stopped,
        }
    }
}

/// Encodes `request` with `codec` and sends it. The message is encoded, and dropped, before the
/// returned future is first polled. A message that cannot be encoded fails the send, and the call
/// stays open.
fn send_message<T, C: Encode<T>>(
    state: &Arc<RequestSenderState>,
    codec: &C,
    request: T,
    options: MessageOptions,
) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
    let body = codec.encode(&request);
    drop(request);
    let state = Arc::clone(state);
    async move { send_encoded(state, body?, options).await }
}

async fn send_encoded(
    state: Arc<RequestSenderState>,
    body: Vec<u8>,
    options: MessageOptions,
) -> Result<()> {
    // A message the check rejects is not sent, and the call goes on.
    if let Some(check) = &state.request_check {
        check.check(&body)?;
    }
    let (queued, sender) = match state.try_send(Queued { body, options }) {
        Attempt::Queued => return Ok(()),
        Attempt::Ended(error) => return Err(error),
        Attempt::Stopped => {
            let mut call_end = state.call_end.clone();
            call_end.upload_stopped();
            return Err(call_end.ended().await);
        }
        Attempt::Full(body, sender) => (body, sender),
    };

    // Waiting for room, the response side reads on to find a STATUS even if nobody reads it.
    let mut call_end = state.call_end.clone();
    let _waiting = call_end.waiting_send();
    let size = queued.body.len();
    tokio::select! {
        biased;
        error = call_end.ended() => Err(error),
        sent = sender.send(queued, size) => if sent.is_ok() {
            Ok(())
        } else {
            // The upload stopped: the call has ended, and the response says how.
            call_end.upload_stopped();
            Err(call_end.ended().await)
        },
    }
}

// The codec is never pinned.
impl<T, C> Unpin for RequestSender<T, C> {}

impl<T, C> Drop for RequestSender<T, C> {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.control.send(RequestControl::Cancel);
        }
    }
}

pub struct ClientStreamingCall<Req, Res, C = Prost> {
    sender: RequestSender<Req, C>,
    response: ResponseStream<Res, C>,
}

impl<Req, Res, C> ClientStreamingCall<Req, Res, C> {
    const fn new(sender: RequestSender<Req, C>, response: ResponseStream<Res, C>) -> Self {
        Self { sender, response }
    }
}

impl<Req, Res, C> ClientStreamingCall<Req, Res, C>
where
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    /// Sends one request message; see [`RequestSender::send`] for how it fails once the server
    /// has ended the call.
    pub fn send(
        &self,
        request: Req,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
        self.sender.send(request)
    }

    /// Sends one request message tagged with `options`; see [`RequestSender::send_with`].
    pub fn send_with(
        &self,
        request: Req,
        options: MessageOptions,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
        self.sender.send_with(request, options)
    }

    pub fn close_send(&mut self) -> Result<()> {
        self.sender.finish_in_place();
        Ok(())
    }

    /// Abandons the request messages that no message stream was finished for yet; see
    /// [`RequestSender::supersede_requests`].
    pub fn supersede_requests(&self) {
        self.sender.supersede_requests();
    }

    /// Abandons the request messages that no message stream was finished for yet and that
    /// `filters` select; see [`RequestSender::supersede_requests_matching`].
    pub fn supersede_requests_matching(&self, filters: &[SupersedeFilter]) {
        self.sender.supersede_requests_matching(filters);
    }

    /// Changes the call's priority while it runs; see [`ResponseStream::set_priority`]. The
    /// changes end with the request side: after [`Self::close_send`] they do nothing.
    pub fn set_priority(&self, priority: Priority) {
        self.sender.set_priority(priority);
    }

    /// Waits for the server's response headers; see [`ResponseStream::headers`].
    pub async fn headers(&mut self) -> Result<&Metadata> {
        self.response.headers().await
    }

    pub async fn close_and_recv(mut self) -> Result<Res> {
        self.close_send()?;
        read_unary_response_from_message_stream(&mut self.response).await
    }

    /// Closes the request stream and returns the response with the response headers and trailing
    /// metadata.
    pub async fn close_and_recv_with_response(mut self) -> Result<ResponseEnvelope<Res>> {
        self.close_send()?;
        read_unary_response_envelope_from_message_stream(&mut self.response).await
    }
}

/// A bidirectional call whose request and response halves can move independently.
pub struct BidirectionalCall<Req, Res, C = Prost> {
    sender: RequestSender<Req, C>,
    response: ResponseStream<Res, C>,
}

impl<Req, Res, C> BidirectionalCall<Req, Res, C> {
    const fn new(sender: RequestSender<Req, C>, response: ResponseStream<Res, C>) -> Self {
        Self { sender, response }
    }

    /// Splits the call into independently movable request and response halves.
    #[must_use]
    pub fn split(self) -> (RequestSender<Req, C>, ResponseStream<Res, C>) {
        (self.sender, self.response)
    }
}

impl<Req, Res, C> BidirectionalCall<Req, Res, C>
where
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    /// Sends one request message; see [`RequestSender::send`] for how it fails once the server
    /// has ended the call.
    pub fn send(
        &self,
        request: Req,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
        self.sender.send(request)
    }

    /// Sends one request message tagged with `options`; see [`RequestSender::send_with`].
    pub fn send_with(
        &self,
        request: Req,
        options: MessageOptions,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
        self.sender.send_with(request, options)
    }

    pub async fn recv(&mut self) -> Result<Option<Res>> {
        self.response.next().await.transpose()
    }

    /// Receives the next response message with when it arrived, or `None` at the end of the
    /// response; see [`ResponseStream::recv_timed`]. The timing is `None` unless the call was
    /// made with [`CallOptions::with_message_timing`].
    pub async fn recv_timed(&mut self) -> Result<Option<(Res, Option<MessageTiming>)>> {
        self.response.recv_timed().await
    }

    pub fn close_send(&mut self) -> Result<()> {
        self.sender.finish_in_place();
        Ok(())
    }

    /// Abandons the request messages that no message stream was finished for yet; see
    /// [`RequestSender::supersede_requests`].
    pub fn supersede_requests(&self) {
        self.sender.supersede_requests();
    }

    /// Abandons the request messages that no message stream was finished for yet and that
    /// `filters` select; see [`RequestSender::supersede_requests_matching`].
    pub fn supersede_requests_matching(&self, filters: &[SupersedeFilter]) {
        self.sender.supersede_requests_matching(filters);
    }

    /// Changes the call's priority while it runs; see [`ResponseStream::set_priority`]. The
    /// changes end with the request side: after [`Self::close_send`] they do nothing.
    pub fn set_priority(&self, priority: Priority) {
        self.sender.set_priority(priority);
    }

    /// Waits for the server's response headers; see [`ResponseStream::headers`].
    pub async fn headers(&mut self) -> Result<&Metadata> {
        self.response.headers().await
    }

    #[must_use]
    pub const fn terminal_status(&self) -> Option<&Status> {
        self.response.terminal_status()
    }
}

// Both halves are `Unpin` whatever the codec.
impl<Req, Res, C> Unpin for BidirectionalCall<Req, Res, C> {}

impl<Req, Res, C> Stream for BidirectionalCall<Req, Res, C>
where
    C: Decode<Res>,
{
    type Item = Result<Res>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.response.poll_next_unpin(cx)
    }
}

impl PreparedStreamingCall {
    /// Lets the call's handles change its priority while it runs, with the returned changes.
    fn reprioritizable(&mut self) -> PriorityChanges {
        self.info
            .priority_changes
            .get_or_insert_with(PriorityChanges::default)
            .clone()
    }

    /// Lets the call's sender abandon its request message streams, if the call's requests are
    /// not reliable: a call that has none keeps the transport's plain entry point.
    fn attach_supersede(&mut self, state: &RequestSenderState) {
        let kind = self.request.rpc_kind();
        if !self.info.delivery.effective(kind).requests.is_reliable() {
            let supersede = state.supersede.get_or_init(Supersede::new);
            self.info.supersede = Some(supersede.clone());
        }
    }
}

struct PreparedStreamingCall {
    request: RpcRequest,
    deadline: Option<Instant>,
    max_response_body_size: usize,
    max_response_messages: Option<usize>,
    max_response_stream_body_size: Option<usize>,
    stream_idle_timeout: Option<Duration>,
    info: CallInfo,
    request_check: Option<RequestCheck>,
}

fn prepare_streaming_request(
    method: &str,
    kind: RpcKind,
    options: CallOptions,
) -> Result<PreparedStreamingCall> {
    let CallOptions {
        timeout,
        max_response_body_size,
        max_response_messages,
        max_response_stream_body_size,
        stream_idle_timeout,
        metadata,
        delivery,
        message_types,
        compress_stream,
        compress,
        request_check,
        priority,
        message_timing,
        priority_updates,
        early_data,
    } = options;
    validate_metadata(&metadata).map_err(Error::from)?;
    let timeout_nanos = timeout_nanos(timeout)?;
    let mut info = CallInfo::new(delivery.unwrap_or_default(), message_types)
        .with_compress_stream(compress_stream)
        .with_compress(compress)
        .with_limits(max_response_messages, max_response_stream_body_size);
    // Only a call that streams its responses has a timed receive.
    info.message_timing = message_timing && kind.streams_responses();
    info.early_data = early_data;
    // Only a server-streaming call holds its request side open for priority updates, and only on
    // request: the others take them while their requests are open.
    if priority_updates && kind == RpcKind::ServerStreaming {
        info.priority_changes = Some(PriorityChanges::default());
    }

    Ok(PreparedStreamingCall {
        request: RpcRequest::new(method)
            .with_kind(kind)
            .with_metadata(metadata)
            .with_timeout_nanos(timeout_nanos)
            .with_priority(priority),
        deadline: timeout.and_then(|timeout| Instant::now().checked_add(timeout)),
        max_response_body_size,
        max_response_messages,
        max_response_stream_body_size,
        stream_idle_timeout,
        info,
        request_check,
    })
}

fn timeout_nanos(timeout: Option<Duration>) -> Result<u64> {
    let Some(timeout) = timeout else {
        return Ok(0);
    };

    let nanos = timeout.as_nanos().max(1);

    u64::try_from(nanos)
        .map_err(|_| Error::from(Status::invalid_argument("RPC timeout is too large")))
}

async fn streaming_call_with_deadline<T>(
    transport: &T,
    request: RpcRequest,
    request_body: BoxStream<Vec<u8>>,
    info: CallInfo,
    deadline: Option<Instant>,
) -> Result<BoxStream<ResponseFrame>>
where
    T: StreamingRpcTransport + ?Sized,
{
    // The common call without delivery or message types takes the transport's
    // plain entry point.
    let call = async {
        if info == CallInfo::default() {
            transport.streaming_call(request, request_body).await
        } else {
            transport
                .streaming_call_with_info(request, request_body, info)
                .await
        }
    };
    match remaining_timeout(deadline)? {
        Some(timeout) => tokio::time::timeout(timeout, call)
            .await
            .map_err(|_| Error::from(Status::deadline_exceeded("RPC deadline exceeded")))?,
        None => call.await,
    }
}

async fn open_response_stream<T, Res, C>(
    transport: &T,
    prepared: PreparedStreamingCall,
    request_body: BoxStream<Vec<u8>>,
    call_end: Option<call_end::EndSender>,
    codec: C,
) -> Result<ResponseStream<Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Res: Send + 'static,
    C: Decode<Res>,
{
    let PreparedStreamingCall {
        request,
        deadline,
        max_response_body_size,
        max_response_messages,
        max_response_stream_body_size,
        stream_idle_timeout,
        info,
        request_check: _,
    } = prepared;
    let priority = info.priority_changes.clone();
    let response =
        streaming_call_with_deadline(transport, request, request_body, info, deadline).await?;
    let response = match call_end {
        Some(call_end) => call_end::read_response(
            response,
            call_end,
            call_end::ReadAhead::new(max_response_messages, max_response_stream_body_size),
        ),
        None => response,
    };

    let mut response = ResponseStream::new(
        codec,
        response,
        max_response_body_size,
        max_response_messages,
        max_response_stream_body_size,
        stream_idle_timeout,
        deadline,
    );
    response.priority = priority;
    Ok(response)
}

#[cfg(test)]
async fn read_unary_response_from_stream<Res>(
    response: BoxStream<ResponseFrame>,
    max_response_body_size: usize,
    max_response_messages: Option<usize>,
    max_response_stream_body_size: Option<usize>,
    stream_idle_timeout: Option<Duration>,
    deadline: Option<Instant>,
) -> Result<Res>
where
    Res: Send + 'static,
    Prost: Decode<Res>,
{
    let mut response = ResponseStream::<Res>::new(
        Prost,
        response,
        max_response_body_size,
        max_response_messages,
        max_response_stream_body_size,
        stream_idle_timeout,
        deadline,
    );
    read_unary_response_from_message_stream(&mut response).await
}

pub(crate) async fn read_unary_response_from_message_stream<Res, C>(
    response: &mut ResponseStream<Res, C>,
) -> Result<Res>
where
    Res: Send + 'static,
    C: Decode<Res>,
{
    Ok(read_unary_response_envelope_from_message_stream(response)
        .await?
        .into_parts()
        .0)
}

async fn read_unary_response_envelope_from_message_stream<Res, C>(
    response: &mut ResponseStream<Res, C>,
) -> Result<ResponseEnvelope<Res>>
where
    Res: Send + 'static,
    C: Decode<Res>,
{
    let mut first = None;
    let mut response_count = 0_usize;

    while let Some(message) = response.next().await {
        let message = message?;
        response_count = response_count.saturating_add(1);
        if first.is_none() {
            first = Some(message);
        }
    }

    let (Some(first), 1) = (first, response_count) else {
        return Err(Error::from(Status::internal(format!(
            "client-streaming RPC returned {response_count} response messages; expected exactly one"
        ))));
    };

    Ok(ResponseEnvelope::new(first)
        .with_headers(response.headers.take().unwrap_or_default())
        .with_metadata(
            response
                .terminal_status()
                .map_or_else(Metadata::new, |status| status.metadata().clone()),
        ))
}

/// A decoded response stream that retains the response headers and the clean terminal status and
/// metadata.
///
/// A single `ResponseState` says where the response stands in the grammar. The stream adds only
/// what the caller can observe: the headers once known, the message that `headers()` read ahead,
/// and the failure that ended the call before the headers were known, which `headers()` keeps
/// reporting. None of them costs anything per message.
pub struct ResponseStream<T, C = Prost> {
    /// Decodes the messages.
    codec: C,
    inner: BoxStream<ResponseFrame>,
    max_body_size: usize,
    max_messages: Option<usize>,
    max_stream_body_size: Option<usize>,
    stream_idle_timeout: Option<Duration>,
    messages: usize,
    stream_body_size: usize,
    deadline: Option<Instant>,
    wait: Option<(Pin<Box<tokio::time::Sleep>>, TimeoutReason)>,
    state: ResponseState,
    /// The response headers, once known: a HEADERS frame arrived, or the first message or the
    /// clean end of the call proved there are none.
    headers: Option<Metadata>,
    /// A message read ahead while waiting for the headers, returned by the next poll, with its
    /// timing.
    ahead: Option<Timed<T>>,
    /// The failure that ended the call before its headers were known, which [`Self::headers`]
    /// keeps reporting.
    failure: Option<EarlyFailure>,
    /// Changes the call's priority; see [`Self::set_priority`].
    priority: Option<PriorityChanges>,
}

/// A failure before the response headers were known.
struct EarlyFailure {
    error: Error,
    /// Whether the stream has returned it yet. Reading ahead through `headers()` does not count.
    returned: bool,
}

// Neither the read-ahead message nor the codec is pinned.
impl<T, C> Unpin for ResponseStream<T, C> {}

/// A message with when it arrived, if the call records that.
type Timed<T> = (T, Option<MessageTiming>);

/// What one step through the response stream produced.
enum Step<T> {
    Headers,
    /// A message, with when it arrived if the call records that.
    Message(T, Option<MessageTiming>),
}

impl<T, C> ResponseStream<T, C>
where
    C: Decode<T>,
{
    pub(crate) fn new(
        codec: C,
        inner: BoxStream<ResponseFrame>,
        max_body_size: usize,
        max_messages: Option<usize>,
        max_stream_body_size: Option<usize>,
        stream_idle_timeout: Option<Duration>,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            codec,
            inner,
            max_body_size,
            max_messages,
            max_stream_body_size,
            stream_idle_timeout,
            messages: 0,
            stream_body_size: 0,
            deadline,
            wait: None,
            state: ResponseState::default(),
            headers: None,
            ahead: None,
            failure: None,
            priority: None,
        }
    }

    /// Returns the terminal status after the status frame and clean FIN are consumed.
    #[must_use]
    pub const fn terminal_status(&self) -> Option<&Status> {
        self.state.terminal_status()
    }

    /// Returns terminal metadata after the stream reaches clean EOF.
    #[must_use]
    pub fn terminal_metadata(&self) -> Option<&Metadata> {
        self.terminal_status().map(Status::metadata)
    }

    /// Changes the call's priority while it runs, replacing the one it started with (see
    /// [`CallOptions::with_priority`]), with the same meaning: the client schedules the call's
    /// request stream by it, and the server its response stream. The latest change wins, the
    /// client's or the handler's (see
    /// [`RequestContext::set_priority`](crate::server::RequestContext::set_priority)).
    ///
    /// It never waits. The call's writer sends the change to the server on the call's stream, in
    /// order with the request messages, and the call's stream and the request message streams
    /// opened after it take it then. Changes that come faster than a blocked stream takes them
    /// are sent as the latest one. A change is advisory: a server may ignore it, and it does
    /// nothing once the call's request side or the call has ended, or over a transport that does
    /// not send priority updates; only native QUIC and `QMux` do.
    ///
    /// A server-streaming call sends changes only if it was made with
    /// [`CallOptions::with_priority_updates`], which holds its request stream open after its
    /// message until its response ends; without it the call finishes its request stream with its
    /// message, and this does nothing. A bidirectional call made with [`Call::send_all`] sends
    /// them until its requests end.
    pub fn set_priority(&self, priority: Priority) {
        if let Some(changes) = &self.priority {
            changes.set(priority);
        }
    }

    /// Waits for the server's response headers.
    ///
    /// Resolves as soon as the HEADERS frame arrives, or, when the server sent none, at the first
    /// message, or at the clean end of a call that sent only a status, in which case the headers
    /// are empty. A message read while waiting is not lost; the next poll of the stream returns it.
    ///
    /// A call that fails before its headers are known (a failed status, a malformed or oversized
    /// first message, a transport failure) fails here, and keeps failing here with the same error
    /// however often this is called, even after the stream has returned it. The stream returns it
    /// once as well, so reading ahead through this method never changes what the stream yields.
    /// A call that fails after its headers arrived still returns them.
    pub async fn headers(&mut self) -> Result<&Metadata> {
        std::future::poll_fn(|cx| self.poll_headers(cx)).await?;
        Ok(self.headers.get_or_insert_with(Metadata::new))
    }

    fn poll_headers(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        loop {
            if self.headers.is_some() {
                return Poll::Ready(Ok(()));
            }
            if let Some(failure) = &self.failure {
                return Poll::Ready(Err(failure.error.clone()));
            }

            match self.poll_step(cx) {
                Poll::Pending => return Poll::Pending,
                // The step settled the headers or kept its failure; the next turn reports it.
                Poll::Ready(Some(Ok(Step::Headers) | Err(_))) => {}
                Poll::Ready(Some(Ok(Step::Message(message, timing)))) => {
                    self.ahead = Some((message, timing));
                }
                Poll::Ready(None) => {
                    self.headers.get_or_insert_with(Metadata::new);
                }
            }
        }
    }

    fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<ResponseFrame>>> {
        if let Err(error) = remaining_timeout(self.deadline) {
            return Poll::Ready(Err(error));
        }

        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(frame)) => {
                self.wait = None;
                return Poll::Ready(frame.map(Some));
            }
            Poll::Ready(None) => {
                self.wait = None;
                return Poll::Ready(Ok(None));
            }
            Poll::Pending => {}
        }

        if self.wait.is_none() {
            match next_timeout(self.deadline, self.stream_idle_timeout) {
                Ok(Some((timeout, reason))) => {
                    self.wait = Some((Box::pin(tokio::time::sleep(timeout)), reason));
                }
                Ok(None) => return Poll::Pending,
                Err(error) => return Poll::Ready(Err(error)),
            }
        }

        let Some((wait, reason)) = &mut self.wait else {
            return Poll::Pending;
        };
        match wait.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(Error::from(reason.status()))),
            Poll::Pending => Poll::Pending,
        }
    }

    /// Ends the call with `error`, which the caller returns. A call that never learned its
    /// headers keeps the error so [`Self::headers`] can report it again.
    fn fail(&mut self, error: Error) -> Poll<Option<Result<Step<T>>>> {
        self.state.abort();
        if self.headers.is_none() {
            self.failure = Some(EarlyFailure {
                error: error.clone(),
                returned: false,
            });
        }
        Poll::Ready(Some(Err(error)))
    }

    fn fail_state(&mut self, failure: ResponseStateFailure) -> Poll<Option<Result<Step<T>>>> {
        self.fail(Error::from(failure.into_status()))
    }

    /// Reads response frames until one yields headers or a message, or the call ends.
    fn poll_step(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Step<T>>>> {
        if self.state.is_done() {
            return Poll::Ready(None);
        }

        loop {
            let frame = match self.poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(Some(frame))) => frame,
                Poll::Ready(Ok(None)) => {
                    return match self.state.finish() {
                        Ok(()) => {
                            self.headers.get_or_insert_with(Metadata::new);
                            Poll::Ready(None)
                        }
                        Err(failure) => self.fail_state(failure),
                    };
                }
                Poll::Ready(Err(error)) => {
                    let error = self.state.read_failed(error);
                    return self.fail(error);
                }
            };

            if let Err(failure) = self.state.ensure_open() {
                return self.fail_state(failure);
            }

            if let ResponseFrame::Message(body) | ResponseFrame::TimedMessage(body, _) = &frame {
                if let Some(max) = self.max_messages
                    && self.messages >= max
                {
                    return self.fail(Error::from(Status::resource_exhausted(format!(
                        "response stream exceeded maximum of {max} messages"
                    ))));
                }

                if body.len() > self.max_body_size {
                    return self.fail(Error::FrameTooLarge {
                        len: body.len(),
                        max: self.max_body_size,
                    });
                }

                self.messages = self.messages.saturating_add(1);
                self.stream_body_size = self.stream_body_size.saturating_add(body.len());

                if let Some(max) = self.max_stream_body_size
                    && self.stream_body_size > max
                {
                    return self.fail(Error::from(Status::resource_exhausted(format!(
                        "response stream exceeded maximum body size of {max} bytes"
                    ))));
                }
            }

            match self.state.accept(frame) {
                Ok(ResponseEvent::Headers(headers)) => {
                    self.headers = Some(headers);
                    return Poll::Ready(Some(Ok(Step::Headers)));
                }
                Ok(ResponseEvent::Message(body, timing)) => {
                    let Ok(message) = self.codec.decode(body) else {
                        return self.fail_state(ResponseStateFailure::malformed_protobuf());
                    };
                    if self.headers.is_none() {
                        self.headers = Some(Metadata::new());
                    }
                    return Poll::Ready(Some(Ok(Step::Message(message, timing))));
                }
                Ok(ResponseEvent::Terminal) => {}
                Err(failure) => return self.fail_state(failure),
            }
        }
    }
}

impl<T, C> ResponseStream<T, C>
where
    C: Decode<T>,
{
    /// Receives the next message with when it arrived, or `None` at the end of the response.
    ///
    /// The timing is `None` unless the call was made with [`CallOptions::with_message_timing`]
    /// and the transport records it (native QUIC and `QMux` do); see [`MessageTiming`] for what
    /// it says and how reading the stream late distorts it. Receiving with this and with the
    /// plain [`Stream`] of the response may be mixed: the plain stream drops the timing.
    pub async fn recv_timed(&mut self) -> Result<Option<(T, Option<MessageTiming>)>> {
        std::future::poll_fn(|cx| self.poll_next_timed(cx))
            .await
            .transpose()
    }

    /// Turns the response into a stream of its messages with when each arrived; see
    /// [`Self::recv_timed`].
    #[must_use]
    pub const fn timed(self) -> TimedResponseStream<T, C> {
        TimedResponseStream(self)
    }

    fn poll_next_timed(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Timed<T>>>> {
        if let Some(message) = self.ahead.take() {
            return Poll::Ready(Some(Ok(message)));
        }
        if let Some(failure) = &mut self.failure {
            // Read ahead by `headers()`; the stream still returns it, once.
            if failure.returned {
                return Poll::Ready(None);
            }
            failure.returned = true;
            return Poll::Ready(Some(Err(failure.error.clone())));
        }

        loop {
            match self.poll_step(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(Step::Headers))) => {}
                Poll::Ready(Some(Ok(Step::Message(message, timing)))) => {
                    return Poll::Ready(Some(Ok((message, timing))));
                }
                Poll::Ready(Some(Err(error))) => {
                    if let Some(failure) = &mut self.failure {
                        failure.returned = true;
                    }
                    return Poll::Ready(Some(Err(error)));
                }
                Poll::Ready(None) => return Poll::Ready(None),
            }
        }
    }
}

impl<T, C> Stream for ResponseStream<T, C>
where
    C: Decode<T>,
{
    type Item = Result<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_next_timed(cx)
            .map(|item| item.map(|item| item.map(|(message, _)| message)))
    }
}

/// A response stream of messages with when each arrived; see [`ResponseStream::timed`].
pub struct TimedResponseStream<T, C = Prost>(ResponseStream<T, C>);

impl<T, C> TimedResponseStream<T, C> {
    /// The response stream, to read its headers and trailing metadata or to receive plainly.
    #[must_use]
    pub fn into_inner(self) -> ResponseStream<T, C> {
        self.0
    }

    /// The response stream.
    pub const fn get_mut(&mut self) -> &mut ResponseStream<T, C> {
        &mut self.0
    }
}

// The response stream is `Unpin` whatever the codec.
impl<T, C> Unpin for TimedResponseStream<T, C> {}

impl<T, C> Stream for TimedResponseStream<T, C>
where
    C: Decode<T>,
{
    type Item = Result<(T, Option<MessageTiming>)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_next_timed(cx)
    }
}

#[derive(Clone, Copy)]
enum TimeoutReason {
    Deadline,
    Idle,
}

impl TimeoutReason {
    fn status(self) -> Status {
        match self {
            Self::Deadline => Status::deadline_exceeded("RPC deadline exceeded"),
            Self::Idle => Status::unavailable("response stream idle timeout"),
        }
    }
}

fn next_timeout(
    deadline: Option<Instant>,
    idle_timeout: Option<Duration>,
) -> Result<Option<(Duration, TimeoutReason)>> {
    let deadline = remaining_timeout(deadline)?.map(|timeout| (timeout, TimeoutReason::Deadline));
    let idle = idle_timeout.map(|timeout| (timeout, TimeoutReason::Idle));

    Ok(match (deadline, idle) {
        (Some(deadline), Some(idle)) if deadline.0 <= idle.0 => Some(deadline),
        (Some(_) | None, Some(idle)) => Some(idle),
        (Some(deadline), None) => Some(deadline),
        (None, None) => None,
    })
}

fn remaining_timeout(deadline: Option<Instant>) -> Result<Option<Duration>> {
    let Some(deadline) = deadline else {
        return Ok(None);
    };

    deadline
        .checked_duration_since(Instant::now())
        .map(Some)
        .ok_or_else(|| Error::from(Status::deadline_exceeded("RPC deadline exceeded")))
}

fn validate_response_metadata<T>(response: &ResponseEnvelope<T>) -> Result<()> {
    validate_metadata(response.headers())
        .and_then(|()| validate_metadata(response.metadata()))
        .map_err(|status| {
            Error::from(Status::internal(format!(
                "invalid response metadata: {}",
                status.message()
            )))
        })
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use futures_core::Stream;
    use futures_util::StreamExt;

    use bytes::Bytes;

    use crate::codec::Prost;
    use crate::{
        Code, Error, Metadata, ResponseEnvelope, ResponseFrame, Result, RpcKind, RpcRequest, Status,
    };

    use std::future::IntoFuture as _;

    use super::{
        BidirectionalCall, CallOptions, ResponseStream, RpcTransport, StreamingRpcTransport,
        bidirectional_streaming, client_streaming, read_unary_response_from_stream,
        request_channel, server_streaming, unary,
    };

    #[derive(Clone, PartialEq, prost::Message)]
    struct TestMessage {
        #[prost(string, tag = "1")]
        value: String,
    }

    #[test]
    fn call_options_normalize_metadata_keys() {
        let options = CallOptions::new().with_metadata("Authorization", b"ok".to_vec());

        assert_eq!(
            options.metadata().get("authorization").map(Vec::as_slice),
            Some(&b"ok"[..])
        );
        assert!(!options.metadata().contains_key("Authorization"));
    }

    #[tokio::test]
    async fn client_streaming_response_reads_one_message_and_status() {
        let message = TestMessage {
            value: "hello".to_owned(),
        };
        let response = crate::stream::from_iter([
            ResponseFrame::message(prost::Message::encode_to_vec(&message)),
            ResponseFrame::Status(Status::ok()),
        ]);

        let decoded = read_unary_response_from_stream::<TestMessage>(
            response,
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            None,
        )
        .await
        .expect("response should decode");

        assert_eq!(decoded, message);
    }

    #[tokio::test]
    async fn request_sender_finish_gracefully_drains_accepted_messages() {
        let (sender, mut requests, _end) = request_channel(Prost, None, None);
        let message = TestMessage {
            value: "accepted".to_owned(),
        };
        sender
            .send(message.clone())
            .await
            .expect("request should be accepted");
        sender.finish().expect("request sender should finish");

        assert_eq!(
            requests.next().await.transpose().unwrap(),
            Some(prost::Message::encode_to_vec(&message))
        );
        assert!(requests.next().await.is_none());
    }

    #[tokio::test]
    async fn the_options_a_message_was_sent_with_are_set_as_the_request_stream_yields_it() {
        let (sender, mut requests, _end) = request_channel::<TestMessage, _>(Prost, None, None);
        let supersede = sender
            .state
            .supersede
            .get_or_init(crate::message_flow::Supersede::new)
            .clone();
        let tagged = crate::MessageOptions::new().with_group(7).with_layer(2);
        sender
            .send_with(TestMessage::default(), tagged)
            .await
            .expect("a send");
        sender.send(TestMessage::default()).await.expect("a send");

        // Queued, the options wait with their message.
        assert_eq!(
            supersede.message_options(),
            crate::MessageOptions::default()
        );
        requests
            .next()
            .await
            .expect("a message")
            .expect("not failed");
        assert_eq!(supersede.message_options(), tagged);
        requests
            .next()
            .await
            .expect("a message")
            .expect("not failed");
        assert_eq!(
            supersede.message_options(),
            crate::MessageOptions::default()
        );
    }

    #[tokio::test]
    async fn dropping_unfinished_request_sender_emits_cancellation() {
        let (sender, mut requests, _end) = request_channel::<TestMessage, _>(Prost, None, None);
        drop(sender);

        let error = requests
            .next()
            .await
            .expect("cancellation should be emitted")
            .expect_err("unfinished drop should cancel the request stream");
        assert_eq!(error.into_status().code(), Code::Cancelled);
        assert!(requests.next().await.is_none());
    }

    #[tokio::test]
    async fn request_send_future_cannot_outlive_graceful_finish() {
        let (sender, mut requests, _end) = request_channel::<TestMessage, _>(Prost, None, None);
        let send = sender.send(TestMessage::default());
        sender.finish().expect("request sender should finish");

        assert!(
            tokio::time::timeout(Duration::from_secs(1), requests.next())
                .await
                .expect("request stream should close promptly")
                .is_none(),
            "an unpolled send future must not keep the request stream open"
        );
        let error = send
            .await
            .expect_err("a send first polled after finish must be rejected");
        assert_eq!(error.into_status().code(), Code::Cancelled);
    }

    #[tokio::test]
    async fn bidirectional_halves_move_to_independent_tasks() {
        let (sender, _requests, _end) = request_channel::<TestMessage, _>(Prost, None, None);
        let response = ResponseStream::<TestMessage>::new(
            Prost,
            crate::stream::from_iter([ResponseFrame::Status(Status::ok())]),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            None,
        );
        let call = BidirectionalCall::new(sender, response);
        let (sender, mut response) = call.split();

        let sender_task = tokio::spawn(async move { sender.finish() });
        let response_task = tokio::spawn(async move {
            assert!(response.next().await.is_none());
            response.terminal_status().map(Status::code)
        });

        sender_task.await.unwrap().unwrap();
        assert_eq!(response_task.await.unwrap(), Some(Code::Ok));
    }

    /// A request and the message that travelled beside it.
    type RecordedCall = (RpcRequest, Vec<u8>);

    #[derive(Clone, Default)]
    struct RecordingTransport {
        request: Arc<Mutex<Option<RecordedCall>>>,
    }

    #[crate::async_trait]
    impl RpcTransport for RecordingTransport {
        async fn call(
            &self,
            request: RpcRequest,
            body: Vec<u8>,
        ) -> Result<ResponseEnvelope<Bytes>> {
            *self
                .request
                .lock()
                .expect("request lock should not be poisoned") = Some((request, body));
            Ok(ResponseEnvelope::new(Bytes::from(
                prost::Message::encode_to_vec(&TestMessage {
                    value: "response".to_owned(),
                }),
            )))
        }
    }

    #[derive(Clone)]
    struct StaticResponseTransport {
        response: ResponseEnvelope<Bytes>,
    }

    #[crate::async_trait]
    impl RpcTransport for StaticResponseTransport {
        async fn call(
            &self,
            _request: RpcRequest,
            _body: Vec<u8>,
        ) -> Result<ResponseEnvelope<Bytes>> {
            Ok(self.response.clone())
        }
    }

    #[tokio::test]
    async fn unary_calls_propagate_deadlines() {
        let transport = RecordingTransport::default();
        let request = TestMessage {
            value: "request".to_owned(),
        };

        let response = unary::<_, _, TestMessage, _>(
            &transport,
            "/example.Greeter/SayHello",
            &request,
            CallOptions::new().with_timeout(Duration::from_secs(5)),
            Prost,
        )
        .await
        .expect("unary call should succeed");

        assert_eq!(response.value, "response");
        let (recorded, body) = transport
            .request
            .lock()
            .expect("request lock should not be poisoned")
            .clone()
            .expect("transport should receive request");
        assert_eq!(
            body,
            prost::Message::encode_to_vec(&request),
            "the request message travels beside the request"
        );
        assert_eq!(recorded.method, "/example.Greeter/SayHello");
        assert_eq!(recorded.timeout_nanos, 5_000_000_000);
    }

    #[tokio::test]
    async fn unary_response_body_limit_boundary_is_stable() {
        let body = prost::Message::encode_to_vec(&TestMessage {
            value: "response".to_owned(),
        });
        let transport = StaticResponseTransport {
            response: ResponseEnvelope::new(Bytes::from(body.clone())),
        };
        let request = TestMessage {
            value: "request".to_owned(),
        };

        let decoded = unary::<_, _, TestMessage, _>(
            &transport,
            "/example.Greeter/SayHello",
            &request,
            CallOptions::new().with_max_response_body_size(body.len()),
            Prost,
        )
        .await
        .expect("exact response body limit should pass");
        assert_eq!(decoded.value, "response");

        let error = unary::<_, _, TestMessage, _>(
            &transport,
            "/example.Greeter/SayHello",
            &request,
            CallOptions::new().with_max_response_body_size(body.len() - 1),
            Prost,
        )
        .await
        .expect_err("one byte over response body limit should fail");

        assert!(matches!(
            error,
            Error::FrameTooLarge { len, max } if len == body.len() && max == body.len() - 1
        ));
    }

    #[derive(Clone, Default)]
    struct PendingTransport;

    #[crate::async_trait]
    impl RpcTransport for PendingTransport {
        async fn call(
            &self,
            _request: RpcRequest,
            _body: Vec<u8>,
        ) -> Result<ResponseEnvelope<Bytes>> {
            std::future::pending().await
        }
    }

    #[crate::async_trait]
    impl StreamingRpcTransport for PendingTransport {
        async fn streaming_call(
            &self,
            _request: RpcRequest,
            _request_body: crate::BoxStream<Vec<u8>>,
        ) -> Result<crate::BoxStream<ResponseFrame>> {
            std::future::pending().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unary_deadline_cancels_pending_transport() {
        let error = unary::<_, _, TestMessage, _>(
            &PendingTransport,
            "/example.Greeter/SayHello",
            &TestMessage {
                value: "request".to_owned(),
            },
            CallOptions::new().with_timeout(Duration::from_millis(1)),
            Prost,
        )
        .await
        .expect_err("pending unary should hit deadline");

        assert_eq!(error.into_status().code(), Code::DeadlineExceeded);
    }

    #[tokio::test(start_paused = true)]
    async fn server_streaming_deadline_cancels_pending_open() {
        let Err(error) = server_streaming::<_, _, TestMessage, _>(
            &PendingTransport,
            "/example.Greeter/LotsOfReplies",
            &TestMessage {
                value: "request".to_owned(),
            },
            CallOptions::new().with_timeout(Duration::from_millis(1)),
            Prost,
        )
        .await
        else {
            panic!("pending stream open should hit deadline");
        };

        assert_eq!(error.into_status().code(), Code::DeadlineExceeded);
    }

    #[derive(Clone, Default)]
    struct UploadWaitingTransport;

    #[crate::async_trait]
    impl RpcTransport for UploadWaitingTransport {
        async fn call(
            &self,
            _request: RpcRequest,
            _body: Vec<u8>,
        ) -> Result<ResponseEnvelope<Bytes>> {
            Err(crate::Error::from(Status::unimplemented(
                "unary not implemented",
            )))
        }
    }

    #[crate::async_trait]
    impl StreamingRpcTransport for UploadWaitingTransport {
        async fn streaming_call(
            &self,
            _request: RpcRequest,
            request_body: crate::BoxStream<Vec<u8>>,
        ) -> Result<crate::BoxStream<ResponseFrame>> {
            Ok(Box::pin(request_body.map(|result| {
                result.map(|_| ResponseFrame::Status(Status::internal("unexpected request body")))
            })))
        }
    }

    struct DropTrackedPendingStream {
        dropped: Arc<AtomicBool>,
    }

    impl Stream for DropTrackedPendingStream {
        type Item = Result<TestMessage>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl Drop for DropTrackedPendingStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn client_streaming_deadline_drops_pending_upload() {
        let dropped = Arc::new(AtomicBool::new(false));
        let call = client_streaming::<_, TestMessage, TestMessage, _>(
            &UploadWaitingTransport,
            "/example.Greeter/LotsOfGreetings",
            CallOptions::new().with_timeout(Duration::from_millis(1)),
            Prost,
        )
        .send_all(Box::pin(DropTrackedPendingStream {
            dropped: Arc::clone(&dropped),
        }))
        .into_future();
        tokio::pin!(call);
        assert!(
            futures_util::poll!(&mut call).is_pending(),
            "client-streaming call should wait for the pending upload"
        );

        tokio::time::advance(Duration::from_millis(2)).await;
        let error = call.await.expect_err("pending upload should hit deadline");

        assert_eq!(error.into_status().code(), Code::DeadlineExceeded);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[derive(Clone, Default)]
    struct CollectingStreamingTransport;

    #[crate::async_trait]
    impl RpcTransport for CollectingStreamingTransport {
        async fn call(
            &self,
            _request: RpcRequest,
            _body: Vec<u8>,
        ) -> Result<ResponseEnvelope<Bytes>> {
            Err(crate::Error::from(Status::unimplemented(
                "unary not implemented",
            )))
        }
    }

    #[crate::async_trait]
    impl StreamingRpcTransport for CollectingStreamingTransport {
        async fn streaming_call(
            &self,
            request: RpcRequest,
            mut request_body: crate::BoxStream<Vec<u8>>,
        ) -> Result<crate::BoxStream<ResponseFrame>> {
            let mut responses = Vec::new();

            while let Some(body) = request_body.next().await {
                let body = body?;
                let message = <TestMessage as prost::Message>::decode(body.as_slice())?;
                responses.push(ResponseFrame::message(prost::Message::encode_to_vec(
                    &message,
                )));
            }

            if request.rpc_kind() == RpcKind::ClientStreaming {
                let response = TestMessage {
                    value: responses.len().to_string(),
                };
                responses = vec![ResponseFrame::message(prost::Message::encode_to_vec(
                    &response,
                ))];
            }

            responses.push(ResponseFrame::Status(Status::ok()));
            Ok(crate::stream::from_iter(responses))
        }
    }

    #[tokio::test]
    async fn client_streaming_from_stream_sends_all_requests() {
        let response = client_streaming::<_, TestMessage, TestMessage, _>(
            &CollectingStreamingTransport,
            "/example.Greeter/LotsOfGreetings",
            CallOptions::new(),
            Prost,
        )
        .send_all(crate::stream::from_iter([
            TestMessage {
                value: "one".to_owned(),
            },
            TestMessage {
                value: "two".to_owned(),
            },
        ]))
        .await
        .expect("client-streaming call should succeed");

        assert_eq!(response.value, "2");
    }

    #[tokio::test]
    async fn streaming_transport_capability_is_object_safe() {
        let concrete = CollectingStreamingTransport;
        let transport: &dyn StreamingRpcTransport = &concrete;
        let response = client_streaming::<_, TestMessage, TestMessage, _>(
            transport,
            "/example.Greeter/LotsOfGreetings",
            CallOptions::new(),
            Prost,
        )
        .send_all(crate::stream::from_iter([TestMessage {
            value: "one".to_owned(),
        }]))
        .await
        .expect("trait-object transport should be callable");
        assert_eq!(response.value, "1");

        let transport: Arc<dyn StreamingRpcTransport> = Arc::new(CollectingStreamingTransport);
        let response = client_streaming::<_, TestMessage, TestMessage, _>(
            &transport,
            "/example.Greeter/LotsOfGreetings",
            CallOptions::new(),
            Prost,
        )
        .send_all(crate::stream::from_iter([TestMessage {
            value: "two".to_owned(),
        }]))
        .await
        .expect("shared trait-object transport should be callable");
        assert_eq!(response.value, "1");
    }

    #[tokio::test]
    async fn bidirectional_streaming_from_stream_sends_all_requests() {
        let mut response = bidirectional_streaming::<_, TestMessage, TestMessage, _>(
            &CollectingStreamingTransport,
            "/example.Greeter/BidiHello",
            CallOptions::new(),
            Prost,
        )
        .send_all(crate::stream::from_iter([
            TestMessage {
                value: "one".to_owned(),
            },
            TestMessage {
                value: "two".to_owned(),
            },
        ]))
        .await
        .expect("bidi-streaming call should open");

        let mut values = Vec::new();
        while let Some(message) = response.next().await {
            values.push(message.expect("response should decode").value);
        }

        assert_eq!(values, ["one", "two"]);
    }

    #[tokio::test(start_paused = true)]
    async fn bidirectional_streaming_deadline_cancels_pending_response_read() {
        let mut responses = bidirectional_streaming::<_, TestMessage, TestMessage, _>(
            &UploadWaitingTransport,
            "/example.Greeter/BidiHello",
            CallOptions::new().with_timeout(Duration::from_millis(1)),
            Prost,
        )
        .await
        .expect("stream should open");
        let response = responses.recv();
        tokio::pin!(response);
        assert!(
            futures_util::poll!(&mut response).is_pending(),
            "response read should be pending before the deadline"
        );

        tokio::time::advance(Duration::from_millis(2)).await;
        let error = response
            .await
            .expect_err("pending response should hit deadline");
        assert_eq!(error.into_status().code(), Code::DeadlineExceeded);
    }

    #[tokio::test]
    async fn response_message_limit_returns_resource_exhausted() {
        let message = TestMessage {
            value: "hello".to_owned(),
        };
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            crate::stream::from_iter([
                ResponseFrame::message(prost::Message::encode_to_vec(&message)),
                ResponseFrame::message(prost::Message::encode_to_vec(&message)),
                ResponseFrame::Status(Status::ok()),
            ]),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(1),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            None,
        );

        assert_eq!(
            response
                .next()
                .await
                .expect("first response should exist")
                .expect("first response should decode"),
            message
        );
        let error = response
            .next()
            .await
            .expect("limit error should be emitted")
            .expect_err("second response should exceed message limit");

        assert_eq!(error.into_status().code(), Code::ResourceExhausted);
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn response_stream_body_limit_returns_resource_exhausted() {
        let first = TestMessage {
            value: "one".to_owned(),
        };
        let second = TestMessage {
            value: "two".to_owned(),
        };
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            crate::stream::from_iter([
                ResponseFrame::message(prost::Message::encode_to_vec(&first)),
                ResponseFrame::message(prost::Message::encode_to_vec(&second)),
                ResponseFrame::Status(Status::ok()),
            ]),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(prost::Message::encoded_len(&first)),
            Some(Duration::from_secs(30)),
            None,
        );

        assert_eq!(
            response
                .next()
                .await
                .expect("first response should exist")
                .expect("first response should decode"),
            first
        );
        let error = response
            .next()
            .await
            .expect("limit error should be emitted")
            .expect_err("second response should exceed byte limit");

        assert_eq!(error.into_status().code(), Code::ResourceExhausted);
        assert!(response.next().await.is_none());
    }

    fn response_stream_of(
        frames: impl IntoIterator<Item = ResponseFrame, IntoIter: Send + Unpin + 'static>,
    ) -> ResponseStream<TestMessage> {
        ResponseStream::<TestMessage>::new(
            Prost,
            crate::stream::from_iter(frames),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            None,
        )
    }

    fn test_message(value: &str) -> ResponseFrame {
        ResponseFrame::message(prost::Message::encode_to_vec(&TestMessage {
            value: value.to_owned(),
        }))
    }

    fn header_map(key: &str, value: &[u8]) -> Metadata {
        Metadata::from([(key.to_owned(), value.to_vec())])
    }

    #[tokio::test]
    async fn second_headers_frame_is_an_internal_error() {
        let mut response = response_stream_of([
            ResponseFrame::Headers(header_map("x-a", b"1")),
            ResponseFrame::Headers(header_map("x-a", b"2")),
            ResponseFrame::Status(Status::ok()),
        ]);

        let error = response
            .next()
            .await
            .expect("the protocol error should be emitted")
            .expect_err("a second HEADERS must be rejected");

        assert_eq!(error.into_status().code(), Code::Internal);
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn headers_after_a_message_are_an_internal_error() {
        let mut response = response_stream_of([
            test_message("one"),
            ResponseFrame::Headers(Metadata::new()),
            ResponseFrame::Status(Status::ok()),
        ]);

        assert_eq!(response.next().await.unwrap().unwrap().value, "one");
        let error = response
            .next()
            .await
            .expect("the protocol error should be emitted")
            .expect_err("HEADERS after MESSAGE must be rejected");

        assert_eq!(error.into_status().code(), Code::Internal);
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn headers_arrive_before_any_message() {
        let mut response = response_stream_of([
            ResponseFrame::Headers(header_map("x-a", b"1")),
            test_message("one"),
            ResponseFrame::Status(Status::ok()),
        ]);

        assert_eq!(
            response.headers().await.expect("headers should resolve"),
            &header_map("x-a", b"1")
        );
        assert_eq!(response.next().await.unwrap().unwrap().value, "one");
        assert!(response.next().await.is_none());
        // Resolved headers stay available.
        assert_eq!(
            response.headers().await.expect("headers should resolve"),
            &header_map("x-a", b"1")
        );
    }

    #[tokio::test]
    async fn absent_headers_resolve_empty_at_the_first_message_without_losing_it() {
        let mut response = response_stream_of([
            test_message("one"),
            test_message("two"),
            ResponseFrame::Status(Status::ok()),
        ]);

        assert!(response.headers().await.expect("headers").is_empty());
        assert_eq!(response.next().await.unwrap().unwrap().value, "one");
        assert_eq!(response.next().await.unwrap().unwrap().value, "two");
        assert!(response.next().await.is_none());
        assert_eq!(response.terminal_status().map(Status::code), Some(Code::Ok));
    }

    #[tokio::test]
    async fn absent_headers_resolve_empty_at_a_lone_status() {
        let mut ok = response_stream_of([ResponseFrame::Status(Status::ok())]);
        assert!(ok.headers().await.expect("headers").is_empty());
        assert!(ok.next().await.is_none());

        let mut failed =
            response_stream_of([ResponseFrame::Status(Status::new(Code::NotFound, "gone"))]);
        let error = failed
            .headers()
            .await
            .expect_err("a failed call reports its error through headers");
        assert_eq!(error.into_status().code(), Code::NotFound);
        // The stream reports the same error.
        let error = failed.next().await.unwrap().expect_err("call failed");
        assert_eq!(error.into_status().code(), Code::NotFound);
        assert!(failed.next().await.is_none());
    }

    #[tokio::test]
    async fn headers_resolve_before_the_first_streamed_message_arrives() {
        let (frames, receiver) = tokio::sync::mpsc::unbounded_channel();
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            Box::pin(futures_util::stream::unfold(
                receiver,
                |mut receiver| async move { receiver.recv().await.map(|frame| (Ok(frame), receiver)) },
            )),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            None,
            None,
        );

        frames
            .send(ResponseFrame::Headers(header_map("x-a", b"1")))
            .expect("receiver is alive");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), response.headers())
                .await
                .expect("headers must not wait for a message")
                .expect("headers should resolve"),
            &header_map("x-a", b"1")
        );

        frames
            .send(test_message("late"))
            .expect("receiver is alive");
        frames
            .send(ResponseFrame::Status(Status::ok()))
            .expect("receiver is alive");
        drop(frames);
        assert_eq!(response.next().await.unwrap().unwrap().value, "late");
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn headers_report_a_stream_failure_before_any_frame() {
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            error_frame_stream(),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            None,
            None,
        );

        let error = response.headers().await.expect_err("the stream failed");
        assert_eq!(error.into_status().code(), Code::InvalidArgument);
        let error = response.next().await.unwrap().expect_err("same failure");
        assert_eq!(error.into_status().code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn invalid_response_header_metadata_is_internal() {
        let mut response = response_stream_of([
            ResponseFrame::Headers(header_map("Bad Key", b"1")),
            ResponseFrame::Status(Status::ok()),
        ]);

        let error = response.headers().await.expect_err("metadata is invalid");
        assert_eq!(error.into_status().code(), Code::Internal);
    }

    #[tokio::test]
    async fn bidirectional_call_delegates_headers() {
        let (sender, _requests, _end) = request_channel::<TestMessage, _>(Prost, None, None);
        let mut call = BidirectionalCall::new(
            sender,
            response_stream_of([
                ResponseFrame::Headers(header_map("x-a", b"1")),
                ResponseFrame::Status(Status::ok()),
            ]),
        );

        assert_eq!(
            call.headers().await.expect("headers"),
            &header_map("x-a", b"1")
        );
        assert!(call.recv().await.expect("clean end").is_none());
    }

    #[tokio::test]
    async fn client_streaming_call_delegates_headers_and_fills_the_envelope() {
        let (sender, _requests, _end) = request_channel::<TestMessage, _>(Prost, None, None);
        let trailers = header_map("x-t", b"2");
        let mut call = super::ClientStreamingCall::new(
            sender,
            response_stream_of([
                ResponseFrame::Headers(header_map("x-a", b"1")),
                test_message("done"),
                ResponseFrame::Status(Status::ok().with_metadata(trailers.clone())),
            ]),
        );

        assert_eq!(
            call.headers().await.expect("headers"),
            &header_map("x-a", b"1")
        );
        let envelope = call
            .close_and_recv_with_response()
            .await
            .expect("call should complete");
        assert_eq!(envelope.message().value, "done");
        assert_eq!(envelope.headers(), &header_map("x-a", b"1"));
        assert_eq!(envelope.metadata(), &trailers);
    }

    #[tokio::test]
    async fn unary_envelope_returns_headers_and_trailing_metadata() {
        let transport = StaticResponseTransport {
            response: ResponseEnvelope::new(Bytes::from(prost::Message::encode_to_vec(
                &TestMessage {
                    value: "response".to_owned(),
                },
            )))
            .with_headers(header_map("x-a", b"1"))
            .with_metadata(header_map("x-t", b"2")),
        };

        let envelope = unary::<_, _, TestMessage, _>(
            &transport,
            "/example.Greeter/SayHello",
            &TestMessage::default(),
            CallOptions::new(),
            Prost,
        )
        .with_response()
        .await
        .expect("unary call should succeed");

        assert_eq!(envelope.message().value, "response");
        assert_eq!(envelope.headers(), &header_map("x-a", b"1"));
        assert_eq!(envelope.metadata(), &header_map("x-t", b"2"));
    }

    #[tokio::test]
    async fn unary_envelope_rejects_invalid_header_metadata() {
        let transport = StaticResponseTransport {
            response: ResponseEnvelope::new(Bytes::new()).with_headers(header_map("Bad Key", b"1")),
        };

        let error = unary::<_, _, TestMessage, _>(
            &transport,
            "/example.Greeter/SayHello",
            &TestMessage::default(),
            CallOptions::new(),
            Prost,
        )
        .with_response()
        .await
        .expect_err("invalid headers must be rejected");

        assert_eq!(error.into_status().code(), Code::Internal);
    }

    #[tokio::test]
    async fn collect_unary_response_requires_exactly_one_message_and_a_clean_end() {
        let collect = |frames: Vec<ResponseFrame>| {
            super::collect_unary_response(crate::stream::from_iter(frames))
        };

        let envelope = collect(vec![
            ResponseFrame::Headers(header_map("x-a", b"1")),
            ResponseFrame::message(&b"m"[..]),
            ResponseFrame::Status(Status::ok().with_metadata(header_map("x-t", b"2"))),
        ])
        .await
        .expect("unary response should collect");
        assert_eq!(envelope.message(), &Bytes::from_static(b"m"));
        assert_eq!(envelope.headers(), &header_map("x-a", b"1"));
        assert_eq!(envelope.metadata(), &header_map("x-t", b"2"));

        for frames in [
            vec![ResponseFrame::Status(Status::ok())],
            vec![
                ResponseFrame::message(&b"1"[..]),
                ResponseFrame::message(&b"2"[..]),
                ResponseFrame::Status(Status::ok()),
            ],
            vec![ResponseFrame::message(&b"1"[..])],
            vec![
                ResponseFrame::message(&b"1"[..]),
                ResponseFrame::Status(Status::ok()),
                ResponseFrame::message(&b"2"[..]),
            ],
        ] {
            let error = collect(frames)
                .await
                .expect_err("a malformed unary response must fail");
            assert_eq!(error.into_status().code(), Code::Internal);
        }

        let error = collect(vec![ResponseFrame::Status(Status::new(
            Code::NotFound,
            "gone",
        ))])
        .await
        .expect_err("a failed call is an error");
        assert_eq!(error.into_status().code(), Code::NotFound);
    }

    fn pending_frame_stream() -> crate::BoxStream<ResponseFrame> {
        Box::pin(futures_util::stream::pending())
    }

    fn error_frame_stream() -> crate::BoxStream<ResponseFrame> {
        Box::pin(futures_util::stream::iter([Err(Error::from(
            Status::invalid_argument("response read failed"),
        ))]))
    }

    fn terminal_then_pending_frame_stream() -> crate::BoxStream<ResponseFrame> {
        Box::pin(
            crate::stream::from_iter([ResponseFrame::Status(Status::ok())])
                .chain(futures_util::stream::pending()),
        )
    }

    fn terminal_then_decode_error_frame_stream() -> crate::BoxStream<ResponseFrame> {
        let error = <TestMessage as prost::Message>::decode(&[0x0a, 0xff][..])
            .expect_err("test payload should be malformed");
        Box::pin(
            crate::stream::from_iter([ResponseFrame::Status(Status::ok())])
                .chain(futures_util::stream::iter([Err(Error::from(error))])),
        )
    }

    #[tokio::test]
    async fn response_stream_idle_timeout_returns_unavailable() {
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            pending_frame_stream(),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_millis(1)),
            None,
        );

        let error = response
            .next()
            .await
            .expect("timeout error should be emitted")
            .expect_err("pending response should hit idle timeout");

        assert_eq!(error.into_status().code(), Code::Unavailable);
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn response_stream_commits_terminal_metadata_only_after_clean_eof() {
        let mut metadata = crate::Metadata::new();
        metadata.insert("x-terminal".to_owned(), b"complete".to_vec());
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            crate::stream::from_iter([ResponseFrame::Status(
                Status::ok().with_metadata(metadata.clone()),
            )]),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            None,
        );

        assert!(response.terminal_metadata().is_none());
        assert!(response.next().await.is_none());
        assert_eq!(response.terminal_status().map(Status::code), Some(Code::Ok));
        assert_eq!(response.terminal_metadata(), Some(&metadata));
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn response_stream_commits_remote_error_only_after_clean_eof() {
        let mut metadata = crate::Metadata::new();
        metadata.insert("x-error".to_owned(), b"denied".to_vec());
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            crate::stream::from_iter([ResponseFrame::Status(
                Status::new(Code::PermissionDenied, "denied").with_metadata(metadata.clone()),
            )]),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            None,
        );

        assert!(response.terminal_status().is_none());
        let error = response
            .next()
            .await
            .expect("remote status should be emitted")
            .expect_err("non-OK status should fail");

        assert_eq!(error.into_status().code(), Code::PermissionDenied);
        assert_eq!(
            response.terminal_status().map(Status::code),
            Some(Code::PermissionDenied)
        );
        assert_eq!(response.terminal_metadata(), Some(&metadata));
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn cancelled_post_terminal_read_does_not_commit_terminal_status() {
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            terminal_then_pending_frame_stream(),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            None,
            None,
        );

        let result = tokio::time::timeout(Duration::from_millis(1), response.next()).await;

        assert!(result.is_err());
        assert!(response.terminal_status().is_none());
        assert!(
            tokio::time::timeout(Duration::from_millis(1), response.next())
                .await
                .is_err()
        );
        assert!(response.terminal_status().is_none());
    }

    #[tokio::test]
    async fn malformed_post_terminal_read_is_classified_as_trailing_data() {
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            terminal_then_decode_error_frame_stream(),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            None,
        );

        let error = response
            .next()
            .await
            .expect("trailing error should be emitted")
            .expect_err("malformed trailing data should fail")
            .into_status();

        assert_eq!(error.code(), Code::Internal);
        assert_eq!(
            error.message(),
            "response stream contained malformed trailing data after terminal status"
        );
        assert!(response.terminal_status().is_none());
        assert!(response.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn response_stream_deadline_returns_deadline_exceeded() {
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            pending_frame_stream(),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            Some(tokio::time::Instant::now() + Duration::from_millis(1)),
        );

        let error = response
            .next()
            .await
            .expect("timeout error should be emitted")
            .expect_err("pending response should hit deadline");

        assert_eq!(error.into_status().code(), Code::DeadlineExceeded);
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn response_stream_deadline_wins_over_ready_response_error() {
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            error_frame_stream(),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            Some(4096),
            Some(64 * 1024 * 1024),
            Some(Duration::from_secs(30)),
            Some(
                tokio::time::Instant::now()
                    .checked_sub(Duration::from_millis(1))
                    .expect("test deadline should be representable"),
            ),
        );

        let error = response
            .next()
            .await
            .expect("deadline error should be emitted")
            .expect_err("expired deadline should win over response error");

        assert_eq!(error.into_status().code(), Code::DeadlineExceeded);
        assert!(response.next().await.is_none());
    }

    /// What a `headers()` call answered, comparable across calls.
    async fn headers_outcome(
        response: &mut ResponseStream<TestMessage>,
    ) -> std::result::Result<Metadata, String> {
        response
            .headers()
            .await
            .cloned()
            .map_err(|error| format!("{error:?}"))
    }

    #[tokio::test]
    async fn headers_repeat_the_failure_of_a_status_only_call() {
        let mut response =
            response_stream_of([ResponseFrame::Status(Status::new(Code::NotFound, "gone"))]);

        let first = headers_outcome(&mut response).await;
        assert!(first.as_ref().is_err_and(|error| error.contains("gone")));
        assert_eq!(headers_outcome(&mut response).await, first);

        let error = response.next().await.unwrap().expect_err("call failed");
        assert_eq!(error.into_status().code(), Code::NotFound);
        assert!(response.next().await.is_none());
        assert_eq!(headers_outcome(&mut response).await, first);
    }

    #[tokio::test]
    async fn headers_repeat_the_failure_of_a_malformed_first_message() {
        let mut response = response_stream_of([
            ResponseFrame::message(&[0x0a_u8, 0xff][..]),
            ResponseFrame::Status(Status::ok()),
        ]);

        let first = headers_outcome(&mut response).await;
        assert!(first.is_err(), "a malformed first message fails the call");
        assert_eq!(headers_outcome(&mut response).await, first);

        let error = response.next().await.unwrap().expect_err("call failed");
        assert_eq!(error.into_status().code(), Code::Internal);
        assert!(response.next().await.is_none());
    }

    #[tokio::test]
    async fn headers_repeat_the_failure_of_an_oversized_first_message() {
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            crate::stream::from_iter([
                test_message("too long"),
                ResponseFrame::Status(Status::ok()),
            ]),
            4,
            None,
            None,
            None,
            None,
        );

        let first = headers_outcome(&mut response).await;
        assert!(first.is_err());
        assert_eq!(headers_outcome(&mut response).await, first);
        let error = response.next().await.unwrap().expect_err("call failed");
        assert!(matches!(error, Error::FrameTooLarge { .. }), "{error:?}");
    }

    #[tokio::test]
    async fn headers_report_a_failure_the_stream_already_returned() {
        let mut response = ResponseStream::<TestMessage>::new(
            Prost,
            error_frame_stream(),
            crate::framing::DEFAULT_MAX_FRAME_SIZE,
            None,
            None,
            None,
            None,
        );

        assert!(response.next().await.unwrap().is_err());
        assert!(response.next().await.is_none());
        let error = response
            .headers()
            .await
            .expect_err("the call failed before any headers");
        assert_eq!(error.into_status().code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn headers_stay_available_when_the_call_fails_after_them() {
        let mut response = response_stream_of([
            ResponseFrame::Headers(header_map("x-a", b"1")),
            ResponseFrame::Status(Status::new(Code::NotFound, "gone")),
        ]);

        assert_eq!(
            response
                .next()
                .await
                .unwrap()
                .unwrap_err()
                .into_status()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            response.headers().await.expect("headers arrived"),
            &header_map("x-a", b"1")
        );
    }

    #[tokio::test]
    async fn reading_headers_ahead_keeps_the_error_variant() {
        type Variant = fn(&Error) -> bool;
        let cases: [(fn() -> Error, Variant); 4] = [
            (
                || {
                    Error::transport(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        "reset",
                    ))
                },
                |error| matches!(error, Error::Transport(_)),
            ),
            (
                || {
                    Error::from(
                        <TestMessage as prost::Message>::decode(&[0x0a_u8, 0xff][..])
                            .expect_err("test payload should be malformed"),
                    )
                },
                |error| matches!(error, Error::Decode(_)),
            ),
            (
                || Error::FrameTooLarge { len: 9, max: 4 },
                |error| matches!(error, Error::FrameTooLarge { len: 9, max: 4 }),
            ),
            (
                || Error::from(Status::unavailable("busy")),
                |error| matches!(error, Error::Status(_)),
            ),
        ];

        for (error, is_variant) in cases {
            let mut response = ResponseStream::<TestMessage>::new(
                Prost,
                Box::pin(futures_util::stream::iter([Err(error())])),
                crate::framing::DEFAULT_MAX_FRAME_SIZE,
                None,
                None,
                None,
                None,
            );

            for _ in 0..2 {
                let ahead = response.headers().await.expect_err("the call failed");
                assert!(is_variant(&ahead), "headers() lost the variant: {ahead:?}");
            }
            let returned = response.next().await.unwrap().expect_err("same failure");
            assert!(
                is_variant(&returned),
                "the stream lost the variant: {returned:?}"
            );
            assert!(response.next().await.is_none());
        }
    }

    /// A timeout that fires while a terminal status is pending never commits it, and a message
    /// read ahead by `headers()` survives a later timeout.
    #[tokio::test(start_paused = true)]
    async fn timeouts_never_commit_a_pending_status_or_lose_a_message_read_ahead() {
        let idle = |frames: Vec<ResponseFrame>| {
            ResponseStream::<TestMessage>::new(
                Prost,
                Box::pin(crate::stream::from_iter(frames).chain(futures_util::stream::pending())),
                crate::framing::DEFAULT_MAX_FRAME_SIZE,
                None,
                None,
                Some(Duration::from_secs(1)),
                None,
            )
        };

        let mut response = idle(vec![ResponseFrame::Status(Status::ok())]);
        let error = response.next().await.unwrap().unwrap_err().into_status();
        assert_eq!(error.code(), Code::Unavailable);
        assert!(response.terminal_status().is_none());
        assert!(response.next().await.is_none());

        let mut response = idle(vec![test_message("kept")]);
        assert!(response.headers().await.expect("headers").is_empty());
        assert_eq!(response.next().await.unwrap().unwrap().value, "kept");
        let error = response.next().await.unwrap().unwrap_err().into_status();
        assert_eq!(error.code(), Code::Unavailable);
        assert!(response.next().await.is_none());

        // A timeout inside `headers()` is returned by the stream once.
        let mut response = idle(vec![]);
        assert!(response.headers().await.is_err());
        let error = response.next().await.unwrap().unwrap_err().into_status();
        assert_eq!(error.code(), Code::Unavailable);
        assert!(response.next().await.is_none());
    }

    /// What follows STATUS is classified the same by the stream and by `collect_unary_response`
    /// (and by the native reader, see `framed`): a known frame is a protocol error, malformed
    /// trailing data is `Internal`, and a transport failure stays `Unavailable`.
    #[tokio::test]
    async fn data_after_the_terminal_status_is_classified_alike_everywhere() {
        const MALFORMED: &str =
            "response stream contained malformed trailing data after terminal status";
        type Trailing = fn() -> Result<ResponseFrame>;
        let cases: [(&str, Trailing, Code, &str); 5] = [
            (
                "a known frame",
                || Ok(test_message("late")),
                Code::Internal,
                "response stream continued after terminal status",
            ),
            (
                "a truncated frame",
                || Err(crate::framed::unexpected_eof()),
                Code::Internal,
                MALFORMED,
            ),
            (
                "an oversized frame",
                || Err(Error::FrameTooLarge { len: 9, max: 4 }),
                Code::Internal,
                MALFORMED,
            ),
            (
                "a failing read",
                || Err(Error::from(Status::data_loss("corrupt"))),
                Code::Internal,
                MALFORMED,
            ),
            (
                "a connection reset",
                || {
                    Err(Error::transport(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        "reset",
                    )))
                },
                Code::Unavailable,
                "transport unavailable: reset",
            ),
        ];

        for (name, trailing, code, message) in cases {
            let frames = || -> crate::BoxStream<ResponseFrame> {
                Box::pin(futures_util::stream::iter([
                    Ok(test_message("m")),
                    Ok(ResponseFrame::Status(Status::ok())),
                    trailing(),
                ]))
            };

            let mut stream = ResponseStream::<TestMessage>::new(
                Prost,
                frames(),
                crate::framing::DEFAULT_MAX_FRAME_SIZE,
                None,
                None,
                None,
                None,
            );
            assert!(stream.next().await.unwrap().is_ok());
            let status = stream.next().await.unwrap().unwrap_err().into_status();
            assert_eq!(
                (status.code(), status.message()),
                (code, message),
                "stream: {name}"
            );
            assert!(stream.terminal_status().is_none(), "stream: {name}");
            assert!(stream.next().await.is_none(), "stream: {name}");

            let status = super::collect_unary_response(frames())
                .await
                .expect_err("trailing data fails the call")
                .into_status();
            assert_eq!(
                (status.code(), status.message()),
                (code, message),
                "collect_unary_response: {name}"
            );
        }
    }

    /// Exhaustive check of `ResponseStream` against the response grammar: every script of a few
    /// inner-stream events, read through `next()` alone or interleaved with `headers()`.
    mod grammar {
        use std::collections::VecDeque;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        use futures_core::Stream as _;
        use futures_util::task::noop_waker;

        use super::super::ResponseStream;
        use super::TestMessage;
        use crate::{BoxStream, Code, Error, Metadata, ResponseFrame, Result, Status};

        /// One event of a scripted inner stream.
        #[derive(Clone, Copy, Debug)]
        enum Item {
            Headers,
            Message,
            BadMessage,
            StatusOk,
            StatusErr,
            TransportErr,
            InternalErr,
            End,
        }

        const ITEMS: [Item; 8] = [
            Item::Headers,
            Item::Message,
            Item::BadMessage,
            Item::StatusOk,
            Item::StatusErr,
            Item::TransportErr,
            Item::InternalErr,
            Item::End,
        ];

        fn event(item: Item) -> Option<Result<ResponseFrame>> {
            Some(match item {
                Item::Headers => Ok(ResponseFrame::Headers(Metadata::new())),
                Item::Message => Ok(ResponseFrame::message(&b""[..])),
                Item::BadMessage => Ok(ResponseFrame::message(&[0x0a_u8, 0xff][..])),
                Item::StatusOk => Ok(ResponseFrame::Status(Status::ok())),
                Item::StatusErr => Ok(ResponseFrame::Status(Status::new(Code::NotFound, "nf"))),
                Item::TransportErr => Err(Error::transport(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "reset",
                ))),
                Item::InternalErr => Err(Error::from(Status::internal("boom"))),
                Item::End => return None,
            })
        }

        /// Plays the script, then ends if it ended with `End`, else stays pending. Panics if
        /// polled after it ended, as a real transport stream may not be.
        struct Script {
            items: VecDeque<Item>,
            ended: bool,
        }

        impl futures_core::Stream for Script {
            type Item = Result<ResponseFrame>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                assert!(!self.ended, "inner stream polled after it returned None");
                let Some(item) = self.items.pop_front() else {
                    return Poll::Pending;
                };
                let out = event(item);
                self.ended = out.is_none();
                Poll::Ready(out)
            }
        }

        fn response(items: &[Item]) -> ResponseStream<TestMessage> {
            let script: BoxStream<ResponseFrame> = Box::pin(Script {
                items: items.iter().copied().collect(),
                ended: false,
            });
            ResponseStream::new(
                crate::codec::Prost,
                script,
                crate::framing::DEFAULT_MAX_FRAME_SIZE,
                None,
                None,
                None,
                None,
            )
        }

        #[derive(Clone, Debug, PartialEq, Eq)]
        enum Out {
            Message,
            Status(Code, String),
            End,
            Pending,
        }

        fn out(poll: Poll<Option<Result<TestMessage>>>) -> Out {
            match poll {
                Poll::Pending => Out::Pending,
                Poll::Ready(None) => Out::End,
                Poll::Ready(Some(Ok(_))) => Out::Message,
                Poll::Ready(Some(Err(error))) => {
                    let status = error.into_status();
                    Out::Status(status.code(), status.message().to_owned())
                }
            }
        }

        fn internal(message: &str) -> Out {
            Out::Status(Code::Internal, message.to_owned())
        }

        /// The grammar applied to a script: what `next()` must produce, up to its first output
        /// that is not a message.
        fn expected_stream(items: &[Item]) -> Vec<Out> {
            let mut outs = Vec::new();
            let mut first_seen = false;
            let mut status: Option<Code> = None;
            for item in items {
                let first = !first_seen;
                match item {
                    Item::Headers
                    | Item::Message
                    | Item::BadMessage
                    | Item::StatusOk
                    | Item::StatusErr
                        if status.is_some() =>
                    {
                        outs.push(internal("response stream continued after terminal status"));
                        return outs;
                    }
                    Item::Headers => {
                        first_seen = true;
                        if !first {
                            outs.push(internal(
                                "response stream sent HEADERS after another response frame",
                            ));
                            return outs;
                        }
                    }
                    Item::Message => {
                        first_seen = true;
                        outs.push(Out::Message);
                    }
                    Item::BadMessage => {
                        outs.push(internal(
                            "response stream contained a malformed protobuf payload",
                        ));
                        return outs;
                    }
                    Item::StatusOk => {
                        first_seen = true;
                        status = Some(Code::Ok);
                    }
                    Item::StatusErr => {
                        first_seen = true;
                        status = Some(Code::NotFound);
                    }
                    Item::TransportErr => {
                        outs.push(Out::Status(
                            Code::Unavailable,
                            "transport unavailable: reset".to_owned(),
                        ));
                        return outs;
                    }
                    Item::InternalErr => {
                        outs.push(if status.is_some() {
                            internal(
                                "response stream contained malformed trailing data after terminal status",
                            )
                        } else {
                            internal("boom")
                        });
                        return outs;
                    }
                    Item::End => {
                        outs.push(match status {
                            None => internal("response stream ended before final status"),
                            Some(Code::Ok) => Out::End,
                            Some(code) => Out::Status(code, "nf".to_owned()),
                        });
                        return outs;
                    }
                }
            }
            outs.push(Out::Pending);
            outs
        }

        type Headers = Option<std::result::Result<(), Out>>;

        /// What `headers()` must settle on once the stream has been read as far as it can be:
        /// `None` while it waits, else the headers or the failure of the call.
        fn expected_headers(items: &[Item]) -> Headers {
            match items.first() {
                None => None,
                Some(Item::Headers | Item::Message) => Some(Ok(())),
                Some(_) => match expected_stream(items).swap_remove(0) {
                    Out::Pending => None,
                    Out::End | Out::Message => Some(Ok(())),
                    failure @ Out::Status(..) => Some(Err(failure)),
                },
            }
        }

        fn scripts(max_len: usize) -> Vec<Vec<Item>> {
            let mut all = vec![vec![]];
            let mut frontier = vec![vec![]];
            for _ in 0..max_len {
                let mut next = Vec::new();
                for prefix in &frontier {
                    if matches!(prefix.last(), Some(Item::End)) {
                        continue;
                    }
                    for item in ITEMS {
                        let mut script = prefix.clone();
                        script.push(item);
                        next.push(script);
                    }
                }
                all.extend(next.iter().cloned());
                frontier = next;
            }
            all
        }

        /// The state, the headers and the kept failure never contradict each other.
        fn check_consistent(response: &ResponseStream<TestMessage>, context: &str) {
            let done = response.state.is_done();
            if done {
                assert!(
                    response.headers.is_some() != response.failure.is_some(),
                    "a finished call has either headers or the failure that preceded them: {context}"
                );
            } else {
                assert!(
                    response.failure.is_none(),
                    "failure kept while live: {context}"
                );
            }
            assert!(
                response.terminal_status().is_none() || done,
                "terminal status while live: {context}"
            );
        }

        /// Settles `headers()` as far as the script allows.
        fn headers_now(
            response: &mut ResponseStream<TestMessage>,
            cx: &mut Context<'_>,
        ) -> Headers {
            match response.poll_headers(cx) {
                Poll::Pending => None,
                Poll::Ready(Ok(())) => Some(Ok(())),
                Poll::Ready(Err(error)) => {
                    let status = error.into_status();
                    Some(Err(Out::Status(status.code(), status.message().to_owned())))
                }
            }
        }

        #[test]
        fn next_alone_follows_the_response_grammar() {
            let waker = noop_waker();
            let mut cx = Context::from_waker(&waker);
            for script in scripts(5) {
                let want = expected_stream(&script);
                let mut response = response(&script);
                let mut got = Vec::new();
                loop {
                    let item = out(Pin::new(&mut response).poll_next(&mut cx));
                    check_consistent(&response, &format!("{script:?} {got:?}"));
                    let last = item != Out::Message;
                    got.push(item);
                    if last {
                        break;
                    }
                }
                assert_eq!(got, want, "script {script:?}");

                // A failure is followed by the end, and nothing comes after the end.
                match got.last() {
                    Some(Out::Pending | Out::End) => {}
                    _ => assert_eq!(out(Pin::new(&mut response).poll_next(&mut cx)), Out::End),
                }
                if got.last() != Some(&Out::Pending) {
                    for _ in 0..3 {
                        assert_eq!(
                            out(Pin::new(&mut response).poll_next(&mut cx)),
                            Out::End,
                            "item after the end: {script:?} {got:?}"
                        );
                        check_consistent(&response, &format!("after the end: {script:?}"));
                    }
                }
            }
        }

        /// Interleaving `headers()` polls, which read ahead, must not change what the stream
        /// returns, and `headers()` must settle once on what the grammar says and not change.
        #[test]
        fn headers_read_ahead_does_not_change_the_stream_or_flip_its_own_answer() {
            let waker = noop_waker();
            let mut cx = Context::from_waker(&waker);
            for script in scripts(4) {
                let want = expected_stream(&script);
                for mask in 0_u32..(1 << 6) {
                    let context = format!("{script:?} mask {mask:b}");
                    let mut response = response(&script);
                    let mut got = Vec::new();
                    let mut settled: Headers = None;
                    for step in 0..6 {
                        if mask & (1 << step) != 0 {
                            let now = headers_now(&mut response, &mut cx);
                            if settled.is_some() {
                                assert_eq!(now, settled, "headers() changed its answer: {context}");
                            }
                            settled = settled.or(now);
                            check_consistent(&response, &context);
                        }
                        if got.last().is_some_and(|item| *item != Out::Message) {
                            break;
                        }
                        got.push(out(Pin::new(&mut response).poll_next(&mut cx)));
                        check_consistent(&response, &context);
                    }
                    let seen = got.len().min(want.len());
                    assert_eq!(got.get(..seen), want.get(..seen), "stream of {context}");

                    // Once the stream is read as far as the script goes, `headers()` has the
                    // answer the grammar gives, and it is the one it settled on.
                    let answer = headers_now(&mut response, &mut cx);
                    assert_eq!(answer, expected_headers(&script), "headers() of {context}");
                    if settled.is_some() {
                        assert_eq!(answer, settled, "headers() changed: {context}");
                    }
                }
            }
        }
    }
}
