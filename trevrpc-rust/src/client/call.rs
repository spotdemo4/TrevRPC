//! Calls that have not been made yet: what generated clients and the call functions return.
//!
//! A [`Call`] holds the transport, the method path, the call's [`CallOptions`], and what the call
//! sends. Awaiting it makes the call. Before that, its options can be changed for this call only,
//! on top of the options it started with (a generated client's default call options), and its
//! shape can change: [`Call::with_response`] also returns the response headers and trailing
//! metadata, and [`Call::send_all`] sends an existing stream of requests.
//!
//! ```ignore
//! let reply = client.say_hello(&request).await?;
//! let reply = client.say_hello(&request).timeout(Duration::from_secs(1)).await?;
//! let envelope = client.say_hello(&request).with_response().await?;
//! let reply = client.lots_of_greetings().send_all(requests).await?;
//! ```

use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::time::Duration;

use futures_core::Stream;

use super::{
    BidirectionalCall, CallOptions, ClientStreamingCall, MessageTypes, RequestCheck,
    ResponseStream, RpcTransport, StreamingRpcTransport,
};
use crate::codec::{Decode, Encode, EncodeError, Prost};
use crate::{
    BoxStream, CompressMessages, CompressStream, MethodDelivery, Priority, ResponseEnvelope, Result,
};

/// The future of an awaited [`Call`].
pub type CallFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// A call to make. Awaiting it makes the call; see the [module documentation](self).
#[must_use = "a call does nothing until it is awaited"]
pub struct Call<'a, T: ?Sized, S> {
    transport: &'a T,
    method: &'a str,
    options: CallOptions,
    /// The delivery of the streamed messages when the options leave it to the call.
    default_delivery: MethodDelivery,
    /// The method's message types, from generated code.
    message_types: Option<MessageTypes>,
    /// The directions that may use stream compression, from generated code.
    compress_stream: CompressStream,
    /// The directions that may be compressed without a dictionary, from generated code.
    compress: CompressMessages,
    /// Checks the request messages before they are sent, from generated code.
    request_check: Option<RequestCheck>,
    /// The call's priority when the options leave it to the call, from generated code.
    default_priority: Option<Priority>,
    /// Whether the call may go as 0-RTT early data, from generated code.
    early_data: bool,
    shape: S,
}

/// What a [`Call`] is made with, once awaited.
struct Parts<'a, T: ?Sized, S> {
    transport: &'a T,
    method: &'a str,
    options: CallOptions,
    shape: S,
}

impl<'a, T: ?Sized, S> Call<'a, T, S> {
    const fn new(transport: &'a T, method: &'a str, options: CallOptions, shape: S) -> Self {
        Self {
            transport,
            method,
            options,
            default_delivery: MethodDelivery::RELIABLE,
            message_types: None,
            compress_stream: CompressStream::NONE,
            compress: CompressMessages::NONE,
            request_check: None,
            default_priority: None,
            early_data: false,
            shape,
        }
    }

    fn reshape<U>(self, reshape: impl FnOnce(S) -> U) -> Call<'a, T, U> {
        Call {
            transport: self.transport,
            method: self.method,
            options: self.options,
            default_delivery: self.default_delivery,
            message_types: self.message_types,
            compress_stream: self.compress_stream,
            compress: self.compress,
            request_check: self.request_check,
            default_priority: self.default_priority,
            early_data: self.early_data,
            shape: reshape(self.shape),
        }
    }

    /// Splits the call into what it is made with: its options get the default delivery
    /// unless they set one.
    fn into_parts(self) -> Parts<'a, T, S> {
        let mut options = self.options;
        options.delivery.get_or_insert(self.default_delivery);
        options.message_types = self.message_types;
        options.compress_stream = self.compress_stream;
        options.compress = self.compress;
        options.request_check = self.request_check;
        if options.priority.is_none() {
            options.priority = self.default_priority;
        }
        options.early_data = self.early_data;
        Parts {
            transport: self.transport,
            method: self.method,
            options,
            shape: self.shape,
        }
    }

    /// Changes the options of this call. `configure` receives the options so far, those the call
    /// started with plus earlier changes, and returns the options to make the call with.
    pub fn options(mut self, configure: impl FnOnce(CallOptions) -> CallOptions) -> Self {
        self.options = configure(self.options);
        self
    }

    /// Sets the timeout of this call; see [`CallOptions::with_timeout`].
    pub fn timeout(self, timeout: Duration) -> Self {
        self.options(|options| options.with_timeout(timeout))
    }

    /// Adds request metadata to this call; see [`CallOptions::with_metadata`].
    pub fn metadata(self, key: impl Into<String>, value: impl Into<Vec<u8>>) -> Self {
        self.options(|options| options.with_metadata(key, value))
    }

    /// Sets the priority of this call; see [`CallOptions::with_priority`].
    pub fn priority(self, priority: Priority) -> Self {
        self.options(|options| options.with_priority(priority))
    }

    /// Makes this call record when its response messages arrive; see
    /// [`CallOptions::with_message_timing`].
    pub fn message_timing(self) -> Self {
        self.options(CallOptions::with_message_timing)
    }

    /// Lets a server-streaming call change its priority while it runs, holding its request side
    /// open until its response ends; see [`CallOptions::with_priority_updates`].
    pub fn priority_updates(self) -> Self {
        self.options(CallOptions::with_priority_updates)
    }

    /// Gives the call `priority` unless its options set one with [`CallOptions::with_priority`].
    /// Generated clients pass the schema's default, so the client's default options and the
    /// call's own options override the schema.
    pub const fn default_priority(mut self, priority: Priority) -> Self {
        self.default_priority = Some(priority);
        self
    }

    /// Lets a channel with [`ChannelConfig::with_early_data`](super::ChannelConfig::with_early_data)
    /// send the call as 0-RTT early data, which can be replayed and is not forward secret; see the
    /// `early_data` method option. Only unary and server-streaming calls go early, and only those
    /// without datagram messages, message streams or [priority
    /// updates](CallOptions::with_priority_updates); other calls wait for the handshake. Generated
    /// clients pass the method's schema option.
    pub const fn early_data(mut self) -> Self {
        self.early_data = true;
        self
    }

    /// Sets the [`Delivery`](crate::Delivery) of the streamed messages of a call unless its options
    /// set it with [`CallOptions::with_delivery`]. Generated clients pass the schema's delivery, so
    /// the client's default options and the call's own options override the schema.
    pub const fn default_delivery(mut self, delivery: MethodDelivery) -> Self {
        self.default_delivery = delivery;
        self
    }

    /// Names the method's request and response message types, which pick the dictionaries of
    /// [compressed messages](crate::Compression). Generated clients pass them.
    pub const fn message_types(mut self, request: &'static str, response: &'static str) -> Self {
        self.message_types = Some(MessageTypes::new(request, response));
        self
    }

    /// Lets the directions `directions` sets compress their messages with one zstd context per
    /// call; see [`CompressStream`]. Generated clients pass it for `COMPRESSION_STREAM`.
    pub const fn compress_stream(mut self, directions: CompressStream) -> Self {
        self.compress_stream = directions;
        self
    }

    /// Lets the directions `directions` sets compress their messages without a dictionary; see
    /// [`CompressMessages`]. Generated clients pass it for `COMPRESSION_MESSAGE` and
    /// `COMPRESSION_STREAM`.
    pub const fn compress(mut self, directions: CompressMessages) -> Self {
        self.compress = directions;
        self
    }

    /// Has `check` vet the encoded request messages of the call before they are sent, or none
    /// with `None`. A message it rejects is not sent, and the server never sees it: a unary or
    /// server-streaming call fails with the status the check returns, as does the
    /// [`send`](ClientStreamingCall::send) of a streamed message, which leaves the call open for
    /// the next message. Messages of [`send_all`](Self::send_all) are checked as they are taken
    /// from the stream, and a rejected one fails the stream, which cancels the call. Generated
    /// clients with request validation pass a check for each method whose request type carries
    /// `buf.validate` rules.
    pub fn request_check(mut self, check: Option<RequestCheck>) -> Self {
        self.request_check = check;
        self
    }

    /// Returns the options of the call so far.
    #[must_use]
    pub const fn call_options(&self) -> &CallOptions {
        &self.options
    }
}

/// The shape of a unary call: awaiting it returns the response message.
pub struct Unary<Req, Res, C = Prost> {
    /// The encoded request message, or why it could not be encoded.
    body: std::result::Result<Vec<u8>, EncodeError>,
    codec: C,
    messages: PhantomData<fn(Req) -> Res>,
}

/// The shape of a server-streaming call: awaiting it returns the response stream.
pub struct ServerStreaming<Req, Res, C = Prost> {
    /// The encoded request message, or why it could not be encoded.
    body: std::result::Result<Vec<u8>, EncodeError>,
    codec: C,
    messages: PhantomData<fn(Req) -> Res>,
}

/// The shape of a client-streaming call: awaiting it returns a [`ClientStreamingCall`] to send
/// the requests on.
pub struct ClientStreaming<Req, Res, C = Prost> {
    codec: C,
    messages: PhantomData<fn(Req) -> Res>,
}

/// The shape of a bidirectional-streaming call: awaiting it returns a [`BidirectionalCall`].
pub struct BidirectionalStreaming<Req, Res, C = Prost> {
    codec: C,
    messages: PhantomData<fn(Req) -> Res>,
}

/// The shape of a call that sends an existing stream of requests; see [`Call::send_all`].
pub struct SendAll<S: StreamsRequests> {
    requests: BoxStream<S::Request>,
    shape: S,
}

/// The shape of a call that also returns the response headers and trailing metadata; see
/// [`Call::with_response`].
pub struct WithResponse<S>(S);

/// A call shape whose requests are a stream.
pub trait StreamsRequests: sealed::Sealed {
    /// The request message.
    type Request;
}

impl<Req, Res, C> StreamsRequests for ClientStreaming<Req, Res, C> {
    type Request = Req;
}

impl<Req, Res, C> StreamsRequests for BidirectionalStreaming<Req, Res, C> {
    type Request = Req;
}

mod sealed {
    pub trait Sealed {}

    impl<Req, Res, C> Sealed for super::ClientStreaming<Req, Res, C> {}
    impl<Req, Res, C> Sealed for super::BidirectionalStreaming<Req, Res, C> {}
}

/// Prepares a unary call of `method`, the path `/package.Service/Method`, made with `options`,
/// whose messages `codec` encodes and decodes. The request is encoded at once; a request that
/// cannot be encoded fails the call when it is awaited.
pub fn unary<'a, T, Req, Res, C>(
    transport: &'a T,
    method: &'a str,
    request: &Req,
    options: CallOptions,
    codec: C,
) -> Call<'a, T, Unary<Req, Res, C>>
where
    T: ?Sized,
    C: Encode<Req>,
{
    Call::new(
        transport,
        method,
        options,
        Unary {
            body: codec.encode(request),
            codec,
            messages: PhantomData,
        },
    )
}

/// Prepares a server-streaming call of `method`, made with `options`, whose messages `codec`
/// encodes and decodes. The request is encoded at once; a request that cannot be encoded fails
/// the call when it is awaited.
pub fn server_streaming<'a, T, Req, Res, C>(
    transport: &'a T,
    method: &'a str,
    request: &Req,
    options: CallOptions,
    codec: C,
) -> Call<'a, T, ServerStreaming<Req, Res, C>>
where
    T: ?Sized,
    C: Encode<Req>,
{
    Call::new(
        transport,
        method,
        options,
        ServerStreaming {
            body: codec.encode(request),
            codec,
            messages: PhantomData,
        },
    )
}

/// Prepares a client-streaming call of `method`, made with `options`, whose messages `codec`
/// encodes and decodes.
pub const fn client_streaming<'a, T, Req, Res, C>(
    transport: &'a T,
    method: &'a str,
    options: CallOptions,
    codec: C,
) -> Call<'a, T, ClientStreaming<Req, Res, C>>
where
    T: ?Sized,
{
    Call::new(
        transport,
        method,
        options,
        ClientStreaming {
            codec,
            messages: PhantomData,
        },
    )
}

/// Prepares a bidirectional-streaming call of `method`, made with `options`, whose messages
/// `codec` encodes and decodes.
pub const fn bidirectional_streaming<'a, T, Req, Res, C>(
    transport: &'a T,
    method: &'a str,
    options: CallOptions,
    codec: C,
) -> Call<'a, T, BidirectionalStreaming<Req, Res, C>>
where
    T: ?Sized,
{
    Call::new(
        transport,
        method,
        options,
        BidirectionalStreaming {
            codec,
            messages: PhantomData,
        },
    )
}

impl<'a, T: ?Sized, Req, Res, C> Call<'a, T, Unary<Req, Res, C>> {
    /// Makes the call return the response headers and trailing metadata with the message.
    pub fn with_response(self) -> Call<'a, T, WithResponse<Unary<Req, Res, C>>> {
        self.reshape(WithResponse)
    }
}

impl<'a, T: ?Sized, S: StreamsRequests> Call<'a, T, S> {
    /// Makes the call send every message of `requests` and then finish the request stream.
    ///
    /// A client-streaming call then returns its response message, and a bidirectional call its
    /// response stream. A request stream that fails cancels the call.
    pub fn send_all<R>(self, requests: R) -> Call<'a, T, SendAll<S>>
    where
        R: Stream<Item = Result<S::Request>> + Send + 'static,
    {
        self.reshape(|shape| SendAll {
            requests: Box::pin(requests),
            shape,
        })
    }
}

/// A client-streaming call that sends an existing stream of requests and also returns the response
/// headers and trailing metadata.
type ClientStreamingSendAllWithResponse<Req, Res, C> =
    WithResponse<SendAll<ClientStreaming<Req, Res, C>>>;

impl<'a, T: ?Sized, Req, Res, C> Call<'a, T, SendAll<ClientStreaming<Req, Res, C>>> {
    /// Makes the call return the response headers and trailing metadata with the message.
    pub fn with_response(self) -> Call<'a, T, ClientStreamingSendAllWithResponse<Req, Res, C>> {
        self.reshape(WithResponse)
    }
}

impl<'a, T, Req, Res, C> IntoFuture for Call<'a, T, Unary<Req, Res, C>>
where
    T: RpcTransport + ?Sized,
    Res: 'a,
    C: Decode<Res>,
{
    type Output = Result<Res>;
    type IntoFuture = CallFuture<'a, Res>;

    fn into_future(self) -> Self::IntoFuture {
        let Parts {
            transport,
            method,
            options,
            shape,
        } = self.into_parts();
        let response = super::unary_response(transport, method, shape.body, options, shape.codec);
        Box::pin(async move { Ok(response.await?.into_parts().0) })
    }
}

impl<'a, T, Req, Res, C> IntoFuture for Call<'a, T, WithResponse<Unary<Req, Res, C>>>
where
    T: RpcTransport + ?Sized,
    Res: 'a,
    C: Decode<Res>,
{
    type Output = Result<ResponseEnvelope<Res>>;
    type IntoFuture = CallFuture<'a, ResponseEnvelope<Res>>;

    fn into_future(self) -> Self::IntoFuture {
        let Parts {
            transport,
            method,
            options,
            shape: WithResponse(shape),
        } = self.into_parts();
        Box::pin(super::unary_response(
            transport,
            method,
            shape.body,
            options,
            shape.codec,
        ))
    }
}

impl<'a, T, Req, Res, C> IntoFuture for Call<'a, T, ServerStreaming<Req, Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Res: Send + 'static,
    C: Decode<Res>,
{
    type Output = Result<ResponseStream<Res, C>>;
    type IntoFuture = CallFuture<'a, ResponseStream<Res, C>>;

    fn into_future(self) -> Self::IntoFuture {
        let Parts {
            transport,
            method,
            options,
            shape,
        } = self.into_parts();
        Box::pin(super::start_server_streaming(
            transport,
            method,
            shape.body,
            options,
            shape.codec,
        ))
    }
}

impl<'a, T, Req, Res, C> IntoFuture for Call<'a, T, ClientStreaming<Req, Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    type Output = Result<ClientStreamingCall<Req, Res, C>>;
    type IntoFuture = CallFuture<'a, ClientStreamingCall<Req, Res, C>>;

    fn into_future(self) -> Self::IntoFuture {
        let Parts {
            transport,
            method,
            options,
            shape,
        } = self.into_parts();
        Box::pin(super::start_client_streaming(
            transport,
            method,
            options,
            shape.codec,
        ))
    }
}

impl<'a, T, Req, Res, C> IntoFuture for Call<'a, T, SendAll<ClientStreaming<Req, Res, C>>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    type Output = Result<Res>;
    type IntoFuture = CallFuture<'a, Res>;

    fn into_future(self) -> Self::IntoFuture {
        let Parts {
            transport,
            method,
            options,
            shape,
        } = self.into_parts();
        let response = super::client_streaming_send_all(
            transport,
            method,
            shape.requests,
            options,
            shape.shape.codec,
        );
        Box::pin(async move { Ok(response.await?.into_parts().0) })
    }
}

impl<'a, T, Req, Res, C> IntoFuture for Call<'a, T, ClientStreamingSendAllWithResponse<Req, Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    type Output = Result<ResponseEnvelope<Res>>;
    type IntoFuture = CallFuture<'a, ResponseEnvelope<Res>>;

    fn into_future(self) -> Self::IntoFuture {
        let Parts {
            transport,
            method,
            options,
            shape: WithResponse(shape),
        } = self.into_parts();
        Box::pin(super::client_streaming_send_all(
            transport,
            method,
            shape.requests,
            options,
            shape.shape.codec,
        ))
    }
}

impl<'a, T, Req, Res, C> IntoFuture for Call<'a, T, BidirectionalStreaming<Req, Res, C>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    type Output = Result<BidirectionalCall<Req, Res, C>>;
    type IntoFuture = CallFuture<'a, BidirectionalCall<Req, Res, C>>;

    fn into_future(self) -> Self::IntoFuture {
        let Parts {
            transport,
            method,
            options,
            shape,
        } = self.into_parts();
        Box::pin(super::start_bidirectional_streaming(
            transport,
            method,
            options,
            shape.codec,
        ))
    }
}

impl<'a, T, Req, Res, C> IntoFuture for Call<'a, T, SendAll<BidirectionalStreaming<Req, Res, C>>>
where
    T: StreamingRpcTransport + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
    C: Encode<Req> + Decode<Res>,
{
    type Output = Result<ResponseStream<Res, C>>;
    type IntoFuture = CallFuture<'a, ResponseStream<Res, C>>;

    fn into_future(self) -> Self::IntoFuture {
        let Parts {
            transport,
            method,
            options,
            shape,
        } = self.into_parts();
        Box::pin(super::bidirectional_streaming_send_all(
            transport,
            method,
            shape.requests,
            options,
            shape.shape.codec,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;

    use super::{CallOptions, bidirectional_streaming, client_streaming, server_streaming, unary};
    use crate::client::{CallInfo, MessageTypes, RpcTransport, StreamingRpcTransport};
    use crate::codec::Prost;
    use crate::{
        BoxStream, MethodDelivery, ResponseEnvelope, ResponseFrame, Result, RpcRequest, Status,
    };

    #[derive(Clone, PartialEq, prost::Message)]
    struct Echo {
        #[prost(string, tag = "1")]
        value: String,
    }

    /// Records the request and the call information of the last call, and ends every streaming
    /// call at once with an `OK` status.
    #[derive(Default)]
    struct Recorder {
        last: Arc<Mutex<Option<(RpcRequest, CallInfo)>>>,
    }

    impl Recorder {
        fn last(&self) -> (RpcRequest, CallInfo) {
            self.last
                .lock()
                .expect("lock should not be poisoned")
                .take()
                .expect("a call should be recorded")
        }
    }

    #[crate::async_trait]
    impl RpcTransport for Recorder {
        async fn call(
            &self,
            request: RpcRequest,
            body: Vec<u8>,
        ) -> Result<ResponseEnvelope<Bytes>> {
            self.call_with_info(request, body, CallInfo::default())
                .await
        }

        async fn call_with_info(
            &self,
            request: RpcRequest,
            body: Vec<u8>,
            info: CallInfo,
        ) -> Result<ResponseEnvelope<Bytes>> {
            *self.last.lock().expect("lock should not be poisoned") = Some((request, info));
            Ok(ResponseEnvelope::new(Bytes::from(body)))
        }
    }

    #[crate::async_trait]
    impl StreamingRpcTransport for Recorder {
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
            _request_body: BoxStream<Vec<u8>>,
            info: CallInfo,
        ) -> Result<BoxStream<ResponseFrame>> {
            *self.last.lock().expect("lock should not be poisoned") = Some((request, info));
            Ok(crate::stream::from_iter([ResponseFrame::Status(
                Status::ok(),
            )]))
        }
    }

    #[tokio::test]
    async fn per_call_options_build_on_the_options_the_call_started_with() {
        let transport = Recorder::default();
        let defaults = CallOptions::new().with_metadata("token", "secret");
        let request = Echo {
            value: "hi".to_owned(),
        };

        let reply: Echo = unary(&transport, "/test.Echo/Say", &request, defaults, Prost)
            .metadata("trace", "1")
            .timeout(std::time::Duration::from_secs(5))
            .await
            .expect("the call should succeed");

        assert_eq!(reply, request);
        let (sent, _) = transport.last();
        assert_eq!(sent.metadata.get("token"), Some(&b"secret".to_vec()));
        assert_eq!(sent.metadata.get("trace"), Some(&b"1".to_vec()));
        assert_ne!(sent.timeout_nanos, 0);
    }

    #[tokio::test]
    async fn options_override_the_default_delivery() {
        let transport = Recorder::default();
        for (options, expected) in [
            (CallOptions::new(), MethodDelivery::UNRELIABLE),
            (
                CallOptions::new().with_delivery(MethodDelivery::RELIABLE),
                MethodDelivery::RELIABLE,
            ),
            (
                CallOptions::new().with_delivery(MethodDelivery::UNRELIABLE_REQUESTS),
                MethodDelivery::UNRELIABLE_REQUESTS,
            ),
        ] {
            let _call = bidirectional_streaming::<_, Echo, Echo, _>(
                &transport,
                "/test.Echo/Chat",
                options,
                Prost,
            )
            .default_delivery(MethodDelivery::UNRELIABLE)
            .await
            .expect("the call should open");
            assert_eq!(transport.last().1.delivery, expected);
        }
    }

    /// The option reaches the transport of the calls that have a timed receive, which are the
    /// ones that stream their responses, and no other.
    #[tokio::test]
    async fn message_timing_reaches_the_transport_of_calls_that_stream_their_responses() {
        let transport = Recorder::default();
        let request = Echo {
            value: "hi".to_owned(),
        };
        let timed = CallOptions::new().with_message_timing();
        assert!(timed.message_timing());
        assert!(!CallOptions::new().message_timing());

        let _: Echo = unary(&transport, "/test.Echo/Say", &request, timed.clone(), Prost)
            .await
            .unwrap();
        assert!(!transport.last().1.message_timing, "unary");

        let _ = client_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Upload",
            timed.clone(),
            Prost,
        )
        .await
        .unwrap();
        assert!(!transport.last().1.message_timing, "client streaming");

        let _ = server_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Watch",
            &request,
            timed.clone(),
            Prost,
        )
        .await
        .unwrap();
        assert!(transport.last().1.message_timing, "server streaming");

        let _ = bidirectional_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Chat",
            CallOptions::new(),
            Prost,
        )
        .message_timing()
        .await
        .unwrap();
        assert!(transport.last().1.message_timing, "bidirectional streaming");

        let _ = bidirectional_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Chat",
            CallOptions::new(),
            Prost,
        )
        .await
        .unwrap();
        assert!(!transport.last().1.message_timing, "without the option");
    }

    /// Client-streaming and bidirectional calls always take priority changes, a server-streaming
    /// call only with the option, which other calls ignore, and a unary call never.
    #[tokio::test]
    async fn priority_updates_reach_the_transport_of_server_streams_only_with_the_option() {
        let transport = Recorder::default();
        let request = Echo {
            value: "hi".to_owned(),
        };
        let updates = CallOptions::new().with_priority_updates();
        assert!(updates.priority_updates());
        assert!(!CallOptions::new().priority_updates());

        let _: Echo = unary(
            &transport,
            "/test.Echo/Say",
            &request,
            updates.clone(),
            Prost,
        )
        .await
        .unwrap();
        assert!(transport.last().1.priority_changes.is_none(), "unary");

        let _ = server_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Watch",
            &request,
            CallOptions::new(),
            Prost,
        )
        .await
        .unwrap();
        assert!(
            transport.last().1.priority_changes.is_none(),
            "server streaming without the option"
        );

        let _ = server_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Watch",
            &request,
            CallOptions::new(),
            Prost,
        )
        .priority_updates()
        .await
        .unwrap();
        assert!(
            transport.last().1.priority_changes.is_some(),
            "server streaming with the option"
        );

        let _ = client_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Upload",
            CallOptions::new(),
            Prost,
        )
        .await
        .unwrap();
        assert!(
            transport.last().1.priority_changes.is_some(),
            "client streaming"
        );

        let _ = bidirectional_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Chat",
            CallOptions::new(),
            Prost,
        )
        .await
        .unwrap();
        assert!(
            transport.last().1.priority_changes.is_some(),
            "bidirectional streaming"
        );
    }

    #[tokio::test]
    async fn generated_message_types_reach_the_transport() {
        let transport = Recorder::default();
        let request = Echo {
            value: "hi".to_owned(),
        };
        let _: Echo = unary(
            &transport,
            "/test.Echo/Say",
            &request,
            CallOptions::new(),
            Prost,
        )
        .message_types("test.Echo", "test.Echo")
        .await
        .unwrap();
        assert_eq!(
            transport.last().1.message_types,
            Some(MessageTypes::new("test.Echo", "test.Echo"))
        );

        let _ = bidirectional_streaming::<_, Echo, Echo, _>(
            &transport,
            "/test.Echo/Chat",
            CallOptions::new(),
            Prost,
        )
        .message_types("test.Echo", "test.Echo")
        .default_delivery(MethodDelivery::UNRELIABLE)
        .await
        .unwrap();
        let (_, info) = transport.last();
        assert_eq!(info.delivery, MethodDelivery::UNRELIABLE);
        assert_eq!(
            info.message_types,
            Some(MessageTypes::new("test.Echo", "test.Echo"))
        );
    }
}
