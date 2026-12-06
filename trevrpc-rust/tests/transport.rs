//! The transport a call arrived over, which handlers, interceptors and authorizers read from the
//! call's context on every serving path: native QUIC, `QMux` over TLS, HTTP/3, HTTP/2,
//! `WebTransport` and `QMux` over `WebSocket`.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use crate::greeter;
use crate::support::{self, Serving, TestResult};
use crate::tcp_integration::{
    channel, http2_request, http2_sender, http3_exchange, http3_sender, unary_frame,
    websocket_session,
};
use bytes::Bytes;
use futures_util::StreamExt;
use prost::Message;
use tokio::sync::Notify;
use trevrpc::client::{ChannelConfig, QmuxTransport, TransportPolicy};
use trevrpc::server::{
    AuthorizationRequest, Authorizer, Interceptor, Metrics, RequestContext, RpcFinished,
    RpcStarted, Server, ServerOptions, WebTransportAdmission,
};
use trevrpc::{Code, Status, TransportKind};
use web_transport_trait::{RecvStream as _, SendStream as _, Session as _};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Which part of the server saw a call's transport.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Seen {
    Authorizer,
    Interceptor,
    Handler,
}

type Log = Arc<Mutex<Vec<(Seen, Option<TransportKind>)>>>;

/// What the server's metrics heard of a call: whether it started or finished, with which code if
/// it finished, and the transport the event names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Event {
    Started(Option<TransportKind>),
    Finished(Code, Option<TransportKind>),
}

/// The events of the server's metrics, and a note that one arrived.
#[derive(Default)]
struct MetricEvents {
    events: Mutex<Vec<Event>>,
    arrived: Notify,
}

/// Records the transport every part of the server sees, and replies with the handler's.
#[derive(Clone, Default)]
struct Recorder {
    log: Log,
    metrics: Arc<MetricEvents>,
}

impl Metrics for Recorder {
    fn rpc_started(&self, event: &RpcStarted) {
        self.record_event(Event::Started(event.transport));
    }

    fn rpc_finished(&self, event: &RpcFinished) {
        self.record_event(Event::Finished(event.code, event.transport));
    }
}

impl Recorder {
    fn record_event(&self, event: Event) {
        self.metrics
            .events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
        self.metrics.arrived.notify_one();
    }

    /// Takes the first `count` events of the metrics, waiting for them: a call reports its end
    /// once its response is written, which can be after the client has read it.
    async fn take_events(&self, count: usize) -> TestResult<Vec<Event>> {
        within!(TEST_TIMEOUT, async {
            loop {
                {
                    let mut events = self
                        .metrics
                        .events
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    if events.len() >= count {
                        return events.drain(..count).collect::<Vec<_>>();
                    }
                }
                self.metrics.arrived.notified().await;
            }
        })
        .map_err(Into::into)
    }

    fn record(&self, seen: Seen, transport: Option<TransportKind>) {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((seen, transport));
    }

    /// Takes what the server recorded for the calls so far.
    fn take(&self) -> Vec<(Seen, Option<TransportKind>)> {
        std::mem::take(&mut *self.log.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Checks that the authorizer, the interceptor and the handler of one call all saw
    /// `expected`, and that the metrics heard it start and finish over `expected`.
    async fn ensure_seen_by_every_part(&self, expected: TransportKind) -> TestResult {
        ensure_eq!(
            self.take(),
            [
                (Seen::Authorizer, Some(expected)),
                (Seen::Interceptor, Some(expected)),
                (Seen::Handler, Some(expected)),
            ]
        );
        ensure_eq!(
            self.take_events(2).await?,
            [
                Event::Started(Some(expected)),
                Event::Finished(Code::Ok, Some(expected)),
            ]
        );
        Ok(())
    }
}

#[trevrpc::async_trait]
impl Authorizer for Recorder {
    async fn authorize(&self, request: &AuthorizationRequest<'_>) -> Result<(), Status> {
        self.record(Seen::Authorizer, request.transport);
        Ok(())
    }
}

#[trevrpc::async_trait]
impl Interceptor for Recorder {
    async fn intercept(
        &self,
        context: &mut RequestContext,
    ) -> Result<Option<trevrpc::server::Finish>, Status> {
        self.record(Seen::Interceptor, context.transport());
        Ok(None)
    }
}

/// The name of the transport a context reports, `none` for no transport.
fn name(transport: Option<TransportKind>) -> String {
    transport.map_or_else(|| "none".to_owned(), |transport| transport.to_string())
}

#[trevrpc::async_trait]
impl greeter::Greeter for Recorder {
    async fn say_hello(
        &self,
        context: RequestContext,
        _request: greeter::HelloRequest,
    ) -> Result<greeter::HelloReply, Status> {
        self.record(Seen::Handler, context.transport());
        Ok(greeter::HelloReply {
            message: name(context.transport()),
        })
    }

    async fn lots_of_replies(
        &self,
        context: RequestContext,
        _request: greeter::HelloRequest,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        self.record(Seen::Handler, context.transport());
        Ok(trevrpc::stream::from_iter([greeter::HelloReply {
            message: name(context.transport()),
        }]))
    }

    async fn lots_of_greetings(
        &self,
        _context: RequestContext,
        _requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<greeter::HelloReply, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn bidi_hello(
        &self,
        _context: RequestContext,
        _requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

/// Spawns a server serving every transport, whose authorizer, interceptor and handler record the
/// transport they see.
async fn spawn_server() -> TestResult<(Serving, Recorder)> {
    let recorder = Recorder::default();
    let mut server = Server::new();
    server.set_options(
        ServerOptions::new()
            .with_http_enabled(true)
            .with_webtransport_enabled(true)
            .with_webtransport_admission(Some(WebTransportAdmission::new(|_| true)))
            .with_graceful_shutdown_timeout(Some(Duration::from_millis(500))),
    );
    server.set_authorizer(recorder.clone());
    server.add_interceptor(recorder.clone());
    server.set_metrics(recorder.clone());
    greeter::register_greeter(&mut server, recorder.clone());
    let server = support::serve(server, support::self_signed()?).await?;
    Ok((server, recorder))
}

/// The reply of a unary `SayHello` whose response frames are `response`.
fn reply_message(response: &[u8]) -> TestResult<String> {
    use trevrpc::framing::frame_type;

    let frames = support::parse_frames(response)?;
    let message = frames
        .iter()
        .find(|frame| frame.frame_type == frame_type::MESSAGE)
        .ok_or_else(|| format!("no MESSAGE frame in {frames:?}"))?;
    Ok(greeter::HelloReply::decode(message.payload.as_slice())?.message)
}

/// Calls `SayHello` and `LotsOfReplies` of the greeter behind `transport`, and checks that the
/// handler, the interceptor and the authorizer of both calls saw `expected`.
async fn ensure_typed_client_calls_see<T: trevrpc::client::StreamingRpcTransport>(
    recorder: &Recorder,
    transport: T,
    expected: TransportKind,
) -> TestResult {
    let client = greeter::GreeterClient::new(transport);
    let reply = within!(
        TEST_TIMEOUT,
        client.say_hello(&greeter::HelloRequest::default())
    )??;
    ensure_eq!(reply.message, expected.as_str());
    recorder.ensure_seen_by_every_part(expected).await?;

    // A streaming call is authorized before its handler runs, which is another path.
    let mut replies = within!(
        TEST_TIMEOUT,
        client.lots_of_replies(&greeter::HelloRequest::default())
    )??;
    let reply =
        within!(TEST_TIMEOUT, replies.next())?.ok_or("the stream ended without a reply")??;
    ensure_eq!(reply.message, expected.as_str());
    recorder.ensure_seen_by_every_part(expected).await
}

#[tokio::test]
async fn native_quic_calls_see_quic() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let channel = channel(
        &server,
        server.udp,
        ChannelConfig::new().with_transport_policy(TransportPolicy::QuicOnly),
    )
    .await?;
    ensure_eq!(channel.transport(), Some(TransportKind::Quic));
    ensure!(!TransportKind::Quic.is_tcp_fallback());
    ensure_typed_client_calls_see(&recorder, channel.clone(), TransportKind::Quic).await?;
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn qmux_over_tls_calls_see_qmux() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let transport = within!(
        TEST_TIMEOUT,
        QmuxTransport::connect(
            server.tcp,
            "localhost",
            support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
        ),
    )??;
    ensure_typed_client_calls_see(&recorder, transport.clone(), TransportKind::Qmux).await?;
    transport.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn webtransport_calls_see_webtransport() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let (_client, session) = support::connect_webtransport(&server).await?;
    ensure_typed_client_calls_see(
        &recorder,
        support::WebTransportRpc::new(session.clone()),
        TransportKind::WebTransport,
    )
    .await?;
    session.close(0, "done").await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn http3_calls_see_http3() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let (_endpoint, mut sender) = http3_sender(&server, false).await?;
    let request = http::Request::post(format!("https://localhost:{}/trevrpc", server.udp.port()))
        .header(http::header::CONTENT_TYPE, "application/trevrpc")
        .body(())?;
    let (response, body) =
        http3_exchange(&mut sender, request, Bytes::from(unary_frame("http3")?)).await?;
    ensure_eq!(response.status(), http::StatusCode::OK);
    ensure_eq!(reply_message(&body)?, "http3");
    recorder
        .ensure_seen_by_every_part(TransportKind::Http3)
        .await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn http2_calls_see_http2() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let sender = http2_sender(&server).await?;
    let request = http::Request::post(format!("https://localhost:{}/trevrpc", server.tcp.port()))
        .header(http::header::CONTENT_TYPE, "application/trevrpc")
        .body(())?;
    let (status, _, body) =
        http2_request(&sender, request, Bytes::from(unary_frame("http2")?)).await?;
    ensure_eq!(status, http::StatusCode::OK);
    ensure_eq!(reply_message(&body)?, "http2");
    recorder
        .ensure_seen_by_every_part(TransportKind::Http2)
        .await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn qmux_over_websocket_calls_see_websocket() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let session = websocket_session(&server, "https://app.example.test", "qmux-02.trevrpc-1")
        .await?
        .map_err(|status| format!("WebSocket upgrade refused with {status}"))?;
    let (mut send, mut recv) = session.open_bi().await?;
    send.write_all(&unary_frame("websocket")?).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_all())??;
    ensure_eq!(reply_message(&response)?, "websocket");
    recorder
        .ensure_seen_by_every_part(TransportKind::WebSocket)
        .await?;
    session.close(0, "done");
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn a_tcp_only_channel_is_served_over_qmux() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let channel = channel(
        &server,
        server.udp,
        ChannelConfig::new().with_transport_policy(TransportPolicy::TcpOnly),
    )
    .await?;
    // The client's name for its transport is the server's for the call.
    ensure_eq!(channel.transport(), Some(TransportKind::Qmux));
    ensure!(TransportKind::Qmux.is_tcp_fallback());
    ensure_typed_client_calls_see(&recorder, channel.clone(), TransportKind::Qmux).await?;
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[test]
fn a_context_reports_no_transport_until_one_is_set() {
    let request = trevrpc::RpcRequest::new("/example.greeter.Greeter/SayHello");
    let context = RequestContext::new(&request, None);
    assert_eq!(context.transport(), None);
    for transport in [
        TransportKind::Quic,
        TransportKind::Qmux,
        TransportKind::Http3,
        TransportKind::Http2,
        TransportKind::WebTransport,
        TransportKind::WebSocket,
    ] {
        assert_eq!(
            context.clone().with_transport(transport).transport(),
            Some(transport)
        );
    }
}

/// Denies every call.
struct Deny;

#[trevrpc::async_trait]
impl Authorizer for Deny {
    async fn authorize(&self, _request: &AuthorizationRequest<'_>) -> Result<(), Status> {
        Err(Status::unauthenticated("no"))
    }
}

#[tokio::test]
async fn a_call_the_authorizer_denies_is_reported_with_its_transport() -> TestResult {
    let recorder = Recorder::default();
    let mut server = Server::new();
    server.set_authorizer(Deny);
    server.set_metrics(recorder.clone());
    greeter::register_greeter(&mut server, recorder.clone());
    let server = support::serve(server, support::self_signed()?).await?;
    let channel = channel(
        &server,
        server.udp,
        ChannelConfig::new().with_transport_policy(TransportPolicy::QuicOnly),
    )
    .await?;
    let client = greeter::GreeterClient::new(channel.clone());

    // A streaming call is authorized before it is dispatched, so the server reports it as a
    // rejected request, which has no handler or interceptor to give it a context.
    let rejected = within!(
        TEST_TIMEOUT,
        client.lots_of_replies(&greeter::HelloRequest::default())
    )?;
    let rejected = match rejected {
        Ok(mut replies) => within!(TEST_TIMEOUT, replies.next())?
            .ok_or("the stream ended without a status")?
            .err(),
        Err(error) => Some(error),
    };
    ensure_eq!(
        rejected.map(|error| error.into_status().code()),
        Some(Code::Unauthenticated)
    );
    ensure_eq!(
        recorder.take_events(2).await?,
        [
            Event::Started(Some(TransportKind::Quic)),
            Event::Finished(Code::Unauthenticated, Some(TransportKind::Quic)),
        ]
    );
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn a_call_that_did_not_arrive_over_a_transport_is_reported_without_one() -> TestResult {
    let recorder = Recorder::default();
    let mut server = Server::new();
    server.set_metrics(recorder.clone());
    greeter::register_greeter(&mut server, recorder.clone());

    let request = trevrpc::RpcRequest::new(support::greeter_path("SayHello"));
    let body = greeter::HelloRequest::default().encode_to_vec();
    server.handle_request(request, Bytes::from(body)).await?;
    ensure_eq!(
        recorder.take_events(2).await?,
        [Event::Started(None), Event::Finished(Code::Ok, None)]
    );
    Ok(())
}

/// A REQUEST frame whose protobuf is not valid, which the server cannot read a call from.
const MALFORMED_REQUEST: [u8; 4] = [0x01, 0x02, 0xff, 0xff];

impl Recorder {
    /// Checks that the metrics heard one call that failed before its request was read, over
    /// `expected`, and that no part of the server saw it.
    async fn ensure_unreadable_request_reported_over(&self, expected: TransportKind) -> TestResult {
        ensure_eq!(
            self.take_events(2).await?,
            [
                Event::Started(Some(expected)),
                Event::Finished(Code::InvalidArgument, Some(expected)),
            ]
        );
        ensure_eq!(self.take(), []);
        Ok(())
    }
}

#[tokio::test]
async fn an_unreadable_request_over_qmux_is_reported_with_its_transport() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let session = websocket_session(&server, "https://app.example.test", "qmux-02.trevrpc-1")
        .await?
        .map_err(|status| format!("WebSocket upgrade refused with {status}"))?;
    let (mut send, mut recv) = session.open_bi().await?;
    send.write_all(&MALFORMED_REQUEST).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_all())??;
    ensure!(!response.is_empty(), "the server sent no STATUS");
    recorder
        .ensure_unreadable_request_reported_over(TransportKind::WebSocket)
        .await?;
    session.close(0, "done");
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn an_unreadable_request_over_webtransport_is_reported_with_its_transport() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let (_client, session) = support::connect_webtransport(&server).await?;
    let (mut send, mut recv) = session.open_bi().await?;
    send.write_all(&MALFORMED_REQUEST).await?;
    send.finish().await?;
    let response = within!(TEST_TIMEOUT, recv.read_all())??;
    ensure!(!response.is_empty(), "the server sent no STATUS");
    recorder
        .ensure_unreadable_request_reported_over(TransportKind::WebTransport)
        .await?;
    session.close(0, "done").await?;
    server.stop(TEST_TIMEOUT).await
}
