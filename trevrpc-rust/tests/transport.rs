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
use trevrpc::client::{ChannelConfig, QmuxTransport, TransportPolicy};
use trevrpc::server::{
    AuthorizationRequest, Authorizer, Interceptor, RequestContext, Server, ServerOptions,
    WebTransportAdmission,
};
use trevrpc::{Status, TransportKind};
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

/// Records the transport every part of the server sees, and replies with the handler's.
#[derive(Clone, Default)]
struct Recorder(Log);

impl Recorder {
    fn record(&self, seen: Seen, transport: Option<TransportKind>) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((seen, transport));
    }

    /// Takes what the server recorded for the calls so far.
    fn take(&self) -> Vec<(Seen, Option<TransportKind>)> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Checks that the authorizer, the interceptor and the handler of one call all saw
    /// `expected`.
    fn ensure_seen_by_every_part(&self, expected: TransportKind) -> TestResult {
        ensure_eq!(
            self.take(),
            [
                (Seen::Authorizer, Some(expected)),
                (Seen::Interceptor, Some(expected)),
                (Seen::Handler, Some(expected)),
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
    recorder.ensure_seen_by_every_part(expected)?;

    // A streaming call is authorized before its handler runs, which is another path.
    let mut replies = within!(
        TEST_TIMEOUT,
        client.lots_of_replies(&greeter::HelloRequest::default())
    )??;
    let reply =
        within!(TEST_TIMEOUT, replies.next())?.ok_or("the stream ended without a reply")??;
    ensure_eq!(reply.message, expected.as_str());
    recorder.ensure_seen_by_every_part(expected)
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
    session.close(0, b"done");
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
    recorder.ensure_seen_by_every_part(TransportKind::Http3)?;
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
    recorder.ensure_seen_by_every_part(TransportKind::Http2)?;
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
    recorder.ensure_seen_by_every_part(TransportKind::WebSocket)?;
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
