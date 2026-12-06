//! The stats of the connection a call runs on, which handlers read from the call's context on
//! every serving path: native QUIC, `QMux` over TLS, HTTP/3, HTTP/2, `WebTransport` and `QMux`
//! over `WebSocket`; and those of a channel's current connection, over QUIC and `QMux`.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use crate::greeter;
use crate::support::{self, Serving, TestResult};
use crate::tcp_integration::{
    channel, http2_request, http2_sender, http3_exchange, http3_sender, unary_frame,
    websocket_session,
};
use bytes::Bytes;
use trevrpc::client::{ChannelConfig, QmuxTransport, StreamingRpcTransport, TransportPolicy};
use trevrpc::server::{
    ConnectionStats, RequestContext, Server, ServerOptions, WebTransportAdmission,
};
use trevrpc::{Status, TransportKind};
use web_transport_trait::{RecvStream as _, SendStream as _, Session as _};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// How big a reply the handler sends when asked to, so that the next call on the connection sees
/// the bytes sent grow, and how big a request the channel tests send.
const BIG_REPLY: u64 = 64 << 10;

/// The name that asks for a big reply.
const BIG: &str = "big";

/// Records the stats every call's handler reads.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<ConnectionStats>>>);

impl Recorder {
    /// Takes the stats recorded so far.
    fn take(&self) -> Vec<ConnectionStats> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

#[trevrpc::async_trait]
impl greeter::Greeter for Recorder {
    async fn say_hello(
        &self,
        context: RequestContext,
        request: greeter::HelloRequest,
    ) -> Result<greeter::HelloReply, Status> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(context.connection_stats());
        let message = if request.name == BIG {
            "x".repeat(usize::try_from(BIG_REPLY).unwrap_or(usize::MAX))
        } else {
            String::new()
        };
        Ok(greeter::HelloReply { message })
    }

    async fn lots_of_replies(
        &self,
        _context: RequestContext,
        _request: greeter::HelloRequest,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        Err(Status::unimplemented("unused"))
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

/// Spawns a server serving every transport, whose handler records the stats it reads.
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
    greeter::register_greeter(&mut server, recorder.clone());
    let server = support::serve(server, support::self_signed()?).await?;
    Ok((server, recorder))
}

/// Checks the stats of two calls over `transport` on one loopback connection, the first of which
/// sent a big reply: that they have the fields the transport reports, and that the second saw
/// the reply's bytes and packets go out.
fn ensure_stats(recorded: &[ConnectionStats], transport: TransportKind) -> TestResult {
    let [first, second] = recorded else {
        return Err(format!("recorded {} calls' stats, want 2", recorded.len()).into());
    };
    ensure_growth(first, second, transport)
}

/// Checks two snapshots of the stats of one loopback connection over `transport`, between which
/// [`BIG_REPLY`] bytes went out: that they have the fields the transport reports, and that the
/// bytes and packets sent grew.
fn ensure_growth(
    first: &ConnectionStats,
    second: &ConnectionStats,
    transport: TransportKind,
) -> TestResult {
    for stats in [first, second] {
        ensure_fields(stats, transport)?;
    }
    if let (Some(before), Some(after)) = (first.bytes_sent, second.bytes_sent) {
        ensure!(
            after.saturating_sub(before) >= BIG_REPLY,
            "bytes sent went from {before} to {after} across {BIG_REPLY} bytes"
        );
    }
    if let (Some(before), Some(after)) = (first.packets_sent, second.packets_sent) {
        ensure!(
            after > before,
            "packets sent went from {before} to {after} across {BIG_REPLY} bytes"
        );
    }
    Ok(())
}

/// Checks that `stats`, read on a loopback connection over `transport`, has the fields the
/// transport reports and no others.
fn ensure_fields(stats: &ConnectionStats, transport: TransportKind) -> TestResult {
    ensure_eq!(stats.transport, Some(transport));
    let known = !transport.is_tcp_fallback() || cfg!(target_os = "linux");
    ensure_eq!(stats.smoothed_rtt.is_some(), known);
    ensure_eq!(stats.min_rtt.is_some(), known);
    // Neither quinn nor TCP_INFO has a latest sample, and quinn has no variation either.
    ensure_eq!(stats.latest_rtt, None);
    ensure_eq!(
        stats.rtt_variation.is_some(),
        known && transport.is_tcp_fallback()
    );
    for (name, count) in [
        ("congestion window", stats.congestion_window),
        ("bytes sent", stats.bytes_sent),
        ("packets sent", stats.packets_sent),
    ] {
        ensure_eq!(count.is_some(), known, "{name}: {count:?}");
        ensure!(count != Some(0), "{name} is 0");
    }
    // Loopback loses nothing, but the counts are known.
    ensure_eq!(stats.bytes_lost.is_some(), known);
    ensure_eq!(stats.packets_lost.is_some(), known);
    Ok(())
}

/// Calls `SayHello` twice behind `transport`, the first time for a big reply.
async fn call_twice<T: StreamingRpcTransport>(transport: T) -> TestResult {
    let client = greeter::GreeterClient::new(transport);
    for name in [BIG, "small"] {
        within!(
            TEST_TIMEOUT,
            client.say_hello(&greeter::HelloRequest {
                name: name.to_owned()
            })
        )??;
    }
    Ok(())
}

#[tokio::test]
async fn native_quic_calls_read_the_stats_of_their_connection() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let channel = channel(
        &server,
        server.udp,
        ChannelConfig::new().with_transport_policy(TransportPolicy::QuicOnly),
    )
    .await?;
    call_twice(channel.clone()).await?;
    ensure_stats(&recorder.take(), TransportKind::Quic)?;
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn qmux_over_tls_calls_read_the_stats_of_their_connection() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let transport = within!(
        TEST_TIMEOUT,
        QmuxTransport::connect(
            server.tcp,
            "localhost",
            support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
        ),
    )??;
    call_twice(transport.clone()).await?;
    ensure_stats(&recorder.take(), TransportKind::Qmux)?;
    transport.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn webtransport_calls_read_the_stats_of_their_connection() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let (_client, session) = support::connect_webtransport(&server).await?;
    call_twice(support::WebTransportRpc::new(session.clone())).await?;
    ensure_stats(&recorder.take(), TransportKind::WebTransport)?;
    session.close(0, "done").await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn http3_calls_read_the_stats_of_their_connection() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let (_endpoint, mut sender) = http3_sender(&server, false).await?;
    for name in [BIG, "small"] {
        let request =
            http::Request::post(format!("https://localhost:{}/trevrpc", server.udp.port()))
                .header(http::header::CONTENT_TYPE, "application/trevrpc")
                .body(())?;
        let (response, _) =
            http3_exchange(&mut sender, request, Bytes::from(unary_frame(name)?)).await?;
        ensure_eq!(response.status(), http::StatusCode::OK);
    }
    ensure_stats(&recorder.take(), TransportKind::Http3)?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn http2_calls_read_the_stats_of_their_connection() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let sender = http2_sender(&server).await?;
    for name in [BIG, "small"] {
        let request =
            http::Request::post(format!("https://localhost:{}/trevrpc", server.tcp.port()))
                .header(http::header::CONTENT_TYPE, "application/trevrpc")
                .body(())?;
        let (status, _, _) =
            http2_request(&sender, request, Bytes::from(unary_frame(name)?)).await?;
        ensure_eq!(status, http::StatusCode::OK);
    }
    ensure_stats(&recorder.take(), TransportKind::Http2)?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn qmux_over_websocket_calls_read_the_stats_of_their_connection() -> TestResult {
    let (server, recorder) = spawn_server().await?;
    let session = websocket_session(&server, "https://app.example.test", "qmux-02.trevrpc-1")
        .await?
        .map_err(|status| format!("WebSocket upgrade refused with {status}"))?;
    for name in [BIG, "small"] {
        let (mut send, mut recv) = session.open_bi().await?;
        send.write_all(&unary_frame(name)?).await?;
        send.finish()?;
        within!(TEST_TIMEOUT, recv.read_all())??;
    }
    ensure_stats(&recorder.take(), TransportKind::WebSocket)?;
    session.close(0, "done");
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn channels_read_the_stats_of_their_connection() -> TestResult {
    let (server, _recorder) = spawn_server().await?;
    for (policy, transport) in [
        (TransportPolicy::QuicOnly, TransportKind::Quic),
        (TransportPolicy::TcpOnly, TransportKind::Qmux),
    ] {
        let channel = channel(
            &server,
            server.udp,
            ChannelConfig::new().with_transport_policy(policy),
        )
        .await?;
        let first = channel.connection_stats();
        // The server replies once it has the whole request, so the channel has sent it by the
        // time the call returns.
        let name = "x".repeat(usize::try_from(BIG_REPLY)?);
        within!(
            TEST_TIMEOUT,
            greeter::GreeterClient::new(channel.clone()).say_hello(&greeter::HelloRequest { name })
        )??;
        let second = channel.connection_stats();
        ensure_growth(&first, &second, transport)?;

        channel.close();
        ensure_eq!(channel.connection_stats(), ConnectionStats::default());
    }
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn qmux_transports_read_the_stats_of_their_connection() -> TestResult {
    let (server, _recorder) = spawn_server().await?;
    let transport = within!(
        TEST_TIMEOUT,
        QmuxTransport::connect(
            server.tcp,
            "localhost",
            support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
        ),
    )??;
    ensure_fields(&transport.connection_stats(), TransportKind::Qmux)?;
    transport.close();
    server.stop(TEST_TIMEOUT).await
}

#[test]
fn a_context_from_new_reports_only_its_transport() {
    let request = trevrpc::RpcRequest::new("/example.greeter.Greeter/SayHello");
    let context = RequestContext::new(&request, None);
    assert_eq!(context.connection_stats(), ConnectionStats::default());
    let stats = context
        .with_transport(TransportKind::Http2)
        .connection_stats();
    assert_eq!(stats.transport, Some(TransportKind::Http2));
    assert_eq!(stats.smoothed_rtt, None);
    assert_eq!(stats.bytes_sent, None);
}
