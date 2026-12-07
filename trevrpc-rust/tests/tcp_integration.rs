//! The TCP listener: `QMux` over TLS, HTTP/2 and `QMux` over WebSocket, and the HTTP fallback it
//! shares with the HTTP/3 endpoint.

use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use crate::greeter;
use crate::support::{self, Serving, TestResult};
use bytes::Bytes;
use futures_util::StreamExt;
use prost::Message;
use quinn::rustls::pki_types::{CertificateDer, ServerName};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Barrier, mpsc};
use tokio::task::JoinHandle;
use trevrpc::client::{
    CallOptions, Channel, ChannelConfig, QmuxTransport, RpcTransport, StreamingRpcTransport,
    TransportKind, TransportPolicy,
};
use trevrpc::fallback::{FallbackBody, HttpFallback};
use trevrpc::server::{
    CancellationSource, RequestContext, Server, ServerOptions, WebTransportAdmission,
    WebTransportAdmissionRequest,
};
use trevrpc::tcp::TcpFallback;
use trevrpc::{Code, RpcKind, Status};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);
const ORIGIN: &str = "https://app.example.test";

struct Greeter;

fn response_headers() -> trevrpc::Metadata {
    trevrpc::Metadata::from([("x-header".to_owned(), b"h".to_vec())])
}

fn set_response_headers(context: &RequestContext) -> Result<(), Status> {
    for (key, value) in response_headers() {
        context.set_response_header(&key, value)?;
    }
    Ok(())
}

#[trevrpc::async_trait]
impl greeter::Greeter for Greeter {
    async fn say_hello(
        &self,
        context: RequestContext,
        request: greeter::HelloRequest,
    ) -> Result<greeter::HelloReply, Status> {
        set_response_headers(&context)?;
        Ok(greeter::HelloReply {
            message: format!("hello, {}", request.name),
        })
    }

    async fn lots_of_replies(
        &self,
        context: RequestContext,
        request: greeter::HelloRequest,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        set_response_headers(&context)?;
        Ok(trevrpc::stream::from_iter([
            greeter::HelloReply {
                message: format!("hello, {}", request.name),
            },
            greeter::HelloReply {
                message: format!("goodbye, {}", request.name),
            },
        ]))
    }

    async fn lots_of_greetings(
        &self,
        _context: RequestContext,
        mut requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<greeter::HelloReply, Status> {
        let mut names = Vec::new();
        while let Some(request) = requests.next().await {
            names.push(request?.name);
        }
        Ok(greeter::HelloReply {
            message: names.join(","),
        })
    }

    async fn bidi_hello(
        &self,
        _context: RequestContext,
        requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        Ok(Box::pin(requests.map(|request| {
            request.map(|request| greeter::HelloReply {
                message: format!("echo, {}", request.name),
            })
        })))
    }
}

fn admit_test_origin(request: &WebTransportAdmissionRequest<'_>) -> bool {
    request.origin == Some(ORIGIN)
}

async fn spawn_server(options: ServerOptions) -> TestResult<Serving> {
    spawn_server_with(options, |_| {}).await
}

/// Spawns a server with the greeter and whatever routes `configure` adds.
async fn spawn_server_with(
    options: ServerOptions,
    configure: impl FnOnce(&mut Server),
) -> TestResult<Serving> {
    spawn_server_with_tls(options, configure, support::self_signed()?, |tcp| tcp).await
}

/// Spawns a server like [`spawn_server_with`] that presents the TLS configuration of
/// `(cert, tls)`, which clients trust through `cert`, with its TCP fallback adjusted by
/// `configure_tcp`.
async fn spawn_server_with_tls(
    options: ServerOptions,
    configure: impl FnOnce(&mut Server),
    tls: (CertificateDer<'static>, quinn::rustls::ServerConfig),
    configure_tcp: impl FnOnce(TcpFallback) -> TcpFallback,
) -> TestResult<Serving> {
    let mut server = Server::new();
    server.set_options(options);
    greeter::register_greeter(&mut server, Greeter);
    configure(&mut server);
    support::serve_with(server, tls, Vec::new(), configure_tcp).await
}

fn test_options() -> ServerOptions {
    ServerOptions::new()
        .with_http_enabled(true)
        .with_webtransport_enabled(true)
        .with_webtransport_admission(Some(WebTransportAdmission::new(admit_test_origin)))
        .with_graceful_shutdown_timeout(Some(Duration::from_millis(500)))
}

async fn connect_tls(
    server: &Serving,
    alpn: &[u8],
) -> TestResult<tokio_rustls::client::TlsStream<TcpStream>> {
    connect_tls_at(server.tcp, &server.cert, alpn).await
}

async fn connect_tls_at(
    addr: SocketAddr,
    cert: &CertificateDer<'static>,
    alpn: &[u8],
) -> TestResult<tokio_rustls::client::TlsStream<TcpStream>> {
    connect_tls_with_sni(addr, cert, alpn, true).await
}

/// Connects like [`connect_tls_at`], sending the server name `localhost` in the handshake only
/// when `sni` is set; the certificate is verified for it either way.
async fn connect_tls_with_sni(
    addr: SocketAddr,
    cert: &CertificateDer<'static>,
    alpn: &[u8],
    sni: bool,
) -> TestResult<tokio_rustls::client::TlsStream<TcpStream>> {
    let stream = TcpStream::connect(addr).await?;
    let mut tls = support::client_tls(cert, &[alpn])?;
    tls.enable_sni = sni;
    let connector = tokio_rustls::TlsConnector::from(Arc::new(tls));
    Ok(connector
        .connect(ServerName::try_from("localhost")?, stream)
        .await?)
}

/// The request frames of a unary `SayHello` call: REQUEST, then its one MESSAGE.
pub(crate) fn unary_frame(name: &str) -> TestResult<Vec<u8>> {
    request_frames(
        greeter::greeter_paths::SAY_HELLO,
        trevrpc::RpcKind::Unary,
        name,
    )
}

/// The frames that start an RPC: REQUEST, then one MESSAGE carrying a `HelloRequest`.
fn request_frames(path: &str, kind: trevrpc::RpcKind, name: &str) -> TestResult<Vec<u8>> {
    let request = trevrpc::RpcRequest::new(path).with_kind(kind);
    let mut frames = trevrpc::framing::encode_protobuf_frame(
        trevrpc::framing::frame_type::REQUEST,
        &request,
        trevrpc::framing::DEFAULT_MAX_FRAME_SIZE,
    )?;
    frames.extend(trevrpc::framing::encode_message_frame(
        &greeter::HelloRequest {
            name: name.to_owned(),
        }
        .encode_to_vec(),
        trevrpc::framing::DEFAULT_MAX_FRAME_SIZE,
    )?);
    Ok(frames)
}

/// Decodes the response frames of a unary `SayHello` call: the headers, one MESSAGE, and an `OK`
/// STATUS.
fn decode_hello(response: &[u8]) -> TestResult<String> {
    use trevrpc::framing::frame_type;

    let frames = support::parse_frames(response)?;
    let [headers, message, status] = frames.as_slice() else {
        return Err(format!("expected HEADERS, MESSAGE and STATUS frames, got {frames:?}").into());
    };
    ensure_eq!(headers.frame_type, frame_type::HEADERS);
    let headers = trevrpc::framing::decode_payload::<trevrpc::RpcHeaders>(&headers.payload)?;
    ensure_eq!(headers.metadata, response_headers());
    ensure_eq!(message.frame_type, frame_type::MESSAGE);
    ensure_eq!(status.frame_type, frame_type::STATUS);
    let status = Status::from(trevrpc::framing::decode_payload::<trevrpc::RpcStatus>(
        &status.payload,
    )?);
    ensure_eq!(status.code(), trevrpc::Code::Ok, "{}", status.message());
    Ok(greeter::HelloReply::decode(message.payload.as_slice())?.message)
}

async fn exercise_greeter<T: StreamingRpcTransport>(
    client: &greeter::GreeterClient<T>,
) -> TestResult {
    let reply = client
        .say_hello(&greeter::HelloRequest {
            name: "unary".to_owned(),
        })
        .with_response()
        .await?;
    assert_eq!(reply.message().message, "hello, unary");
    assert_eq!(reply.headers(), &response_headers());

    let mut replies = client
        .lots_of_replies(&greeter::HelloRequest {
            name: "stream".to_owned(),
        })
        .await?;
    assert_eq!(replies.headers().await?, &response_headers());
    let mut messages = Vec::new();
    while let Some(reply) = replies.next().await {
        messages.push(reply?.message);
    }
    assert_eq!(messages, ["hello, stream", "goodbye, stream"]);

    let call = client
        .lots_of_greetings()
        .options(|_| CallOptions::default())
        .await?;
    for name in ["one", "two"] {
        call.send(greeter::HelloRequest {
            name: name.to_owned(),
        })
        .await?;
    }
    assert_eq!(call.close_and_recv().await?.message, "one,two");

    let mut call = client
        .bidi_hello()
        .options(|_| CallOptions::default())
        .await?;
    for name in ["left", "right"] {
        call.send(greeter::HelloRequest {
            name: name.to_owned(),
        })
        .await?;
    }
    call.close_send()?;
    let mut messages = Vec::new();
    while let Some(reply) = call.recv().await? {
        messages.push(reply.message);
    }
    assert_eq!(messages, ["echo, left", "echo, right"]);
    Ok(())
}

#[tokio::test]
async fn qmux_over_tls_round_trips_every_rpc_shape() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let transport = QmuxTransport::connect(
        server.tcp,
        "localhost",
        support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
    )
    .await?;
    let client = greeter::GreeterClient::new(transport.clone());
    within!(TEST_TIMEOUT, exercise_greeter(&client))??;

    // Large messages cross many records and flow-control updates.
    let large = "x".repeat(1 << 20);
    let reply = client
        .say_hello(&greeter::HelloRequest {
            name: large.clone(),
        })
        .await?;
    ensure_eq!(reply.message, format!("hello, {large}"));
    transport.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn shutdown_closes_qmux_connections() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let transport = QmuxTransport::connect(
        server.tcp,
        "localhost",
        support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
    )
    .await?;
    let client = greeter::GreeterClient::new(transport.clone());
    client
        .say_hello(&greeter::HelloRequest {
            name: "before".to_owned(),
        })
        .await?;
    server.stop(TEST_TIMEOUT).await?;
    within!(TEST_TIMEOUT, transport.closed())?;
    Ok(())
}

/// Connections that have not started an RPC end as soon as the server shuts down. They used to
/// hold the shutdown until their 10 s handshake timeout, longer than the interop runner waits.
#[tokio::test]
async fn shutdown_ends_connections_that_have_not_started() -> TestResult {
    use tokio::io::AsyncReadExt as _;

    // Only the waits before an RPC, never the drain timeout, can end this shutdown promptly.
    let server = spawn_server(test_options().with_graceful_shutdown_timeout(None)).await?;
    // Accepted in order, so the TLS connections below are not accepted before this one.
    let mut no_client_hello = TcpStream::connect(server.tcp).await?;
    let mut no_preface = connect_tls(&server, b"h2").await?;
    let mut no_qmux_handshake = connect_tls(&server, trevrpc::QMUX_ALPN).await?;
    let mut no_request = connect_tls(&server, b"http/1.1").await?;

    within!(Duration::from_secs(2), server.stop(TEST_TIMEOUT))??;
    let mut buffer = [0_u8; 64];
    // Closed, by a FIN or a reset.
    let _ = within!(TEST_TIMEOUT, no_client_hello.read(&mut buffer))?;
    within!(TEST_TIMEOUT, read_to_close(&mut no_preface))?;
    within!(TEST_TIMEOUT, read_to_close(&mut no_qmux_handshake))?;
    within!(TEST_TIMEOUT, read_to_close(&mut no_request))?;
    Ok(())
}

/// Reads whatever the server sends until it closes the connection, with or without
/// `close_notify`.
async fn read_to_close(stream: &mut tokio_rustls::client::TlsStream<TcpStream>) {
    use tokio::io::AsyncReadExt as _;

    let mut buffer = [0_u8; 1024];
    while matches!(stream.read(&mut buffer).await, Ok(read) if read > 0) {}
}

#[tokio::test]
async fn http2_serves_post_rpcs_and_advertises_http3() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let tls = connect_tls(&server, b"h2").await?;
    let (sender, connection) = h2::client::handshake(tls).await?;
    tokio::spawn(connection);
    let mut sender = sender.ready().await?;
    let request = http::Request::post(format!("https://localhost:{}/trevrpc", server.tcp.port()))
        .header(http::header::CONTENT_TYPE, "application/trevrpc")
        .body(())?;
    let (response, mut body) = sender.send_request(request, false)?;
    body.send_data(Bytes::from(unary_frame("h2")?), true)?;
    let response = within!(TEST_TIMEOUT, response)??;
    ensure_eq!(response.status(), http::StatusCode::OK);
    ensure_eq!(
        response.headers().get(http::header::ALT_SVC),
        Some(&http::HeaderValue::try_from(format!(
            "h3=\":{}\"; ma=86400",
            server.udp.port()
        ))?)
    );
    let mut body = response.into_body();
    let mut bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        let _ = body.flow_control().release_capacity(chunk.len());
        bytes.extend_from_slice(&chunk);
    }
    ensure_eq!(decode_hello(&bytes)?, "hello, h2");
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn http2_rejects_requests_that_are_not_trevrpc() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let tls = connect_tls(&server, b"h2").await?;
    let (sender, connection) = h2::client::handshake(tls).await?;
    tokio::spawn(connection);
    for (method, path, content_type, expected) in [
        (
            "POST",
            "/elsewhere",
            "application/trevrpc",
            http::StatusCode::NOT_FOUND,
        ),
        (
            "GET",
            "/trevrpc",
            "application/trevrpc",
            http::StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            "POST",
            "/trevrpc",
            "text/plain",
            http::StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
    ] {
        let mut sender = sender.clone().ready().await?;
        let request = http::Request::builder()
            .method(method)
            .uri(format!("https://localhost:{}{path}", server.tcp.port()))
            .header(http::header::CONTENT_TYPE, content_type)
            .body(())?;
        let (response, _) = sender.send_request(request, true)?;
        let response = within!(TEST_TIMEOUT, response)??;
        ensure_eq!(
            response.status(),
            expected,
            "{method} {path} {content_type}"
        );
    }
    server.stop(TEST_TIMEOUT).await
}

/// The `QMux` configuration of the tests' raw clients, with windows that fit any test response.
fn qmux_client_config() -> trevrpc::qmux::Config {
    trevrpc::qmux::Config {
        parameters: trevrpc::qmux::Parameters {
            initial_max_data: 16 << 20,
            initial_max_stream_data_bidi_local: 8 << 20,
            max_record_size: 64 * 1024,
            ..trevrpc::qmux::Parameters::default()
        },
        ..trevrpc::qmux::Config::default()
    }
}

pub(crate) async fn websocket_session(
    server: &Serving,
    origin: &str,
    subprotocol: &str,
) -> TestResult<std::result::Result<trevrpc::qmux::Session, http::StatusCode>> {
    websocket_session_at(server.tcp, &server.cert, origin, subprotocol).await
}

async fn websocket_session_at(
    addr: SocketAddr,
    cert: &CertificateDer<'static>,
    origin: &str,
    subprotocol: &str,
) -> TestResult<std::result::Result<trevrpc::qmux::Session, http::StatusCode>> {
    let tls = connect_tls_at(addr, cert, b"http/1.1").await?;
    let request = http::Request::get(format!("wss://localhost:{}/trevrpc", addr.port()))
        .header("Host", format!("localhost:{}", addr.port()))
        .header("Origin", origin)
        .header("Sec-WebSocket-Protocol", subprotocol)
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        )
        .header("Sec-WebSocket-Version", "13")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .body(())?;
    match tokio_tungstenite::client_async(request, tls).await {
        Ok((websocket, _)) => Ok(Ok(trevrpc::qmux::Session::over_websocket(
            websocket,
            trevrpc::qmux::Role::Client,
            qmux_client_config(),
        )
        .await?)),
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => Ok(Err(response.status())),
        Err(error) => Err(error.into()),
    }
}

#[tokio::test]
async fn qmux_over_websocket_serves_rpcs() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let session = websocket_session(&server, ORIGIN, "qmux-02.trevrpc-1")
        .await?
        .map_err(|status| format!("WebSocket upgrade refused with {status}"))?;
    let (mut send, mut recv) = session.open_stream().await?;
    send.write_all(&unary_frame("websocket")?).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_to_end(usize::MAX))??;
    ensure_eq!(decode_hello(&response)?, "hello, websocket");
    session.close(0, "done");
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn websocket_upgrades_require_admission_and_the_subprotocol() -> TestResult {
    let server = spawn_server(test_options()).await?;
    ensure_eq!(
        websocket_session(&server, "https://evil.example.test", "qmux-02.trevrpc-1")
            .await?
            .err(),
        Some(http::StatusCode::FORBIDDEN)
    );
    ensure_eq!(
        websocket_session(&server, ORIGIN, "chat").await?.err(),
        Some(http::StatusCode::BAD_REQUEST)
    );
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn same_origin_admission_admits_the_servers_own_pages() -> TestResult {
    let server = spawn_server(
        test_options()
            .with_webtransport_admission(Some(WebTransportAdmission::same_origin([ORIGIN])?)),
    )
    .await?;
    let own = format!("https://localhost:{}", server.tcp.port());
    for origin in [own.as_str(), ORIGIN] {
        let session = websocket_session(&server, origin, "qmux-02.trevrpc-1")
            .await?
            .map_err(|status| format!("WebSocket upgrade from {origin} refused with {status}"))?;
        session.close(0, "done");
    }
    ensure_eq!(
        websocket_session(&server, "https://evil.example.test", "qmux-02.trevrpc-1")
            .await?
            .err(),
        Some(http::StatusCode::FORBIDDEN)
    );
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn tcp_offers_only_enabled_protocols() -> TestResult {
    let server = spawn_server(ServerOptions::new()).await?;
    for alpn in [&b"h2"[..], b"http/1.1"] {
        ensure!(
            connect_tls(&server, alpn).await.is_err(),
            "{} negotiated with HTTP disabled",
            String::from_utf8_lossy(alpn)
        );
    }
    let transport = QmuxTransport::connect(
        server.tcp,
        "localhost",
        support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
    )
    .await?;
    let reply = greeter::GreeterClient::new(transport)
        .say_hello(&greeter::HelloRequest {
            name: "native".to_owned(),
        })
        .await?;
    ensure_eq!(reply.message, "hello, native");
    server.stop(TEST_TIMEOUT).await
}

const ACME_TLS_ALPN: &[u8] = b"acme-tls/1";

#[tokio::test]
async fn tcp_keeps_acme_tls_alpn_from_the_tls_config() -> TestResult {
    use tokio::io::AsyncReadExt as _;

    let (cert, mut tls) = support::self_signed()?;
    tls.alpn_protocols = vec![ACME_TLS_ALPN.to_vec()];
    let server =
        spawn_server_with_tls(ServerOptions::new(), |_| {}, (cert, tls), |tcp| tcp).await?;

    let mut stream = connect_tls(&server, ACME_TLS_ALPN).await?;
    ensure_eq!(stream.get_ref().1.alpn_protocol(), Some(ACME_TLS_ALPN));
    // The certificate authority only needs the handshake.
    let read = within!(TEST_TIMEOUT, stream.read(&mut [0; 1]))?;
    ensure!(
        matches!(read, Ok(0)),
        "read after the acme-tls/1 handshake: {read:?}, want EOF"
    );

    // Certificate authorities validate TLS-ALPN-01 over TCP only.
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(support::client_tls(
            &server.cert,
            &[ACME_TLS_ALPN],
        )?)?,
    )));
    let quic = within!(TEST_TIMEOUT, endpoint.connect(server.udp, "localhost")?)?;
    ensure!(quic.is_err(), "QUIC offered acme-tls/1");

    let transport = QmuxTransport::connect(
        server.tcp,
        "localhost",
        support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
    )
    .await?;
    let reply = greeter::GreeterClient::new(transport)
        .say_hello(&greeter::HelloRequest {
            name: "native".to_owned(),
        })
        .await?;
    ensure_eq!(reply.message, "hello, native");
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn tcp_offers_acme_tls_alpn_only_when_configured() -> TestResult {
    let server = spawn_server(test_options()).await?;
    ensure!(
        connect_tls(&server, ACME_TLS_ALPN).await.is_err(),
        "acme-tls/1 negotiated without it in the TLS configuration"
    );
    server.stop(TEST_TIMEOUT).await
}

pub(crate) async fn channel(
    server: &Serving,
    remote_addr: SocketAddr,
    config: ChannelConfig,
) -> TestResult<Channel> {
    let quic_tls = support::client_tls(&server.cert, &[trevrpc::ALPN])?;
    let config = config
        .with_tcp_fallback(support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?)
        .with_tcp_addr(server.tcp);
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(config.quic_config(quic_tls)?);
    Ok(within!(
        TEST_TIMEOUT,
        Channel::connect_with_config(endpoint, remote_addr, "localhost", config),
    )??)
}

#[tokio::test]
async fn channel_falls_back_to_qmux_when_udp_is_unreachable() -> TestResult {
    let server = spawn_server(test_options()).await?;
    // Nothing answers QUIC on this UDP port.
    let dead = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let channel = channel(
        &server,
        dead.local_addr()?,
        ChannelConfig::new().with_fallback_delay(Duration::from_millis(50)),
    )
    .await?;
    ensure_eq!(channel.transport(), Some(TransportKind::Qmux));
    within!(
        TEST_TIMEOUT,
        exercise_greeter(&greeter::GreeterClient::new(channel.clone())),
    )??;
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[cfg(feature = "dev-certificate")]
#[tokio::test]
async fn development_certificate_serves_every_transport_and_its_hashes() -> TestResult {
    use quinn::rustls::pki_types::pem::PemObject as _;

    let certificate = trevrpc::server::DevelopmentCertificate::new()?;
    let pem = certificate.pem()?;
    let current = CertificateDer::pem_slice_iter(pem.as_bytes())
        .next()
        .ok_or("no certificate in the PEM")??;
    let fallback = EchoFallback::default();
    let options = fallback_options(test_options(), &fallback)
        .with_development_certificate(Some(certificate.clone()));
    // Both listeners replace the resolver of the supplied TLS configuration with the one whose
    // hashes they serve.
    let (_, unrelated_tls) = support::self_signed()?;
    let server =
        spawn_server_with_tls(options, |_| {}, (current, unrelated_tls), |tcp| tcp).await?;

    let quic = channel(&server, server.udp, ChannelConfig::new()).await?;
    ensure_eq!(quic.transport(), Some(TransportKind::Quic));
    within!(
        TEST_TIMEOUT,
        exercise_greeter(&greeter::GreeterClient::new(quic.clone())),
    )??;
    quic.close();
    let qmux = channel(
        &server,
        server.udp,
        ChannelConfig::new().with_transport_policy(TransportPolicy::TcpOnly),
    )
    .await?;
    ensure_eq!(qmux.transport(), Some(TransportKind::Qmux));
    qmux.close();

    let [hash, next] = certificate.hashes()?;
    let hex = |hash: [u8; 32]| {
        hash.iter()
            .fold(String::new(), |hex, byte| format!("{hex}{byte:02x}"))
    };
    let expected = format!(
        r#"[{{"algorithm":"sha-256","value":"{}"}},{{"algorithm":"sha-256","value":"{}"}}]"#,
        hex(hash),
        hex(next),
    );
    let advertised = Some(format!("h3=\":{}\"; ma=86400", server.udp.port()));
    let sender = http2_sender(&server).await?;
    ensure_eq!(
        http1_request(&server, "GET", "/trevrpc/certificate-hashes", "").await?,
        (http::StatusCode::OK, advertised.clone(), expected.clone())
    );
    ensure_eq!(
        http2_fallback_request(&server, &sender, "GET", "/trevrpc/certificate-hashes", "").await?,
        (http::StatusCode::OK, advertised, expected.clone())
    );
    ensure_eq!(
        http3_request(&server, "GET", "/trevrpc/certificate-hashes", "").await?,
        (http::StatusCode::OK, None, expected)
    );

    // Other paths still reach the fallback, even the hashes path outside the `TrevRPC` path.
    ensure_eq!(
        http3_request(&server, "GET", "/certificate-hashes", "")
            .await?
            .2,
        "fallback HTTP/3.0 GET /certificate-hashes\n"
    );
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn certificate_hashes_path_answers_404_without_a_development_certificate() -> TestResult {
    let fallback = EchoFallback::default();
    let server = spawn_server(fallback_options(test_options(), &fallback)).await?;
    let sender = http2_sender(&server).await?;
    let path = "/trevrpc/certificate-hashes";
    let replies = [
        http1_request(&server, "GET", path, "").await?,
        http2_fallback_request(&server, &sender, "GET", path, "").await?,
        http3_request(&server, "GET", path, "").await?,
    ];
    for (status, _, body) in replies {
        ensure_eq!(status, http::StatusCode::NOT_FOUND);
        ensure!(
            !body.starts_with("fallback"),
            "the fallback answered: {body}"
        );
    }
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn channel_prefers_quic() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let channel = channel(&server, server.udp, ChannelConfig::new()).await?;
    ensure_eq!(channel.transport(), Some(TransportKind::Quic));
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn channel_can_use_tcp_only() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let channel = channel(
        &server,
        server.udp,
        ChannelConfig::new().with_transport_policy(TransportPolicy::TcpOnly),
    )
    .await?;
    ensure_eq!(channel.transport(), Some(TransportKind::Qmux));
    let reply = greeter::GreeterClient::new(channel.clone())
        .say_hello(&greeter::HelloRequest {
            name: "tcp".to_owned(),
        })
        .await?;
    ensure_eq!(reply.message, "hello, tcp");
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn channel_builder_connects_to_a_url() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let channel = within!(
        TEST_TIMEOUT,
        Channel::builder(&format!("https://{}", server.udp))?
            .server_name("localhost")
            .add_root_certificates([server.cert.clone()])
            .config(ChannelConfig::new().with_tcp_addr(server.tcp))
            .connect_timeout(TEST_TIMEOUT)
            .connect(),
    )??;
    ensure_eq!(channel.transport(), Some(TransportKind::Quic));
    ensure_eq!(channel.remote_addr(), server.udp);
    ensure!(channel.local_addr()?.is_ipv4());
    within!(
        TEST_TIMEOUT,
        exercise_greeter(&greeter::GreeterClient::new(channel.clone())),
    )??;
    channel.close();

    // The builder's TLS configuration also verifies the TCP fallback.
    let channel = within!(
        TEST_TIMEOUT,
        Channel::builder(&format!("https://{}", server.udp))?
            .server_name("localhost")
            .add_root_certificates([server.cert.clone()])
            .config(
                ChannelConfig::new()
                    .with_transport_policy(TransportPolicy::TcpOnly)
                    .with_tcp_addr(server.tcp),
            )
            .connect(),
    )??;
    ensure_eq!(channel.transport(), Some(TransportKind::Qmux));
    ensure_eq!(channel.remote_addr(), server.tcp);
    ensure!(channel.local_addr().is_err());
    let reply = greeter::GreeterClient::new(channel.clone())
        .say_hello(&greeter::HelloRequest {
            name: "url".to_owned(),
        })
        .await?;
    ensure_eq!(reply.message, "hello, url");
    channel.close();

    // The configuration's own TCP fallback still applies without the builder's.
    let channel = within!(
        TEST_TIMEOUT,
        Channel::builder(&format!("https://{}", server.udp))?
            .server_name("localhost")
            .add_root_certificates([server.cert.clone()])
            .tcp_fallback(false)
            .config(
                ChannelConfig::new()
                    .with_tcp_fallback(support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?)
                    .with_transport_policy(TransportPolicy::TcpOnly)
                    .with_tcp_addr(server.tcp),
            )
            .connect(),
    )??;
    ensure_eq!(channel.transport(), Some(TransportKind::Qmux));
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

/// `localhost` resolves to `::1` as well as `127.0.0.1`, where the server listens; whichever comes
/// first, the channel connects to the address that answers.
#[tokio::test]
async fn channel_builder_tries_every_address_of_a_host() -> TestResult {
    let server = spawn_server(test_options()).await?;
    let mut roots = quinn::rustls::RootCertStore::empty();
    roots.add(server.cert.clone())?;
    let channel = within!(
        TEST_TIMEOUT,
        Channel::builder(&format!("localhost:{}", server.udp.port()))?
            .roots(roots)
            .tcp_fallback(false)
            .connect(),
    )??;
    ensure_eq!(channel.transport(), Some(TransportKind::Quic));
    ensure_eq!(channel.remote_addr(), server.udp);
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn channel_builder_connect_timeout_bounds_connecting() -> TestResult {
    // Nothing answers QUIC on this UDP port.
    let dead = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let started = tokio::time::Instant::now();
    let result = Channel::builder(&format!("https://{}", dead.local_addr()?))?
        .tcp_fallback(false)
        .connect_timeout(Duration::from_millis(100))
        .connect()
        .await;
    let Err(error) = result else {
        return Err("connected to nothing".into());
    };
    ensure!(started.elapsed() < TEST_TIMEOUT);
    let status = error.into_status();
    ensure_eq!(status.code(), Code::Unavailable);
    ensure!(
        status.message().contains("timed out"),
        "{}",
        status.message()
    );
    Ok(())
}

// A `QMux` session can die while calls are in flight. Every call must then fail, and the server
// must cancel its handlers, without waiting for a deadline or an idle timeout.

/// How long an in-flight call has to notice that its session died. None of these calls has a
/// deadline, so a hang would otherwise last forever.
const PROMPT: Duration = Duration::from_secs(1);

const HANG_UNARY: &str = "/loss.Hang/Unary";
const HANG_SERVER_STREAM: &str = "/loss.Hang/ServerStream";
const HANG_BIDI: &str = "/loss.Hang/Bidi";
const IDLE_BIDI: &str = "/loss.Hang/IdleBidi";
const BARRIER: &str = "/loss.Hang/Barrier";
const HANGING_ROUTES: usize = 4;

/// What the server's hanging handlers report.
struct HandlerEvents {
    started: mpsc::UnboundedReceiver<&'static str>,
    cancelled: mpsc::UnboundedReceiver<(&'static str, CancellationSource)>,
}

impl HandlerEvents {
    async fn all_started(&mut self) -> TestResult {
        for _ in 0..HANGING_ROUTES {
            within!(TEST_TIMEOUT, self.started.recv())?
                .ok_or("server dropped its handler events")?;
        }
        Ok(())
    }

    /// Waits for every hanging handler to see its call cancelled because the connection was lost.
    async fn all_connection_lost(&mut self) -> TestResult {
        let mut names = Vec::new();
        for _ in 0..HANGING_ROUTES {
            let (name, source) = tokio::time::timeout(PROMPT, self.cancelled.recv())
                .await
                .map_err(|_| format!("handlers cancelled so far: {names:?}"))?
                .ok_or("server dropped its handler events")?;
            ensure_eq!(source, CancellationSource::ConnectionLost, "{name}");
            names.push(name);
        }
        Ok(())
    }
}

/// Registers handlers that wait until their call is cancelled, a `BARRIER` route that completes
/// once `HANGING_ROUTES` calls are in it at once, and returns what the hanging handlers report.
fn register_hanging_routes(server: &mut Server) -> HandlerEvents {
    let (started_tx, started) = mpsc::unbounded_channel();
    let (cancelled_tx, cancelled) = mpsc::unbounded_channel();

    // The server stops polling a handler once its call is cancelled, so a task reports that.
    let watch = move |name: &'static str, context: RequestContext| {
        let _ = started_tx.send(name);
        let cancelled_tx = cancelled_tx.clone();
        tokio::spawn(async move {
            let source = context.cancelled_signal().await;
            let _ = cancelled_tx.send((name, source));
        });
    };

    let hang = watch.clone();
    server.route_with_context(HANG_UNARY, move |context, _body| {
        hang(HANG_UNARY, context);
        std::future::pending()
    });
    for (path, kind) in [
        (HANG_SERVER_STREAM, RpcKind::ServerStreaming),
        (HANG_BIDI, RpcKind::BidirectionalStreaming),
    ] {
        let hang = watch.clone();
        server.route_streaming_with_context(path, kind, move |context, _body, _requests| {
            hang(path, context);
            std::future::pending()
        });
    }
    // This one has responded already: the server is writing its response, which never has more.
    let idle = watch;
    server.route_streaming_with_context(
        IDLE_BIDI,
        RpcKind::BidirectionalStreaming,
        move |context, _body, _requests| {
            idle(IDLE_BIDI, context);
            let silence: trevrpc::BoxStream<Vec<u8>> = Box::pin(futures_util::stream::pending());
            std::future::ready(Ok(silence))
        },
    );

    let barrier = Arc::new(Barrier::new(HANGING_ROUTES));
    server.route(BARRIER, move |_body| {
        let barrier = barrier.clone();
        async move {
            barrier.wait().await;
            Ok(Vec::new())
        }
    });

    HandlerEvents { started, cancelled }
}

/// A TCP relay for one connection that can be cut abruptly, like a network failure.
struct Relay {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl Relay {
    async fn to(target: SocketAddr) -> TestResult<Self> {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let Ok((mut client, _)) = listener.accept().await else {
                return;
            };
            let Ok(mut server) = TcpStream::connect(target).await else {
                return;
            };
            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
        });
        Ok(Self { addr, task })
    }

    /// Drops both TCP connections.
    async fn cut(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

fn hanging_options() -> ServerOptions {
    // Few enough request slots that a pinned one is noticed.
    test_options().with_max_concurrent_requests(Some(HANGING_ROUTES))
}

/// Asserts that a call without a deadline failed within `PROMPT` as `Unavailable`.
async fn ensure_unavailable(name: &str, call: JoinHandle<trevrpc::Result<()>>) -> TestResult {
    let result = tokio::time::timeout(PROMPT, call)
        .await
        .map_err(|_| format!("{name} is still waiting {PROMPT:?} after the session died"))??;
    let error = result.err().ok_or_else(|| format!("{name} succeeded"))?;
    let status = error.into_status();
    ensure_eq!(
        status.code(),
        Code::Unavailable,
        "{name}: {}",
        status.message()
    );
    Ok(())
}

/// Checks that the server released the request slots of the lost calls: the barrier route only
/// completes when `HANGING_ROUTES` calls are in it at once.
async fn ensure_request_slots_released(server: &Serving) -> TestResult {
    let transport = Arc::new(
        QmuxTransport::connect(
            server.tcp,
            "localhost",
            support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
        )
        .await?,
    );
    let calls = (0..HANGING_ROUTES).map(|_| {
        let transport = transport.clone();
        tokio::spawn(async move {
            transport
                .call(trevrpc::RpcRequest::new(BARRIER), Vec::new())
                .await
                .map(drop)
        })
    });
    let results = tokio::time::timeout(PROMPT, futures_util::future::join_all(calls))
        .await
        .map_err(|_| "the server still holds the request slots of the lost calls")?;
    for result in results {
        result??;
    }
    transport.close();
    Ok(())
}

#[tokio::test]
async fn qmux_calls_fail_promptly_when_the_session_dies() -> TestResult {
    let mut events = None;
    let server = spawn_server_with(hanging_options(), |server| {
        events = Some(register_hanging_routes(server));
    })
    .await?;
    let mut events = events.ok_or("routes were not registered")?;
    let relay = Relay::to(server.tcp).await?;
    let transport = QmuxTransport::connect(
        relay.addr,
        "localhost",
        support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
    )
    .await?;

    let hello = greeter::HelloRequest {
        name: "hang".to_owned(),
    };
    let unary = tokio::spawn({
        let (transport, hello) = (transport.clone(), hello.clone());
        async move {
            trevrpc::client::unary::<_, _, greeter::HelloReply, _>(
                &transport,
                HANG_UNARY,
                &hello,
                CallOptions::default(),
                trevrpc::codec::Prost,
            )
            .await
            .map(drop)
        }
    });
    let server_stream = tokio::spawn({
        let (transport, hello) = (transport.clone(), hello.clone());
        async move {
            let mut replies = trevrpc::client::server_streaming::<_, _, greeter::HelloReply, _>(
                &transport,
                HANG_SERVER_STREAM,
                &hello,
                CallOptions::default(),
                trevrpc::codec::Prost,
            )
            .await?;
            match replies.next().await {
                Some(Err(error)) => Err(error),
                _ => Ok(()),
            }
        }
    });
    let bidi = |path: &'static str| {
        let transport = transport.clone();
        tokio::spawn(async move {
            let mut call = trevrpc::client::bidirectional_streaming::<
                _,
                greeter::HelloRequest,
                greeter::HelloReply,
                _,
            >(
                &transport,
                path,
                CallOptions::default(),
                trevrpc::codec::Prost,
            )
            .await?;
            call.recv().await.map(drop)
        })
    };
    let bidi_calls = [("bidi", bidi(HANG_BIDI)), ("idle bidi", bidi(IDLE_BIDI))];
    events.all_started().await?;

    relay.cut().await;

    ensure_unavailable("unary", unary).await?;
    ensure_unavailable("server-streaming read", server_stream).await?;
    for (name, call) in bidi_calls {
        ensure_unavailable(name, call).await?;
    }
    // The dead session also refuses new calls rather than waiting.
    let new_call = tokio::time::timeout(
        PROMPT,
        transport.call(trevrpc::RpcRequest::new(HANG_UNARY), Vec::new()),
    )
    .await
    .map_err(|_| "a call on the dead session is still waiting")?;
    ensure_eq!(
        new_call.err().map(|error| error.into_status().code()),
        Some(Code::Unavailable)
    );
    // The handlers see the loss too, since the cut ended the server's session as well.
    events.all_connection_lost().await?;
    ensure_request_slots_released(&server).await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn qmux_over_websocket_handlers_are_cancelled_when_the_client_connection_dies() -> TestResult
{
    let mut events = None;
    let server = spawn_server_with(hanging_options(), |server| {
        events = Some(register_hanging_routes(server));
    })
    .await?;
    let mut events = events.ok_or("routes were not registered")?;
    let relay = Relay::to(server.tcp).await?;
    let session = websocket_session_at(relay.addr, &server.cert, ORIGIN, "qmux-02.trevrpc-1")
        .await?
        .map_err(|status| format!("WebSocket upgrade refused with {status}"))?;

    // Each stream is left open for the client's request, as a real client's would be.
    let mut streams = Vec::new();
    for (path, kind) in [
        (HANG_UNARY, RpcKind::Unary),
        (HANG_SERVER_STREAM, RpcKind::ServerStreaming),
        (HANG_BIDI, RpcKind::BidirectionalStreaming),
        (IDLE_BIDI, RpcKind::BidirectionalStreaming),
    ] {
        let (mut send, recv) = session.open_stream().await?;
        send.write_all(&request_frames(path, kind, "hang")?).await?;
        if kind != RpcKind::BidirectionalStreaming {
            send.finish()?;
        }
        streams.push((send, recv));
    }
    events.all_started().await?;

    relay.cut().await;

    events.all_connection_lost().await?;
    ensure_request_slots_released(&server).await?;
    drop(streams);
    server.stop(TEST_TIMEOUT).await
}

/// Answers with the request's HTTP version, method and path, then the request body. A request to
/// `/hold` first signals `held` and waits for `release`.
#[derive(Clone, Default)]
struct EchoFallback {
    held: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

type EchoFallbackFuture = std::pin::Pin<
    Box<
        dyn Future<
                Output = Result<
                    http::Response<http_body_util::Full<Bytes>>,
                    std::convert::Infallible,
                >,
            > + Send,
    >,
>;

impl tower_service::Service<http::Request<FallbackBody>> for EchoFallback {
    type Response = http::Response<http_body_util::Full<Bytes>>;
    type Error = std::convert::Infallible;
    type Future = EchoFallbackFuture;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<FallbackBody>) -> Self::Future {
        let this = self.clone();
        Box::pin(async move {
            use http_body_util::BodyExt as _;
            if request.uri().path() == "/hold" {
                this.held.notify_one();
                this.release.notified().await;
            }
            let mut reply = format!(
                "fallback {:?} {} {}\n",
                request.version(),
                request.method(),
                request.uri().path()
            )
            .into_bytes();
            if let Ok(body) = request.into_body().collect().await {
                reply.extend_from_slice(&body.to_bytes());
            }
            Ok(http::Response::new(http_body_util::Full::new(Bytes::from(
                reply,
            ))))
        })
    }
}

fn fallback_options(options: ServerOptions, fallback: &EchoFallback) -> ServerOptions {
    options.with_http_fallback(Some(HttpFallback::new(fallback.clone())))
}

/// A response's status, its `Alt-Svc` header and its body.
type FallbackReply = (http::StatusCode, Option<String>, String);

fn alt_svc(headers: &http::HeaderMap) -> Option<String> {
    headers
        .get(http::header::ALT_SVC)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

/// Sends one HTTP/1.1 request on its own connection.
async fn http1_request(
    server: &Serving,
    method: &str,
    path: &str,
    body: &str,
) -> TestResult<FallbackReply> {
    let tls = connect_tls(server, b"http/1.1").await?;
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    http1_exchange(tls, &request).await
}

/// Sends `request`, a whole HTTP/1.1 request that asks to close the connection, on `tls`.
async fn http1_exchange(
    mut tls: tokio_rustls::client::TlsStream<TcpStream>,
    request: &str,
) -> TestResult<FallbackReply> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    tls.write_all(request.as_bytes()).await?;
    let mut response = Vec::new();
    // hyper closes a connection whose upgrade it refused without a TLS close_notify. Such a
    // response counts only when its body is as long as its Content-Length says.
    let truncated = match within!(TEST_TIMEOUT, tls.read_to_end(&mut response))? {
        Ok(_) => false,
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => true,
        Err(error) => return Err(error.into()),
    };
    let response = String::from_utf8(response)?;
    let (head, body) = response
        .split_once("\r\n\r\n")
        .ok_or("HTTP/1.1 response has no head")?;
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .ok_or("HTTP/1.1 response has no status line")?;
    let headers: Vec<(&str, &str)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name, value.trim()))
        .collect();
    let header = |wanted: &str| {
        headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map(|(_, value)| *value)
    };
    if truncated {
        let length = header("content-length")
            .ok_or("HTTP/1.1 response without close_notify has no Content-Length")?;
        ensure_eq!(
            body.len(),
            length.parse::<usize>()?,
            "HTTP/1.1 response without close_notify is cut short"
        );
    }
    let alt_svc = header("alt-svc").map(str::to_owned);
    Ok((
        http::StatusCode::from_bytes(status.as_bytes())?,
        alt_svc,
        body.to_owned(),
    ))
}

pub(crate) async fn http2_sender(server: &Serving) -> TestResult<h2::client::SendRequest<Bytes>> {
    http2_sender_with_sni(server, true).await
}

async fn http2_sender_with_sni(
    server: &Serving,
    sni: bool,
) -> TestResult<h2::client::SendRequest<Bytes>> {
    let tls = connect_tls_with_sni(server.tcp, &server.cert, b"h2", sni).await?;
    let (sender, connection) = h2::client::handshake(tls).await?;
    tokio::spawn(connection);
    Ok(sender)
}

pub(crate) async fn http2_request(
    sender: &h2::client::SendRequest<Bytes>,
    request: http::Request<()>,
    body: Bytes,
) -> TestResult<(http::StatusCode, Option<String>, Vec<u8>)> {
    let mut sender = sender.clone().ready().await?;
    let (response, mut send) = sender.send_request(request, body.is_empty())?;
    if !body.is_empty() {
        send.send_data(body, true)?;
    }
    let response = within!(TEST_TIMEOUT, response)??;
    let status = response.status();
    let alt_svc = alt_svc(response.headers());
    let mut body = response.into_body();
    let mut bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        let _ = body.flow_control().release_capacity(chunk.len());
        bytes.extend_from_slice(&chunk);
    }
    Ok((status, alt_svc, bytes))
}

async fn http2_fallback_request(
    server: &Serving,
    sender: &h2::client::SendRequest<Bytes>,
    method: &str,
    path: &str,
    body: &str,
) -> TestResult<FallbackReply> {
    let request = http::Request::builder()
        .method(method)
        .uri(format!("https://localhost:{}{path}", server.tcp.port()))
        .body(())?;
    let (status, alt_svc, body) =
        http2_request(sender, request, Bytes::from(body.to_owned())).await?;
    Ok((status, alt_svc, String::from_utf8(body)?))
}

pub(crate) type Http3Sender = h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>;

/// Opens an HTTP/3 connection to the server, able to carry a WebTransport session when
/// `webtransport` is set. The endpoint must outlive the connection.
pub(crate) async fn http3_sender(
    server: &Serving,
    webtransport: bool,
) -> TestResult<(quinn::Endpoint, Http3Sender)> {
    http3_sender_with_sni(server, webtransport, true).await
}

/// Opens an HTTP/3 connection like [`http3_sender`], sending the server name `localhost` only
/// when `sni` is set.
async fn http3_sender_with_sni(
    server: &Serving,
    webtransport: bool,
    sni: bool,
) -> TestResult<(quinn::Endpoint, Http3Sender)> {
    let mut tls = support::client_tls(&server.cert, &[trevrpc::HTTP3_ALPN])?;
    tls.enable_sni = sni;
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls)?,
    )));
    let connection = endpoint.connect(server.udp, "localhost")?.await?;
    let mut builder = h3::client::builder();
    if webtransport {
        builder
            .enable_extended_connect(true)
            .enable_datagram(true)
            .enable_webtransport(true);
    }
    let (mut driver, sender) = builder.build(h3_quinn::Connection::new(connection)).await?;
    tokio::spawn(async move {
        let _ = driver.wait_idle().await;
    });
    Ok((endpoint, sender))
}

/// Sends `request` with `body` and reads the whole response.
pub(crate) async fn http3_exchange(
    sender: &mut Http3Sender,
    request: http::Request<()>,
    body: Bytes,
) -> TestResult<(http::Response<()>, Vec<u8>)> {
    use bytes::Buf as _;

    let mut stream = sender.send_request(request).await?;
    if !body.is_empty() {
        stream.send_data(body).await?;
    }
    stream.finish().await?;
    let response = within!(TEST_TIMEOUT, stream.recv_response())??;
    let mut bytes = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await? {
        bytes.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    Ok((response, bytes))
}

/// Sends one HTTP/3 request on its own connection.
async fn http3_request(
    server: &Serving,
    method: &str,
    path: &str,
    body: &str,
) -> TestResult<FallbackReply> {
    let (_endpoint, mut sender) = http3_sender(server, false).await?;
    let request = http::Request::builder()
        .method(method)
        .uri(format!("https://localhost:{}{path}", server.udp.port()))
        .body(())?;
    let (response, body) =
        http3_exchange(&mut sender, request, Bytes::from(body.to_owned())).await?;
    Ok((
        response.status(),
        alt_svc(response.headers()),
        String::from_utf8(body)?,
    ))
}

#[tokio::test]
async fn http_fallback_serves_every_http_version_alongside_rpcs() -> TestResult {
    let fallback = EchoFallback::default();
    let server = spawn_server(fallback_options(test_options(), &fallback)).await?;
    let advertised = Some(format!("h3=\":{}\"; ma=86400", server.udp.port()));
    let sender = http2_sender(&server).await?;

    ensure_eq!(
        http1_request(&server, "GET", "/app/index.html", "").await?,
        (
            http::StatusCode::OK,
            advertised.clone(),
            "fallback HTTP/1.1 GET /app/index.html\n".to_owned()
        )
    );
    ensure_eq!(
        http2_fallback_request(&server, &sender, "POST", "/app/upload", "h2 body").await?,
        (
            http::StatusCode::OK,
            advertised.clone(),
            "fallback HTTP/2.0 POST /app/upload\nh2 body".to_owned()
        )
    );
    ensure_eq!(
        http3_request(&server, "POST", "/app/upload", "h3 body").await?,
        (
            http::StatusCode::OK,
            None,
            "fallback HTTP/3.0 POST /app/upload\nh3 body".to_owned()
        )
    );

    // The `TrevRPC` path stays `TrevRPC`'s, on every HTTP version.
    ensure_eq!(
        http1_request(&server, "GET", "/trevrpc", "").await?.0,
        http::StatusCode::HTTP_VERSION_NOT_SUPPORTED
    );
    ensure_eq!(
        http2_fallback_request(&server, &sender, "GET", "/trevrpc", "")
            .await?
            .0,
        http::StatusCode::METHOD_NOT_ALLOWED
    );
    ensure_eq!(
        http3_request(&server, "GET", "/trevrpc", "").await?.0,
        http::StatusCode::METHOD_NOT_ALLOWED
    );

    let rpc = http::Request::post(format!("https://localhost:{}/trevrpc", server.tcp.port()))
        .header(http::header::CONTENT_TYPE, "application/trevrpc")
        .body(())?;
    let (status, _, reply) = http2_request(&sender, rpc, Bytes::from(unary_frame("h2")?)).await?;
    ensure_eq!(status, http::StatusCode::OK);
    ensure_eq!(decode_hello(&reply)?, "hello, h2");
    server.stop(TEST_TIMEOUT).await
}

/// Behind a proxy that exposes the endpoint on another port, `Alt-Svc` advertises that port.
#[tokio::test]
async fn http2_responses_advertise_alt_svc_port() -> TestResult {
    let fallback = EchoFallback::default();
    let server = spawn_server_with_tls(
        fallback_options(test_options(), &fallback),
        |_| {},
        support::self_signed()?,
        |tcp| tcp.with_alt_svc_port(NonZeroU16::new(443)),
    )
    .await?;
    let advertised = Some("h3=\":443\"; ma=86400".to_owned());
    let sender = http2_sender(&server).await?;

    let rpc = http::Request::post(format!("https://localhost:{}/trevrpc", server.tcp.port()))
        .header(http::header::CONTENT_TYPE, "application/trevrpc")
        .body(())?;
    let (status, alt_svc, _) = http2_request(&sender, rpc, Bytes::from(unary_frame("h2")?)).await?;
    ensure_eq!(
        (status, alt_svc),
        (http::StatusCode::OK, advertised.clone())
    );
    ensure_eq!(
        http2_fallback_request(&server, &sender, "GET", "/app", "")
            .await?
            .1,
        advertised.clone()
    );
    ensure_eq!(
        http1_request(&server, "GET", "/app", "").await?.1,
        advertised
    );
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn http_fallback_alone_serves_every_http_version() -> TestResult {
    let fallback = EchoFallback::default();
    let server = spawn_server(fallback_options(ServerOptions::new(), &fallback)).await?;
    // `TrevRPC` claims no HTTP path, so even its default path is the fallback's.
    let expected = |version| format!("fallback {version} GET /trevrpc\n");
    ensure_eq!(
        http1_request(&server, "GET", "/trevrpc", "").await?.2,
        expected("HTTP/1.1")
    );
    let sender = http2_sender(&server).await?;
    ensure_eq!(
        http2_fallback_request(&server, &sender, "GET", "/trevrpc", "")
            .await?
            .2,
        expected("HTTP/2.0")
    );
    ensure_eq!(
        http3_request(&server, "GET", "/trevrpc", "").await?.2,
        expected("HTTP/3.0")
    );
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn http_fallback_requests_hold_a_stream_slot() -> TestResult {
    let fallback = EchoFallback::default();
    let options = test_options().with_max_concurrent_streams_per_connection(Some(1));
    let server = spawn_server(fallback_options(options, &fallback)).await?;
    let sender = http2_sender(&server).await?;

    let held = {
        let sender = sender.clone();
        let port = server.tcp.port();
        tokio::spawn(async move {
            let request = http::Request::get(format!("https://localhost:{port}/hold")).body(())?;
            http2_request(&sender, request, Bytes::new()).await
        })
    };
    within!(TEST_TIMEOUT, fallback.held.notified())?;
    ensure_eq!(
        http2_fallback_request(&server, &sender, "GET", "/other", "")
            .await?
            .0,
        http::StatusCode::SERVICE_UNAVAILABLE
    );

    fallback.release.notify_one();
    let (status, _, _) = within!(TEST_TIMEOUT, held)???;
    ensure_eq!(status, http::StatusCode::OK);
    // The held request released its slot when its response ended.
    ensure_eq!(
        http2_fallback_request(&server, &sender, "GET", "/other", "")
            .await?
            .0,
        http::StatusCode::OK
    );
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn http3_serves_requests_alongside_a_webtransport_session() -> TestResult {
    let fallback = EchoFallback::default();
    let server = spawn_server(fallback_options(test_options(), &fallback)).await?;
    let (_endpoint, mut sender) = http3_sender(&server, true).await?;
    let port = server.udp.port();
    let connect = || {
        http::Request::builder()
            .method(http::Method::CONNECT)
            .uri(format!("https://localhost:{port}/trevrpc"))
            .header(http::header::ORIGIN, ORIGIN)
            .extension(h3::ext::Protocol::WEB_TRANSPORT)
            .body(())
    };
    let mut session = sender.send_request(connect()?).await?;
    let response = within!(TEST_TIMEOUT, session.recv_response())??;
    ensure_eq!(response.status(), http::StatusCode::OK);

    // While the session runs, the connection still serves the fallback and HTTP RPCs.
    let get = http::Request::get(format!("https://localhost:{port}/app/index.html")).body(())?;
    let (response, body) = http3_exchange(&mut sender, get, Bytes::new()).await?;
    ensure_eq!(response.status(), http::StatusCode::OK);
    ensure_eq!(
        String::from_utf8(body)?,
        "fallback HTTP/3.0 GET /app/index.html\n"
    );
    let rpc = http::Request::post(format!("https://localhost:{port}/trevrpc"))
        .header(http::header::CONTENT_TYPE, "application/trevrpc")
        .body(())?;
    let (response, reply) =
        http3_exchange(&mut sender, rpc, Bytes::from(unary_frame("h3")?)).await?;
    ensure_eq!(response.status(), http::StatusCode::OK);
    ensure_eq!(decode_hello(&reply)?, "hello, h3");

    // A connection carries one session, so another CONNECT is reset.
    let mut second = sender.send_request(connect()?).await?;
    match within!(TEST_TIMEOUT, second.recv_response())? {
        Ok(response) => {
            return Err(format!("a second session was answered {}", response.status()).into());
        }
        Err(error) => ensure!(
            matches!(
                &error,
                h3::error::StreamError::RemoteTerminate { code, .. }
                    if *code == h3::error::Code::H3_REQUEST_REJECTED
            ),
            "a second session failed with {error}"
        ),
    }
    drop(session);
    server.stop(TEST_TIMEOUT).await
}

/// Sends `head`, the request line and headers of an HTTP/1.1 request without a body, on a
/// connection of its own that sends the server name `localhost` when `sni` is set, and returns the
/// response status.
async fn http1_status(server: &Serving, sni: bool, head: &str) -> TestResult<http::StatusCode> {
    let tls = connect_tls_with_sni(server.tcp, &server.cert, b"http/1.1", sni).await?;
    let request = format!("{head}Connection: close\r\nContent-Length: 0\r\n\r\n");
    Ok(http1_exchange(tls, &request).await?.0)
}

fn get_request(host: &str, port: u16, path: &str) -> http::Result<http::Request<()>> {
    http::Request::get(format!("https://{host}:{port}{path}")).body(())
}

#[tokio::test]
async fn misdirected_requests_get_421_over_every_http_version() -> TestResult {
    const MISDIRECTED: http::StatusCode = http::StatusCode::MISDIRECTED_REQUEST;
    let fallback = EchoFallback::default();
    let server = spawn_server(fallback_options(test_options(), &fallback)).await?;
    let (tcp, udp) = (server.tcp.port(), server.udp.port());
    let rpc = |port: u16| {
        http::Request::post(format!("https://other.example:{port}/trevrpc"))
            .header(http::header::CONTENT_TYPE, "application/trevrpc")
            .body(())
    };

    // The clients send the server name localhost.
    for path in ["/app/index.html", "/trevrpc", "/trevrpc/certificate-hashes"] {
        let method = if path == "/trevrpc" { "POST" } else { "GET" };
        let head = format!("{method} {path} HTTP/1.1\r\nHost: other.example\r\n");
        ensure_eq!(
            http1_status(&server, true, &head).await?,
            MISDIRECTED,
            "HTTP/1.1 {path}"
        );
    }
    let websocket = format!(
        "GET /trevrpc HTTP/1.1\r\nHost: other.example:{tcp}\r\nOrigin: {ORIGIN}\r\n\
         Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: qmux-02.trevrpc-1\r\n"
    );
    ensure_eq!(
        http1_status(&server, true, &websocket).await?,
        MISDIRECTED,
        "WebSocket upgrade"
    );

    let h2 = http2_sender(&server).await?;
    for request in [
        get_request("other.example", tcp, "/app/index.html")?,
        get_request("other.example", tcp, "/trevrpc/certificate-hashes")?,
        rpc(tcp)?,
    ] {
        let path = request.uri().path().to_owned();
        let status = http2_request(&h2, request, Bytes::new()).await?.0;
        ensure_eq!(status, MISDIRECTED, "HTTP/2 {path}");
    }

    let (_endpoint, mut h3) = http3_sender(&server, true).await?;
    let connect = http::Request::builder()
        .method(http::Method::CONNECT)
        .uri(format!("https://other.example:{udp}/trevrpc"))
        .header(http::header::ORIGIN, ORIGIN)
        .extension(h3::ext::Protocol::WEB_TRANSPORT)
        .body(())?;
    for request in [
        get_request("other.example", udp, "/app/index.html")?,
        get_request("other.example", udp, "/trevrpc/certificate-hashes")?,
        rpc(udp)?,
        connect,
    ] {
        let path = format!("{} {}", request.method(), request.uri().path());
        let status = http3_exchange(&mut h3, request, Bytes::new())
            .await?
            .0
            .status();
        ensure_eq!(status, MISDIRECTED, "HTTP/3 {path}");
    }
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn requests_for_the_connections_name_or_without_one_are_served() -> TestResult {
    const OK: http::StatusCode = http::StatusCode::OK;
    let fallback = EchoFallback::default();
    let server = spawn_server(fallback_options(test_options(), &fallback)).await?;
    let (tcp, udp) = (server.tcp.port(), server.udp.port());

    // The port, case and a trailing dot do not count.
    for host in ["localhost", "LocalHost.:443"] {
        let head = format!("GET /app/index.html HTTP/1.1\r\nHost: {host}\r\n");
        ensure_eq!(
            http1_status(&server, true, &head).await?,
            OK,
            "HTTP/1.1 {host}"
        );
    }
    let h2 = http2_sender(&server).await?;
    let (_endpoint, mut h3) = http3_sender(&server, false).await?;
    for host in ["localhost", "LocalHost."] {
        let request = get_request(host, tcp, "/app/index.html")?;
        let status = http2_request(&h2, request, Bytes::new()).await?.0;
        ensure_eq!(status, OK, "HTTP/2 {host}");
        let request = get_request(host, udp, "/app/index.html")?;
        let status = http3_exchange(&mut h3, request, Bytes::new())
            .await?
            .0
            .status();
        ensure_eq!(status, OK, "HTTP/3 {host}");
    }

    // Without a server name, as clients that reach the server by address send, every host is
    // served.
    let head = "GET /app/index.html HTTP/1.1\r\nHost: other.example\r\n";
    ensure_eq!(
        http1_status(&server, false, head).await?,
        OK,
        "HTTP/1.1 without SNI"
    );
    let h2 = http2_sender_with_sni(&server, false).await?;
    let request = get_request("other.example", tcp, "/app/index.html")?;
    let status = http2_request(&h2, request, Bytes::new()).await?.0;
    ensure_eq!(status, OK, "HTTP/2 without SNI");
    let (_endpoint, mut h3) = http3_sender_with_sni(&server, false, false).await?;
    let request = get_request("other.example", udp, "/app/index.html")?;
    let status = http3_exchange(&mut h3, request, Bytes::new())
        .await?
        .0
        .status();
    ensure_eq!(status, OK, "HTTP/3 without SNI");
    server.stop(TEST_TIMEOUT).await
}

// Connection metadata: what a client sets once for its calls, which servers keep per connection.

const SUFFIX: &str = "/test.Meta/Suffix";

/// Registers `SUFFIX`, which answers with the call's `suffix` metadata.
fn register_suffix_route(server: &mut Server) {
    server.route_with_context(SUFFIX, |context, _body| {
        let suffix = context
            .metadata()
            .get("suffix")
            .cloned()
            .unwrap_or_default();
        std::future::ready(Ok(suffix))
    });
}

fn suffix_metadata(value: &str) -> trevrpc::Metadata {
    trevrpc::Metadata::from([("suffix".to_owned(), value.as_bytes().to_vec())])
}

/// Calls `SUFFIX`, with `call_suffix` as the call's own `suffix` metadata.
async fn call_suffix<T: RpcTransport>(
    transport: &T,
    call_suffix: Option<&str>,
) -> Result<String, Status> {
    let mut request = trevrpc::RpcRequest::new(SUFFIX);
    if let Some(value) = call_suffix {
        request = request.with_metadata(suffix_metadata(value));
    }
    let response = tokio::time::timeout(TEST_TIMEOUT, transport.call(request, Vec::new()))
        .await
        .map_err(|_| Status::deadline_exceeded("test call timed out"))??;
    Ok(String::from_utf8_lossy(response.message()).into_owned())
}

#[tokio::test]
async fn connection_metadata_joins_every_call_and_the_call_wins() -> TestResult {
    let server = spawn_server_with(test_options(), |server| {
        register_suffix_route(server);
        server.set_authorizer(trevrpc::server::MetadataValueAuthorizer::bearer("token"));
    })
    .await?;
    for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
        let mut metadata = suffix_metadata("!");
        metadata.insert("authorization".to_owned(), b"Bearer token".to_vec());
        let channel = channel(
            &server,
            server.udp,
            ChannelConfig::new()
                .with_transport_policy(policy)
                .with_connection_metadata(metadata),
        )
        .await?;
        // The first call offers the set, the later ones refer to it.
        for _ in 0..3 {
            ensure_eq!(call_suffix(&channel, None).await?, "!", "{policy:?}");
        }
        ensure_eq!(call_suffix(&channel, Some("?")).await?, "?", "{policy:?}");

        let mut replaced = suffix_metadata("#");
        replaced.insert("authorization".to_owned(), b"Bearer token".to_vec());
        channel.set_connection_metadata(replaced)?;
        for _ in 0..2 {
            ensure_eq!(call_suffix(&channel, None).await?, "#", "{policy:?}");
        }

        // Without it, the authorizer turns calls away.
        channel.set_connection_metadata(trevrpc::Metadata::new())?;
        ensure_eq!(
            call_suffix(&channel, None)
                .await
                .map_err(|status| status.code()),
            Err(Code::Unauthenticated),
            "{policy:?}"
        );
        let reserved = trevrpc::Metadata::from([("trevrpc-x".to_owned(), b"1".to_vec())]);
        ensure!(
            channel.set_connection_metadata(reserved).is_err(),
            "a reserved key was accepted"
        );
        channel.close();
    }
    server.stop(TEST_TIMEOUT).await
}

/// The frames of a call on `SUFFIX` that offers or refers to connection metadata set `id`.
fn connection_metadata_call(id: u32, offered: Option<&str>) -> TestResult<Vec<u8>> {
    let request = trevrpc::RpcRequest {
        connection_metadata: Some(trevrpc::ConnectionMetadata {
            id,
            metadata: offered.map(suffix_metadata).unwrap_or_default(),
        }),
        ..trevrpc::RpcRequest::new(SUFFIX)
    };
    let mut frames = trevrpc::framing::encode_protobuf_frame(
        trevrpc::framing::frame_type::REQUEST,
        &request,
        trevrpc::framing::DEFAULT_MAX_FRAME_SIZE,
    )?;
    frames.extend(trevrpc::framing::encode_message_frame(
        b"",
        trevrpc::framing::DEFAULT_MAX_FRAME_SIZE,
    )?);
    Ok(frames)
}

/// A decoded unary response: the set its HEADERS confirmed (zero for none), its message, and its
/// status.
fn decode_connection_metadata_reply(response: &[u8]) -> TestResult<(u32, String, Status)> {
    use trevrpc::framing::frame_type;

    let mut confirmed = 0;
    let mut message = String::new();
    let mut status = None;
    for frame in support::parse_frames(response)? {
        match frame.frame_type {
            frame_type::ANSWER => {
                confirmed = trevrpc::framing::decode_payload::<trevrpc::RpcAnswer>(&frame.payload)?
                    .connection_metadata;
            }
            frame_type::MESSAGE => message = String::from_utf8(frame.payload)?,
            frame_type::STATUS => {
                status = Some(Status::from(trevrpc::framing::decode_payload::<
                    trevrpc::RpcStatus,
                >(&frame.payload)?));
            }
            other => return Err(format!("unexpected frame type {other}").into()),
        }
    }
    Ok((confirmed, message, status.ok_or("no STATUS")?))
}

#[tokio::test]
async fn servers_confirm_connection_metadata_on_connections_only() -> TestResult {
    let server = spawn_server_with(test_options(), register_suffix_route).await?;

    // A native QUIC connection stores and confirms an offer, then resolves references to it.
    let tls = support::client_tls(&server.cert, &[trevrpc::ALPN])?;
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls)?,
    )));
    let connection = endpoint.connect(server.udp, "localhost")?.await?;
    let quic_call = |frames: Vec<u8>| {
        let connection = connection.clone();
        async move {
            let (mut send, mut recv) = connection.open_bi().await?;
            send.write_all(&frames).await?;
            send.finish()?;
            let response = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
            decode_connection_metadata_reply(&response)
        }
    };
    let (confirmed, message, status) = quic_call(connection_metadata_call(7, Some("!"))?).await?;
    ensure_eq!(
        (confirmed, message.as_str(), status.code()),
        (7, "!", Code::Ok)
    );
    let (confirmed, message, status) = quic_call(connection_metadata_call(7, None)?).await?;
    ensure_eq!(
        (confirmed, message.as_str(), status.code()),
        (0, "!", Code::Ok)
    );
    let (_, _, status) = quic_call(connection_metadata_call(8, None)?).await?;
    ensure_eq!(status.code(), Code::InvalidArgument);
    connection.close(0_u32.into(), b"done");

    // The ordinary HTTP mapping uses an offer for its own call and never confirms it.
    let sender = http2_sender(&server).await?;
    let post = || {
        http::Request::post(format!("https://localhost:{}/trevrpc", server.tcp.port()))
            .header(http::header::CONTENT_TYPE, "application/trevrpc")
            .body(())
    };
    let (_, _, body) = http2_request(
        &sender,
        post()?,
        Bytes::from(connection_metadata_call(7, Some("!"))?),
    )
    .await?;
    let (confirmed, message, status) = decode_connection_metadata_reply(&body)?;
    ensure_eq!(
        (confirmed, message.as_str(), status.code()),
        (0, "!", Code::Ok)
    );
    let (_, _, body) = http2_request(
        &sender,
        post()?,
        Bytes::from(connection_metadata_call(7, None)?),
    )
    .await?;
    ensure_eq!(
        decode_connection_metadata_reply(&body)?.2.code(),
        Code::InvalidArgument
    );

    server.stop(TEST_TIMEOUT).await
}
