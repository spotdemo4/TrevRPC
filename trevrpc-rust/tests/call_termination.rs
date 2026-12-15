//! How a call ends: the server gives back its stream slots before the client can see the call
//! finish, and a client upload fails promptly once the server has ended the call.
//!
//! Every test runs over native QUIC and over `QMux` over TLS, served by one `serve_with_tcp`.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::greeter;
use crate::support::{self, Serving, TestResult};
use futures_util::StreamExt;
use quinn::rustls::pki_types::CertificateDer;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use trevrpc::client::{CallOptions, QuicTransport, StreamingRpcTransport};
use trevrpc::server::{Finish, Interceptor, RequestContext, Server, ServerOptions};
use trevrpc::{Code, RpcKind, Status};

/// The wires these tests run over.
#[derive(Clone, Copy, Debug)]
enum Wire {
    Quic,
    Qmux,
}

const TEST_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a send may take to fail once the server has ended the call.
const SEND_FAILURE_BOUND: Duration = Duration::from_secs(2);
/// A deadline far beyond the test, so only the server ending the call can stop an upload.
const LONG_DEADLINE: Duration = Duration::from_secs(30);

const SLOT_LIMIT: usize = 4;
const CALLS_PER_WORKER: usize = 400;
const MESSAGE_LIMIT: usize = 3;

struct Greeter;

#[trevrpc::async_trait]
impl greeter::Greeter for Greeter {
    async fn say_hello(
        &self,
        _context: RequestContext,
        request: greeter::HelloRequest,
    ) -> Result<greeter::HelloReply, Status> {
        Ok(greeter::HelloReply {
            message: request.name,
        })
    }

    async fn lots_of_replies(
        &self,
        _context: RequestContext,
        request: greeter::HelloRequest,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        Ok(trevrpc::stream::from_iter([greeter::HelloReply {
            message: request.name,
        }]))
    }

    async fn lots_of_greetings(
        &self,
        _context: RequestContext,
        mut requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<greeter::HelloReply, Status> {
        while let Some(request) = requests.next().await {
            request?;
        }
        Ok(greeter::HelloReply::default())
    }

    async fn bidi_hello(
        &self,
        _context: RequestContext,
        requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        Ok(Box::pin(requests.map(|request| {
            request.map(|request| greeter::HelloReply {
                message: request.name,
            })
        })))
    }
}

/// Method of a server-streaming route that sends one reply and then never ends.
const HOLD: &str = "Hold";

/// Method of a server-streaming route that sends messages for as long as the client takes them.
const FLOOD: &str = "Flood";

/// Method of a route that ends a call with `PermissionDenied` without reading its requests.
const REJECT: &str = "Reject";

fn register_routes(server: &mut Server) {
    server.route_streaming(
        support::greeter_path(HOLD),
        RpcKind::ServerStreaming,
        |_body, _requests| async {
            let reply = prost::Message::encode_to_vec(&greeter::HelloReply::default());
            let replies: trevrpc::BoxStream<Vec<u8>> = Box::pin(
                trevrpc::stream::from_iter([reply]).chain(futures_util::stream::pending()),
            );
            Ok(replies)
        },
    );
    server.route_streaming(
        support::greeter_path(FLOOD),
        RpcKind::ServerStreaming,
        |_body, _requests| async {
            let message = prost::Message::encode_to_vec(&greeter::HelloReply {
                message: "x".repeat(32 * 1024),
            });
            Ok(trevrpc::stream::from_iter(std::iter::repeat_with(
                move || message.clone(),
            )))
        },
    );
    for (method, kind) in [
        (REJECT, RpcKind::ClientStreaming),
        ("RejectBidi", RpcKind::BidirectionalStreaming),
    ] {
        server.route_streaming(
            support::greeter_path(method),
            kind,
            |_body, _requests| async {
                Err(trevrpc::Error::from(Status::new(
                    Code::PermissionDenied,
                    "rejected",
                )))
            },
        );
    }
}

async fn spawn_server(options: ServerOptions) -> TestResult<Serving> {
    spawn_server_with(options, |_| {}).await
}

/// [`spawn_server`], with `configure` adding to the server before it serves.
async fn spawn_server_with(
    options: ServerOptions,
    configure: impl FnOnce(&mut Server),
) -> TestResult<Serving> {
    let mut server = Server::new();
    server.set_options(options);
    greeter::register_greeter(&mut server, Greeter);
    register_routes(&mut server);
    configure(&mut server);
    support::serve(server, support::self_signed()?).await
}

async fn connect_quic(server: &Serving) -> TestResult<(quinn::Endpoint, QuicTransport)> {
    connect_quic_to(server.udp, &server.cert).await
}

async fn connect_quic_to(
    addr: SocketAddr,
    cert: &CertificateDer<'static>,
) -> TestResult<(quinn::Endpoint, QuicTransport)> {
    let (endpoint, connection) = support::connect_quic(addr, cert, &[trevrpc::ALPN]).await?;
    Ok((endpoint, QuicTransport::new(connection)))
}

/// Runs `scenario` against a fresh server over `wire`, failing it if it takes longer than
/// `TEST_TIMEOUT`.
async fn run<F, Fut>(wire: Wire, options: ServerOptions, scenario: F) -> TestResult
where
    F: FnOnce(Arc<dyn StreamingRpcTransport>) -> Fut,
    Fut: Future<Output = TestResult>,
{
    run_bounded(wire, options, Some(TEST_TIMEOUT), scenario).await
}

/// [`run`] without a bound on the whole scenario, for one that bounds each of its own steps,
/// such as [`hammer`]: the time a scenario of many steps takes grows with the load on the
/// machine, while a stuck step still fails the test.
async fn run_stepwise<F, Fut>(wire: Wire, options: ServerOptions, scenario: F) -> TestResult
where
    F: FnOnce(Arc<dyn StreamingRpcTransport>) -> Fut,
    Fut: Future<Output = TestResult>,
{
    run_bounded(wire, options, None, scenario).await
}

async fn run_bounded<F, Fut>(
    wire: Wire,
    options: ServerOptions,
    bound: Option<Duration>,
    scenario: F,
) -> TestResult
where
    F: FnOnce(Arc<dyn StreamingRpcTransport>) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let bounded = |scenario: Fut| async move {
        match bound {
            Some(bound) => tokio::time::timeout(bound, scenario)
                .await
                .map_err(|_| "scenario timed out")?,
            None => scenario.await,
        }
    };
    let server = spawn_server(options).await?;
    match wire {
        Wire::Quic => {
            let (endpoint, quic) = connect_quic(&server).await?;
            bounded(scenario(Arc::new(quic.clone()))).await?;
            quic.connection().close(0_u32.into(), b"done");
            endpoint.wait_idle().await;
        }
        Wire::Qmux => {
            let qmux = support::connect_qmux(server.tcp, &server.cert).await?;
            bounded(scenario(Arc::new(qmux.clone()))).await?;
            qmux.close();
        }
    }
    server.stop(TEST_TIMEOUT).await
}

fn name(value: usize) -> greeter::HelloRequest {
    greeter::HelloRequest {
        name: value.to_string(),
    }
}

/// Runs `SLOT_LIMIT` workers, each making `CALLS_PER_WORKER` calls back to back, so the server
/// never has more than `SLOT_LIMIT` calls in flight on the connection by the client's account.
///
/// Each call must finish within `TEST_TIMEOUT`, rather than the whole run, which takes about
/// 0.6 s on an idle machine but many times that on a loaded one. A slot given back late, or
/// never, still fails the run, naming the call that was stuck.
async fn hammer<F, Fut>(call: F) -> TestResult
where
    F: Fn(usize) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<(), trevrpc::Error>> + Send + 'static,
{
    let mut workers = JoinSet::new();
    for worker in 0..SLOT_LIMIT {
        let call = call.clone();
        workers.spawn(async move {
            for index in 0..CALLS_PER_WORKER {
                within!(TEST_TIMEOUT, call(index))
                    .map_err(|error| format!("worker {worker}, call {index}: {error}"))?
                    .map_err(|error| {
                        format!(
                            "worker {worker}, call {index} within the stream limit failed: {error}"
                        )
                    })?;
            }
            Ok::<_, String>(())
        });
    }
    while let Some(result) = workers.join_next().await {
        result??;
    }
    Ok(())
}

fn slot_limited_options() -> ServerOptions {
    ServerOptions::new()
        .with_max_concurrent_streams_per_connection(Some(SLOT_LIMIT))
        .with_graceful_shutdown_timeout(Some(Duration::from_millis(200)))
}

over_each_wire!(
    multi_thread,
    stream_slot_is_free_before_a_unary_call_completes,
    [quic, qmux],
    |wire| run_stepwise(wire, slot_limited_options(), |transport| async move {
        hammer(move |index| {
            let transport = Arc::clone(&transport);
            async move {
                let client = greeter::GreeterClient::new(transport);
                client.say_hello(&name(index)).await.map(drop)
            }
        })
        .await
    })
);

over_each_wire!(
    multi_thread,
    stream_slot_is_free_before_a_server_streaming_call_completes,
    [quic, qmux],
    |wire| run_stepwise(wire, slot_limited_options(), |transport| async move {
        hammer(move |index| {
            let transport = Arc::clone(&transport);
            async move {
                let client = greeter::GreeterClient::new(transport);
                let mut replies = client.lots_of_replies(&name(index)).await?;
                while let Some(reply) = replies.next().await {
                    reply?;
                }
                Ok(())
            }
        })
        .await
    })
);

/// The server-wide request limit is shared by every connection; one connection is enough.
fn request_limited_options() -> ServerOptions {
    ServerOptions::new()
        .with_max_concurrent_requests(Some(SLOT_LIMIT))
        .with_graceful_shutdown_timeout(Some(Duration::from_millis(200)))
}

over_each_wire!(
    multi_thread,
    request_slot_is_free_before_a_call_completes,
    [quic, qmux],
    |wire| run_stepwise(wire, request_limited_options(), |transport| async move {
        hammer(move |index| {
            let transport = Arc::clone(&transport);
            async move {
                let client = greeter::GreeterClient::new(transport);
                client.say_hello(&name(index)).await?;
                let mut replies = client.lots_of_replies(&name(index)).await?;
                while let Some(reply) = replies.next().await {
                    reply?;
                }
                Ok(())
            }
        })
        .await
    })
);

over_each_wire!(
    multi_thread,
    over_limit_streams_still_receive_unavailable,
    [quic, qmux],
    |wire| run(
        wire,
        slot_limited_options().with_max_concurrent_streams_per_connection(Some(1)),
        |transport| async move {
            let client = greeter::GreeterClient::new(Arc::clone(&transport));
            let mut held = trevrpc::client::server_streaming::<_, _, greeter::HelloReply, _>(
                transport.as_ref(),
                &support::greeter_path(HOLD),
                &name(0),
                long_options(),
                trevrpc::codec::Prost,
            )
            .await?;
            ensure!(held.next().await.is_some());
            // One call holds the only slot. The transport admits a spare stream, so the second
            // call reaches the server and is answered with a lone UNAVAILABLE status.
            let status = client
                .say_hello(&name(1))
                .await
                .err()
                .ok_or("the call above the limit should fail")?
                .into_status();
            ensure_eq!(status.code(), Code::Unavailable);
            drop(held);
            Ok(())
        }
    )
);

fn upload_options() -> ServerOptions {
    ServerOptions::new()
        .with_max_stream_messages(Some(MESSAGE_LIMIT))
        .with_graceful_shutdown_timeout(Some(Duration::from_millis(200)))
}

/// A request message large enough that an upload nobody reads fills every flow-control window.
fn large_message() -> greeter::HelloRequest {
    greeter::HelloRequest {
        name: "x".repeat(32 * 1024),
    }
}

/// Sends until a send fails, and returns that failure. A send that is still succeeding or
/// blocked after `SEND_FAILURE_BOUND` fails the test.
async fn send_until_failure<F, Fut>(send: F) -> TestResult<trevrpc::Error>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<(), trevrpc::Error>>,
{
    let failure = tokio::time::timeout(SEND_FAILURE_BOUND, async {
        loop {
            if let Err(error) = send().await {
                return error;
            }
        }
    })
    .await;
    failure.map_err(|_| {
        format!("sends did not fail within {SEND_FAILURE_BOUND:?} of the server ending the call")
            .into()
    })
}

fn long_options() -> CallOptions {
    CallOptions::new().with_timeout(LONG_DEADLINE)
}

over_each_wire!(
    multi_thread,
    client_streaming_upload_fails_when_the_server_limits_messages,
    [quic, qmux],
    |wire| run(wire, upload_options(), |transport| async move {
        let client = greeter::GreeterClient::new(transport);
        let call = client
            .lots_of_greetings()
            .options(|_| long_options())
            .await?;
        send_until_failure(|| call.send(large_message())).await?;
        let status = call
            .close_and_recv()
            .await
            .err()
            .ok_or("call should fail")?;
        ensure_eq!(status.into_status().code(), Code::ResourceExhausted);
        Ok(())
    })
);

over_each_wire!(
    multi_thread,
    bidi_upload_fails_when_the_server_limits_messages,
    [quic, qmux],
    |wire| run(wire, upload_options(), |transport| async move {
        let client = greeter::GreeterClient::new(transport);
        let mut call = client.bidi_hello().options(|_| long_options()).await?;
        send_until_failure(|| call.send(large_message())).await?;
        let status = loop {
            match call.recv().await {
                Ok(Some(_)) => {}
                Ok(None) => return Err("call should end with a status".into()),
                Err(error) => break error.into_status(),
            }
        };
        ensure_eq!(status.code(), Code::ResourceExhausted);
        Ok(())
    })
);

/// Uploads to the route that ends the call without reading, until a send fails, and checks that
/// the call fails as the route ended it.
async fn rejected_upload(transport: &dyn StreamingRpcTransport) -> TestResult {
    let call =
        trevrpc::client::client_streaming::<_, greeter::HelloRequest, greeter::HelloReply, _>(
            transport,
            &support::greeter_path(REJECT),
            long_options(),
            trevrpc::codec::Prost,
        )
        .await?;
    send_until_failure(|| call.send(large_message())).await?;
    let error = call
        .close_and_recv()
        .await
        .err()
        .ok_or("call should fail")?;
    ensure_eq!(error.into_status().code(), Code::PermissionDenied);
    Ok(())
}

over_each_wire!(
    multi_thread,
    client_streaming_upload_fails_when_the_handler_returns_early,
    [quic, qmux],
    |wire| run(wire, ServerOptions::new(), |transport| async move {
        rejected_upload(transport.as_ref()).await
    })
);

/// How many uploads [`uploads_the_server_stops_give_back_their_connection_credit`] has rejected
/// before its last call. Each can leave up to a stream window of request bytes unread, and the
/// connection window holds two.
const REJECTED_UPLOADS: usize = 8;

/// The bytes a server discards from a request stream it stopped, buffered or arriving later,
/// count as read for the connection's flow control: rejected uploads do not wedge the connection
/// they came on.
async fn uploads_the_server_stops_give_back_their_connection_credit(wire: Wire) -> TestResult {
    // Windows small enough that the rejected uploads would use up the connection's many times
    // over if their bytes were never credited back.
    let options = ServerOptions::new()
        .with_max_frame_size(64 * 1024)
        .with_max_concurrent_streams_per_connection(Some(2));
    run(wire, options, |transport| async move {
        for _ in 0..REJECTED_UPLOADS {
            rejected_upload(transport.as_ref()).await?;
        }
        let reply = greeter::GreeterClient::new(transport)
            .say_hello(&name(1))
            .await?;
        ensure_eq!(reply.message, "1");
        Ok(())
    })
    .await
}

over_each_wire!(
    multi_thread,
    uploads_the_server_stops_give_back_their_connection_credit,
    [quic, qmux]
);

over_each_wire!(
    multi_thread,
    bidi_upload_fails_when_the_handler_returns_early,
    [quic, qmux],
    |wire| run(wire, ServerOptions::new(), |transport| async move {
        let mut call = trevrpc::client::bidirectional_streaming::<
            _,
            greeter::HelloRequest,
            greeter::HelloReply,
            _,
        >(
            transport.as_ref(),
            &support::greeter_path("RejectBidi"),
            long_options(),
            trevrpc::codec::Prost,
        )
        .await?;
        send_until_failure(|| call.send(large_message())).await?;
        let error = call.recv().await.err().ok_or("call should fail")?;
        ensure_eq!(error.into_status().code(), Code::PermissionDenied);
        Ok(())
    })
);

over_each_wire!(
    multi_thread,
    bidi_send_fails_while_the_responses_are_being_read,
    [quic, qmux],
    |wire| run(wire, upload_options(), |transport| async move {
        let client = greeter::GreeterClient::new(transport);
        let call = client.bidi_hello().options(|_| long_options()).await?;
        let (sender, mut replies) = call.split();
        let reader = tokio::spawn(async move {
            while let Some(reply) = replies.next().await {
                reply?;
            }
            Ok::<_, trevrpc::Error>(())
        });
        let error = send_until_failure(|| sender.send(large_message())).await?;
        ensure_eq!(error.into_status().code(), Code::ResourceExhausted);
        let status = reader.await?.err().ok_or("call should fail")?.into_status();
        ensure_eq!(status.code(), Code::ResourceExhausted);
        Ok(())
    })
);

/// What a [`DeafServer`] does with the one call it accepts.
struct Script {
    /// Empty MESSAGE frames sent before anything else.
    replies: usize,
    /// Whether to send `STOP_SENDING` for the request side.
    stop_sending: bool,
    /// The terminal STATUS to send and finish with, if any.
    status: Option<Status>,
}

/// A native QUIC server that runs a [`Script`] for its first call and then never reads the request
/// side. Without `stop_sending` that is the behaviour of a server that ends a call without
/// telling the transport, so a client upload to it can only stop because the client acts on the
/// STATUS.
struct DeafServer {
    addr: SocketAddr,
    cert: CertificateDer<'static>,
    _endpoint: quinn::Endpoint,
    _task: JoinHandle<()>,
}

fn spawn_deaf_server(status: Status) -> TestResult<DeafServer> {
    spawn_scripted_server(Script {
        replies: 0,
        stop_sending: false,
        status: Some(status),
    })
}

fn spawn_scripted_server(script: Script) -> TestResult<DeafServer> {
    let (cert_der, tls) = support::self_signed()?;
    let config = Server::new().quic_config(tls)?;
    let endpoint = quinn::Endpoint::server(config, SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let addr = endpoint.local_addr()?;
    let accepting = endpoint.clone();
    let task = tokio::spawn(async move {
        let Some(incoming) = accepting.accept().await else {
            return;
        };
        let Ok(connection) = incoming.await else {
            return;
        };
        let Ok((mut send, mut recv)) = connection.accept_bi().await else {
            return;
        };
        if support::read_request(&mut recv).await.is_err() {
            return;
        }
        let reply = prost::Message::encode_to_vec(&greeter::HelloReply::default());
        for _ in 0..script.replies {
            if support::write_message(&mut send, &reply).await.is_err() {
                return;
            }
        }
        if script.stop_sending && recv.stop(1_u32.into()).is_err() {
            return;
        }
        if let Some(status) = script.status
            && (support::write_status(&mut send, status).await.is_err() || send.finish().is_err())
        {
            return;
        }
        // Hold the stream open and unread until the test ends.
        let _recv = recv;
        std::future::pending::<()>().await;
    });
    Ok(DeafServer {
        addr,
        cert: cert_der,
        _endpoint: endpoint,
        _task: task,
    })
}

fn rejection() -> Status {
    Status::new(Code::PermissionDenied, "deaf server rejected the call")
}

#[tokio::test]
async fn client_streaming_upload_stops_on_a_status_the_server_never_follows_up() -> TestResult {
    let server = spawn_deaf_server(rejection())?;
    let (_endpoint, transport) = connect_quic_to(server.addr, &server.cert).await?;
    let call =
        trevrpc::client::client_streaming::<_, greeter::HelloRequest, greeter::HelloReply, _>(
            &transport,
            &support::greeter_path("Deaf"),
            long_options(),
            trevrpc::codec::Prost,
        )
        .await?;

    let error = send_until_failure(|| call.send(large_message())).await?;
    ensure_eq!(error.into_status().code(), Code::PermissionDenied);
    let error = call
        .close_and_recv()
        .await
        .err()
        .ok_or("call should fail")?;
    ensure_eq!(error.into_status().code(), Code::PermissionDenied);
    Ok(())
}

#[tokio::test]
async fn bidi_upload_stops_on_a_status_the_server_never_follows_up() -> TestResult {
    let server = spawn_deaf_server(rejection())?;
    let (_endpoint, transport) = connect_quic_to(server.addr, &server.cert).await?;
    let mut call = trevrpc::client::bidirectional_streaming::<
        _,
        greeter::HelloRequest,
        greeter::HelloReply,
        _,
    >(
        &transport,
        &support::greeter_path("Deaf"),
        long_options(),
        trevrpc::codec::Prost,
    )
    .await?;

    // Nobody reads the responses while the upload runs.
    let error = send_until_failure(|| call.send(large_message())).await?;
    ensure_eq!(error.into_status().code(), Code::PermissionDenied);
    let error = call.recv().await.err().ok_or("call should fail")?;
    ensure_eq!(error.into_status().code(), Code::PermissionDenied);
    Ok(())
}

#[tokio::test]
async fn send_reports_an_ok_status_as_cancelled() -> TestResult {
    let server = spawn_deaf_server(Status::ok())?;
    let (_endpoint, transport) = connect_quic_to(server.addr, &server.cert).await?;
    let call =
        trevrpc::client::client_streaming::<_, greeter::HelloRequest, greeter::HelloReply, _>(
            &transport,
            &support::greeter_path("Deaf"),
            long_options(),
            trevrpc::codec::Prost,
        )
        .await?;

    let error = send_until_failure(|| call.send(large_message())).await?;
    let status = error.into_status();
    ensure_eq!(status.code(), Code::Cancelled);
    ensure!(status.message().contains("completed the call"));
    Ok(())
}

#[tokio::test]
async fn bidi_send_reports_a_status_queued_behind_unread_responses() -> TestResult {
    // Far more responses than the reading task queues for the caller come before the STATUS.
    let server = spawn_scripted_server(Script {
        replies: 20,
        stop_sending: false,
        status: Some(rejection()),
    })?;
    let (_endpoint, transport) = connect_quic_to(server.addr, &server.cert).await?;
    let mut call = trevrpc::client::bidirectional_streaming::<
        _,
        greeter::HelloRequest,
        greeter::HelloReply,
        _,
    >(
        &transport,
        &support::greeter_path("Deaf"),
        long_options(),
        trevrpc::codec::Prost,
    )
    .await?;

    let error = send_until_failure(|| call.send(large_message())).await?;
    ensure_eq!(error.into_status().code(), Code::PermissionDenied);
    // The responses that were queued ahead of the STATUS are still delivered.
    for _ in 0..20 {
        ensure!(call.recv().await?.is_some());
    }
    let error = call.recv().await.err().ok_or("call should fail")?;
    ensure_eq!(error.into_status().code(), Code::PermissionDenied);
    Ok(())
}

#[tokio::test]
async fn send_reports_resource_exhausted_when_the_status_is_beyond_the_buffer_bound() -> TestResult
{
    // The server stops reading the request and sends more responses than the call may buffer,
    // and no STATUS.
    let server = spawn_scripted_server(Script {
        replies: 20,
        stop_sending: true,
        status: None,
    })?;
    let (_endpoint, transport) = connect_quic_to(server.addr, &server.cert).await?;
    let call = trevrpc::client::bidirectional_streaming::<
        _,
        greeter::HelloRequest,
        greeter::HelloReply,
        _,
    >(
        &transport,
        &support::greeter_path("Deaf"),
        long_options().with_max_response_messages(Some(8)),
        trevrpc::codec::Prost,
    )
    .await?;

    let error = send_until_failure(|| call.send(large_message())).await?;
    ensure_eq!(error.into_status().code(), Code::ResourceExhausted);
    Ok(())
}

/// A transport whose upload ends before the response says why.
struct TeardownFirst {
    /// Opened by the test to let the STATUS through.
    gate: std::sync::Mutex<Option<oneshot::Receiver<()>>>,
    /// Signalled once the request body has been dropped.
    dropped: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    /// Ends the response with a lost connection instead of the STATUS.
    connection_lost: bool,
}

#[trevrpc::async_trait]
impl trevrpc::client::RpcTransport for TeardownFirst {
    async fn call(
        &self,
        _request: trevrpc::RpcRequest,
        _body: Vec<u8>,
    ) -> trevrpc::Result<trevrpc::ResponseEnvelope<bytes::Bytes>> {
        Err(Status::unimplemented("streaming only").into())
    }
}

#[trevrpc::async_trait]
impl StreamingRpcTransport for TeardownFirst {
    async fn streaming_call(
        &self,
        _request: trevrpc::RpcRequest,
        request_body: trevrpc::BoxStream<Vec<u8>>,
    ) -> trevrpc::Result<trevrpc::BoxStream<trevrpc::ResponseFrame>> {
        let gate = self.gate.lock().ok().and_then(|mut gate| gate.take());
        let connection_lost = self.connection_lost;
        let dropped = self
            .dropped
            .lock()
            .ok()
            .and_then(|mut dropped| dropped.take());
        Ok(Box::pin(futures_util::stream::once(async move {
            // Like a transport that stops the upload when it reads the STATUS, but before the
            // client has recorded that STATUS.
            drop(request_body);
            if let Some(dropped) = dropped {
                let _ = dropped.send(());
            }
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            if connection_lost {
                Err(Status::unavailable("connection lost").into())
            } else {
                Ok(trevrpc::ResponseFrame::Status(rejection()))
            }
        })))
    }
}

/// Makes a call whose upload stops before the response ends with a STATUS or, if
/// `connection_lost`, with an error. Returns the failure of a send made after the upload stopped.
async fn send_after_upload_stops_first(connection_lost: bool) -> TestResult<trevrpc::Error> {
    let (open_gate, gate) = oneshot::channel();
    let (dropped, upload_dropped) = oneshot::channel();
    let transport = TeardownFirst {
        gate: std::sync::Mutex::new(Some(gate)),
        dropped: std::sync::Mutex::new(Some(dropped)),
        connection_lost,
    };
    let call =
        trevrpc::client::client_streaming::<_, greeter::HelloRequest, greeter::HelloReply, _>(
            &transport,
            &support::greeter_path("Teardown"),
            long_options(),
            trevrpc::codec::Prost,
        )
        .await?;
    upload_dropped.await?;

    // The upload is gone and the end of the call is not recorded yet. The send has to wait for
    // it, however long that takes, instead of giving up with a generic error.
    let send = tokio::spawn(call.send(large_message()));
    tokio::time::sleep(Duration::from_secs(5)).await;
    ensure!(
        !send.is_finished(),
        "the send gave up before the end of the call was known"
    );

    let _ = open_gate.send(());
    Ok(send.await?.err().ok_or("the send should fail")?)
}

#[tokio::test(start_paused = true)]
async fn send_waits_for_the_status_when_the_upload_stops_first() -> TestResult {
    let error = send_after_upload_stops_first(false).await?;
    ensure_eq!(error.into_status().code(), Code::PermissionDenied);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn send_reports_the_response_error_when_the_upload_stops_first() -> TestResult {
    let error = send_after_upload_stops_first(true).await?;
    let status = error.into_status();
    ensure_eq!(status.code(), Code::Unavailable);
    ensure!(status.message().contains("connection lost"));
    Ok(())
}

/// Notifies when dropped.
struct DropSignal(Arc<Notify>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

/// Never returns from `intercept`, as a rate limiter that waits might not; reports when it starts
/// and when the server drops it.
struct PendingInterceptor {
    entered: Arc<Notify>,
    dropped: Arc<Notify>,
}

#[trevrpc::async_trait]
impl Interceptor for PendingInterceptor {
    async fn intercept(&self, _context: &mut RequestContext) -> Result<Option<Finish>, Status> {
        let _dropped = DropSignal(Arc::clone(&self.dropped));
        self.entered.notify_one();
        std::future::pending().await
    }
}

/// What [`connect`] returns: the client endpoint of a QUIC connection, the transport, and a
/// function that closes the connection.
type Connected = (
    Option<quinn::Endpoint>,
    Arc<dyn StreamingRpcTransport>,
    Box<dyn FnOnce()>,
);

/// Connects to `server` over `wire`.
async fn connect(wire: Wire, server: &Serving) -> TestResult<Connected> {
    Ok(match wire {
        Wire::Quic => {
            let (endpoint, quic) = connect_quic(server).await?;
            let connection = quic.connection().clone();
            let close = Box::new(move || connection.close(0_u32.into(), b"done"));
            (Some(endpoint), Arc::new(quic), close)
        }
        Wire::Qmux => {
            let qmux = support::connect_qmux(server.tcp, &server.cert).await?;
            let closing = qmux.clone();
            (None, Arc::new(qmux), Box::new(move || closing.close()))
        }
    })
}

/// Sends the code of every call that ended, from the finish function it returns.
struct RecordingInterceptor {
    finished: mpsc::UnboundedSender<Code>,
}

#[trevrpc::async_trait]
impl Interceptor for RecordingInterceptor {
    async fn intercept(&self, _context: &mut RequestContext) -> Result<Option<Finish>, Status> {
        let finished = self.finished.clone();
        Ok(Some(Box::new(move |event| {
            let _ = finished.send(event.code);
        })))
    }
}

/// Waits for the next call to be reported as finished, and checks that it ended with one of
/// `expected`.
async fn expect_finish(
    finishes: &mut mpsc::UnboundedReceiver<Code>,
    expected: &[Code],
) -> TestResult {
    let code = tokio::time::timeout(TEST_TIMEOUT, finishes.recv())
        .await
        .map_err(|_| "the finish function never ran")?
        .ok_or("the interceptor was dropped without reporting")?;
    ensure!(expected.contains(&code), "finished with {code:?}");
    Ok(())
}

/// How a call waiting in an interceptor ends.
#[derive(Clone, Copy, Debug)]
enum Ending {
    ClientCancels,
    ConnectionCloses,
    ServerShutsDown,
}

/// Starts a call without a deadline that waits in an interceptor forever, ends it as `ending`
/// says, and checks that the server drops the interceptor's future and that the finish function
/// of the interceptor before it, which had returned, still hears of the end.
async fn interceptor_wait_ends(wire: Wire, ending: Ending) -> TestResult {
    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(Notify::new());
    let interceptor = PendingInterceptor {
        entered: Arc::clone(&entered),
        dropped: Arc::clone(&dropped),
    };
    let (report, mut reports) = mpsc::unbounded_channel();
    let recording = RecordingInterceptor { finished: report };
    let server = spawn_server_with(ServerOptions::new(), |server| {
        server.add_interceptor(recording);
        server.add_interceptor(interceptor);
    })
    .await?;
    let (endpoint, transport, close) = connect(wire, &server).await?;
    let call = tokio::spawn(async move {
        greeter::GreeterClient::new(transport)
            .say_hello(&name(0))
            .await
            .map(drop)
    });
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .map_err(|_| "the call never reached the interceptor")?;

    let ended = || async {
        tokio::time::timeout(TEST_TIMEOUT, dropped.notified())
            .await
            .map_err(|_| format!("{ending:?}: the server kept waiting on the interceptor"))
    };
    match ending {
        Ending::ClientCancels | Ending::ConnectionCloses => {
            if matches!(ending, Ending::ClientCancels) {
                call.abort();
            } else {
                close();
            }
            ended().await?;
            // The call is reported once, with what ended it, though its handler never ran.
            expect_finish(&mut reports, &[Code::Cancelled, Code::Unavailable]).await?;
            if let Some(endpoint) = endpoint {
                endpoint.close(0_u32.into(), b"done");
            }
            server.stop(TEST_TIMEOUT).await
        }
        Ending::ServerShutsDown => {
            server.stop(TEST_TIMEOUT).await?;
            ended().await?;
            expect_finish(&mut reports, &[Code::Unavailable]).await?;
            let status = within!(TEST_TIMEOUT, call)??
                .err()
                .ok_or("a call the server shut down on should fail")?
                .into_status();
            ensure!(
                matches!(status.code(), Code::Cancelled | Code::Unavailable),
                "status {status:?}"
            );
            Ok(())
        }
    }
}

over_each_wire!(
    multi_thread,
    an_interceptor_wait_ends_when_the_client_cancels,
    [quic, qmux],
    |wire| interceptor_wait_ends(wire, Ending::ClientCancels)
);
over_each_wire!(
    multi_thread,
    an_interceptor_wait_ends_when_the_connection_closes,
    [quic, qmux],
    |wire| interceptor_wait_ends(wire, Ending::ConnectionCloses)
);
over_each_wire!(
    multi_thread,
    an_interceptor_wait_ends_when_the_server_shuts_down,
    [quic, qmux],
    |wire| interceptor_wait_ends(wire, Ending::ServerShutsDown)
);

/// Starts a call of the flood route that nothing reads, so that the server's writes run out of
/// flow control while the connection stays up. The call has a deadline of `timeout`, if any.
/// Returns its response, which the caller holds.
async fn stalled_flood(
    transport: &dyn StreamingRpcTransport,
    timeout: Duration,
) -> TestResult<trevrpc::BoxStream<trevrpc::ResponseFrame>> {
    let request = trevrpc::RpcRequest {
        timeout_nanos: u64::try_from(timeout.as_nanos())?,
        ..trevrpc::RpcRequest::new(support::greeter_path(FLOOD)).with_kind(RpcKind::ServerStreaming)
    };
    let message = prost::Message::encode_to_vec(&name(0));
    Ok(transport
        .streaming_call(request, trevrpc::stream::from_iter([message]))
        .await?)
}

/// A client that keeps its connection up but stops reading cannot hold a call's slot past the
/// call's deadline.
async fn a_client_that_stops_reading_loses_its_slot_at_the_deadline(wire: Wire) -> TestResult {
    let (report, mut reports) = mpsc::unbounded_channel();
    let recording = RecordingInterceptor { finished: report };
    let options = ServerOptions::new().with_max_concurrent_requests(Some(1));
    let server = spawn_server_with(options, |server| {
        server.add_interceptor(recording);
    })
    .await?;
    let (endpoint, transport, close) = connect(wire, &server).await?;

    let held = within!(
        TEST_TIMEOUT,
        stalled_flood(transport.as_ref(), Duration::from_millis(500))
    )??;
    expect_finish(&mut reports, &[Code::DeadlineExceeded]).await?;
    // The only request slot is free again: another connection gets its call through. It has to be
    // another one: a client's connection window holds one frame, and the flood's unread bytes in
    // the held response fill it.
    let (other_endpoint, other, close_other) = connect(wire, &server).await?;
    let reply = within!(
        TEST_TIMEOUT,
        greeter::GreeterClient::new(other).say_hello(&name(1))
    )??;
    ensure_eq!(reply.message, "1");

    drop(held);
    close_other();
    close();
    for endpoint in [endpoint, other_endpoint].into_iter().flatten() {
        endpoint.close(0_u32.into(), b"done");
    }
    server.stop(TEST_TIMEOUT).await
}

/// How many responses [`abandoned_responses_give_back_their_connection_credit`] drops unread
/// before its last call.
const ABANDONED_RESPONSES: usize = 3;

/// Dropping a response that holds unread bytes gives their flow-control credit back to the
/// connection: a client can abandon one response after another and keep using the connection.
async fn abandoned_responses_give_back_their_connection_credit(wire: Wire) -> TestResult {
    let (report, mut reports) = mpsc::unbounded_channel();
    let recording = RecordingInterceptor { finished: report };
    let server = spawn_server_with(ServerOptions::new(), |server| {
        server.add_interceptor(recording);
    })
    .await?;
    let (endpoint, transport, close) = connect(wire, &server).await?;

    for _ in 0..ABANDONED_RESPONSES {
        let held = within!(
            TEST_TIMEOUT,
            stalled_flood(transport.as_ref(), Duration::from_millis(250))
        )??;
        // By its deadline the flood has filled the connection's window with bytes nobody read.
        expect_finish(&mut reports, &[Code::DeadlineExceeded]).await?;
        drop(held);
    }
    let reply = within!(
        TEST_TIMEOUT,
        greeter::GreeterClient::new(transport).say_hello(&name(1))
    )??;
    ensure_eq!(reply.message, "1");

    close();
    if let Some(endpoint) = endpoint {
        endpoint.close(0_u32.into(), b"done");
    }
    server.stop(TEST_TIMEOUT).await
}

/// Shutdown ends a call whose client stopped reading at once, rather than when the graceful
/// shutdown timeout, which is far longer than the test, forces it.
async fn shutdown_ends_a_call_whose_client_stopped_reading(wire: Wire) -> TestResult {
    let (report, mut reports) = mpsc::unbounded_channel();
    let recording = RecordingInterceptor { finished: report };
    let server = spawn_server_with(ServerOptions::new(), |server| {
        server.add_interceptor(recording);
    })
    .await?;
    let (endpoint, transport, close) = connect(wire, &server).await?;

    let held = stalled_flood(transport.as_ref(), Duration::ZERO).await?;
    // Let the server fill the windows and stall.
    tokio::time::sleep(Duration::from_millis(500)).await;
    server.stop(TEST_TIMEOUT).await?;
    expect_finish(&mut reports, &[Code::Unavailable]).await?;

    drop(held);
    close();
    if let Some(endpoint) = endpoint {
        endpoint.close(0_u32.into(), b"done");
    }
    Ok(())
}

over_each_wire!(
    multi_thread,
    a_client_that_stops_reading_loses_its_slot_at_the_deadline,
    [quic, qmux]
);
over_each_wire!(
    multi_thread,
    abandoned_responses_give_back_their_connection_credit,
    [quic, qmux]
);
over_each_wire!(
    multi_thread,
    shutdown_ends_a_call_whose_client_stopped_reading,
    [quic, qmux]
);
