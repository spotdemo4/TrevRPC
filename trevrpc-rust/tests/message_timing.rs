//! When the messages of a streamed response arrived: `CallOptions::with_message_timing`, over
//! native QUIC and `QMux` over TLS.
//!
//! A raw QUIC server writes the parts of a response with pauses between them, and a real client
//! reads it. The pauses are real time, and the client stamps each part when it reads it, after the
//! network and its own scheduling: a part that is read late brings its stamp closer to the next
//! one's. So the tests check only that a message took a quarter of the pause to arrive, which
//! leaves the rest of the pause for the first part's read to be held up more than the second's.

use std::future::Future;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::greeter::{HelloReply, HelloRequest};
use crate::support::{self, Serving, TestResult};
use futures_util::StreamExt;
use prost::Message;
use quinn::rustls::pki_types::CertificateDer;
use tokio::task::JoinHandle;
use trevrpc::MessageTiming;
use trevrpc::client::{CallOptions, ChannelConfig, QmuxTransport, QuicTransport};
use trevrpc::codec::Prost;
use trevrpc::framing::{self, DEFAULT_MAX_FRAME_SIZE, frame_type};
use trevrpc::server::Server;
use trevrpc::{Metadata, RpcHeaders, RpcKind, Status};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);
/// The pause between the parts of a message.
const PAUSE: Duration = Duration::from_millis(100);
/// The least time a client has to measure between the parts of a message the server wrote
/// [`PAUSE`] apart: a quarter of it.
const LEAST: Duration = Duration::from_millis(25);
const METHOD: &str = "Timed";

/// A native QUIC server that runs a script for the first call it accepts.
struct Scripted {
    addr: SocketAddr,
    cert: CertificateDer<'static>,
    _endpoint: quinn::Endpoint,
    _task: JoinHandle<()>,
}

/// Starts a server that reads the REQUEST of its first call and then runs `script` on the call's
/// streams. The connection stays open until the client is done with it.
fn spawn_scripted<F, Fut>(script: F) -> TestResult<Scripted>
where
    F: FnOnce(quinn::SendStream, quinn::RecvStream) -> Fut + Send + 'static,
    Fut: Future<Output = TestResult> + Send + 'static,
{
    let (cert, tls) = support::self_signed()?;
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
        let Ok((send, mut recv)) = connection.accept_bi().await else {
            return;
        };
        if support::read_request(&mut recv).await.is_err() {
            return;
        }
        // A script that fails ends the call, which the client's test reports.
        let _ = script(send, recv).await;
        connection.closed().await;
    });
    Ok(Scripted {
        addr,
        cert,
        _endpoint: endpoint,
        _task: task,
    })
}

async fn connect_quic(
    addr: SocketAddr,
    cert: &CertificateDer<'static>,
) -> TestResult<(quinn::Endpoint, QuicTransport)> {
    let config = ChannelConfig::new().quic_config(support::client_tls(cert, &[trevrpc::ALPN])?)?;
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(config);
    let connection = endpoint.connect(addr, "localhost")?.await?;
    Ok((endpoint, QuicTransport::new(connection)))
}

fn reply(len: usize) -> Vec<u8> {
    HelloReply {
        message: "m".repeat(len),
    }
    .encode_to_vec()
}

fn message_frame(body: &[u8]) -> TestResult<Vec<u8>> {
    Ok(framing::encode_message_frame(body, DEFAULT_MAX_FRAME_SIZE)?)
}

fn ok_status() -> TestResult<Vec<u8>> {
    Ok(framing::encode_protobuf_frame(
        frame_type::STATUS,
        &trevrpc::RpcStatus::from(Status::ok()),
        DEFAULT_MAX_FRAME_SIZE,
    )?)
}

/// Writes `message` in two parts, cut after `cut` bytes with a pause between them, then the
/// terminal STATUS, and finishes the stream.
async fn write_in_two_parts(mut send: quinn::SendStream, message: &[u8], cut: usize) -> TestResult {
    let (first, rest) = message.split_at(cut);
    support::write_raw(&mut send, first).await?;
    tokio::time::sleep(PAUSE).await;
    support::write_raw(&mut send, rest).await?;
    support::write_raw(&mut send, &ok_status()?).await?;
    send.finish()?;
    Ok(())
}

fn timed() -> CallOptions {
    CallOptions::new().with_message_timing()
}

async fn server_streaming(
    transport: &QuicTransport,
    options: CallOptions,
) -> TestResult<trevrpc::client::ResponseStream<HelloReply>> {
    Ok(
        trevrpc::client::server_streaming::<_, HelloRequest, HelloReply, _>(
            transport,
            &support::greeter_path(METHOD),
            &HelloRequest::default(),
            options,
            Prost,
        )
        .await?,
    )
}

#[track_caller]
fn check(timing: &MessageTiming, wire_size: usize, later_bytes: usize, apart: Option<Duration>) {
    assert_eq!(
        (timing.wire_size, timing.later_bytes),
        (wire_size, later_bytes)
    );
    let took = timing.last_byte_at.duration_since(timing.first_byte_at);
    match apart {
        Some(apart) => assert!(took >= apart, "took {took:?}, less than {apart:?}"),
        None => assert_eq!(took, Duration::ZERO, "the message came in one read"),
    }
}

#[tokio::test]
async fn a_message_written_in_two_parts_reports_the_pause_between_them() -> TestResult {
    let frame = message_frame(&reply(100))?;
    let sent = frame.clone();
    let server =
        spawn_scripted(
            move |send, _recv| async move { write_in_two_parts(send, &sent, 10).await },
        )?;
    let (_endpoint, transport) = connect_quic(server.addr, &server.cert).await?;

    let mut response = server_streaming(&transport, timed()).await?;
    let (message, timing) = within!(TEST_TIMEOUT, response.recv_timed())??.ok_or("no message")?;
    ensure_eq!(message.message.len(), 100);
    check(
        &timing.ok_or("no timing")?,
        frame.len(),
        frame.len() - 10,
        Some(LEAST),
    );
    ensure!(within!(TEST_TIMEOUT, response.recv_timed())??.is_none());
    Ok(())
}

#[tokio::test]
async fn a_message_that_came_in_one_read_has_equal_times_and_no_later_bytes() -> TestResult {
    let frame = message_frame(&reply(40))?;
    let sent = frame.clone();
    let server = spawn_scripted(move |mut send, _recv| async move {
        // The message and the STATUS in one write.
        let bytes = [sent, ok_status()?].concat();
        support::write_raw(&mut send, &bytes).await?;
        send.finish()?;
        Ok(())
    })?;
    let (_endpoint, transport) = connect_quic(server.addr, &server.cert).await?;

    let mut response = server_streaming(&transport, timed()).await?;
    let (_, timing) = within!(TEST_TIMEOUT, response.recv_timed())??.ok_or("no message")?;
    check(&timing.ok_or("no timing")?, frame.len(), 0, None);
    Ok(())
}

#[tokio::test]
async fn the_frames_before_a_message_are_left_out_of_its_timing() -> TestResult {
    let frame = message_frame(&reply(40))?;
    let sent = frame.clone();
    let server = spawn_scripted(move |mut send, _recv| async move {
        // HEADERS and an unknown frame, then the message a pause later.
        let headers = framing::encode_protobuf_frame(
            frame_type::HEADERS,
            &RpcHeaders {
                metadata: Metadata::from([("x-h".to_owned(), b"1".to_vec())]),
            },
            DEFAULT_MAX_FRAME_SIZE,
        )?;
        support::write_raw(&mut send, &headers).await?;
        support::write_grease(&mut send, &[7; 9]).await?;
        tokio::time::sleep(PAUSE).await;
        support::write_raw(&mut send, &sent).await?;
        support::write_raw(&mut send, &ok_status()?).await?;
        send.finish()?;
        Ok(())
    })?;
    let (_endpoint, transport) = connect_quic(server.addr, &server.cert).await?;

    let mut response = server_streaming(&transport, timed()).await?;
    let (_, timing) = within!(TEST_TIMEOUT, response.recv_timed())??.ok_or("no message")?;
    // The message is a frame of its own, in a read of its own.
    check(&timing.ok_or("no timing")?, frame.len(), 0, None);
    Ok(())
}

#[tokio::test]
async fn a_call_without_the_option_gets_no_timing_for_any_message() -> TestResult {
    let frame = message_frame(&reply(100))?;
    let server = spawn_scripted(move |send, _recv| async move {
        // Two messages, the first in two parts.
        let mut send = send;
        let (head, tail) = frame.split_at(10);
        support::write_raw(&mut send, head).await?;
        tokio::time::sleep(PAUSE).await;
        support::write_raw(&mut send, tail).await?;
        support::write_raw(&mut send, &frame).await?;
        support::write_raw(&mut send, &ok_status()?).await?;
        send.finish()?;
        Ok(())
    })?;
    let (_endpoint, transport) = connect_quic(server.addr, &server.cert).await?;

    // The timed variants return no timing, and the plain stream is the same as ever.
    let mut response = server_streaming(&transport, CallOptions::new()).await?;
    let mut received = 0;
    while let Some((message, timing)) = within!(TEST_TIMEOUT, response.recv_timed())?? {
        ensure_eq!(message.message.len(), 100);
        ensure!(timing.is_none(), "{timing:?}");
        received += 1;
    }
    ensure_eq!(received, 2);
    Ok(())
}

#[tokio::test]
async fn the_timed_adapter_and_the_plain_stream_yield_the_same_messages() -> TestResult {
    let frame = message_frame(&reply(30))?;
    let server = spawn_scripted(move |mut send, _recv| async move {
        let bytes = [frame.clone(), frame, ok_status()?].concat();
        support::write_raw(&mut send, &bytes).await?;
        send.finish()?;
        Ok(())
    })?;
    let (_endpoint, transport) = connect_quic(server.addr, &server.cert).await?;

    let response = server_streaming(&transport, timed()).await?;
    let mut messages = response.timed();
    let mut count = 0;
    while let Some(item) = within!(TEST_TIMEOUT, messages.next())? {
        let (message, timing) = item?;
        ensure_eq!(message.message.len(), 30);
        ensure!(timing.is_some());
        count += 1;
    }
    ensure_eq!(count, 2);
    // The status is still there for whoever wants it.
    let response = messages.into_inner();
    ensure!(response.terminal_status().is_some_and(Status::is_ok));
    Ok(())
}

#[tokio::test]
async fn a_bidirectional_call_times_a_message_when_it_arrives_not_when_it_is_received() -> TestResult
{
    let frame = message_frame(&reply(100))?;
    let sent = frame.clone();
    let server = spawn_scripted(move |send, mut recv| async move {
        write_in_two_parts(send, &sent, 10).await?;
        // Keep reading so the client's request stream stays open until the client is done.
        let mut buffer = [0_u8; 64];
        while matches!(recv.read(&mut buffer).await, Ok(Some(_))) {}
        Ok(())
    })?;
    let (_endpoint, transport) = connect_quic(server.addr, &server.cert).await?;

    let mut call = trevrpc::client::bidirectional_streaming::<_, HelloRequest, HelloReply, _>(
        &transport,
        &support::greeter_path(METHOD),
        timed(),
        Prost,
    )
    .await?;
    // The call reads its response ahead of the caller: the message is read as it arrives, however
    // late the caller asks for it. It is all there a pause after the call started, and the caller
    // asks three pauses after that: the check below wants half that gap, and the other half is
    // room for a late read.
    tokio::time::sleep(PAUSE * 4).await;
    let received = Instant::now();
    let (_, timing) = within!(TEST_TIMEOUT, call.recv_timed())??.ok_or("no message")?;
    let timing = timing.ok_or("no timing")?;
    check(&timing, frame.len(), frame.len() - 10, Some(LEAST));
    ensure!(
        timing.last_byte_at + PAUSE * 3 / 2 <= received,
        "the message was timed when it was received, not when it arrived"
    );
    call.close_send()?;
    Ok(())
}

/// A server that sends one reply to every call.
async fn serve_replies() -> TestResult<Serving> {
    let mut server = Server::new();
    server.route_streaming(
        support::greeter_path(METHOD),
        RpcKind::ServerStreaming,
        |_body, _requests| async { Ok(trevrpc::stream::from_iter([reply(100), reply(100)])) },
    );
    support::serve(server, support::self_signed()?).await
}

#[tokio::test]
async fn timed_calls_work_over_quic_and_qmux() -> TestResult {
    let server = serve_replies().await?;
    let frame_len = message_frame(&reply(100))?.len();

    let (_endpoint, quic) = connect_quic(server.udp, &server.cert).await?;
    let qmux = QmuxTransport::connect(
        server.tcp,
        "localhost",
        support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
    )
    .await?;

    for timed_call in [true, false] {
        let options = if timed_call {
            timed()
        } else {
            CallOptions::new()
        };
        let mut responses = vec![
            trevrpc::client::server_streaming::<_, HelloRequest, HelloReply, _>(
                &quic,
                &support::greeter_path(METHOD),
                &HelloRequest::default(),
                options.clone(),
                Prost,
            )
            .await?,
            trevrpc::client::server_streaming::<_, HelloRequest, HelloReply, _>(
                &qmux,
                &support::greeter_path(METHOD),
                &HelloRequest::default(),
                options,
                Prost,
            )
            .await?,
        ];
        for response in &mut responses {
            let mut received = 0;
            while let Some((_, timing)) = within!(TEST_TIMEOUT, response.recv_timed())?? {
                received += 1;
                match timing {
                    Some(timing) => {
                        ensure!(timed_call);
                        ensure_eq!(timing.wire_size, frame_len);
                        ensure!(timing.later_bytes < timing.wire_size);
                        ensure!(timing.last_byte_at >= timing.first_byte_at);
                    }
                    None => ensure!(!timed_call),
                }
            }
            ensure_eq!(received, 2);
        }
    }
    Ok(())
}

#[tokio::test]
async fn the_option_changes_nothing_for_unary_and_client_streaming_calls() -> TestResult {
    let mut server = Server::new();
    server.route(support::greeter_path("Unary"), |body| async move {
        Ok(body.to_vec())
    });
    server.route_streaming(
        support::greeter_path("Upload"),
        RpcKind::ClientStreaming,
        |_body, requests| async move {
            let mut count = 0_u32;
            let mut requests = requests;
            while let Some(request) = requests.next().await {
                request?;
                count += 1;
            }
            Ok(trevrpc::stream::from_iter([HelloReply {
                message: count.to_string(),
            }
            .encode_to_vec()]))
        },
    );
    let server = support::serve(server, support::self_signed()?).await?;
    let (_endpoint, transport) = connect_quic(server.udp, &server.cert).await?;

    let reply = trevrpc::client::unary::<_, HelloRequest, HelloRequest, _>(
        &transport,
        &support::greeter_path("Unary"),
        &HelloRequest {
            name: "a".to_owned(),
        },
        timed(),
        Prost,
    )
    .await?;
    ensure_eq!(reply.name, "a");

    let call = trevrpc::client::client_streaming::<_, HelloRequest, HelloReply, _>(
        &transport,
        &support::greeter_path("Upload"),
        timed(),
        Prost,
    )
    .await?;
    call.send(HelloRequest::default()).await?;
    let reply = within!(TEST_TIMEOUT, call.close_and_recv())??;
    ensure_eq!(reply.message, "1");
    Ok(())
}
