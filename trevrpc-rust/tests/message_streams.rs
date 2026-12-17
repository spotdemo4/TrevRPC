//! Message streams: each message of a droppable direction on a unidirectional stream of its own,
//! over native QUIC and `WebTransport`, and the transports that have none.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::support::{self, Serving, TestResult, WireRecv, WireSend};
use futures_util::StreamExt;
use prost::Message as _;
use trevrpc::client::{CallOptions, ChannelConfig, QuicTransport};
use trevrpc::codec::Prost;
use trevrpc::framing::frame_type;
use trevrpc::server::{RouteOptions, Server, ServerOptions};
use trevrpc::{
    MessageOptions, Metadata, MethodDelivery, RpcKind, RpcRequest, Status, SupersedeFilter,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Reads every request, then echoes them all; its trailers count the requests and how many of
/// them arrived as datagrams and on message streams.
const ECHO_ALL: &str = "/ms.Echo/All";
/// Echoes each request as it arrives, so its headers are sent at once; its trailers count the
/// requests and how many of them arrived as datagrams and on message streams.
const LIVE: &str = "/ms.Echo/Live";
/// Like [`LIVE`], on a route whose messages are unreliable.
const LIVE_UNRELIABLE: &str = "/ms.Echo/LiveUnreliable";
/// Like [`LIVE`], on a route whose messages are reliable.
const LIVE_RELIABLE: &str = "/ms.Echo/LiveReliable";
/// Sends five small responses without reading its requests.
const PUSH: &str = "/ms.Echo/Push";
/// Sends a response that fills a receive window, then, when the test says so, supersedes it and
/// sends a last one.
const PUSH_AND_SUPERSEDE: &str = "/ms.Echo/PushAndSupersede";
/// Sends a response of group 3 and layer 1 that fills a receive window, then, when the test says
/// so, supersedes the groups below 2, which does not select it, and sends a message of group 4.
const PUSH_AND_SUPERSEDE_OLD_GROUPS: &str = "/ms.Echo/PushAndSupersedeOldGroups";
/// Like [`PUSH_AND_SUPERSEDE_OLD_GROUPS`], but supersedes layer 1 and above, which selects it.
const PUSH_AND_SUPERSEDE_LAYER: &str = "/ms.Echo/PushAndSupersedeLayer";

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(bytes = "vec", tag = "1")]
    data: Vec<u8>,
}

fn blob(data: &[u8]) -> Blob {
    Blob {
        data: data.to_vec(),
    }
}

fn counted_trailers(received: usize, datagrams: u64, streams: u64) -> Metadata {
    Metadata::from([
        ("received".to_owned(), received.to_string().into_bytes()),
        ("datagrams".to_owned(), datagrams.to_string().into_bytes()),
        ("streams".to_owned(), streams.to_string().into_bytes()),
    ])
}

fn trailer(metadata: &Metadata, key: &str) -> TestResult<u64> {
    let value = metadata
        .get(key)
        .ok_or_else(|| format!("missing trailer {key}"))?;
    Ok(std::str::from_utf8(value)?.parse()?)
}

/// Echoes each request as it arrives; the trailers it sets when the requests end count them.
fn live_echo(
    context: trevrpc::server::RequestContext,
    requests: trevrpc::BoxStream<trevrpc::Bytes>,
) -> trevrpc::BoxStream<Vec<u8>> {
    Box::pin(futures_util::stream::unfold(
        (requests, context, 0_usize),
        |(mut requests, context, received)| async move {
            match requests.next().await {
                Some(Ok(message)) => Some((
                    Ok(message.to_vec()),
                    (requests, context, received.saturating_add(1)),
                )),
                Some(Err(error)) => Some((Err(error), (requests, context, received))),
                None => {
                    let trailers = counted_trailers(
                        received,
                        context.datagram_requests_received(),
                        context.message_stream_requests_received(),
                    );
                    for (key, value) in trailers {
                        let _ = context.set_response_metadata(&key, value);
                    }
                    None
                }
            }
        },
    ))
}

/// What the test tells the server's handlers, and what they tell the test, instead of either
/// waiting for a time to pass.
#[derive(Clone, Default)]
struct Signals {
    /// The `ECHO_ALL` handler tells the test it has its first request message.
    first_request: Arc<tokio::sync::Notify>,
    /// The `ECHO_ALL` handler tells the test that the request stream has ended with its
    /// `STREAM_COUNT`: the server has read the count and the FIN on the call's stream.
    requests_ended: Arc<tokio::sync::Notify>,
    /// The test tells the `PUSH_AND_SUPERSEDE` handler to supersede its response.
    supersede: Arc<tokio::sync::Notify>,
}

fn register_routes(server: &mut Server, signals: &Signals) {
    for (path, delivery) in [
        (LIVE, MethodDelivery::DROPPABLE),
        (LIVE_UNRELIABLE, MethodDelivery::UNRELIABLE),
        (LIVE_RELIABLE, MethodDelivery::RELIABLE),
    ] {
        server.route_streaming_with_options(
            path,
            RpcKind::BidirectionalStreaming,
            RouteOptions::new().with_delivery(delivery),
            |context, _body, requests| async move { Ok(live_echo(context, requests)) },
        );
    }
    let first_request = Arc::clone(&signals.first_request);
    let requests_ended = Arc::clone(&signals.requests_ended);
    server.route_streaming_with_options(
        ECHO_ALL,
        RpcKind::BidirectionalStreaming,
        RouteOptions::new().with_delivery(MethodDelivery::DROPPABLE),
        move |context, _body, mut requests| {
            let first_request = Arc::clone(&first_request);
            let requests_ended = Arc::clone(&requests_ended);
            async move {
                let watching = context.clone();
                let watcher = tokio::spawn(async move {
                    watching.request_stream_count().await;
                    requests_ended.notify_one();
                });
                let mut messages = Vec::new();
                while let Some(message) = requests.next().await {
                    messages.push(message?);
                    if messages.len() == 1 {
                        first_request.notify_one();
                    }
                }
                watcher.abort();
                let trailers = counted_trailers(
                    messages.len(),
                    context.datagram_requests_received(),
                    context.message_stream_requests_received(),
                );
                for (key, value) in trailers {
                    context.set_response_metadata(&key, value)?;
                }
                Ok(trevrpc::stream::from_iter(
                    messages.into_iter().map(Vec::from),
                ))
            }
        },
    );
    server.route_streaming_with_options(
        PUSH,
        RpcKind::BidirectionalStreaming,
        RouteOptions::new().with_delivery(MethodDelivery::DROPPABLE),
        |_context, _body, requests| async move {
            drop(requests);
            Ok(trevrpc::stream::from_iter(
                (0..5).map(|index| format!("m{index}").into_bytes()),
            ))
        },
    );
    let supersede = Arc::clone(&signals.supersede);
    server.route_streaming_with_options(
        PUSH_AND_SUPERSEDE,
        RpcKind::BidirectionalStreaming,
        RouteOptions::new().with_delivery(MethodDelivery::DROPPABLE),
        move |context, _body, requests| {
            let supersede = Arc::clone(&supersede);
            async move {
                drop(requests);
                // The first response is larger than the client's receive window for it, which
                // nothing reads: it is half written when the test says to give up on it. The
                // handler supersedes it then, and sends the final response after that.
                let responses: trevrpc::stream::BoxStream<Vec<u8>> =
                    Box::pin(futures_util::stream::unfold(0_u8, move |step| {
                        let supersede = Arc::clone(&supersede);
                        let context = context.clone();
                        async move {
                            match step {
                                0 => Some((Ok(vec![1_u8; 200 * 1024]), 1)),
                                1 => {
                                    supersede.notified().await;
                                    context.supersede_responses();
                                    Some((Ok(b"final".to_vec()), 2))
                                }
                                _ => None,
                            }
                        }
                    }));
                Ok(responses)
            }
        },
    );
    route_tagged_supersede(
        server,
        PUSH_AND_SUPERSEDE_OLD_GROUPS,
        signals,
        &OLDER_THAN_GROUP_2,
    );
    route_tagged_supersede(server, PUSH_AND_SUPERSEDE_LAYER, signals, &FROM_LAYER_1);
}

const OLDER_THAN_GROUP_2: [SupersedeFilter; 1] = [SupersedeFilter::before_group(2)];
const FROM_LAYER_1: [SupersedeFilter; 1] = [SupersedeFilter::from_layer(1)];

/// A route whose handler tags a response that fills a receive window with group 3 and layer 1, and
/// then, when the test says so, supersedes the unfinished responses that `filters` select and
/// sends a small one of group 4.
fn route_tagged_supersede(
    server: &mut Server,
    path: &str,
    signals: &Signals,
    filters: &'static [SupersedeFilter],
) {
    let supersede = Arc::clone(&signals.supersede);
    server.route_streaming_with_options(
        path,
        RpcKind::BidirectionalStreaming,
        RouteOptions::new().with_delivery(MethodDelivery::DROPPABLE),
        move |context, _body, requests| {
            let supersede = Arc::clone(&supersede);
            async move {
                drop(requests);
                let responses: trevrpc::stream::BoxStream<Vec<u8>> =
                    Box::pin(futures_util::stream::unfold(0_u8, move |step| {
                        let supersede = Arc::clone(&supersede);
                        let context = context.clone();
                        async move {
                            // The options are set right before the stream yields the message
                            // they are for.
                            match step {
                                0 => {
                                    context.set_message_options(
                                        MessageOptions::new().with_group(3).with_layer(1),
                                    );
                                    Some((Ok(vec![1_u8; 200 * 1024]), 1))
                                }
                                1 => {
                                    supersede.notified().await;
                                    context.supersede_responses_matching(filters);
                                    context
                                        .set_message_options(MessageOptions::new().with_group(4));
                                    Some((Ok(b"mid".to_vec()), 2))
                                }
                                _ => None,
                            }
                        }
                    }));
                Ok(responses)
            }
        },
    );
}

async fn spawn_server(options: ServerOptions) -> TestResult<Serving> {
    spawn_server_with(options, &Signals::default()).await
}

async fn spawn_server_with(options: ServerOptions, signals: &Signals) -> TestResult<Serving> {
    let mut server = Server::new();
    server.set_options(options);
    register_routes(&mut server, signals);
    support::serve(server, support::self_signed()?).await
}

fn server_options() -> ServerOptions {
    ServerOptions::new()
        .with_webtransport_enabled(true)
        .with_graceful_shutdown_timeout(Some(Duration::from_millis(500)))
}

async fn connect_quic_with(
    server: &Serving,
    config: quinn::ClientConfig,
) -> TestResult<(quinn::Endpoint, quinn::Connection)> {
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(config);
    let connection = endpoint.connect(server.udp, "localhost")?.await?;
    Ok((endpoint, connection))
}

/// A native QUIC client whose streams have receive windows of `window` bytes, which a response
/// message bigger than that fills while nothing reads it.
async fn connect_quic_with_window(
    server: &Serving,
    window: u32,
) -> TestResult<(quinn::Endpoint, quinn::Connection)> {
    let mut config = ChannelConfig::new().quic_config(support::client_tls(&server.cert, &[])?)?;
    let mut transport = quinn::TransportConfig::default();
    transport.stream_receive_window(window.into());
    transport.receive_window(window.into());
    transport.max_concurrent_uni_streams(100_u8.into());
    transport.max_concurrent_bidi_streams(0_u8.into());
    config.transport_config(Arc::new(transport));
    connect_quic_with(server, config).await
}

/// A raw connection of either wire.
///
/// The endpoint and the client are held so that they outlive the connection and the session.
#[allow(clippy::large_enum_variant)]
enum Wire {
    Quic(#[allow(dead_code)] quinn::Endpoint, quinn::Connection),
    WebTransport(
        #[allow(dead_code)] support::webtransport::Client,
        support::webtransport::Session,
    ),
}

impl Wire {
    async fn open_bi(&self) -> TestResult<(WireSend, WireRecv)> {
        Ok(match self {
            Self::Quic(_, connection) => {
                let (send, recv) = connection.open_bi().await?;
                (WireSend::Quic(send), WireRecv::Quic(recv))
            }
            Self::WebTransport(_, session) => {
                let (send, recv) = session.open_bi().await?;
                (WireSend::WebTransport(send), WireRecv::WebTransport(recv))
            }
        })
    }

    async fn accept_uni(&self) -> TestResult<WireRecv> {
        Ok(match self {
            Self::Quic(_, connection) => WireRecv::Quic(connection.accept_uni().await?),
            Self::WebTransport(_, session) => WireRecv::WebTransport(session.accept_uni().await?),
        })
    }

    async fn open_uni(&self) -> TestResult<WireSend> {
        Ok(match self {
            Self::Quic(_, connection) => WireSend::Quic(connection.open_uni().await?),
            Self::WebTransport(_, session) => WireSend::WebTransport(session.open_uni().await?),
        })
    }

    async fn close(&self) -> TestResult {
        match self {
            Self::Quic(_, connection) => connection.close(0_u32.into(), b"done"),
            Self::WebTransport(_, session) => session.close(0, "done").await?,
        }
        Ok(())
    }
}

async fn connect_wire(server: &Serving, webtransport: bool) -> TestResult<Wire> {
    if webtransport {
        let (client, session) = support::connect_webtransport(server).await?;
        Ok(Wire::WebTransport(client, session))
    } else {
        let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
        Ok(Wire::Quic(endpoint, connection))
    }
}

/// Reads a stream to its end.
async fn read_all(recv: &mut WireRecv) -> TestResult<Vec<u8>> {
    use support::RawRecv as _;
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 4096];
    while let Some(read) = recv.read_some(&mut buffer).await? {
        bytes.extend_from_slice(buffer.get(..read).ok_or("a short read")?);
    }
    Ok(bytes)
}

/// The message of the message stream `bytes` of `flow`: its prefix checked, and the one MESSAGE
/// frame after it.
fn message_of(bytes: &[u8], flow: u64) -> TestResult<Vec<u8>> {
    let (stream_type, type_len) = trevrpc::varint::decode(bytes).ok_or("no stream type")?;
    ensure_eq!(stream_type, 0);
    let rest = bytes.get(type_len..).ok_or("a short stream")?;
    let (actual, flow_len) = trevrpc::varint::decode(rest).ok_or("no flow")?;
    ensure_eq!(actual, flow);
    let frames = support::parse_frames(rest.get(flow_len..).ok_or("a short stream")?)?;
    ensure_eq!(frames.len(), 1, "{frames:?}");
    let frame = frames.into_iter().next().ok_or("no frame")?;
    ensure_eq!(frame.frame_type, frame_type::MESSAGE);
    Ok(frame.payload)
}

/// Writes the message stream of `message` for `flow`: its prefix, one MESSAGE frame, and FIN.
async fn write_message_stream(send: &mut WireSend, flow: u64, message: &[u8]) -> TestResult {
    let mut bytes = Vec::new();
    trevrpc::varint::push(&mut bytes, 0)?;
    trevrpc::varint::push(&mut bytes, flow)?;
    bytes.extend(trevrpc::framing::encode_message_frame(
        message,
        trevrpc::framing::DEFAULT_MAX_FRAME_SIZE,
    )?);
    support::write_raw(send, &bytes).await?;
    send.finish().await?;
    Ok(())
}

/// The frame types of what a response stream holds up to its STATUS, and the counts in it.
struct CallStream {
    types: Vec<u64>,
    stream_count: Option<u64>,
    datagram_count: Option<u64>,
    status: Status,
}

async fn read_call_stream(recv: &mut WireRecv) -> TestResult<CallStream> {
    let mut call = CallStream {
        types: Vec::new(),
        stream_count: None,
        datagram_count: None,
        status: Status::ok(),
    };
    loop {
        let frame = within!(
            TEST_TIMEOUT,
            support::read_any_frame(recv, trevrpc::framing::DEFAULT_MAX_FRAME_SIZE)
        )??
        .ok_or("the response ended without a STATUS")?;
        call.types.push(frame.frame_type);
        match frame.frame_type {
            frame_type::STREAM_COUNT => {
                call.stream_count = trevrpc::framing::decode_stream_count(&frame.payload);
            }
            frame_type::DATAGRAM_COUNT => {
                call.datagram_count = trevrpc::framing::decode_datagram_count(&frame.payload);
            }
            frame_type::STATUS => {
                call.status = Status::from(trevrpc::framing::decode_payload::<trevrpc::RpcStatus>(
                    &frame.payload,
                )?);
                return Ok(call);
            }
            _ => {}
        }
    }
}

fn droppable_request(path: &str, flow: u64) -> RpcRequest {
    RpcRequest::new(path)
        .with_kind(RpcKind::BidirectionalStreaming)
        .with_datagram_flow(flow)
        .with_message_streams(true)
}

/// Waits for the ANSWER of a call, which says whether the server takes request message streams.
async fn read_answer(recv: &mut WireRecv) -> TestResult<trevrpc::RpcAnswer> {
    let frame = within!(
        TEST_TIMEOUT,
        support::read_any_frame(recv, trevrpc::framing::DEFAULT_MAX_FRAME_SIZE)
    )??
    .ok_or("the response ended before the ANSWER")?;
    ensure_eq!(frame.frame_type, frame_type::ANSWER);
    Ok(trevrpc::framing::decode_payload(&frame.payload)?)
}

// ---------------------------------------------------------------------------------------------
// The server sends message streams
// ---------------------------------------------------------------------------------------------

async fn a_droppable_server_sends_each_response_on_a_stream_of_its_own(
    webtransport: bool,
) -> TestResult {
    let server = spawn_server(server_options()).await?;
    let wire = connect_wire(&server, webtransport).await?;
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(PUSH, 1)).await?;
    send.finish().await?;

    let mut messages = Vec::new();
    for _ in 0..5 {
        let mut stream = within!(TEST_TIMEOUT, wire.accept_uni())??;
        let bytes = within!(TEST_TIMEOUT, read_all(&mut stream))??;
        messages.push(message_of(&bytes, 1)?);
    }
    messages.sort();
    let expected: Vec<Vec<u8>> = (0..5)
        .map(|index| format!("m{index}").into_bytes())
        .collect();
    ensure_eq!(messages, expected);

    // The call's stream holds the ANSWER that accepts request streams, the headers, which are
    // flushed before the first message stream, and the count of the streams, before the STATUS.
    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.types,
        [
            frame_type::ANSWER,
            frame_type::HEADERS,
            frame_type::STREAM_COUNT,
            frame_type::STATUS
        ]
    );
    ensure_eq!(call.stream_count, Some(5));
    ensure_eq!(call.status.code(), trevrpc::Code::Ok);

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn native_quic_sends_droppable_responses_on_message_streams() -> TestResult {
    a_droppable_server_sends_each_response_on_a_stream_of_its_own(false).await
}

#[tokio::test]
async fn webtransport_sends_droppable_responses_on_message_streams() -> TestResult {
    a_droppable_server_sends_each_response_on_a_stream_of_its_own(true).await
}

/// A client that did not ask for message streams gets its responses on the call's stream.
#[tokio::test]
async fn a_client_that_asks_for_no_message_streams_gets_none() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    let request = droppable_request(PUSH, 1).with_message_streams(false);
    support::write_request(&mut send, &request).await?;
    send.finish().await?;

    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(call.stream_count, None);
    // Headers, five messages and the status: no ANSWER, since there is nothing to answer.
    ensure_eq!(
        call.types
            .iter()
            .filter(|kind| **kind == frame_type::MESSAGE)
            .count(),
        5
    );
    ensure!(
        !call.types.contains(&frame_type::ANSWER),
        "{:?}",
        call.types
    );
    // All five messages arrived on the call's stream, and each message is sent exactly once, so
    // none went on a message stream; the count a server writes for message streams is absent too.

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

// ---------------------------------------------------------------------------------------------
// The client sends message streams
// ---------------------------------------------------------------------------------------------

async fn a_droppable_client_sends_on_streams_once_the_server_accepted_them(
    webtransport: bool,
) -> TestResult {
    let server = spawn_server(server_options()).await?;
    let wire = connect_wire(&server, webtransport).await?;
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(ECHO_ALL, 1)).await?;

    // The server answers at dispatch, before the client has sent a message.
    let answer = read_answer(&mut recv).await?;
    ensure!(answer.message_streams, "{answer:?}");

    // Messages sent before the answer travel on the call's stream; these go on streams of their
    // own, whatever the order they arrive in.
    support::write_message(&mut send, b"on the call's stream").await?;
    for index in 0..4_u8 {
        let mut stream = wire.open_uni().await?;
        write_message_stream(&mut stream, 1, &[b'a'.saturating_add(index)]).await?;
    }
    // The count of the streams, then the end of the requests: the server waits for all four.
    let mut count = Vec::new();
    trevrpc::framing::put_stream_count_frame(&mut count, 4)?;
    support::write_raw(&mut send, &count).await?;
    send.finish().await?;

    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::Ok,
        "{}",
        call.status.message()
    );
    ensure_eq!(trailer(call.status.metadata(), "received")?, 5);
    ensure_eq!(trailer(call.status.metadata(), "streams")?, 4);
    ensure_eq!(trailer(call.status.metadata(), "datagrams")?, 0);

    // The echoes come back on message streams too.
    let mut echoed = Vec::new();
    for _ in 0..5 {
        let mut stream = within!(TEST_TIMEOUT, wire.accept_uni())??;
        let bytes = within!(TEST_TIMEOUT, read_all(&mut stream))??;
        echoed.push(message_of(&bytes, 1)?);
    }
    echoed.sort();
    let mut expected: Vec<Vec<u8>> = (0..4_u8)
        .map(|index| vec![b'a'.saturating_add(index)])
        .collect();
    expected.push(b"on the call's stream".to_vec());
    expected.sort();
    ensure_eq!(echoed, expected);
    ensure_eq!(call.stream_count, Some(5));

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn native_quic_takes_droppable_requests_on_message_streams_after_the_answer() -> TestResult {
    a_droppable_client_sends_on_streams_once_the_server_accepted_them(false).await
}

#[tokio::test]
async fn webtransport_takes_droppable_requests_on_message_streams_after_the_answer() -> TestResult {
    a_droppable_client_sends_on_streams_once_the_server_accepted_them(true).await
}

/// A request stream that arrives after the `STREAM_COUNT` is waited for however late it is.
#[tokio::test]
async fn the_end_of_the_requests_waits_for_the_streams_its_count_announces() -> TestResult {
    let signals = Signals::default();
    let server = spawn_server_with(server_options(), &signals).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(ECHO_ALL, 1)).await?;
    read_answer(&mut recv).await?;

    let mut count = Vec::new();
    trevrpc::framing::put_stream_count_frame(&mut count, 2)?;
    support::write_raw(&mut send, &count).await?;
    send.finish().await?;

    // The first stream arrives once the server has read the count and the FIN on the call's
    // stream, and the second only once the handler has the first one: the requests have ended
    // on the call's stream, and the call has not.
    within!(TEST_TIMEOUT, signals.requests_ended.notified())?;
    let mut first = wire.open_uni().await?;
    write_message_stream(&mut first, 1, b"late").await?;
    within!(TEST_TIMEOUT, signals.first_request.notified())?;
    let mut second = wire.open_uni().await?;
    write_message_stream(&mut second, 1, b"later").await?;

    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::Ok,
        "{}",
        call.status.message()
    );
    ensure_eq!(trailer(call.status.metadata(), "received")?, 2);
    ensure_eq!(trailer(call.status.metadata(), "streams")?, 2);

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

/// A stream that arrives after its direction ended is stopped with code 1.
#[tokio::test]
async fn a_stream_after_the_end_of_its_direction_is_stopped() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(ECHO_ALL, 1)).await?;
    read_answer(&mut recv).await?;
    // No streams were sent, so no count: the requests end at once.
    send.finish().await?;
    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(call.status.code(), trevrpc::Code::Ok);

    let Wire::Quic(_, connection) = &wire else {
        return Err("a native connection".into());
    };
    // The stream is larger than the server's window for it, so it stays unfinished until the
    // server stops it.
    let mut late = connection.open_uni().await?;
    let mut prefix = vec![0x00, 0x01];
    prefix.extend(vec![0_u8; 8 * 1024 * 1024]);
    let written = within!(TEST_TIMEOUT, late.write_all(&prefix))?;
    ensure!(
        matches!(written, Err(quinn::WriteError::Stopped(code)) if code.into_inner() == 1),
        "{written:?}"
    );

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

/// Streams of unknown types, of flow 0 and of flows that do not exist are stopped, and the call
/// goes on.
#[tokio::test]
async fn streams_that_belong_to_no_call_are_stopped_and_the_call_goes_on() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(ECHO_ALL, 1)).await?;
    read_answer(&mut recv).await?;
    let Wire::Quic(_, connection) = &wire else {
        return Err("a native connection".into());
    };

    let grease = 0x1f * 3 + 0x21;
    for prefix in [
        // An unknown type, with a flow that exists.
        vec![grease, 0x01],
        // Flow zero, and a flow no call has.
        vec![0x00, 0x00],
        vec![0x00, 0x09],
    ] {
        let mut stream = connection.open_uni().await?;
        let mut bytes = prefix.clone();
        bytes.extend(vec![0_u8; 8 * 1024 * 1024]);
        let written = within!(TEST_TIMEOUT, stream.write_all(&bytes))?;
        ensure!(
            matches!(written, Err(quinn::WriteError::Stopped(code)) if code.into_inner() == 1),
            "{prefix:?}: {written:?}"
        );
    }
    // A stream that ends before its flow ID is ignored, and so harms nothing.
    let mut short = connection.open_uni().await?;
    short.write_all(&[0x00]).await?;
    short.finish()?;

    // The call is unharmed.
    support::write_message(&mut send, b"still here").await?;
    send.finish().await?;
    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::Ok,
        "{}",
        call.status.message()
    );
    ensure_eq!(trailer(call.status.metadata(), "received")?, 1);

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

/// A request message stream that breaks the format fails the call with `InvalidArgument`.
#[tokio::test]
async fn a_malformed_request_stream_fails_the_call_with_invalid_argument() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(ECHO_ALL, 1)).await?;
    read_answer(&mut recv).await?;

    // Two messages on one stream.
    let mut stream = wire.open_uni().await?;
    let mut bytes = vec![0x00, 0x01];
    for message in [b"one", b"two"] {
        bytes.extend(trevrpc::framing::encode_message_frame(
            message,
            trevrpc::framing::DEFAULT_MAX_FRAME_SIZE,
        )?);
    }
    support::write_raw(&mut stream, &bytes).await?;
    stream.finish().await?;

    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::InvalidArgument,
        "{}",
        call.status.message()
    );

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

/// The messages of every request stream count toward the call's message limit.
#[tokio::test]
async fn request_streams_share_the_calls_message_limit() -> TestResult {
    let server = spawn_server(server_options().with_max_stream_messages(Some(3))).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(ECHO_ALL, 1)).await?;
    read_answer(&mut recv).await?;

    // One message on the call's stream, then five on streams of their own.
    support::write_message(&mut send, b"zero").await?;
    for index in 0..5_u8 {
        let mut stream = wire.open_uni().await?;
        write_message_stream(&mut stream, 1, &[b'a' + index]).await?;
    }
    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::ResourceExhausted,
        "{}",
        call.status.message()
    );

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

/// A request stream that fails after the request FIN, while the end of the requests waits for the
/// streams its count announced, still fails the call: a stream of two messages, and one that
/// goes over the call's message limit.
async fn a_stream_that_fails_after_the_request_fin_fails_the_call(
    options: ServerOptions,
    second: Vec<u8>,
    code: trevrpc::Code,
) -> TestResult {
    let signals = Signals::default();
    let server = spawn_server_with(options, &signals).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(ECHO_ALL, 1)).await?;
    read_answer(&mut recv).await?;

    // The requests end, announcing two streams, before either arrives.
    let mut count = Vec::new();
    trevrpc::framing::put_stream_count_frame(&mut count, 2)?;
    support::write_raw(&mut send, &count).await?;
    send.finish().await?;

    // The streams come once the server has read the count and the FIN on the call's stream, the
    // bad one once the handler has the good one: the requests have ended and the call waits.
    within!(TEST_TIMEOUT, signals.requests_ended.notified())?;
    let mut good = wire.open_uni().await?;
    write_message_stream(&mut good, 1, b"fine").await?;
    within!(TEST_TIMEOUT, signals.first_request.notified())?;
    let mut bad = wire.open_uni().await?;
    support::write_raw(&mut bad, &second).await?;
    bad.finish().await?;

    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(call.status.code(), code, "{}", call.status.message());

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn a_malformed_stream_after_the_request_fin_fails_the_call() -> TestResult {
    // Two messages on one stream.
    let mut bytes = vec![0x00, 0x01];
    for message in [b"one", b"two"] {
        bytes.extend(trevrpc::framing::encode_message_frame(
            message,
            trevrpc::framing::DEFAULT_MAX_FRAME_SIZE,
        )?);
    }
    a_stream_that_fails_after_the_request_fin_fails_the_call(
        server_options(),
        bytes,
        trevrpc::Code::InvalidArgument,
    )
    .await
}

#[tokio::test]
async fn a_stream_over_the_limit_after_the_request_fin_fails_the_call() -> TestResult {
    let mut bytes = vec![0x00, 0x01];
    bytes.extend(trevrpc::framing::encode_message_frame(
        b"over",
        trevrpc::framing::DEFAULT_MAX_FRAME_SIZE,
    )?);
    a_stream_that_fails_after_the_request_fin_fails_the_call(
        server_options().with_max_stream_messages(Some(1)),
        bytes,
        trevrpc::Code::ResourceExhausted,
    )
    .await
}

/// Sixteen streams a call has open at once are all read, however little connection credit the
/// receiver has: the streams that are not read would hold it with their unread bytes, and starve
/// the ones that are, which then never finish.
#[tokio::test]
async fn sixteen_concurrent_large_streams_complete_on_a_small_window() -> TestResult {
    // One frame of 32 KiB per connection, and messages of 20 KiB, 16 of them.
    let server = spawn_server(
        server_options()
            .with_max_frame_size(32 * 1024)
            .with_max_concurrent_streams_per_connection(None),
    )
    .await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(ECHO_ALL, 1)).await?;
    read_answer(&mut recv).await?;
    let mut count = Vec::new();
    trevrpc::framing::put_stream_count_frame(&mut count, 16)?;
    support::write_raw(&mut send, &count).await?;
    send.finish().await?;

    let Wire::Quic(_, connection) = &wire else {
        return Err("a native connection".into());
    };
    let message = |index: u8| -> TestResult<Vec<u8>> {
        let mut bytes = vec![0x00, 0x01];
        bytes.extend(trevrpc::framing::encode_message_frame(
            &vec![index; 20 * 1024],
            32 * 1024,
        )?);
        Ok(bytes)
    };

    // Eight streams the receiver starts to read: the start of each message, which fills the
    // connection's credit until the receiver has read it.
    let mut started = Vec::new();
    for index in 0..8_u8 {
        let mut stream = connection.open_uni().await?;
        stream
            .write_all(message(index)?.get(..4096).ok_or("short")?)
            .await?;
        started.push((index, stream));
    }
    // Eight more, whole. They get the credit the receiver frees by reading the first eight, and
    // hold it unread while they wait to be read: the test goes on once they have taken all of it.
    let absorbed = Arc::new(AtomicUsize::new(0));
    let progress = Arc::new(tokio::sync::Notify::new());
    let mut writers = tokio::task::JoinSet::new();
    for index in 8..16_u8 {
        let mut stream = connection.open_uni().await?;
        let bytes = message(index)?;
        let (absorbed, progress) = (Arc::clone(&absorbed), Arc::clone(&progress));
        writers.spawn(async move {
            let mut rest = bytes.as_slice();
            while !rest.is_empty() {
                let written = stream.write(rest).await?;
                absorbed.fetch_add(written, Ordering::SeqCst);
                progress.notify_one();
                rest = rest.get(written..).ok_or("short")?;
            }
            stream.finish()?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        });
    }
    within!(TEST_TIMEOUT, async {
        while absorbed.load(Ordering::SeqCst) < 32 * 1024 {
            progress.notified().await;
        }
    })?;
    // The rest of the first eight can come only if the other eight are read.
    for (index, mut stream) in started {
        let bytes = message(index)?;
        writers.spawn(async move {
            stream.write_all(bytes.get(4096..).ok_or("short")?).await?;
            stream.finish()?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        });
    }
    within!(TEST_TIMEOUT, async {
        while let Some(done) = writers.join_next().await {
            done??;
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })??;
    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::Ok,
        "{}",
        call.status.message()
    );
    ensure_eq!(trailer(call.status.metadata(), "received")?, 16);

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

// ---------------------------------------------------------------------------------------------
// Abandoning
// ---------------------------------------------------------------------------------------------

/// A handler that supersedes its responses resets the streams that are not delivered, and the
/// `STREAM_COUNT` leaves them out.
#[tokio::test]
async fn superseding_responses_resets_the_unfinished_streams_and_leaves_them_out_of_the_count()
-> TestResult {
    let signals = Signals::default();
    let server = spawn_server_with(server_options(), &signals).await?;
    // The client's streams hold 16 KiB, so a response of 200 KiB that nothing reads fills its.
    let (endpoint, connection) = connect_quic_with_window(&server, 16 * 1024).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(PUSH_AND_SUPERSEDE, 1)).await?;
    send.finish().await?;

    // The first stream is the big response; nothing reads it until it has been reset. It is half
    // written as soon as it has arrived, so that is when the handler gives up on it.
    let mut big = within!(TEST_TIMEOUT, wire.accept_uni())??;
    signals.supersede.notify_one();
    let mut last = within!(TEST_TIMEOUT, wire.accept_uni())??;
    let reset = within!(TEST_TIMEOUT, read_all(&mut big))?;
    let error = reset.err().ok_or("the big response was delivered")?;
    ensure!(error.to_string().contains('1'), "{error}");
    let bytes = within!(TEST_TIMEOUT, read_all(&mut last))??;
    ensure_eq!(message_of(&bytes, 1)?, b"final".to_vec());

    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::Ok,
        "{}",
        call.status.message()
    );
    // Only the stream that finished is counted.
    ensure_eq!(call.stream_count, Some(1));

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

/// A handler that supersedes by group abandons the unfinished responses of older groups only: the
/// one that its filter does not select, which is being written, is still delivered whole, and so
/// is the newer one.
#[tokio::test]
async fn a_handler_superseding_older_groups_leaves_the_response_of_a_newer_group_to_finish()
-> TestResult {
    let signals = Signals::default();
    let server = spawn_server_with(server_options(), &signals).await?;
    let (endpoint, connection) = connect_quic_with_window(&server, 16 * 1024).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(
        &mut send,
        &droppable_request(PUSH_AND_SUPERSEDE_OLD_GROUPS, 1),
    )
    .await?;
    send.finish().await?;

    // The big response of group 3 is half written once it has arrived: the handler supersedes
    // the groups below 2 then, which leaves it alone.
    let mut big = within!(TEST_TIMEOUT, wire.accept_uni())??;
    signals.supersede.notify_one();
    // The writer takes the messages in order, so the newer one waits for the big one to finish.
    let bytes = within!(TEST_TIMEOUT, read_all(&mut big))??;
    ensure!(bytes.len() > 200 * 1024, "{}", bytes.len());
    let mut mid = within!(TEST_TIMEOUT, wire.accept_uni())??;
    let bytes = within!(TEST_TIMEOUT, read_all(&mut mid))??;
    ensure_eq!(message_of(&bytes, 1)?, b"mid".to_vec());

    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::Ok,
        "{}",
        call.status.message()
    );
    ensure_eq!(call.stream_count, Some(2));

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

/// A handler that supersedes by layer abandons the unfinished response that was tagged with that
/// layer, and not the newer one of layer 0.
#[tokio::test]
async fn a_handler_superseding_a_layer_resets_the_unfinished_responses_that_were_tagged_with_it()
-> TestResult {
    let signals = Signals::default();
    let server = spawn_server_with(server_options(), &signals).await?;
    let (endpoint, connection) = connect_quic_with_window(&server, 16 * 1024).await?;
    let wire = Wire::Quic(endpoint, connection);
    let (mut send, mut recv) = wire.open_bi().await?;
    support::write_request(&mut send, &droppable_request(PUSH_AND_SUPERSEDE_LAYER, 1)).await?;
    send.finish().await?;

    let mut big = within!(TEST_TIMEOUT, wire.accept_uni())??;
    signals.supersede.notify_one();
    let mut mid = within!(TEST_TIMEOUT, wire.accept_uni())??;
    let reset = within!(TEST_TIMEOUT, read_all(&mut big))?;
    let error = reset.err().ok_or("the big response was delivered")?;
    ensure!(error.to_string().contains('1'), "{error}");
    let bytes = within!(TEST_TIMEOUT, read_all(&mut mid))??;
    ensure_eq!(message_of(&bytes, 1)?, b"mid".to_vec());

    let call = read_call_stream(&mut recv).await?;
    ensure_eq!(
        call.status.code(),
        trevrpc::Code::Ok,
        "{}",
        call.status.message()
    );
    ensure_eq!(call.stream_count, Some(1));

    wire.close().await?;
    server.stop(TEST_TIMEOUT).await
}

/// The messages that no filter selects of a client's superseding are never abandoned: here the
/// base layer messages, whatever the layer 1 ones around them go through.
#[tokio::test]
async fn a_client_superseding_a_layer_keeps_every_message_of_the_lower_layers() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let transport = QuicTransport::new(connection.clone());
    let options = CallOptions::new().with_delivery(MethodDelivery::DROPPABLE);
    let mut call = trevrpc::client::bidirectional_streaming::<_, Blob, Blob, _>(
        &transport, LIVE, options, Prost,
    )
    .await?;
    // The headers come after the answer, which the client has then read.
    call.send(blob(b"first")).await?;
    within!(TEST_TIMEOUT, call.headers())??;

    let rounds = 25_usize;
    for round in 0..rounds {
        let key = format!("key {round}").into_bytes();
        call.send_with(
            blob(&vec![round_marker(round); 60 * 1024]),
            MessageOptions::new().with_group(1).with_layer(1),
        )
        .await?;
        call.send_with(blob(&key), MessageOptions::new().with_group(1))
            .await?;
        call.supersede_requests_matching(&[SupersedeFilter::from_layer(1)]);
    }
    call.close_send()?;

    let mut echoed = Vec::new();
    while let Some(reply) = within!(TEST_TIMEOUT, call.recv())?? {
        echoed.push(reply.data);
    }
    for round in 0..rounds {
        let key = format!("key {round}").into_bytes();
        ensure!(echoed.contains(&key), "key {round} never arrived");
    }
    // At most the big messages that no supersede reached arrive besides.
    ensure!(echoed.len() <= 1 + 2 * rounds, "{}", echoed.len());

    connection.close(0_u32.into(), b"done");
    endpoint.wait_idle().await;
    server.stop(TEST_TIMEOUT).await
}

/// The newest request, sent after the client superseded the ones before it, always arrives, and
/// the call ends: a stream that was finished is never taken back, so the server never ends its
/// requests before the newest.
#[tokio::test]
async fn the_newest_request_after_a_supersede_always_arrives() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let transport = QuicTransport::new(connection.clone());
    let options = CallOptions::new().with_delivery(MethodDelivery::DROPPABLE);
    let mut call = trevrpc::client::bidirectional_streaming::<_, Blob, Blob, _>(
        &transport, LIVE, options, Prost,
    )
    .await?;
    // The headers come after the answer, which the client has then read.
    call.send(blob(b"first")).await?;
    within!(TEST_TIMEOUT, call.headers())??;

    let rounds = 25_usize;
    for round in 0..rounds {
        call.send(blob(&vec![round_marker(round); 60 * 1024]))
            .await?;
        call.supersede_requests();
    }
    call.send(blob(b"newest")).await?;
    call.close_send()?;

    let mut echoed = Vec::new();
    while let Some(reply) = within!(TEST_TIMEOUT, call.recv())?? {
        echoed.push(reply.data);
    }
    ensure!(
        echoed.iter().any(|data| data == b"newest"),
        "the newest request never arrived"
    );
    let status = call.terminal_status().ok_or("no terminal status")?;
    let received = trailer(status.metadata(), "received")?;
    ensure!(
        (2..=u64::try_from(rounds + 2)?).contains(&received),
        "{received}"
    );
    ensure_eq!(usize::try_from(received)?, echoed.len());

    connection.close(0_u32.into(), b"done");
    endpoint.wait_idle().await;
    server.stop(TEST_TIMEOUT).await
}

fn round_marker(round: usize) -> u8 {
    u8::try_from(round % 200).unwrap_or(0)
}

// ---------------------------------------------------------------------------------------------
// The Rust client
// ---------------------------------------------------------------------------------------------

/// A Rust client with droppable messages in both directions: everything it sends after the
/// answer travels on streams, and the echoes come back on streams.
#[tokio::test]
async fn a_rust_client_sends_and_receives_droppable_messages_on_streams() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let transport = QuicTransport::new(connection.clone());
    let options = CallOptions::new().with_delivery(MethodDelivery::DROPPABLE);
    let mut call = trevrpc::client::bidirectional_streaming::<_, Blob, Blob, _>(
        &transport, LIVE, options, Prost,
    )
    .await?;

    // The first message waits for nothing, and goes on the call's stream. The headers come after
    // the answer, which the client has then read: the rest go on streams.
    call.send(blob(b"0")).await?;
    within!(TEST_TIMEOUT, call.headers())??;
    for index in 1..10_u8 {
        call.send(blob(&[b'0' + index])).await?;
    }
    call.close_send()?;

    let mut echoed = Vec::new();
    while let Some(reply) = within!(TEST_TIMEOUT, call.recv())?? {
        echoed.push(reply.data);
    }
    echoed.sort();
    let expected: Vec<Vec<u8>> = (0..10_u8).map(|index| vec![b'0' + index]).collect();
    ensure_eq!(echoed, expected);
    let status = call.terminal_status().ok_or("no terminal status")?;
    ensure_eq!(trailer(status.metadata(), "received")?, 10);
    ensure_eq!(trailer(status.metadata(), "streams")?, 9);
    ensure_eq!(trailer(status.metadata(), "datagrams")?, 0);

    connection.close(0_u32.into(), b"done");
    endpoint.wait_idle().await;
    server.stop(TEST_TIMEOUT).await
}

/// A call that asked for message timing gets the arrival of each droppable response, the ones on
/// message streams and the one on the call's stream alike, and a call that did not gets none.
#[tokio::test]
async fn a_timed_call_gets_the_arrival_of_each_message_stream_message() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let transport = QuicTransport::new(connection.clone());
    // A message is a four-byte protobuf and a two-byte frame header; a stream's prefix is not
    // part of it.
    let wire_size = 2 + blob(b"00").encoded_len();
    for timed in [true, false] {
        let mut options = CallOptions::new().with_delivery(MethodDelivery::DROPPABLE);
        if timed {
            options = options.with_message_timing();
        }
        let mut call = trevrpc::client::bidirectional_streaming::<_, Blob, Blob, _>(
            &transport, LIVE, options, Prost,
        )
        .await?;
        call.send(blob(b"00")).await?;
        within!(TEST_TIMEOUT, call.headers())??;
        for index in 1..10_u8 {
            call.send(blob(&[b'0', b'0' + index])).await?;
        }
        call.close_send()?;

        let mut received = 0;
        while let Some((_, timing)) = within!(TEST_TIMEOUT, call.recv_timed())?? {
            received += 1;
            if timed {
                let timing = timing.ok_or("no timing")?;
                ensure_eq!(timing.wire_size, wire_size);
                ensure!(timing.later_bytes < wire_size, "{timing:?}");
                ensure!(timing.last_byte_at >= timing.first_byte_at, "{timing:?}");
            } else {
                ensure!(timing.is_none(), "{timing:?}");
            }
        }
        ensure_eq!(received, 10);
        let status = call.terminal_status().ok_or("no terminal status")?;
        ensure_eq!(trailer(status.metadata(), "streams")?, 9);
    }

    connection.close(0_u32.into(), b"done");
    endpoint.wait_idle().await;
    server.stop(TEST_TIMEOUT).await
}

/// Unreliable messages that do not fit a datagram go on message streams.
#[tokio::test]
async fn unreliable_messages_too_large_for_a_datagram_go_on_message_streams() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let transport = QuicTransport::new(connection.clone());
    let options = CallOptions::new().with_delivery(MethodDelivery::UNRELIABLE);
    let mut call = trevrpc::client::bidirectional_streaming::<_, Blob, Blob, _>(
        &transport,
        LIVE_UNRELIABLE,
        options,
        Prost,
    )
    .await?;
    let max = connection
        .max_datagram_size()
        .ok_or("the server does not accept datagrams")?;
    let large = vec![9_u8; max.saturating_mul(3)];

    call.send(blob(b"small")).await?;
    within!(TEST_TIMEOUT, call.headers())??;
    for _ in 0..3 {
        call.send(blob(&large)).await?;
    }
    call.close_send()?;

    let mut echoed = Vec::new();
    while let Some(reply) = within!(TEST_TIMEOUT, call.recv())?? {
        echoed.push(reply.data);
    }
    let large_replies = echoed.iter().filter(|data| **data == large).count();
    ensure_eq!(large_replies, 3);
    let status = call.terminal_status().ok_or("no terminal status")?;
    // The three large requests, which fit no datagram, all arrived on streams.
    ensure_eq!(trailer(status.metadata(), "streams")?, 3);

    connection.close(0_u32.into(), b"done");
    endpoint.wait_idle().await;
    server.stop(TEST_TIMEOUT).await
}

/// Over `QMux` there are no message streams, and a droppable call keeps every message on the
/// call's stream, in order.
#[tokio::test]
async fn qmux_keeps_droppable_messages_on_the_call_stream() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let transport = support::connect_qmux(server.tcp, &server.cert).await?;
    let options = CallOptions::new().with_delivery(MethodDelivery::DROPPABLE);
    let mut call = trevrpc::client::bidirectional_streaming::<_, Blob, Blob, _>(
        &transport, ECHO_ALL, options, Prost,
    )
    .await?;
    for index in 0..10_u8 {
        call.send(blob(&[index])).await?;
    }
    call.close_send()?;

    let mut echoed = Vec::new();
    while let Some(reply) = within!(TEST_TIMEOUT, call.recv())?? {
        echoed.push(reply.data);
    }
    let expected: Vec<Vec<u8>> = (0..10_u8).map(|index| vec![index]).collect();
    ensure_eq!(echoed, expected);
    let status = call.terminal_status().ok_or("no terminal status")?;
    ensure_eq!(trailer(status.metadata(), "streams")?, 0);

    transport.close();
    server.stop(TEST_TIMEOUT).await
}

/// The server takes request message streams whatever its own delivery: a route with reliable
/// responses answers on the call's stream.
#[tokio::test]
async fn request_streams_work_on_a_route_whose_responses_are_reliable() -> TestResult {
    let server = spawn_server(server_options()).await?;
    let (endpoint, connection) = support::connect_quic(server.udp, &server.cert, &[]).await?;
    let transport = QuicTransport::new(connection.clone());
    let options = CallOptions::new().with_delivery(MethodDelivery::DROPPABLE);
    let mut call = trevrpc::client::bidirectional_streaming::<_, Blob, Blob, _>(
        &transport,
        LIVE_RELIABLE,
        options,
        Prost,
    )
    .await?;
    call.send(blob(b"0")).await?;
    within!(TEST_TIMEOUT, call.headers())??;
    call.send(blob(b"1")).await?;
    call.close_send()?;
    let mut echoed = Vec::new();
    while let Some(reply) = within!(TEST_TIMEOUT, call.recv())?? {
        echoed.push(reply.data);
    }
    echoed.sort();
    ensure_eq!(echoed, vec![b"0".to_vec(), b"1".to_vec()]);

    connection.close(0_u32.into(), b"done");
    endpoint.wait_idle().await;
    server.stop(TEST_TIMEOUT).await
}
