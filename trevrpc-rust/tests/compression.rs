//! Compressed messages end to end: the frames a Rust server and a Rust client put on the wire,
//! and compressed calls over QUIC and `QMux` over TLS, per message and with stream compression.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::support::{self, Serving, TestResult};
use futures_util::StreamExt;
use quinn::rustls::pki_types::CertificateDer;
use trevrpc::client::{
    ChannelConfig, MessageTypes, QuicTransport, StreamingRpcTransport, TransportPolicy,
};
use trevrpc::framing::{decode_payload, encode_message_frame, encode_protobuf_frame, frame_type};
use trevrpc::server::{RouteOptions, Server, ServerOptions};
use trevrpc::wire::DictionaryInfo;
use trevrpc::{
    CompressMessages, CompressStream, Compression, Dictionary, Metadata, RpcAnswer, RpcKind,
    RpcRequest, RpcStatus,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);
const UNARY: &str = "/test.Compressed/Echo";
const BIDI: &str = "/test.Compressed/Chat";
/// A bidirectional route that allows stream compression and reports, in its trailing metadata,
/// how many requests arrived stream-compressed.
const STREAM: &str = "/test.Compressed/Stream";
/// `STREAM` with droppable delivery in both directions, which the schema would never stream-compress.
const DROPPABLE_STREAM: &str = "/test.Compressed/DroppableStream";
const STREAM_COMPRESSED_KEY: &str = "stream-compressed";
const FIELD_COMPRESSED_KEY: &str = "field-compressed";
/// A client-streaming route that allows stream compression, answers with the concatenation of
/// its requests, and reports, in its trailing metadata, how many arrived stream-compressed.
const UPLOAD: &str = "/test.Compressed/Upload";
/// `UPLOAD` and `STREAM` registered without stream compression, as a server built from a schema
/// without `COMPRESSION_STREAM` would: the server refuses optimistic calls to them.
const REFUSING_UPLOAD: &str = "/test.Compressed/RefusingUpload";
const REFUSING_STREAM: &str = "/test.Compressed/RefusingStream";
/// A unary route whose messages may be compressed without a dictionary, as the schema's
/// `COMPRESSION_MESSAGE` asks; its type has none. It reports in its trailing metadata, under
/// [`PLAIN_COMPRESSED_KEY`], how many requests arrived so.
const PLAIN: &str = "/test.Compressed/Plain";
const PLAIN_TYPE: &str = "test.Plain";
const PLAIN_COMPRESSED_KEY: &str = "plain-compressed";
/// The type the test dictionary compresses: its samples are the JSON documents [`sample`] writes.
const MESSAGE_TYPE: &str = "test.Echo";

#[derive(Clone, PartialEq, Eq, prost::Message)]
struct Echo {
    #[prost(string, tag = "1")]
    value: String,
}

fn sample(i: u32) -> Echo {
    Echo {
        value: format!(
            r#"{{"service":"search","region":"us-east-1","status":404,"latency_ms":{}}}"#,
            100_u32.saturating_add(i)
        ),
    }
}

/// A message long enough to be compressed without a dictionary.
fn long_sample(i: u32) -> Echo {
    Echo {
        value: sample(i).value.repeat(8),
    }
}

fn vector(name: &str) -> TestResult<Vec<u8>> {
    let line = include_str!("../../testdata/zstd-golden-vectors.txt")
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name} = ")))
        .ok_or_else(|| format!("no vector {name}"))?;
    line.as_bytes()
        .chunks(2)
        .map(|pair| Ok(u8::from_str_radix(std::str::from_utf8(pair)?, 16)?))
        .collect()
}

fn dictionary_info() -> TestResult<DictionaryInfo> {
    Ok(DictionaryInfo {
        id: 1,
        fingerprint: vector("dict.d1.fingerprint")?,
    })
}

fn compression() -> TestResult<Compression> {
    Ok(Compression::new().with_dictionary(
        Dictionary::new(vector("dict.d1.dictionary")?).with_messages([MESSAGE_TYPE]),
    ))
}

/// How many calls the authorizer and the interceptor of a server saw, and how many reached a
/// refusing route's handler.
#[derive(Default)]
struct Counts {
    authorized: Arc<AtomicUsize>,
    intercepted: Arc<AtomicUsize>,
    handled: Arc<AtomicUsize>,
}

/// Request metadata that makes [`CountingAuthorizer`] reject the call.
const DENY_KEY: &str = "deny";

/// The extension [`CountingAuthorizer`] passes to the handler.
#[derive(Clone)]
struct Authorized;

/// Counts the calls it sees, rejects those with [`DENY_KEY`] metadata, and passes [`Authorized`]
/// to the handlers of the others.
struct CountingAuthorizer(Arc<AtomicUsize>);

#[trevrpc::async_trait]
impl trevrpc::server::Authorizer for CountingAuthorizer {
    async fn authorize(
        &self,
        request: &trevrpc::server::AuthorizationRequest<'_>,
    ) -> Result<(), trevrpc::Status> {
        self.authorize_with_extensions(request, &mut http::Extensions::new())
            .await
    }

    async fn authorize_with_extensions(
        &self,
        request: &trevrpc::server::AuthorizationRequest<'_>,
        extensions: &mut http::Extensions,
    ) -> Result<(), trevrpc::Status> {
        self.0.fetch_add(1, Ordering::SeqCst);
        if request.request.metadata.contains_key(DENY_KEY) {
            return Err(trevrpc::Status::unauthenticated("denied"));
        }
        extensions.insert(Authorized);
        Ok(())
    }
}

/// Counts the calls it sees, and fails those without the authorizer's [`Authorized`], which
/// every call, streaming or not, refused and replayed or not, must carry.
struct CountingInterceptor(Arc<AtomicUsize>);

#[trevrpc::async_trait]
impl trevrpc::server::Interceptor for CountingInterceptor {
    async fn intercept(
        &self,
        context: &mut trevrpc::server::RequestContext,
    ) -> Result<Option<trevrpc::server::Finish>, trevrpc::Status> {
        self.0.fetch_add(1, Ordering::SeqCst);
        if context.extensions().get::<Authorized>().is_none() {
            return Err(trevrpc::Status::internal("no authorizer extension"));
        }
        Ok(None)
    }
}

/// The concatenated values of an upload's requests, with the count of those that arrived
/// stream-compressed in the trailing metadata.
async fn concatenate(
    context: trevrpc::server::RequestContext,
    mut requests: trevrpc::BoxStream<bytes::Bytes>,
) -> trevrpc::Result<trevrpc::BoxStream<Vec<u8>>> {
    let mut value = String::new();
    while let Some(body) = requests.next().await {
        value.push_str(&<Echo as prost::Message>::decode(body?)?.value);
    }
    context.set_response_metadata(
        STREAM_COMPRESSED_KEY,
        context.stream_compressed_requests_received().to_string(),
    )?;
    context.set_response_metadata(
        FIELD_COMPRESSED_KEY,
        context.field_compressed_requests_received().to_string(),
    )?;
    let response = prost::Message::encode_to_vec(&Echo { value });
    Ok(trevrpc::stream::from_iter([response]))
}

/// Echoes each request, then reports how many arrived stream-compressed.
fn echo_and_count(
    context: trevrpc::server::RequestContext,
    requests: trevrpc::BoxStream<bytes::Bytes>,
) -> trevrpc::BoxStream<Vec<u8>> {
    let report = futures_util::stream::once(async move {
        context.set_response_metadata(
            STREAM_COMPRESSED_KEY,
            context.stream_compressed_requests_received().to_string(),
        )?;
        context.set_response_metadata(
            FIELD_COMPRESSED_KEY,
            context.field_compressed_requests_received().to_string(),
        )
    })
    .filter_map(|reported| async move {
        reported
            .err()
            .map(|status| Err(trevrpc::Error::from(status)))
    });
    Box::pin(requests.map(|body| body.map(Vec::from)).chain(report))
}

/// Serves an echo service whose routes name their message types, over QUIC and TCP.
async fn spawn_server(compression: Compression) -> TestResult<(Serving, Counts)> {
    spawn_server_with(ServerOptions::new().with_compression(compression)).await
}

async fn spawn_server_with(options: ServerOptions) -> TestResult<(Serving, Counts)> {
    let mut server = Server::new();
    server.set_options(options);
    let counts = Counts::default();
    server.set_authorizer(CountingAuthorizer(Arc::clone(&counts.authorized)));
    server.add_interceptor(CountingInterceptor(Arc::clone(&counts.intercepted)));
    server.route_with_options(
        PLAIN,
        RouteOptions::new()
            .with_message_types(PLAIN_TYPE, PLAIN_TYPE)
            .with_compress(CompressMessages::BOTH),
        |context, body| async move {
            context.set_response_metadata(
                PLAIN_COMPRESSED_KEY,
                context.plain_compressed_requests_received().to_string(),
            )?;
            Ok(Vec::from(body))
        },
    );
    let options = RouteOptions::new().with_message_types(MESSAGE_TYPE, MESSAGE_TYPE);
    server.route_with_options(UNARY, options, |_context, body| async move {
        Ok(Vec::from(body))
    });
    server.route_streaming_with_options(
        BIDI,
        RpcKind::BidirectionalStreaming,
        options,
        |_context, _body, requests| async move {
            let echoes: trevrpc::BoxStream<Vec<u8>> =
                Box::pin(requests.map(|body| body.map(Vec::from)));
            Ok(echoes)
        },
    );
    server.route_streaming_with_options(
        STREAM,
        RpcKind::BidirectionalStreaming,
        options.with_compress_stream(CompressStream::BOTH),
        |context, _body, requests| async move { Ok(echo_and_count(context, requests)) },
    );
    server.route_streaming_with_options(
        DROPPABLE_STREAM,
        RpcKind::BidirectionalStreaming,
        options
            .with_compress_stream(CompressStream::BOTH)
            .with_delivery(trevrpc::MethodDelivery::DROPPABLE),
        |context, _body, requests| async move { Ok(echo_and_count(context, requests)) },
    );
    server.route_streaming_with_options(
        UPLOAD,
        RpcKind::ClientStreaming,
        options.with_compress_stream(CompressStream::REQUESTS),
        |context, _body, requests| concatenate(context, requests),
    );
    let count = Arc::clone(&counts.handled);
    server.route_streaming_with_options(
        REFUSING_UPLOAD,
        RpcKind::ClientStreaming,
        options,
        move |context, _body, requests| {
            count.fetch_add(1, Ordering::SeqCst);
            concatenate(context, requests)
        },
    );
    let count = Arc::clone(&counts.handled);
    server.route_streaming_with_options(
        REFUSING_STREAM,
        RpcKind::BidirectionalStreaming,
        options,
        move |context, _body, requests| {
            count.fetch_add(1, Ordering::SeqCst);
            async move { Ok(echo_and_count(context, requests)) }
        },
    );
    let server = support::serve(server, support::self_signed()?).await?;
    Ok((server, counts))
}

async fn quic_connection(
    addr: SocketAddr,
    cert: &CertificateDer<'static>,
) -> TestResult<(quinn::Endpoint, quinn::Connection)> {
    let tls = support::client_tls(cert, &[trevrpc::ALPN])?;
    let config = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls)?,
    ));
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(config);
    let connection = endpoint.connect(addr, "localhost")?.await?;
    Ok((endpoint, connection))
}

/// The entry `name` of `testdata/fields-golden-vectors.txt`.
fn field_vector(name: &str) -> TestResult<Vec<u8>> {
    let line = include_str!("../../testdata/fields-golden-vectors.txt")
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name} = ")))
        .ok_or_else(|| format!("no vector {name}"))?;
    line.as_bytes()
        .chunks(2)
        .map(|pair| Ok(u8::from_str_radix(std::str::from_utf8(pair)?, 16)?))
        .collect()
}

/// The payloads of the field vector sequence `prefix`, in order.
fn field_payloads(prefix: &str) -> Vec<Vec<u8>> {
    (0..)
        .map_while(|i| field_vector(&format!("{prefix}.{i}.payload")).ok())
        .collect()
}

/// A frame as it crossed the wire.
struct RawFrame {
    frame_type: u64,
    payload: Vec<u8>,
}

fn parse_frames(mut bytes: &[u8]) -> TestResult<Vec<RawFrame>> {
    let truncated = || "truncated frame";
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        let (frame_type, type_len) = trevrpc::varint::decode(bytes).ok_or_else(truncated)?;
        let rest = bytes.get(type_len..).ok_or_else(truncated)?;
        let (len, len_len) = trevrpc::varint::decode(rest).ok_or_else(truncated)?;
        let rest = rest.get(len_len..).ok_or_else(truncated)?;
        let (payload, after) = rest
            .split_at_checked(usize::try_from(len)?)
            .ok_or_else(truncated)?;
        frames.push(RawFrame {
            frame_type,
            payload: payload.to_vec(),
        });
        bytes = after;
    }
    Ok(frames)
}

fn types(frames: &[RawFrame]) -> Vec<u64> {
    frames.iter().map(|frame| frame.frame_type).collect()
}

/// A request that queries the server and accepts dictionary 1, as a client's first call does.
fn querying_request(method: &str) -> TestResult<RpcRequest> {
    let mut request = RpcRequest::new(method);
    request.dictionary_query = vec![dictionary_info()?];
    request.accept_dictionaries = vec![1];
    Ok(request)
}

#[tokio::test]
async fn the_server_answers_and_compresses_its_responses() -> TestResult {
    let (server, _) = spawn_server(compression()?).await?;
    let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;

    let (mut send, mut recv) = connection.open_bi().await?;
    let mut bytes = encode_protobuf_frame(frame_type::REQUEST, &querying_request(UNARY)?, 1 << 20)?;
    bytes.extend(encode_message_frame(
        &prost::Message::encode_to_vec(&sample(1)),
        1 << 20,
    )?);
    send.write_all(&bytes).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
    let frames = parse_frames(&response)?;
    ensure_eq!(
        types(&frames),
        [
            frame_type::ANSWER,
            frame_type::ZSTD_MESSAGE,
            frame_type::STATUS
        ]
    );
    let answer: RpcAnswer = decode_payload(&frames[0].payload)?;
    ensure_eq!(answer.dictionaries, [dictionary_info()?]);

    // A wrong fingerprint gets an empty answer and an uncompressed response.
    let mut request = querying_request(UNARY)?;
    request.dictionary_query[0].fingerprint = b"12345678".to_vec();
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut bytes = encode_protobuf_frame(frame_type::REQUEST, &request, 1 << 20)?;
    bytes.extend(encode_message_frame(
        &prost::Message::encode_to_vec(&sample(1)),
        1 << 20,
    )?);
    send.write_all(&bytes).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
    let frames = parse_frames(&response)?;
    ensure_eq!(
        types(&frames),
        [frame_type::ANSWER, frame_type::MESSAGE, frame_type::STATUS]
    );
    let answer: RpcAnswer = decode_payload(&frames[0].payload)?;
    ensure!(answer.dictionaries.is_empty());

    // A compressed request with a dictionary the server lacks is InvalidArgument.
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut bytes = encode_protobuf_frame(frame_type::REQUEST, &RpcRequest::new(UNARY), 1 << 20)?;
    let payload = vector("bad.unknown_dictionary.payload")?;
    bytes.push(u8::try_from(frame_type::ZSTD_MESSAGE)?);
    bytes.push(u8::try_from(payload.len())?);
    bytes.extend(payload);
    send.write_all(&bytes).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
    let frames = parse_frames(&response)?;
    let status: RpcStatus = decode_payload(&frames.last().unwrap().payload)?;
    ensure_eq!(
        status.code,
        trevrpc::Code::InvalidArgument.as_u32(),
        "{status:?}"
    );

    drop(connection);
    server.stop(TEST_TIMEOUT).await
}

/// The client of a channel with compression: over QUIC or over `QMux` over TLS.
async fn compressed_channel(
    server: &Serving,
    policy: TransportPolicy,
) -> TestResult<(quinn::Endpoint, trevrpc::client::Channel)> {
    compressed_channel_with(server, policy, true).await
}

/// A channel like [`compressed_channel`]'s, which uses field compression only with `fields`, so
/// that stream compression goes with zstd alone, as clients without field compression do.
async fn compressed_channel_with(
    server: &Serving,
    policy: TransportPolicy,
    fields: bool,
) -> TestResult<(quinn::Endpoint, trevrpc::client::Channel)> {
    let config = ChannelConfig::new()
        .with_compression(compression()?)
        .with_field_compression(fields)
        .with_tcp_fallback(support::client_tls(&server.cert, &[])?)
        .with_tcp_addr(server.tcp)
        .with_transport_policy(policy);
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint
        .set_default_client_config(config.quic_config(support::client_tls(&server.cert, &[])?)?);
    let channel = trevrpc::client::Channel::connect_with_config(
        endpoint.clone(),
        server.udp,
        "localhost",
        config,
    )
    .await?;
    Ok((endpoint, channel))
}

#[tokio::test]
async fn compressed_calls_work_over_quic_and_qmux() -> TestResult {
    let (server, _) = spawn_server(compression()?).await?;
    for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
        let (_endpoint, channel) = compressed_channel(&server, policy).await?;
        for i in 0..2 {
            let reply: Echo = trevrpc::client::unary(
                &channel,
                UNARY,
                &sample(i),
                trevrpc::client::CallOptions::new(),
                trevrpc::codec::Prost,
            )
            .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
            .await?;
            ensure!(reply == sample(i), "{policy:?}: {reply:?}");
        }
        let chat = trevrpc::client::bidirectional_streaming::<_, Echo, Echo, _>(
            &channel,
            BIDI,
            trevrpc::client::CallOptions::new(),
            trevrpc::codec::Prost,
        )
        .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
        .await?;
        let (sender, mut replies) = chat.split();
        for i in 0..3 {
            sender.send(sample(i)).await?;
        }
        sender.finish()?;
        for i in 0..3 {
            let reply = within!(TEST_TIMEOUT, replies.next())?.unwrap()?;
            ensure!(reply == sample(i), "{policy:?}: {reply:?}");
        }
        ensure!(replies.next().await.is_none());
    }
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn invalid_compression_fails_at_startup() -> TestResult {
    let mut server = Server::new();
    server.set_options(ServerOptions::new().with_compression(
        Compression::new().with_dictionary(Dictionary::new(b"not a dictionary".to_vec())),
    ));
    let (_, tls) = support::self_signed()?;
    ensure!(server.quic_config(tls).is_err());
    let config = ChannelConfig::new()
        .with_compression(Compression::new().with_dictionary(Dictionary::new(Vec::new())));
    let endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let result = trevrpc::client::Channel::connect_with_config(
        endpoint,
        SocketAddr::from(([127, 0, 0, 1], 9)),
        "localhost",
        config,
    )
    .await;
    ensure!(result.is_err());
    Ok(())
}

/// The frames of one call a fake server received.
type Received = Vec<RawFrame>;

/// Decompresses a `ZSTD_MESSAGE` payload with the test dictionary, as libzstd does.
fn decompress(payload: &[u8]) -> TestResult<Vec<u8>> {
    use zstd_safe::{DCtx, DParameter, FrameFormat};
    let zstd = |code| zstd_safe::get_error_name(code).to_owned();
    let mut context = DCtx::create();
    context
        .set_parameter(DParameter::Format(FrameFormat::Magicless))
        .map_err(zstd)?;
    context
        .load_dictionary(&vector("dict.d1.dictionary")?)
        .map_err(zstd)?;
    let mut message = Vec::with_capacity(1 << 16);
    context.decompress(&mut message, payload).map_err(zstd)?;
    Ok(message)
}

/// The fake server's response to the request frames of one call: an ANSWER carrying `answer`, an
/// uncompressed echo of each request message, and an OK STATUS.
fn fake_response(frames: &[RawFrame], answer: &[DictionaryInfo]) -> TestResult<Vec<u8>> {
    let answer = RpcAnswer {
        dictionaries: answer.to_vec(),
        ..RpcAnswer::default()
    };
    let mut response = encode_protobuf_frame(frame_type::ANSWER, &answer, 1 << 20)?;
    for frame in frames {
        let message = match frame.frame_type {
            frame_type::MESSAGE => frame.payload.clone(),
            frame_type::ZSTD_MESSAGE => decompress(&frame.payload)?,
            _ => continue,
        };
        response.extend(encode_message_frame(&message, 1 << 20)?);
    }
    response.extend([u8::try_from(frame_type::STATUS)?, 0]);
    Ok(response)
}

/// Accepts one connection and answers every call with an ANSWER carrying `answer`, an echo of each
/// request message, and STATUS, recording what each call sent.
fn fake_server(
    answer: Vec<DictionaryInfo>,
) -> TestResult<(
    SocketAddr,
    CertificateDer<'static>,
    tokio::sync::mpsc::UnboundedReceiver<Received>,
)> {
    let (cert, mut tls) = support::self_signed()?;
    tls.alpn_protocols = vec![trevrpc::ALPN.to_vec()];
    let config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls)?,
    ));
    let endpoint = quinn::Endpoint::server(config, SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let addr = endpoint.local_addr()?;
    let (calls, received) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let Some(incoming) = endpoint.accept().await else {
            return;
        };
        let Ok(connection) = incoming.await else {
            return;
        };
        while let Ok((mut send, mut recv)) = connection.accept_bi().await {
            let Ok(request) = recv.read_to_end(1 << 20).await else {
                return;
            };
            let Ok(frames) = parse_frames(&request) else {
                return;
            };
            let Ok(response) = fake_response(&frames, &answer) else {
                return;
            };
            let _ = send.write_all(&response).await;
            let _ = send.finish();
            let _ = calls.send(frames);
        }
    });
    Ok((addr, cert, received))
}

#[tokio::test]
async fn the_client_queries_then_compresses_its_requests() -> TestResult {
    let (addr, cert, mut received) = fake_server(vec![dictionary_info()?])?;
    let (_endpoint, connection) = quic_connection(addr, &cert).await?;
    let transport = QuicTransport::new(connection).with_compression(&compression()?)?;
    let call = |i| {
        let transport = transport.clone();
        async move {
            let reply: Echo = trevrpc::client::unary(
                &transport,
                UNARY,
                &sample(i),
                trevrpc::client::CallOptions::new(),
                trevrpc::codec::Prost,
            )
            .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
            .await?;
            ensure_eq!(reply, sample(i));
            TestResult::Ok(())
        }
    };

    call(0).await?;
    let first = received.recv().await.unwrap();
    ensure_eq!(types(&first), [frame_type::REQUEST, frame_type::MESSAGE]);
    let request: RpcRequest = decode_payload(&first[0].payload)?;
    // The query includes compression without a dictionary, as ID 0.
    ensure_eq!(
        request.dictionary_query,
        [dictionary_info()?, DictionaryInfo::default()]
    );
    ensure_eq!(request.accept_dictionaries, [1]);

    call(1).await?;
    let second = received.recv().await.unwrap();
    ensure_eq!(
        types(&second),
        [frame_type::REQUEST, frame_type::ZSTD_MESSAGE]
    );
    let request: RpcRequest = decode_payload(&second[0].payload)?;
    ensure!(request.dictionary_query.is_empty());
    ensure_eq!(request.accept_dictionaries, [1]);

    // Streaming calls compress too, once the connection has its answer.
    let mut frames = transport
        .streaming_call_with_info(
            RpcRequest::new(BIDI).with_kind(RpcKind::BidirectionalStreaming),
            trevrpc::stream::from_iter((0..3).map(|i| prost::Message::encode_to_vec(&sample(i)))),
            trevrpc::client::CallInfo::new(
                trevrpc::MethodDelivery::RELIABLE,
                Some(MessageTypes::new(MESSAGE_TYPE, MESSAGE_TYPE)),
            ),
        )
        .await?;
    while frames.next().await.transpose()?.is_some() {}
    let streamed = received.recv().await.unwrap();
    ensure_eq!(
        types(&streamed),
        [
            frame_type::REQUEST,
            frame_type::ZSTD_MESSAGE,
            frame_type::ZSTD_MESSAGE,
            frame_type::ZSTD_MESSAGE
        ]
    );
    Ok(())
}

/// Decodes the `ZSTD_STREAM_MESSAGE` payloads of one direction, in order, with libzstd.
struct StreamReader(zstd_safe::DCtx<'static>);

impl StreamReader {
    fn new() -> TestResult<Self> {
        use zstd_safe::{DCtx, DParameter, FrameFormat};
        let mut context = DCtx::create();
        context
            .set_parameter(DParameter::Format(FrameFormat::Magicless))
            .map_err(|code| zstd_safe::get_error_name(code).to_owned())?;
        Ok(Self(context))
    }

    fn read(&mut self, payload: &[u8]) -> TestResult<Vec<u8>> {
        let (size, size_len) = trevrpc::varint::decode(payload).ok_or("no message size")?;
        let chunk = payload.get(size_len..).ok_or("no chunk")?;
        let mut message = Vec::with_capacity(usize::try_from(size)?.saturating_add(1));
        let mut input = zstd_safe::InBuffer::around(chunk);
        while input.pos() < chunk.len() {
            let start = message.len();
            let mut output = zstd_safe::OutBuffer::around_pos(&mut message, start);
            self.0
                .decompress_stream(&mut output, &mut input)
                .map_err(|code| zstd_safe::get_error_name(code).to_owned())?;
        }
        ensure_eq!(u64::try_from(message.len())?, size);
        Ok(message)
    }
}

/// Appends a frame of `frame_type` carrying `payload`.
fn push_frame(bytes: &mut Vec<u8>, frame_type: u64, payload: &[u8]) -> TestResult {
    bytes.extend(trevrpc::framing::encode_frame(
        frame_type,
        payload,
        1 << 20,
    )?);
    Ok(())
}

/// Sends a bidirectional `STREAM` call with `request` and `messages` already framed, and returns
/// the response frames.
async fn raw_stream_call(
    connection: &quinn::Connection,
    request: &RpcRequest,
    messages: &[u8],
) -> TestResult<Vec<RawFrame>> {
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut bytes = encode_protobuf_frame(frame_type::REQUEST, request, 1 << 20)?;
    bytes.extend_from_slice(messages);
    send.write_all(&bytes).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
    parse_frames(&response)
}

/// The stream compression offer of a client, optimistic or not.
fn stream_offer(optimistic: bool) -> i32 {
    i32::from(if optimistic {
        trevrpc::wire::StreamCompression::Optimistic
    } else {
        trevrpc::wire::StreamCompression::Enabled
    })
}

/// An ANSWER that accepts stream-compressed requests.
fn stream_answer() -> RpcAnswer {
    RpcAnswer {
        stream_compression: true,
        ..RpcAnswer::default()
    }
}

fn stream_request(offer: bool) -> RpcRequest {
    let mut request = RpcRequest::new(STREAM).with_kind(RpcKind::BidirectionalStreaming);
    if offer {
        request.stream_compression = stream_offer(false);
    }
    request
}

#[tokio::test]
async fn the_server_decodes_stream_compressed_requests_and_compresses_from_the_third_response()
-> TestResult {
    let (server, _) = spawn_server(Compression::new()).await?;
    let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;

    // The golden stream, sent stream-compressed from its first message.
    let mut requests = Vec::new();
    let mut messages = Vec::new();
    for i in 0..4 {
        push_frame(
            &mut requests,
            frame_type::ZSTD_STREAM_MESSAGE,
            &vector(&format!("stream.plain.{i}.payload"))?,
        )?;
        messages.push(vector(&format!("stream.plain.{i}.message"))?);
    }
    let frames = raw_stream_call(&connection, &stream_request(true), &requests).await?;
    ensure_eq!(
        types(&frames),
        [
            frame_type::ANSWER,
            frame_type::MESSAGE,
            frame_type::MESSAGE,
            frame_type::ZSTD_STREAM_MESSAGE,
            frame_type::ZSTD_STREAM_MESSAGE,
            frame_type::STATUS,
        ]
    );
    ensure_eq!(
        decode_payload::<RpcAnswer>(&frames[0].payload)?,
        stream_answer()
    );
    ensure_eq!(&frames[1].payload, &messages[0]);
    ensure_eq!(&frames[2].payload, &messages[1]);
    let mut reader = StreamReader::new()?;
    ensure_eq!(reader.read(&frames[3].payload)?, messages[2]);
    ensure_eq!(reader.read(&frames[4].payload)?, messages[3]);
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(&frames[5].payload)?);
    ensure!(status.is_ok(), "{status:?}");
    ensure_eq!(
        status
            .metadata()
            .get(STREAM_COMPRESSED_KEY)
            .map(Vec::as_slice),
        Some(&b"4"[..])
    );

    // Without an offer the server answers nothing and rejects stream-compressed requests.
    let frames = raw_stream_call(&connection, &stream_request(false), &requests).await?;
    ensure_eq!(types(&frames), [frame_type::STATUS]);
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(&frames[0].payload)?);
    ensure_eq!(status.code(), trevrpc::Code::InvalidArgument);

    // An invalid chunk fails the call.
    let mut bad = Vec::new();
    push_frame(
        &mut bad,
        frame_type::ZSTD_STREAM_MESSAGE,
        &vector("stream_bad.trailing_bytes.payload")?,
    )?;
    let frames = raw_stream_call(&connection, &stream_request(true), &bad).await?;
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(
        &frames.last().ok_or("no frames")?.payload,
    )?);
    ensure_eq!(status.code(), trevrpc::Code::InvalidArgument);
    drop(connection);
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn a_server_without_stream_compression_memory_neither_answers_nor_compresses() -> TestResult {
    let (server, _) =
        spawn_server_with(ServerOptions::new().with_stream_compression_memory(0)).await?;
    let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;
    let mut requests = Vec::new();
    for i in 0..4 {
        push_frame(
            &mut requests,
            frame_type::MESSAGE,
            &prost::Message::encode_to_vec(&sample(i)),
        )?;
    }
    let frames = raw_stream_call(&connection, &stream_request(true), &requests).await?;
    // There is nothing to answer.
    ensure_eq!(
        types(&frames),
        [
            frame_type::MESSAGE,
            frame_type::MESSAGE,
            frame_type::MESSAGE,
            frame_type::MESSAGE,
            frame_type::STATUS,
        ]
    );
    drop(connection);
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn a_droppable_route_neither_answers_nor_stream_compresses() -> TestResult {
    let (server, _) = spawn_server(Compression::new()).await?;
    let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;
    let mut requests = Vec::new();
    for i in 0..4 {
        push_frame(
            &mut requests,
            frame_type::MESSAGE,
            &prost::Message::encode_to_vec(&sample(i)),
        )?;
    }
    let mut request = stream_request(true);
    request.method = DROPPABLE_STREAM.to_owned();
    let frames = raw_stream_call(&connection, &request, &requests).await?;
    // The offer is not answered, and no response is stream-compressed, though the same call to
    // `STREAM` gets both.
    ensure_eq!(
        types(&frames),
        [
            frame_type::MESSAGE,
            frame_type::MESSAGE,
            frame_type::MESSAGE,
            frame_type::MESSAGE,
            frame_type::STATUS,
        ]
    );
    let reliable = raw_stream_call(&connection, &stream_request(true), &requests).await?;
    ensure!(
        types(&reliable).contains(&frame_type::ANSWER),
        "{:?}",
        types(&reliable)
    );
    drop(connection);
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn stream_compressed_calls_work_over_quic_and_qmux() -> TestResult {
    for compression in [Compression::new(), compression()?] {
        let (server, _) = spawn_server(compression.clone()).await?;
        for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
            let (_endpoint, channel) = compressed_channel_with(&server, policy, false).await?;
            let chat = trevrpc::client::bidirectional_streaming::<_, Echo, Echo, _>(
                &channel,
                STREAM,
                trevrpc::client::CallOptions::new(),
                trevrpc::codec::Prost,
            )
            .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
            .compress_stream(CompressStream::BOTH)
            .await?;
            let (sender, mut replies) = chat.split();
            // Each echo arrives before the next send, so the server's answer is in before the
            // third request, where stream compression starts.
            for i in 0..6 {
                sender.send(sample(i)).await?;
                let reply = within!(TEST_TIMEOUT, replies.next())?.ok_or("stream ended")??;
                ensure!(reply == sample(i), "{policy:?}: {reply:?}");
            }
            sender.finish()?;
            ensure!(replies.next().await.is_none());
            let compressed = replies
                .terminal_metadata()
                .and_then(|metadata| metadata.get(STREAM_COMPRESSED_KEY))
                .ok_or("no stream-compressed count")?;
            ensure_eq!(compressed.as_slice(), b"4", "{policy:?}");
        }
        server.stop(TEST_TIMEOUT).await?;
    }
    Ok(())
}

/// Reads one varint from `recv`, a byte at a time.
async fn read_varint(recv: &mut quinn::RecvStream) -> TestResult<u64> {
    let mut bytes = Vec::new();
    loop {
        let mut byte = [0];
        recv.read_exact(&mut byte).await?;
        bytes.push(byte[0]);
        if let Some((value, _)) = trevrpc::varint::decode(&bytes) {
            return Ok(value);
        }
    }
}

/// Reads one frame from `recv`.
async fn read_frame(recv: &mut quinn::RecvStream) -> TestResult<RawFrame> {
    let frame_type = read_varint(recv).await?;
    let mut payload = vec![0; usize::try_from(read_varint(recv).await?)?];
    recv.read_exact(&mut payload).await?;
    Ok(RawFrame {
        frame_type,
        payload,
    })
}

#[tokio::test]
async fn the_server_answers_before_reading_a_request_message() -> TestResult {
    let (server, _) = spawn_server(Compression::new()).await?;
    let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;
    for offer in [true, false] {
        let (mut send, mut recv) = connection.open_bi().await?;
        let mut request = RpcRequest::new(UPLOAD).with_kind(RpcKind::ClientStreaming);
        if offer {
            request.stream_compression = stream_offer(false);
        }
        send.write_all(&encode_protobuf_frame(
            frame_type::REQUEST,
            &request,
            1 << 20,
        )?)
        .await?;
        if offer {
            // No request message has been sent, and the request stream is still open.
            let answer = within!(TEST_TIMEOUT, read_frame(&mut recv))??;
            ensure_eq!(answer.frame_type, frame_type::ANSWER);
            ensure_eq!(
                decode_payload::<RpcAnswer>(&answer.payload)?,
                stream_answer()
            );
        }

        let mut messages = Vec::new();
        for i in 0..2 {
            push_frame(
                &mut messages,
                frame_type::MESSAGE,
                &prost::Message::encode_to_vec(&sample(i)),
            )?;
        }
        send.write_all(&messages).await?;
        send.finish()?;
        // Without an offer there is nothing to answer.
        let rest = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
        let frames = parse_frames(&rest)?;
        ensure_eq!(types(&frames), [frame_type::MESSAGE, frame_type::STATUS]);
        let reply: Echo = decode_payload(&frames[0].payload)?;
        ensure_eq!(
            reply.value,
            format!("{}{}", sample(0).value, sample(1).value)
        );
    }
    drop(connection);
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn client_streaming_uploads_are_stream_compressed_from_the_third_message() -> TestResult {
    let (server, _) = spawn_server(Compression::new()).await?;
    for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
        let (_endpoint, channel) = compressed_channel_with(&server, policy, false).await?;
        // Calls are optimistic, so a burst compresses without waiting for the server's answer.
        let upload = trevrpc::client::client_streaming::<_, Echo, Echo, _>(
            &channel,
            UPLOAD,
            trevrpc::client::CallOptions::new(),
            trevrpc::codec::Prost,
        )
        .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
        .compress_stream(CompressStream::REQUESTS)
        .await?;
        for i in 0..8 {
            upload.send(sample(i)).await?;
        }
        let response = within!(TEST_TIMEOUT, upload.close_and_recv_with_response())??;
        let expected: String = (0..8).map(|i| sample(i).value).collect();
        ensure_eq!(response.message().value, expected, "{policy:?}");
        // Messages 3 to 8 travel in the stream's context: [MESSAGE, MESSAGE,
        // ZSTD_STREAM_MESSAGE, ...].
        ensure_eq!(
            response
                .metadata()
                .get(STREAM_COMPRESSED_KEY)
                .map(Vec::as_slice),
            Some(&b"6"[..]),
            "{policy:?}"
        );

        // A call that sends a stream, with a pause, compresses the same way.
        let requests = futures_util::stream::iter(0..8).then(|i| async move {
            if i == 1 {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Ok(sample(i))
        });
        let response = trevrpc::client::client_streaming::<_, Echo, Echo, _>(
            &channel,
            UPLOAD,
            trevrpc::client::CallOptions::new(),
            trevrpc::codec::Prost,
        )
        .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
        .compress_stream(CompressStream::REQUESTS)
        .send_all(requests)
        .with_response();
        let response = within!(TEST_TIMEOUT, response)??;
        ensure_eq!(
            response
                .metadata()
                .get(STREAM_COMPRESSED_KEY)
                .map(Vec::as_slice),
            Some(&b"6"[..]),
            "{policy:?}, sending a stream"
        );
    }
    server.stop(TEST_TIMEOUT).await
}

/// Sends the REQUEST of an optimistic call and two request messages, ignoring a server that stops
/// reading, and returns the response frames.
async fn optimistic_raw_call(
    connection: &quinn::Connection,
    method: &str,
    kind: RpcKind,
    messages: &[u8],
) -> TestResult<Vec<RawFrame>> {
    optimistic_raw_call_with(
        connection,
        RpcRequest::new(method).with_kind(kind),
        messages,
    )
    .await
}

async fn optimistic_raw_call_with(
    connection: &quinn::Connection,
    mut request: RpcRequest,
    messages: &[u8],
) -> TestResult<Vec<RawFrame>> {
    request.stream_compression = stream_offer(true);
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut bytes = encode_protobuf_frame(frame_type::REQUEST, &request, 1 << 20)?;
    bytes.extend_from_slice(messages);
    let _ = send.write_all(&bytes).await;
    let _ = send.finish();
    let response = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
    parse_frames(&response)
}

#[tokio::test]
async fn the_server_refuses_optimistic_calls_it_cannot_decode_once_authorized() -> TestResult {
    let mut messages = Vec::new();
    for i in 0..2 {
        push_frame(
            &mut messages,
            frame_type::MESSAGE,
            &prost::Message::encode_to_vec(&sample(i)),
        )?;
    }
    let (server, counts) = spawn_server(Compression::new()).await?;
    let (without_memory, without_memory_counts) =
        spawn_server_with(ServerOptions::new().with_stream_compression_memory(0)).await?;
    // Routes that do not decode stream-compressed requests, and a server without the memory to.
    for (server, method, kind) in [
        (&server, REFUSING_UPLOAD, RpcKind::ClientStreaming),
        (&server, REFUSING_STREAM, RpcKind::BidirectionalStreaming),
        (&without_memory, UPLOAD, RpcKind::ClientStreaming),
        (&without_memory, STREAM, RpcKind::BidirectionalStreaming),
    ] {
        let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;
        let frames = optimistic_raw_call(&connection, method, kind, &messages).await?;
        // A lone STATUS: ResourceExhausted and refused_stream_compression, nothing else.
        ensure_eq!(types(&frames), [frame_type::STATUS], "{method}");
        ensure_eq!(
            &frames[0].payload,
            &vector("status.refused_stream_compression.payload")?,
            "{method}"
        );
    }
    // The authorizer ran for each, but no handler did.
    ensure_eq!(counts.authorized.load(Ordering::SeqCst), 2);
    ensure_eq!(counts.handled.load(Ordering::SeqCst), 0);
    ensure_eq!(without_memory_counts.authorized.load(Ordering::SeqCst), 2);

    let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;
    // A caller the authorizer rejects gets its error, not a refusal, so it cannot probe methods.
    let mut metadata = trevrpc::Metadata::new();
    metadata.insert(DENY_KEY.to_owned(), b"1".to_vec());
    for method in [REFUSING_UPLOAD, "/test.Compressed/Missing"] {
        let request = RpcRequest::new(method)
            .with_kind(RpcKind::ClientStreaming)
            .with_metadata(metadata.clone());
        let frames = optimistic_raw_call_with(&connection, request, &messages).await?;
        ensure_eq!(types(&frames), [frame_type::STATUS], "{method}");
        let status = trevrpc::Status::from(decode_payload::<RpcStatus>(&frames[0].payload)?);
        ensure_eq!(status.code(), trevrpc::Code::Unauthenticated, "{method}");
    }
    ensure_eq!(counts.handled.load(Ordering::SeqCst), 0);
    // A call that fails for another reason gets that status instead.
    let frames = optimistic_raw_call(
        &connection,
        "/test.Compressed/Missing",
        RpcKind::ClientStreaming,
        &messages,
    )
    .await?;
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(
        &frames.last().ok_or("no frames")?.payload,
    )?);
    ensure_eq!(status.code(), trevrpc::Code::Unimplemented);
    let frames = optimistic_raw_call(
        &connection,
        REFUSING_UPLOAD,
        RpcKind::BidirectionalStreaming,
        &messages,
    )
    .await?;
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(
        &frames.last().ok_or("no frames")?.payload,
    )?);
    ensure_eq!(status.code(), trevrpc::Code::InvalidArgument);

    // An accepted optimistic call gets the ANSWER at dispatch and may send stream-compressed
    // requests from its first message.
    let mut requests = Vec::new();
    for i in 0..4 {
        push_frame(
            &mut requests,
            frame_type::ZSTD_STREAM_MESSAGE,
            &vector(&format!("stream.plain.{i}.payload"))?,
        )?;
    }
    let frames = optimistic_raw_call(
        &connection,
        STREAM,
        RpcKind::BidirectionalStreaming,
        &requests,
    )
    .await?;
    let answer = frames.first().ok_or("no frames")?;
    ensure_eq!(answer.frame_type, frame_type::ANSWER);
    ensure_eq!(
        decode_payload::<RpcAnswer>(&answer.payload)?,
        stream_answer()
    );
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(
        &frames.last().ok_or("no frames")?.payload,
    )?);
    ensure!(status.is_ok(), "{status:?}");
    ensure_eq!(
        status
            .metadata()
            .get(STREAM_COMPRESSED_KEY)
            .map(Vec::as_slice),
        Some(&b"4"[..])
    );
    drop(connection);
    without_memory.stop(TEST_TIMEOUT).await?;
    server.stop(TEST_TIMEOUT).await
}

/// Echoes six messages one at a time on `STREAM`: the call is answered, so the connection's
/// calls are optimistic again after a refusal.
async fn ping_pong(channel: &trevrpc::client::Channel, method: &str) -> TestResult<Vec<u8>> {
    let chat = trevrpc::client::bidirectional_streaming::<_, Echo, Echo, _>(
        channel,
        method,
        trevrpc::client::CallOptions::new(),
        trevrpc::codec::Prost,
    )
    .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
    .compress_stream(CompressStream::BOTH)
    .await?;
    let (sender, mut replies) = chat.split();
    for i in 0..6 {
        sender.send(sample(i)).await?;
        let reply = within!(TEST_TIMEOUT, replies.next())?.ok_or("stream ended")??;
        ensure_eq!(reply, sample(i));
    }
    sender.finish()?;
    ensure!(replies.next().await.is_none());
    Ok(replies
        .terminal_metadata()
        .and_then(|metadata| metadata.get(STREAM_COMPRESSED_KEY))
        .ok_or("no stream-compressed count")?
        .clone())
}

#[tokio::test]
async fn refused_calls_are_replayed_over_quic_and_qmux() -> TestResult {
    let (server, counts) = spawn_server(Compression::new()).await?;
    let expected: String = (0..8).map(|i| sample(i).value).collect();
    for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
        let (_endpoint, channel) = compressed_channel_with(&server, policy, false).await?;
        let upload = || {
            trevrpc::client::client_streaming::<_, Echo, Echo, _>(
                &channel,
                REFUSING_UPLOAD,
                trevrpc::client::CallOptions::new(),
                trevrpc::codec::Prost,
            )
            .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
            .compress_stream(CompressStream::REQUESTS)
        };

        // A burst, sent and closed without waiting: refused after the send side closed.
        let response = upload()
            .send_all(futures_util::stream::iter((0..8).map(|i| Ok(sample(i)))))
            .with_response();
        let response = within!(TEST_TIMEOUT, response)??;
        ensure_eq!(response.message().value, expected, "{policy:?}");
        ensure_eq!(
            response
                .metadata()
                .get(STREAM_COMPRESSED_KEY)
                .map(Vec::as_slice),
            Some(&b"0"[..])
        );
        // The refusal stopped the connection's optimism; an answer resumes it.
        ensure_eq!(ping_pong(&channel, STREAM).await?.as_slice(), b"4");

        // Refused while the caller still sends.
        let call = upload().await?;
        call.send(sample(0)).await?;
        call.send(sample(1)).await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        for i in 2..8 {
            call.send(sample(i)).await?;
        }
        let response = within!(TEST_TIMEOUT, call.close_and_recv_with_response())??;
        ensure_eq!(response.message().value, expected, "{policy:?}");
        ensure_eq!(ping_pong(&channel, STREAM).await?.as_slice(), b"4");

        // A bidirectional call, refused at its first message, echoes each message once.
        ensure_eq!(ping_pong(&channel, REFUSING_STREAM).await?.as_slice(), b"0");
    }
    // The authorizer ran once per attempt, refused or replayed, and the interceptor and each
    // handler once per call: per policy, three refused calls and their replays and two answered
    // calls in between.
    ensure_eq!(counts.handled.load(Ordering::SeqCst), 6);
    ensure_eq!(counts.authorized.load(Ordering::SeqCst), 16);
    ensure_eq!(counts.intercepted.load(Ordering::SeqCst), 10);
    server.stop(TEST_TIMEOUT).await
}

/// A refused optimistic call is replayed on a stream of its own, and the replay keeps recording
/// when the messages of its response arrive.
#[tokio::test]
async fn a_replayed_call_keeps_recording_message_timing() -> TestResult {
    let (server, counts) = spawn_server(Compression::new()).await?;
    for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
        let (_endpoint, channel) = compressed_channel_with(&server, policy, false).await?;
        // An answered call makes the connection's calls optimistic.
        ensure_eq!(ping_pong(&channel, STREAM).await?.as_slice(), b"4");

        let authorized = counts.authorized.load(Ordering::SeqCst);
        let mut chat = trevrpc::client::bidirectional_streaming::<_, Echo, Echo, _>(
            &channel,
            REFUSING_STREAM,
            trevrpc::client::CallOptions::new(),
            trevrpc::codec::Prost,
        )
        .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
        .compress_stream(CompressStream::BOTH)
        .message_timing()
        .await?;
        for i in 0..6 {
            chat.send(sample(i)).await?;
            let (reply, timing) =
                within!(TEST_TIMEOUT, chat.recv_timed())??.ok_or("stream ended")?;
            ensure_eq!(reply, sample(i));
            let timing = timing.ok_or_else(|| format!("{policy:?}: message {i} has no timing"))?;
            ensure!(timing.wire_size >= 3, "{timing:?}");
            ensure!(timing.later_bytes < timing.wire_size, "{timing:?}");
            ensure!(timing.last_byte_at >= timing.first_byte_at, "{timing:?}");
        }
        chat.close_send()?;
        ensure!(within!(TEST_TIMEOUT, chat.recv_timed())??.is_none());
        // The server refused the call and then answered its replay: two attempts.
        ensure_eq!(counts.authorized.load(Ordering::SeqCst) - authorized, 2);
    }
    server.stop(TEST_TIMEOUT).await
}

/// What a scripted server does with one call.
#[derive(Clone, Copy)]
enum Script {
    /// Refuses the call after `after`.
    Refuse { after: Duration },
    /// Sends an ANSWER accepting stream-compressed requests after `answer_after` if `answer`, then
    /// responds with the concatenation of the requests.
    Answer {
        answer: bool,
        answer_after: Duration,
    },
    /// Never answers, and reports whether the client stops the response.
    Hang,
}

/// What one call of a scripted server received.
struct ScriptedCall {
    request: RpcRequest,
    /// The request messages that arrived before the server answered or refused.
    before: Vec<RawFrame>,
    /// The client stopped the response of a [`Script::Hang`] call.
    stopped: bool,
}

/// A server that answers its calls, in the order they arrive, as `script` says.
fn scripted_server(
    script: Vec<Script>,
) -> TestResult<(
    SocketAddr,
    CertificateDer<'static>,
    tokio::sync::mpsc::UnboundedReceiver<ScriptedCall>,
)> {
    let (cert, mut tls) = support::self_signed()?;
    tls.alpn_protocols = vec![trevrpc::ALPN.to_vec()];
    let config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls)?,
    ));
    let endpoint = quinn::Endpoint::server(config, SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let addr = endpoint.local_addr()?;
    let (calls, received) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let Some(incoming) = endpoint.accept().await else {
            return;
        };
        let Ok(connection) = incoming.await else {
            return;
        };
        for step in script {
            let Ok((send, recv)) = connection.accept_bi().await else {
                return;
            };
            let calls = calls.clone();
            tokio::spawn(async move {
                if let Ok(call) = scripted_call(step, send, recv).await {
                    let _ = calls.send(call);
                }
            });
        }
        // Keep the connection until the client is done with it.
        connection.closed().await;
    });
    Ok((addr, cert, received))
}

async fn scripted_call(
    step: Script,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
) -> TestResult<ScriptedCall> {
    let request: RpcRequest = decode_payload(&read_frame(&mut recv).await?.payload)?;
    // A reader that hands over frames as they arrive, so none is lost to a timeout.
    let (frames, mut arrived) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok(frame) = read_frame(&mut recv).await {
            if frames.send(frame).is_err() {
                break;
            }
        }
    });
    let mut before = Vec::new();
    let mut take_arrived = |before: &mut Vec<RawFrame>| {
        while let Ok(frame) = arrived.try_recv() {
            before.push(frame);
        }
    };
    match step {
        Script::Refuse { after } => {
            tokio::time::sleep(after).await;
            take_arrived(&mut before);
            send.write_all(&vector("status.refused_stream_compression.frame")?)
                .await?;
            send.finish()?;
            Ok(ScriptedCall {
                request,
                before,
                stopped: false,
            })
        }
        Script::Answer {
            answer,
            answer_after,
        } => {
            tokio::time::sleep(answer_after).await;
            take_arrived(&mut before);
            if answer {
                send.write_all(&encode_protobuf_frame(
                    frame_type::ANSWER,
                    &stream_answer(),
                    1 << 20,
                )?)
                .await?;
            }
            let mut all: Vec<RawFrame> = before
                .iter()
                .map(|frame| RawFrame {
                    frame_type: frame.frame_type,
                    payload: frame.payload.clone(),
                })
                .collect();
            while let Some(frame) = arrived.recv().await {
                all.push(frame);
            }
            let mut reader = StreamReader::new()?;
            let mut value = String::new();
            for frame in &all {
                let message = match frame.frame_type {
                    frame_type::MESSAGE => frame.payload.clone(),
                    frame_type::ZSTD_STREAM_MESSAGE => reader.read(&frame.payload)?,
                    _ => continue,
                };
                value.push_str(&<Echo as prost::Message>::decode(message.as_slice())?.value);
            }
            let mut response =
                encode_message_frame(&prost::Message::encode_to_vec(&Echo { value }), 8 << 20)?;
            response.extend([u8::try_from(frame_type::STATUS)?, 0]);
            send.write_all(&response).await?;
            send.finish()?;
            Ok(ScriptedCall {
                request,
                before,
                stopped: false,
            })
        }
        Script::Hang => {
            let stopped = tokio::time::timeout(TEST_TIMEOUT, send.stopped())
                .await
                .is_ok();
            Ok(ScriptedCall {
                request,
                before,
                stopped,
            })
        }
    }
}

/// Uploads `count` samples in one burst on a client-streaming call that may stream-compress its
/// requests, over `transport`.
async fn burst<T: StreamingRpcTransport>(
    transport: &T,
    count: u32,
    options: trevrpc::client::CallOptions,
) -> trevrpc::Result<Echo> {
    trevrpc::client::client_streaming::<_, Echo, Echo, _>(
        transport,
        UPLOAD,
        options,
        trevrpc::codec::Prost,
    )
    .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
    .compress_stream(CompressStream::REQUESTS)
    .send_all(futures_util::stream::iter(
        (0..count).map(|i| Ok(sample(i))),
    ))
    .await
}

#[tokio::test]
async fn a_refused_call_is_replayed_with_the_rest_of_its_deadline() -> TestResult {
    let (addr, cert, mut calls) = scripted_server(vec![
        Script::Refuse {
            after: Duration::from_millis(300),
        },
        Script::Answer {
            answer: false,
            answer_after: Duration::ZERO,
        },
    ])?;
    let (_endpoint, connection) = quic_connection(addr, &cert).await?;
    let transport = QuicTransport::new(connection);
    let options = trevrpc::client::CallOptions::new().with_timeout(Duration::from_secs(5));
    let response = within!(TEST_TIMEOUT, burst(&transport, 8, options))??;
    let expected: String = (0..8).map(|i| sample(i).value).collect();
    ensure_eq!(response.value, expected);

    let refused = calls.recv().await.ok_or("no first call")?;
    let replayed = calls.recv().await.ok_or("no replay")?;
    ensure_eq!(refused.request.stream_compression, stream_offer(true));
    // The refused call compressed from its third message without waiting.
    ensure_eq!(
        types(&refused.before),
        [frame_type::MESSAGE, frame_type::MESSAGE]
            .into_iter()
            .chain([frame_type::ZSTD_STREAM_MESSAGE; 6])
            .collect::<Vec<_>>()
    );
    // The replay offers without being optimistic, with the time left.
    ensure_eq!(replayed.request.stream_compression, stream_offer(false));
    ensure_eq!(replayed.request.metadata, refused.request.metadata);
    let waited = u64::try_from(Duration::from_millis(300).as_nanos())?;
    ensure!(
        replayed.request.timeout_nanos > 0
            && replayed.request.timeout_nanos <= refused.request.timeout_nanos - waited,
        "{} after {}",
        replayed.request.timeout_nanos,
        refused.request.timeout_nanos
    );
    Ok(())
}

#[tokio::test]
async fn a_replayed_call_keeps_the_connection_metadata_it_started_with() -> TestResult {
    let (addr, cert, mut calls) = scripted_server(vec![
        Script::Refuse {
            after: Duration::from_millis(200),
        },
        Script::Answer {
            answer: false,
            answer_after: Duration::ZERO,
        },
    ])?;
    let set = |value: &str| Metadata::from([("x-set".to_owned(), value.as_bytes().to_vec())]);
    let config = ChannelConfig::new().with_connection_metadata(set("first"));
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(config.quic_config(support::client_tls(&cert, &[])?)?);
    let channel = within!(
        TEST_TIMEOUT,
        trevrpc::client::Channel::connect_with_config(endpoint, addr, "localhost", config),
    )??;
    let call = burst(&channel, 4, trevrpc::client::CallOptions::new());
    let change = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        channel.set_connection_metadata(set("second"))
    };
    let (response, changed) = within!(TEST_TIMEOUT, async { tokio::join!(call, change) })?;
    changed?;
    response?;

    let refused = calls.recv().await.ok_or("no first call")?;
    let replayed = calls.recv().await.ok_or("no replay")?;
    ensure_eq!(refused.request.stream_compression, stream_offer(true));
    // Nothing confirmed the set, so the replay offers it again: the one the call started with.
    for call in [refused, replayed] {
        let carried = call
            .request
            .connection_metadata
            .ok_or("no connection metadata")?;
        ensure_eq!((carried.id, carried.metadata), (1, set("first")));
    }
    Ok(())
}

#[tokio::test]
async fn the_client_stops_being_optimistic_after_a_refusal_until_an_answer() -> TestResult {
    let answer = |answer| Script::Answer {
        answer,
        answer_after: Duration::ZERO,
    };
    let (addr, cert, mut calls) = scripted_server(vec![
        Script::Refuse {
            after: Duration::ZERO,
        },
        // The replay, answered by a server that never decodes.
        answer(false),
        // Not optimistic, and answered.
        answer(true),
        // Optimistic again.
        answer(true),
    ])?;
    let (_endpoint, connection) = quic_connection(addr, &cert).await?;
    let transport = QuicTransport::new(connection);
    let mut optimistic = Vec::new();
    for _ in 0..3 {
        within!(
            TEST_TIMEOUT,
            burst(&transport, 4, trevrpc::client::CallOptions::new()),
        )??;
    }
    for _ in 0..4 {
        let call = calls.recv().await.ok_or("missing call")?;
        optimistic.push(call.request.stream_compression == stream_offer(true));
    }
    ensure_eq!(optimistic, [true, false, false, true]);
    Ok(())
}

#[tokio::test]
async fn an_optimistic_call_keeps_at_most_a_mebibyte_until_the_answer() -> TestResult {
    let (addr, cert, mut calls) = scripted_server(vec![Script::Answer {
        answer: true,
        answer_after: Duration::from_millis(500),
    }])?;
    let (_endpoint, connection) = quic_connection(addr, &cert).await?;
    let transport = QuicTransport::new(connection);
    let large = |i: u32| Echo {
        value: format!("{i:064}").repeat(1024),
    };
    let response = trevrpc::client::client_streaming::<_, Echo, Echo, _>(
        &transport,
        UPLOAD,
        trevrpc::client::CallOptions::new(),
        trevrpc::codec::Prost,
    )
    .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
    .compress_stream(CompressStream::REQUESTS)
    .send_all(futures_util::stream::iter(
        (0..40).map(move |i| Ok(large(i))),
    ));
    let response = within!(TEST_TIMEOUT, response)??;
    let expected: String = (0..40).map(|i| large(i).value).collect();
    ensure_eq!(response.value.len(), expected.len());
    ensure!(response.value == expected);
    let call = calls.recv().await.ok_or("no call")?;
    // 64 KiB messages: 15 fit in 1 MiB of copies, and the next waits for the answer.
    ensure_eq!(call.before.len(), 15, "messages before the answer");
    Ok(())
}

#[tokio::test]
async fn cancelling_a_replay_cancels_the_call() -> TestResult {
    let (addr, cert, mut calls) = scripted_server(vec![
        Script::Refuse {
            after: Duration::ZERO,
        },
        Script::Hang,
    ])?;
    let (_endpoint, connection) = quic_connection(addr, &cert).await?;
    let transport = QuicTransport::new(connection);
    let options = trevrpc::client::CallOptions::new().with_timeout(Duration::from_millis(500));
    let error = within!(TEST_TIMEOUT, burst(&transport, 4, options))?
        .err()
        .ok_or("the call should fail")?;
    ensure_eq!(error.into_status().code(), trevrpc::Code::DeadlineExceeded);
    let _refused = calls.recv().await.ok_or("no first call")?;
    let replay = calls.recv().await.ok_or("no replay")?;
    ensure!(replay.stopped, "the replay's response was not stopped");
    Ok(())
}

/// Decompresses a `ZSTD_MESSAGE` payload compressed without a dictionary.
fn decompress_plain(payload: &[u8]) -> TestResult<Vec<u8>> {
    let mut context = zstd_safe::DCtx::create();
    context
        .set_parameter(zstd_safe::DParameter::Format(
            zstd_safe::FrameFormat::Magicless,
        ))
        .map_err(|code| zstd_safe::get_error_name(code).to_owned())?;
    let mut message = Vec::with_capacity(1 << 16);
    context
        .decompress(&mut message, payload)
        .map_err(|code| zstd_safe::get_error_name(code).to_owned())?;
    Ok(message)
}

#[tokio::test]
async fn messages_without_a_dictionary_travel_compressed_on_methods_that_allow_it() -> TestResult {
    // The server holds no dictionaries: compression without one needs none.
    let (server, _) = spawn_server_with(ServerOptions::new()).await?;
    let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;
    let message = prost::Message::encode_to_vec(&long_sample(0));

    // A client that offers it, as the golden vector request.plain does, gets the answer and a
    // compressed response; a short one would travel as a MESSAGE.
    let mut request = RpcRequest::new(PLAIN);
    request.dictionary_query = vec![DictionaryInfo::default()];
    request.accept_dictionaries = vec![0];
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut bytes = encode_protobuf_frame(frame_type::REQUEST, &request, 1 << 20)?;
    bytes.extend(encode_message_frame(&message, 1 << 20)?);
    send.write_all(&bytes).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
    let frames = parse_frames(&response)?;
    ensure_eq!(
        types(&frames),
        [
            frame_type::ANSWER,
            frame_type::ZSTD_MESSAGE,
            frame_type::STATUS
        ]
    );
    let answer: RpcAnswer = decode_payload(&frames[0].payload)?;
    ensure_eq!(answer.dictionaries, [DictionaryInfo::default()]);
    ensure_eq!(decompress_plain(&frames[1].payload)?, message);

    // A plain request is accepted and counted, even on a route that does not compress.
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut bytes = encode_protobuf_frame(frame_type::REQUEST, &RpcRequest::new(PLAIN), 1 << 20)?;
    push_frame(
        &mut bytes,
        frame_type::ZSTD_MESSAGE,
        &vector("plain.records.payload")?,
    )?;
    send.write_all(&bytes).await?;
    send.finish()?;
    let response = within!(TEST_TIMEOUT, recv.read_to_end(1 << 20))??;
    let frames = parse_frames(&response)?;
    ensure_eq!(types(&frames), [frame_type::MESSAGE, frame_type::STATUS]);
    ensure_eq!(frames[0].payload, vector("plain.records.message")?);
    let status: RpcStatus = decode_payload(&frames[1].payload)?;
    ensure_eq!(
        status.metadata.get(PLAIN_COMPRESSED_KEY).map(Vec::as_slice),
        Some(&b"1"[..]),
        "{status:?}"
    );

    // Channels offer it without any configuration: requests compress from the second call, once
    // the first call's answer arrived, over QUIC and QMux alike.
    for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
        let config = ChannelConfig::new()
            .with_tcp_fallback(support::client_tls(&server.cert, &[])?)
            .with_tcp_addr(server.tcp)
            .with_transport_policy(policy);
        let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
        endpoint.set_default_client_config(
            config.quic_config(support::client_tls(&server.cert, &[])?)?,
        );
        let channel = trevrpc::client::Channel::connect_with_config(
            endpoint.clone(),
            server.udp,
            "localhost",
            config,
        )
        .await?;
        let mut counts = Vec::new();
        for i in 0..2 {
            let reply = trevrpc::client::unary::<_, Echo, Echo, _>(
                &channel,
                PLAIN,
                &long_sample(i),
                trevrpc::client::CallOptions::new(),
                trevrpc::codec::Prost,
            )
            .message_types(PLAIN_TYPE, PLAIN_TYPE)
            .compress(CompressMessages::BOTH)
            .with_response()
            .await?;
            ensure!(*reply.message() == long_sample(i), "{policy:?}");
            counts.push(reply.metadata().get(PLAIN_COMPRESSED_KEY).cloned());
        }
        ensure_eq!(
            counts,
            [Some(b"0".to_vec()), Some(b"1".to_vec())],
            "{policy:?}"
        );
        channel.close();
    }

    drop(connection);
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn field_compressed_calls_work_over_quic_and_qmux() -> TestResult {
    let (server, _) = spawn_server(Compression::new()).await?;
    for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
        let (_endpoint, channel) = compressed_channel(&server, policy).await?;
        // Field compression starts with the message after the server's answer, the second.
        ensure_eq!(
            ping_pong(&channel, STREAM).await?.as_slice(),
            b"5",
            "{policy:?}"
        );
    }
    // Either side without field compression stream-compresses with zstd alone, from the third
    // message.
    let (zstd_server, _) =
        spawn_server_with(ServerOptions::new().with_field_compression(false)).await?;
    for (server, fields) in [(&zstd_server, true), (&server, false)] {
        let (_endpoint, channel) =
            compressed_channel_with(server, TransportPolicy::QuicOnly, fields).await?;
        ensure_eq!(ping_pong(&channel, STREAM).await?.as_slice(), b"4");
    }
    zstd_server.stop(TEST_TIMEOUT).await?;
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn the_server_decodes_field_compressed_requests_and_compresses_responses() -> TestResult {
    let (server, _) = spawn_server(Compression::new()).await?;
    let (_endpoint, connection) = quic_connection(server.udp, &server.cert).await?;
    let payloads = field_payloads("fields.metric");
    ensure!(payloads.len() >= 10);
    let mut requests = Vec::new();
    for payload in &payloads {
        push_frame(&mut requests, frame_type::FIELD_MESSAGE, payload)?;
    }
    let mut request = stream_request(true);
    request.field_compression = true;
    let frames = raw_stream_call(&connection, &request, &requests).await?;
    // The ANSWER takes both, and every echo travels field-compressed.
    let first = frames.first().ok_or("no frames")?;
    ensure_eq!(first.frame_type, frame_type::ANSWER);
    let answer: RpcAnswer = decode_payload(&first.payload)?;
    ensure!(
        answer.stream_compression && answer.field_compression,
        "{answer:?}"
    );
    let echoes = types(&frames)
        .into_iter()
        .filter(|&t| t != frame_type::ANSWER && t != frame_type::STATUS)
        .collect::<Vec<_>>();
    ensure_eq!(echoes.len(), payloads.len());
    ensure!(
        echoes
            .iter()
            .all(|&t| t == frame_type::FIELD_MESSAGE || t == frame_type::ZSTD_FIELD_MESSAGE),
        "{echoes:?}"
    );
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(
        &frames.last().ok_or("no frames")?.payload,
    )?);
    ensure_eq!(status.code(), trevrpc::Code::Ok);
    ensure_eq!(
        status
            .metadata()
            .get(STREAM_COMPRESSED_KEY)
            .map(Vec::as_slice),
        Some(payloads.len().to_string().as_bytes())
    );

    // Without the offer the server rejects field-compressed requests.
    let frames = raw_stream_call(&connection, &stream_request(true), &requests).await?;
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(
        &frames.last().ok_or("no frames")?.payload,
    )?);
    ensure_eq!(status.code(), trevrpc::Code::InvalidArgument);

    // An invalid payload fails the call.
    let mut bad = Vec::new();
    for payload in field_payloads("bad.missing_value") {
        push_frame(&mut bad, frame_type::FIELD_MESSAGE, &payload)?;
    }
    let frames = raw_stream_call(&connection, &request, &bad).await?;
    let status = trevrpc::Status::from(decode_payload::<RpcStatus>(
        &frames.last().ok_or("no frames")?.payload,
    )?);
    ensure_eq!(status.code(), trevrpc::Code::InvalidArgument);
    drop(connection);
    server.stop(TEST_TIMEOUT).await
}

/// A server with room for a direction's field decoder, about 250 KiB, but not for its zstd
/// context, about 350 KiB, refuses an optimistic call it cannot stream-decode, and answers the
/// replay with field compression alone, which the replayed call then uses.
#[tokio::test]
async fn a_call_refused_for_zstd_is_replayed_with_field_compression() -> TestResult {
    let (server, counts) =
        spawn_server_with(ServerOptions::new().with_stream_compression_memory(300 << 10)).await?;
    for policy in [TransportPolicy::QuicOnly, TransportPolicy::TcpOnly] {
        let (_endpoint, channel) = compressed_channel(&server, policy).await?;
        let chat = trevrpc::client::bidirectional_streaming::<_, Echo, Echo, _>(
            &channel,
            STREAM,
            trevrpc::client::CallOptions::new(),
            trevrpc::codec::Prost,
        )
        .message_types(MESSAGE_TYPE, MESSAGE_TYPE)
        .compress_stream(CompressStream::BOTH)
        .await?;
        let (sender, mut replies) = chat.split();
        // Each echo comes after the replay's ANSWER, which enables field-compressed requests, so
        // every message after the first travels field-compressed.
        for i in 0..6 {
            sender.send(sample(i)).await?;
            let reply = within!(TEST_TIMEOUT, replies.next())?.ok_or("stream ended")??;
            ensure_eq!(reply, sample(i), "{policy:?}");
        }
        sender.finish()?;
        ensure!(replies.next().await.is_none());
        let metadata = replies.terminal_metadata().ok_or("no trailing metadata")?;
        let fields: u64 = std::str::from_utf8(
            metadata
                .get(FIELD_COMPRESSED_KEY)
                .ok_or("no field-compressed count")?,
        )?
        .parse()?;
        // Every message after the first echo travels field-compressed; the first does too when
        // the replay is answered before it is sent.
        ensure!(
            (5..=6).contains(&fields),
            "{policy:?}: {fields} requests arrived field-compressed"
        );
    }
    // Each call was authorized twice: refused, then replayed.
    ensure_eq!(counts.authorized.load(Ordering::SeqCst), 4);
    server.stop(TEST_TIMEOUT).await
}
