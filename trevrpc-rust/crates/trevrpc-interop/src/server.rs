//! The `server` subcommand: `Echo` over native QUIC, HTTP/3 and `WebTransport` on one endpoint.

use std::io::Write as _;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::{Either, ready};
use quinn::rustls::pki_types::pem::PemObject;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::AsyncReadExt;
use tower_http::services::ServeDir;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use trevrpc::fallback::HttpFallback;
use trevrpc::server::{
    RequestContext, RouteOptions, Server, ServerOptions, WebTransportAdmission,
    WebTransportAdmissionRequest,
};
use trevrpc::tcp::TcpFallback;
use trevrpc::{BoxStream, Code, Error, MessageOptions, RpcKind, Status, SupersedeFilter};

use crate::early_data::EarlyDataEchoService;
use crate::editions::EditionsEchoService;
use crate::proto::{
    self, BenchRequest, CelBenchRequest, CompressedEcho, DroppableEcho, Echo, EchoRequest,
    EchoResponse, Frame, LiveBench, LiveRequest, PlainMessage, StandardBenchRequest,
    UnreliableEcho, ValidatedEcho, ValidatedRequest, ValidationBench,
};
use crate::{BoxError, Flags, connect, live};

const SUFFIX_METADATA_KEY: &str = "interop-suffix";
const HEADER_METADATA_KEY: &str = "interop-header";
const TRAILER_METADATA_KEY: &str = "interop-trailer";
const TRANSPORT_METADATA_KEY: &str = "interop-transport";
const PRIORITY_METADATA_KEY: &str = "interop-priority";
const PRIORITY_UPDATE_METADATA_KEY: &str = "interop-priority-update";

pub(crate) struct EchoService;

/// Answers the `interop-header` request metadata.
///
/// When the request carries the key with value `v`, the response headers are
/// `{interop-header: v}` and the `OK` status carries trailing metadata `{interop-trailer: v}`.
/// Without it the response has neither.
pub(crate) fn answer_header(context: &RequestContext) -> Result<(), Status> {
    let Some(value) = context.metadata().get(HEADER_METADATA_KEY) else {
        return Ok(());
    };
    context.set_response_header(HEADER_METADATA_KEY, value.clone())?;
    context.set_response_metadata(TRAILER_METADATA_KEY, value.clone())
}

/// Answers the `interop-transport` request metadata.
///
/// When the request carries the key, with any value, the `OK` status carries trailing metadata
/// `{interop-transport: <name>}`, the name of the transport the call arrived over: `quic`,
/// `qmux`, `http3`, `http2`, `webtransport` or `websocket`.
fn answer_transport(context: &RequestContext) -> Result<(), Status> {
    if context.metadata().get(TRANSPORT_METADATA_KEY).is_none() {
        return Ok(());
    }
    let transport = context
        .transport()
        .ok_or_else(|| Status::internal("the call arrived over no transport"))?;
    context.set_response_metadata(TRANSPORT_METADATA_KEY, transport.as_str())
}

/// Answers the `interop-priority` request metadata.
///
/// When the request carries the key, with any value, the `OK` status carries trailing metadata
/// `{interop-priority: <priority>}`, the priority the request carries: `u=<urgency>`, followed by
/// `, i` for an incremental call, or `none` for a request without one.
fn answer_priority(context: &RequestContext) -> Result<(), Status> {
    if context.metadata().get(PRIORITY_METADATA_KEY).is_none() {
        return Ok(());
    }
    context.set_response_metadata(PRIORITY_METADATA_KEY, client_priority(context))
}

/// The priority the client gave the call, as the handler reads it now, in the form the priority
/// scenarios report: `u=<urgency>`, followed by `, i` for an incremental call, or `none` without
/// one.
fn client_priority(context: &RequestContext) -> String {
    context.request_priority().map_or_else(
        || "none".to_owned(),
        |priority| {
            let incremental = if priority.incremental() { ", i" } else { "" };
            format!("u={}{incremental}", priority.urgency())
        },
    )
}

/// How long `Echo.ServerStream` waits for the priority that `interop-priority-update` names.
const PRIORITY_UPDATE_WAIT: Duration = Duration::from_secs(5);
/// How often `Echo.ServerStream` reads the priority while it waits for that one.
const PRIORITY_UPDATE_POLL: Duration = Duration::from_millis(2);

/// `Echo.ServerStream` with `interop-priority-update: target`: the call's priority now, at index
/// 0, then, once the priority reads `target` or after [`PRIORITY_UPDATE_WAIT`], the priority
/// then, at index 1.
fn report_priority_update(context: RequestContext, target: String) -> BoxStream<EchoResponse> {
    let first = EchoResponse {
        message: client_priority(&context),
        index: 0,
    };
    let second = async move {
        let reached = async {
            while client_priority(&context) != target {
                tokio::time::sleep(PRIORITY_UPDATE_POLL).await;
            }
        };
        let _ = tokio::time::timeout(PRIORITY_UPDATE_WAIT, reached).await;
        Ok(EchoResponse {
            message: client_priority(&context),
            index: 1,
        })
    };
    Box::pin(futures_util::stream::once(ready(Ok(first))).chain(futures_util::stream::once(second)))
}

/// `Echo.Bidi` with `interop-priority-update`: answers each request with the call's priority as
/// the handler reads it when the request arrives, with the request's position as the index.
fn report_priorities(
    context: RequestContext,
    requests: BoxStream<EchoRequest>,
) -> BoxStream<EchoResponse> {
    Box::pin(
        requests
            .zip(futures_util::stream::iter(0_u32..))
            .map(move |(request, index)| {
                request.map(|_| EchoResponse {
                    message: client_priority(&context),
                    index,
                })
            }),
    )
}

/// The delay of the `google.rpc.RetryInfo` that a `ResourceExhausted` failure carries.
const RETRY_DELAY: Duration = Duration::from_millis(1500);

/// The status a request asks to fail with, if any.
fn requested_failure(request: &EchoRequest) -> Option<Status> {
    (request.fail_code != 0).then(|| {
        let status = Status::new(
            Code::from_u32(request.fail_code),
            request.fail_message.clone(),
        );
        if status.code() == Code::ResourceExhausted {
            status.with_retry_delay(RETRY_DELAY)
        } else {
            status
        }
    })
}

#[trevrpc::async_trait]
impl Echo for EchoService {
    async fn unary(
        &self,
        context: RequestContext,
        request: EchoRequest,
    ) -> Result<EchoResponse, Status> {
        if let Some(status) = requested_failure(&request) {
            return Err(status);
        }
        answer_header(&context)?;
        answer_transport(&context)?;
        answer_priority(&context)?;
        let suffix = context
            .metadata()
            .get(SUFFIX_METADATA_KEY)
            .map(|value| String::from_utf8_lossy(value).into_owned())
            .unwrap_or_default();
        Ok(EchoResponse {
            message: request.message + &suffix,
            index: 0,
        })
    }

    async fn client_stream(
        &self,
        context: RequestContext,
        requests: BoxStream<EchoRequest>,
    ) -> Result<EchoResponse, Status> {
        let response = concatenate(requests).await?;
        answer_header(&context)?;
        Ok(response)
    }

    async fn server_stream(
        &self,
        context: RequestContext,
        request: EchoRequest,
    ) -> Result<BoxStream<EchoResponse>, Status> {
        if let Some(target) = context.metadata().get(PRIORITY_UPDATE_METADATA_KEY) {
            let target = String::from_utf8_lossy(target).into_owned();
            answer_header(&context)?;
            return Ok(report_priority_update(context, target));
        }
        let failure = requested_failure(&request);
        let EchoRequest { message, count, .. } = request;
        let responses = (0..count)
            .map(move |index| {
                Ok(EchoResponse {
                    message: message.clone(),
                    index,
                })
            })
            .chain(failure.map(|status| Err(Error::from(status))));
        answer_header(&context)?;
        Ok(Box::pin(futures_util::stream::iter(responses)))
    }

    async fn bidi(
        &self,
        context: RequestContext,
        requests: BoxStream<EchoRequest>,
    ) -> Result<BoxStream<EchoResponse>, Status> {
        answer_header(&context)?;
        if context
            .metadata()
            .get(PRIORITY_UPDATE_METADATA_KEY)
            .is_some()
        {
            return Ok(report_priorities(context, requests));
        }
        Ok(Box::pin(echo_each(requests)))
    }
}

/// `Echo.ClientStream`: the requests' messages concatenated, with their count as the index, or
/// the status of the first request that asks to fail.
async fn concatenate(mut requests: BoxStream<EchoRequest>) -> Result<EchoResponse, Status> {
    let mut message = String::new();
    let mut count = 0_u32;
    while let Some(request) = requests.next().await {
        let request = request?;
        if let Some(status) = requested_failure(&request) {
            return Err(status);
        }
        message.push_str(&request.message);
        count = count.saturating_add(1);
    }
    Ok(EchoResponse {
        message,
        index: count,
    })
}

/// `Echo.Bidi`: answers each request as it arrives with `max(count, 1)` echoes of it, all with
/// the request's number as their index, until one asks to fail.
fn echo_each(
    requests: BoxStream<EchoRequest>,
) -> impl futures_util::Stream<Item = Result<EchoResponse, Error>> + Send {
    // `(requests, number of the next request, finished)`: a failing request ends the stream with
    // its status.
    futures_util::stream::unfold(
        (requests, 0_u32, false),
        |(mut requests, index, finished)| async move {
            if finished {
                return None;
            }
            let (answer, finished) = match requests.next().await? {
                Err(error) => (Either::Right(failed(error)), true),
                Ok(request) => {
                    if let Some(status) = requested_failure(&request) {
                        (Either::Right(failed(Error::from(status))), true)
                    } else {
                        let EchoRequest { message, count, .. } = request;
                        let echoes = (0..count.max(1)).map(move |_| {
                            Ok(EchoResponse {
                                message: message.clone(),
                                index,
                            })
                        });
                        (Either::Left(futures_util::stream::iter(echoes)), false)
                    }
                }
            };
            Some((answer, (requests, index.saturating_add(1), finished)))
        },
    )
    .flatten()
}

/// A stream of the one failure `error`.
fn failed(error: Error) -> impl futures_util::Stream<Item = Result<EchoResponse, Error>> {
    futures_util::stream::once(ready(Err(error)))
}

/// `ValidatedEcho`, whose requests the generated registration checks against their
/// `buf.validate` rules before they reach it.
struct ValidatedEchoService;

#[trevrpc::async_trait]
impl ValidatedEcho for ValidatedEchoService {
    async fn unary(
        &self,
        _context: RequestContext,
        request: ValidatedRequest,
    ) -> Result<EchoResponse, Status> {
        Ok(echo_message(request.message))
    }

    async fn client_stream(
        &self,
        _context: RequestContext,
        requests: BoxStream<ValidatedRequest>,
    ) -> Result<EchoResponse, Status> {
        concatenate_messages(requests, |request| request.message).await
    }
}

/// `ValidationBench`, whose methods differ only in the rules of their request types, which the
/// generated registration checks before they reach it.
struct ValidationBenchService;

#[trevrpc::async_trait]
impl ValidationBench for ValidationBenchService {
    async fn unary(
        &self,
        _context: RequestContext,
        request: BenchRequest,
    ) -> Result<EchoResponse, Status> {
        Ok(echo_message(request.message))
    }

    async fn client_stream(
        &self,
        _context: RequestContext,
        requests: BoxStream<BenchRequest>,
    ) -> Result<EchoResponse, Status> {
        concatenate_messages(requests, |request| request.message).await
    }

    async fn standard_unary(
        &self,
        _context: RequestContext,
        request: StandardBenchRequest,
    ) -> Result<EchoResponse, Status> {
        Ok(echo_message(request.message))
    }

    async fn standard_client_stream(
        &self,
        _context: RequestContext,
        requests: BoxStream<StandardBenchRequest>,
    ) -> Result<EchoResponse, Status> {
        concatenate_messages(requests, |request| request.message).await
    }

    async fn cel_unary(
        &self,
        _context: RequestContext,
        request: CelBenchRequest,
    ) -> Result<EchoResponse, Status> {
        Ok(echo_message(request.message))
    }

    async fn cel_client_stream(
        &self,
        _context: RequestContext,
        requests: BoxStream<CelBenchRequest>,
    ) -> Result<EchoResponse, Status> {
        concatenate_messages(requests, |request| request.message).await
    }
}

/// Answers a unary request as `Echo.Unary` does: `{message, index: 0}`.
const fn echo_message(message: String) -> EchoResponse {
    EchoResponse { message, index: 0 }
}

/// Answers a client stream as `Echo.ClientStream` does: the concatenation of every request's
/// message, which `message` takes out of it, and how many there were.
async fn concatenate_messages<M>(
    mut requests: BoxStream<M>,
    message: impl Fn(M) -> String,
) -> Result<EchoResponse, Status> {
    let mut concatenated = String::new();
    let mut count = 0_u32;
    while let Some(request) = requests.next().await {
        concatenated.push_str(&message(request?));
        count = count.saturating_add(1);
    }
    Ok(EchoResponse {
        message: concatenated,
        index: count,
    })
}

const STREAM_COMPRESSED_RECEIVED_METADATA_KEY: &str = "interop-stream-compressed-received";
const PLAIN_COMPRESSED_RECEIVED_METADATA_KEY: &str = "interop-plain-compressed-received";
/// How many of a call's requests arrived field-compressed, which servers that implement field
/// compression report next to the stream-compressed count.
const FIELD_COMPRESSED_RECEIVED_METADATA_KEY: &str = "interop-field-compressed-received";

/// Sets the trailing metadata that counts the requests that arrived stream- and
/// field-compressed.
fn report_compressed(context: &RequestContext) -> Result<(), Status> {
    context.set_response_metadata(
        STREAM_COMPRESSED_RECEIVED_METADATA_KEY,
        context.stream_compressed_requests_received().to_string(),
    )?;
    context.set_response_metadata(
        FIELD_COMPRESSED_RECEIVED_METADATA_KEY,
        context.field_compressed_requests_received().to_string(),
    )
}

struct CompressedEchoService;

#[trevrpc::async_trait]
impl CompressedEcho for CompressedEchoService {
    /// `Echo.Bidi`, whose trailing metadata also counts the requests that arrived
    /// stream-compressed, known once the request stream has ended.
    async fn bidi(
        &self,
        context: RequestContext,
        requests: BoxStream<EchoRequest>,
    ) -> Result<BoxStream<EchoResponse>, Status> {
        answer_header(&context)?;
        let report = futures_util::stream::once(async move { report_compressed(&context) })
            .filter_map(
                |reported| async move { reported.err().map(|status| Err(Error::from(status))) },
            );
        Ok(Box::pin(echo_each(requests).chain(report)))
    }

    /// `Echo.ClientStream`, whose trailing metadata counts the requests that arrived
    /// stream-compressed, as `bidi` does.
    async fn client_stream(
        &self,
        context: RequestContext,
        requests: BoxStream<EchoRequest>,
    ) -> Result<EchoResponse, Status> {
        let response = concatenate(requests).await?;
        answer_header(&context)?;
        report_compressed(&context)?;
        Ok(response)
    }

    /// `Echo.Unary`, for the load benchmarks' unary scenario without a dictionary.
    async fn unary(
        &self,
        context: RequestContext,
        request: EchoRequest,
    ) -> Result<EchoResponse, Status> {
        EchoService.unary(context, request).await
    }

    /// Echoes the text, with trailing metadata `1` if the request arrived compressed without a
    /// dictionary and `0` otherwise.
    async fn plain(
        &self,
        context: RequestContext,
        request: PlainMessage,
    ) -> Result<PlainMessage, Status> {
        answer_header(&context)?;
        context.set_response_metadata(
            PLAIN_COMPRESSED_RECEIVED_METADATA_KEY,
            context.plain_compressed_requests_received().to_string(),
        )?;
        Ok(request)
    }
}

/// Registers `RefusingEcho.ClientStream` as `Echo.ClientStream`, by hand and without stream
/// compression, as a server built from a schema without `COMPRESSION_STREAM` would: the server
/// refuses every optimistic call to it, and clients replay them.
fn register_refusing_echo(server: &mut Server) {
    server.route_streaming_with_options(
        proto::refusing_echo_paths::CLIENT_STREAM,
        RpcKind::ClientStreaming,
        RouteOptions::new().with_message_types(
            "trevrpc.interop.v1.EchoRequest",
            "trevrpc.interop.v1.EchoResponse",
        ),
        |_context, _body, requests| async move {
            let response = concatenate(trevrpc::stream::decode::<EchoRequest, _>(
                requests,
                trevrpc::codec::Prost,
            ))
            .await?;
            Ok(trevrpc::stream::encode(
                trevrpc::stream::from_iter([response]),
                trevrpc::codec::Prost,
            ))
        },
    );
}

const RECEIVED_METADATA_KEY: &str = "interop-received";
const DATAGRAMS_RECEIVED_METADATA_KEY: &str = "interop-datagrams-received";
const MESSAGE_STREAMS_RECEIVED_METADATA_KEY: &str = "interop-message-streams-received";

/// Sets the trailing metadata of a bidirectional call whose request stream has ended, given how
/// many requests it received.
type ReportReceived = fn(&RequestContext, u64) -> Result<(), Status>;

/// Sends `count` responses for each request of `UnreliableEcho.Bidi` and `DroppableEcho.Bidi`, in
/// order, as it arrives, and `report`s the requests received once the request stream has ended.
/// With `supersede`, a request that sets its `supersede` first supersedes the responses still
/// being written, only those that its `supersede_before_group` and `supersede_from_layer` select
/// when either is set, and sends its responses with the message options of its `group` and
/// `layer`, and with `urgency` as their own urgency when it is set.
fn echo_requests(
    context: RequestContext,
    requests: BoxStream<EchoRequest>,
    supersede: bool,
    report: ReportReceived,
) -> BoxStream<EchoResponse> {
    // `(requests, received, context)`: the context is gone once the stream has failed or
    // reported its counts.
    let responses = futures_util::stream::unfold(
        (requests, 0_u64, Some(context)),
        move |(mut requests, received, context)| async move {
            let context = context?;
            match requests.next().await {
                Some(Ok(EchoRequest {
                    message,
                    count,
                    supersede: superseding,
                    group,
                    layer,
                    supersede_before_group,
                    supersede_from_layer,
                    urgency,
                    ..
                })) => {
                    if supersede {
                        if superseding {
                            context.supersede_responses_matching(&supersede_filters(
                                supersede_before_group,
                                supersede_from_layer,
                            ));
                        }
                        // The runtime takes the responses of this request as the stream yields
                        // them, and this request is the last one the stream took before them.
                        let options = MessageOptions::new()
                            .with_group(group)
                            .with_layer(u8::try_from(layer).unwrap_or(u8::MAX));
                        context.set_message_options(match urgency {
                            Some(urgency) => {
                                options.with_urgency(u8::try_from(urgency).unwrap_or(u8::MAX))
                            }
                            None => options,
                        });
                    }
                    let echoes = (0..count).map(move |index| {
                        Ok(EchoResponse {
                            message: message.clone(),
                            index,
                        })
                    });
                    Some((
                        Either::Left(futures_util::stream::iter(echoes)),
                        (requests, received.saturating_add(1), Some(context)),
                    ))
                }
                Some(Err(error)) => Some((
                    Either::Right(futures_util::stream::once(ready(Err(error)))),
                    (requests, received, None),
                )),
                None => report(&context, received).err().map(|status| {
                    (
                        Either::Right(futures_util::stream::once(ready(Err(Error::from(status))))),
                        (requests, received, None),
                    )
                }),
            }
        },
    )
    .flatten();
    Box::pin(responses)
}

/// The filters a superseding `DroppableEcho` request asks for: none, which supersedes every
/// response, unless it sets `supersede_before_group` or `supersede_from_layer`.
fn supersede_filters(before_group: u64, from_layer: u32) -> Vec<SupersedeFilter> {
    let mut filters = Vec::new();
    if before_group != 0 {
        filters.push(SupersedeFilter::before_group(before_group));
    }
    if from_layer != 0 {
        filters.push(SupersedeFilter::from_layer(
            u8::try_from(from_layer).unwrap_or(u8::MAX),
        ));
    }
    filters
}

struct UnreliableEchoService;

#[trevrpc::async_trait]
impl UnreliableEcho for UnreliableEchoService {
    /// Sends `count` responses for each request, in order, as it arrives. The trailing metadata
    /// counts the requests, and how many of them arrived as datagrams, so it is set once the
    /// request stream has ended.
    async fn bidi(
        &self,
        context: RequestContext,
        requests: BoxStream<EchoRequest>,
    ) -> Result<BoxStream<EchoResponse>, Status> {
        answer_header(&context)?;
        Ok(echo_requests(
            context,
            requests,
            false,
            report_datagrams_received,
        ))
    }
}

/// Sets the trailing metadata of an `UnreliableEcho.Bidi` call whose request stream has ended.
fn report_datagrams_received(context: &RequestContext, received: u64) -> Result<(), Status> {
    context.set_response_metadata(RECEIVED_METADATA_KEY, received.to_string())?;
    context.set_response_metadata(
        DATAGRAMS_RECEIVED_METADATA_KEY,
        context.datagram_requests_received().to_string(),
    )
}

struct DroppableEchoService;

#[trevrpc::async_trait]
impl DroppableEcho for DroppableEchoService {
    /// Sends `count` responses for each request, in order, as it arrives, after superseding the
    /// responses still being written when the request asks for it. The trailing metadata counts
    /// the requests, and how many of them arrived on message streams, so it is set once the
    /// request stream has ended.
    async fn bidi(
        &self,
        context: RequestContext,
        requests: BoxStream<EchoRequest>,
    ) -> Result<BoxStream<EchoResponse>, Status> {
        answer_header(&context)?;
        Ok(echo_requests(
            context,
            requests,
            true,
            report_message_streams_received,
        ))
    }
}

/// Sets the trailing metadata of a `DroppableEcho.Bidi` call whose request stream has ended.
fn report_message_streams_received(context: &RequestContext, received: u64) -> Result<(), Status> {
    context.set_response_metadata(RECEIVED_METADATA_KEY, received.to_string())?;
    context.set_response_metadata(
        MESSAGE_STREAMS_RECEIVED_METADATA_KEY,
        context.message_stream_requests_received().to_string(),
    )
}

/// `LiveBench`: frames of `size` bytes at `rate` per second until the client cancels the call,
/// whose schedule and stamps are `live`'s. With `gop`, they are shaped like video: groups of
/// pictures that begin with a keyframe of `keyframe_size` bytes.
struct LiveBenchService;

/// The stream of a `LiveBench` call: its schedule starts now, and `before_send` runs with each
/// frame's shape right before the frame goes out.
fn live_frames(
    request: &LiveRequest,
    before_send: impl Fn(live::Shape) + Send + 'static,
) -> Result<BoxStream<Frame>, Status> {
    let layout = live::Layout::checked(request)?;
    let schedule = live::Schedule::start(request.rate)?;
    Ok(live::frames(schedule, layout, before_send))
}

#[trevrpc::async_trait]
impl LiveBench for LiveBenchService {
    /// Every frame on the call's stream, in order: a frame whose write waits for flow control
    /// holds the later ones back.
    async fn frames(
        &self,
        _context: RequestContext,
        request: LiveRequest,
    ) -> Result<BoxStream<Frame>, Status> {
        live_frames(&request, |_| {})
    }

    /// Every frame on a message stream of its own, after superseding the frames still being
    /// written as `live::droppable_plan` says, which also tags the frame.
    async fn droppable_frames(
        &self,
        context: RequestContext,
        request: LiveRequest,
    ) -> Result<BoxStream<Frame>, Status> {
        live_frames(&request, move |shape| {
            let plan = live::droppable_plan(&request, shape);
            if plan.supersede {
                context.supersede_responses_matching(&plan.filters);
            }
            if let Some(options) = plan.options {
                context.set_message_options(options);
            }
        })
    }
}

/// Browsers connect from arbitrary origins, so any session on the shared path is admitted.
const fn admit_webtransport(_request: &WebTransportAdmissionRequest<'_>) -> bool {
    true
}

pub async fn run(flags: &Flags) -> Result<(), BoxError> {
    let host: IpAddr = flags.get("host").unwrap_or("127.0.0.1").parse()?;
    let port: u16 = flags.get("port").unwrap_or("0").parse()?;
    let connection_threads: usize = flags.get("connection-threads").unwrap_or("0").parse()?;
    let certs =
        CertificateDer::pem_file_iter(flags.require("cert")?)?.collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(flags.require("key")?)?;

    // Warnings and errors go to stderr, where the runners repeat them when a cell fails. So do
    // a few lines per connection: when it opens, what it negotiates and when it closes, and the
    // TCP listener's TLS handshake failures and WebSocket upgrades, so that a browser that cannot
    // connect shows how far it got, and a connection that holds up a shutdown shows as one that
    // never closed. The per-RPC logs are below WARN, so they are not emitted and cannot skew the
    // load benchmarks.
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .with(
            Targets::new()
                .with_default(LevelFilter::WARN)
                .with_target("trevrpc::connections", LevelFilter::DEBUG)
                .with_target("trevrpc::tcp", LevelFilter::DEBUG)
                .with_target("trevrpc::websocket", LevelFilter::DEBUG),
        )
        .init();
    // `--web-root` serves a directory, such as the browser interop page, through the HTTP
    // fallback on the same ports.
    let mut server = Server::new();
    server.set_options(
        ServerOptions::new()
            .with_compression(connect::compression(flags)?)
            .with_http_enabled(true)
            .with_webtransport_enabled(true)
            .with_webtransport_admission(Some(WebTransportAdmission::new(admit_webtransport)))
            .with_early_data(true)
            .with_connection_threads(connection_threads)
            .with_http_fallback(
                flags
                    .get("web-root")
                    .map(|root| HttpFallback::new(ServeDir::new(root))),
            ),
    );
    proto::register_echo(&mut server, EchoService);
    proto::register_unreliable_echo(&mut server, UnreliableEchoService);
    proto::register_droppable_echo(&mut server, DroppableEchoService);
    proto::register_compressed_echo(&mut server, CompressedEchoService);
    proto::register_validated_echo(&mut server, ValidatedEchoService);
    proto::register_validation_bench(&mut server, ValidationBenchService);
    proto::register_live_bench(&mut server, LiveBenchService);
    proto::register_early_data_echo(&mut server, EarlyDataEchoService);
    proto::editions::register_editions_echo(&mut server, EditionsEchoService);
    register_refusing_echo(&mut server);

    let tls = trevrpc::crypto::server_config_builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    let endpoint = trevrpc::udp::QuicEndpoint::server(
        server.quic_config(tls.clone())?,
        SocketAddr::new(host, port),
        [],
    )?;
    let udp = endpoint.endpoint().local_addr()?.port();
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(host, port)).await?;
    let tcp = listener.local_addr()?.port();
    let fallback = TcpFallback::new(listener, server.tcp_tls_config(tls));

    let serving = tokio::spawn(server.serve_with_tcp(endpoint, fallback, shutdown_requested()));

    // One UDP socket serves the QUIC protocols and one TCP socket the fallbacks.
    {
        let mut stdout = std::io::stdout().lock();
        writeln!(
            stdout,
            r#"{{"native":{udp},"http3":{udp},"webtransport":{udp},"qmux":{tcp},"http2":{tcp},"websocket":{tcp}}}"#
        )?;
        stdout.flush()?;
    }

    serving.await??;
    Ok(())
}

/// Completes when stdin reaches EOF or the process receives `SIGTERM` or `SIGINT`.
async fn shutdown_requested() {
    let stdin_closed = async {
        let mut stdin = tokio::io::stdin();
        let mut buffer = [0_u8; 256];
        while matches!(stdin.read(&mut buffer).await, Ok(read) if read > 0) {}
    };
    tokio::select! {
        () = stdin_closed => eprintln!("stdin closed; shutting down"),
        () = termination_signal() => eprintln!("signal received; shutting down"),
    }
}

#[cfg(unix)]
async fn termination_signal() {
    use tokio::signal::unix::{SignalKind, signal};

    match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(mut terminate), Ok(mut interrupt)) => {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
        }
        _ => std::future::pending().await,
    }
}

#[cfg(not(unix))]
async fn termination_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt as _;
    use trevrpc::Code;

    use super::{EchoRequest, echo_each};

    fn request(message: &str, count: u32, fail_code: u32) -> EchoRequest {
        EchoRequest {
            message: message.to_owned(),
            count,
            fail_code,
            ..EchoRequest::default()
        }
    }

    /// `Echo.Bidi` answers the `i`-th request with `max(count, 1)` echoes, each with index `i`,
    /// and ends with the status of the first request that asks to fail.
    #[tokio::test]
    async fn bidi_answers_each_request_with_as_many_echoes_as_it_asks_for_and_at_least_one() {
        let requests = trevrpc::stream::from_iter([
            request("a", 3, 0),
            request("b", 0, 0),
            request("c", 1, 0),
            request("d", 2, Code::NotFound.as_u32()),
            request("e", 1, 0),
        ]);
        let mut responses: Vec<_> = echo_each(requests).collect().await;
        let failure = responses.pop().unwrap().unwrap_err().into_status();
        let echoes: Vec<_> = responses
            .iter()
            .map(|response| {
                let response = response.as_ref().unwrap();
                (response.message.as_str(), response.index)
            })
            .collect();
        assert_eq!(echoes, [("a", 0), ("a", 0), ("a", 0), ("b", 1), ("c", 2)]);
        assert_eq!(failure.code(), Code::NotFound);
    }
}
