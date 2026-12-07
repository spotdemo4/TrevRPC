//! How a server call ends, and what its interceptors, its metrics and its response see of that:
//! each test drives `handle_stream` with an in-memory transport and ends the call in a way that
//! races its handler or its response writes. The last tests check the priority the call gives its
//! response stream.

#![allow(clippy::unused_async_trait_impl)]

use std::future::pending;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use prost::Message as _;
use tokio::sync::{Notify, Semaphore, watch};

use crate::framed::{self, FrameRead, FrameWrite, ResponseCodec};
use crate::framing::{
    DEFAULT_MAX_FRAME_SIZE, encode_message_frame, encode_protobuf_frame, frame_type,
};
use crate::request_pump::{RequestPumpReader, RequestTransportEvent};
use crate::server::RouteOptions;
use crate::server::{
    Finish, Interceptor, Metrics, RequestContext, RpcFinished, Server, ServerOptions,
};
use crate::server_transport::{
    ResponseWriter, handle_stream, read_initial_request, try_acquire_permit,
};
use crate::test_io::Script;
use crate::{Code, Error, Priority, ResponseFrame, Result, RpcKind, RpcRequest, RpcStatus, Status};

const PATH: &str = "/svc/m";

/// What the fake transport saw of the response.
#[derive(Clone, Default)]
struct Wire {
    bytes: Vec<u8>,
    finished: bool,
    reset: bool,
}

impl Wire {
    /// The `(type, payload)` of every frame written.
    fn frames(&self) -> Vec<(u64, Vec<u8>)> {
        let mut rest = &self.bytes[..];
        let mut frames = Vec::new();
        while !rest.is_empty() {
            let (kind, used) = crate::varint::decode(rest).expect("frame type");
            rest = &rest[used..];
            let (len, used) = crate::varint::decode(rest).expect("frame length");
            rest = &rest[used..];
            let len = usize::try_from(len).expect("frame length fits");
            frames.push((kind, rest[..len].to_vec()));
            rest = &rest[len..];
        }
        frames
    }

    /// The kinds of frame written, in order.
    fn kinds(&self) -> Vec<u64> {
        self.frames().into_iter().map(|(kind, _)| kind).collect()
    }

    fn statuses(&self) -> Vec<RpcStatus> {
        self.frames()
            .into_iter()
            .filter(|(kind, _)| *kind == frame_type::STATUS)
            .map(|(_, payload)| RpcStatus::decode(&payload[..]).expect("status"))
            .collect()
    }

    fn status_codes(&self) -> Vec<Code> {
        self.statuses()
            .into_iter()
            .map(|status| Status::from(status).code())
            .collect()
    }
}

struct FakeWriter {
    wire: Arc<Mutex<Wire>>,
    codec: ResponseCodec,
    max_frame_size: usize,
    /// The client stops reading the response when this is notified.
    stop: Arc<Notify>,
    /// Writes that complete before the transport stalls, as one that is out of flow control.
    writes_before_stall: usize,
    writes: usize,
    /// The priorities the response stream was given, `None` for a transport without stream
    /// priorities.
    priorities: Option<Arc<Mutex<Vec<Priority>>>>,
    /// Notified after each write of response frames.
    wrote: Arc<Notify>,
}

impl FrameWrite for FakeWriter {
    async fn write_frame_chunks(&mut self, chunks: &mut [Bytes]) -> Result<()> {
        if self.writes >= self.writes_before_stall {
            pending::<()>().await;
        }
        self.writes = self.writes.saturating_add(1);
        let bytes = chunks.iter().flat_map(|chunk| chunk.iter().copied());
        self.wire.lock().expect("wire lock").bytes.extend(bytes);
        Ok(())
    }
}

impl ResponseWriter for FakeWriter {
    async fn write_frames(&mut self, frames: &mut Vec<ResponseFrame>) -> Result<()> {
        let mut codec = std::mem::take(&mut self.codec);
        let max_frame_size = self.max_frame_size;
        let written = framed::write_response_frames(self, frames, max_frame_size, &mut codec).await;
        self.codec = codec;
        self.wrote.notify_one();
        written
    }

    async fn stopped(&mut self) -> Result<()> {
        self.stop.notified().await;
        Ok(())
    }

    fn reset(&mut self) {
        self.wire.lock().expect("wire lock").reset = true;
    }

    async fn finish(&mut self) -> Result<()> {
        self.wire.lock().expect("wire lock").finished = true;
        Ok(())
    }

    fn codec(&mut self) -> &mut ResponseCodec {
        &mut self.codec
    }

    fn prioritizes(&self) -> bool {
        self.priorities.is_some()
    }

    fn set_priority(&mut self, priority: Priority) {
        if let Some(priorities) = &self.priorities {
            priorities.lock().expect("priorities lock").push(priority);
        }
    }
}

/// How the request side of the fake transport fails.
#[derive(Clone)]
enum RequestFailure {
    /// The client resets the request stream.
    Reset,
    /// The request fails with this protocol error.
    Protocol(Status),
    /// The client finishes the request stream in the middle of a frame.
    Truncated,
}

/// A request side that stays open after the script, until `fail` is notified. Once `release` is
/// notified, it first hands over `rest`, the bytes the client sends while the call runs.
struct FakeReader {
    fail: Arc<Notify>,
    failure: RequestFailure,
    release: Arc<Notify>,
    rest: Vec<u8>,
}

impl FrameRead for FakeReader {
    async fn read_frame_bytes(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        if !self.rest.is_empty() {
            self.release.notified().await;
            // The rest goes over in one go, so later reads find it without waiting.
            self.release.notify_one();
            let len = bytes.len().min(self.rest.len());
            bytes[..len].copy_from_slice(&self.rest[..len]);
            self.rest.drain(..len);
            return Ok(Some(len));
        }
        self.fail.notified().await;
        match &self.failure {
            RequestFailure::Reset => Err(Error::transport(quinn::ReadError::Reset(
                quinn::VarInt::from_u32(1),
            ))),
            RequestFailure::Protocol(status) => Err(Error::from(status.clone())),
            RequestFailure::Truncated => Err(framed::unexpected_eof()),
        }
    }
}

impl RequestPumpReader for FakeReader {
    fn stop_trevrpc(&mut self) {}

    async fn backpressure_event(&mut self) -> Option<RequestTransportEvent> {
        pending().await
    }

    fn validate_transport_end(&mut self) -> impl std::future::Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

/// What the server's metrics and the finish function of its interceptor heard.
#[derive(Clone, Default)]
struct Observed {
    started: Arc<AtomicUsize>,
    metrics_finished: Arc<Mutex<Vec<Code>>>,
    finish_calls: Arc<Mutex<Vec<Code>>>,
}

impl Harness {
    /// What the transport has seen of the response so far.
    fn wire(&self) -> Wire {
        self.wire.lock().expect("wire lock").clone()
    }
}

impl Observed {
    fn metrics(&self) -> Vec<Code> {
        self.metrics_finished.lock().expect("lock").clone()
    }

    fn finishes(&self) -> Vec<Code> {
        self.finish_calls.lock().expect("lock").clone()
    }
}

impl Metrics for Observed {
    fn rpc_started(&self, _event: &crate::server::RpcStarted) {
        self.started.fetch_add(1, Ordering::SeqCst);
    }

    fn rpc_finished(&self, event: &RpcFinished) {
        self.metrics_finished.lock().expect("lock").push(event.code);
    }
}

#[crate::async_trait]
impl Interceptor for Observed {
    async fn intercept(
        &self,
        _context: &mut RequestContext,
    ) -> std::result::Result<Option<Finish>, Status> {
        let calls = Arc::clone(&self.finish_calls);
        Ok(Some(Box::new(move |event: &RpcFinished| {
            calls.lock().expect("lock").push(event.code);
        })))
    }
}

struct Harness {
    observed: Observed,
    wire: Arc<Mutex<Wire>>,
    stop: Arc<Notify>,
    fail: Arc<Notify>,
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    request_slots: Arc<Semaphore>,
    /// The priorities the response stream was given.
    priorities: Arc<Mutex<Vec<Priority>>>,
    /// Lets the request side hand over `Setup::rest`.
    release: Arc<Notify>,
}

struct Setup {
    kind: RpcKind,
    timeout_nanos: u64,
    /// The server's frame limit.
    max_frame_size: usize,
    /// The frame limit of the transport's writer, when it is not the server's.
    writer_max_frame_size: Option<usize>,
    writes_before_stall: usize,
    failure: RequestFailure,
    /// The priority the request carries.
    priority: Option<Priority>,
    /// Whether the transport has stream priorities.
    prioritizes: bool,
    /// Notified after each write of response frames.
    wrote: Arc<Notify>,
    /// What the client sends after the start of its request, once the test releases it.
    rest: Vec<u8>,
}

impl Setup {
    fn new(kind: RpcKind) -> Self {
        Self {
            kind,
            timeout_nanos: 0,
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            writer_max_frame_size: None,
            writes_before_stall: usize::MAX,
            failure: RequestFailure::Reset,
            priority: None,
            prioritizes: true,
            wrote: Arc::new(Notify::new()),
            rest: Vec::new(),
        }
    }
}

/// Serves one call of `setup.kind` to `server` over the fake transport, with one request slot.
async fn serve(mut server: Server, observed: Observed, setup: Setup) -> Harness {
    server.set_options(ServerOptions::new().with_max_frame_size(setup.max_frame_size));
    server.set_metrics(observed.clone());
    server.add_interceptor(observed.clone());
    let request = RpcRequest {
        timeout_nanos: setup.timeout_nanos,
        ..RpcRequest::new(PATH)
            .with_kind(setup.kind)
            .with_priority(setup.priority)
    };
    let mut wire = encode_protobuf_frame(frame_type::REQUEST, &request, DEFAULT_MAX_FRAME_SIZE)
        .expect("request encodes");
    if setup.kind.has_single_request_message() {
        wire.extend(encode_message_frame(b"hi", DEFAULT_MAX_FRAME_SIZE).expect("message"));
    }
    let (shutdown, mut shutting_down) = watch::channel(false);
    let incoming = read_initial_request(&server, &mut Script::new(wire), &mut shutting_down)
        .await
        .expect("the request reads");
    let wire = Arc::new(Mutex::new(Wire::default()));
    let stop = Arc::new(Notify::new());
    let fail = Arc::new(Notify::new());
    let priorities = Arc::new(Mutex::new(Vec::new()));
    let writer = FakeWriter {
        wire: Arc::clone(&wire),
        codec: ResponseCodec::default(),
        max_frame_size: setup.writer_max_frame_size.unwrap_or(setup.max_frame_size),
        stop: Arc::clone(&stop),
        writes_before_stall: setup.writes_before_stall,
        writes: 0,
        priorities: setup.prioritizes.then(|| Arc::clone(&priorities)),
        wrote: setup.wrote,
    };
    let release = Arc::new(Notify::new());
    let reader = FakeReader {
        fail: Arc::clone(&fail),
        failure: setup.failure,
        release: Arc::clone(&release),
        rest: setup.rest,
    };
    let request_slots = Arc::new(Semaphore::new(1));
    let task = tokio::spawn(handle_stream(
        server,
        Some(Arc::clone(&request_slots)),
        try_acquire_permit(None).expect("an unlimited stream slot"),
        writer,
        reader,
        incoming,
        shutting_down,
    ));
    Harness {
        observed,
        wire,
        stop,
        fail,
        shutdown,
        task,
        request_slots,
        priorities,
        release,
    }
}

/// A server whose handler for `kind` signals `entered` and then waits forever.
fn hanging_server(kind: RpcKind, entered: &Arc<Notify>) -> Server {
    let mut server = Server::new();
    let entered = Arc::clone(entered);
    if kind == RpcKind::Unary {
        server.route(PATH, move |_body| {
            let entered = Arc::clone(&entered);
            async move {
                entered.notify_one();
                pending::<Result<Vec<u8>>>().await
            }
        });
    } else {
        server.route_streaming(PATH, kind, move |_body, requests| {
            let entered = Arc::clone(&entered);
            async move {
                // Keep reading the requests, as a handler that waits for the next one does.
                let _requests = requests;
                entered.notify_one();
                pending::<Result<crate::BoxStream<Vec<u8>>>>().await
            }
        });
    }
    server
}

/// A server-streaming route that replies once and then never ends.
fn one_reply_then_silence() -> Server {
    let mut server = Server::new();
    server.route_streaming(PATH, RpcKind::ServerStreaming, |_body, _requests| async {
        let replies: crate::BoxStream<Vec<u8>> = Box::pin(futures_util::StreamExt::chain(
            crate::stream::from_iter([b"one".to_vec()]),
            futures_util::stream::pending(),
        ));
        Ok(replies)
    });
    server
}

/// Waits for `harness`'s call to end.
async fn ends(harness: &mut Harness) {
    tokio::time::timeout(Duration::from_secs(5), &mut harness.task)
        .await
        .expect("the call ends")
        .expect("the call task");
}

#[derive(Clone, Copy, Debug)]
enum Ending {
    ResponseStopped,
    RequestReset,
    Shutdown,
}

impl Ending {
    /// What the interceptors and the metrics hear when a call ends this way.
    const fn code(self) -> Code {
        match self {
            Self::ResponseStopped | Self::RequestReset => Code::Cancelled,
            Self::Shutdown => Code::Unavailable,
        }
    }
}

/// Ends a call that is still in its handler and checks that the interceptors' finish functions
/// and the metrics hear of the end exactly once, and that the call ends in a reset.
async fn handler_running_call_ends(kind: RpcKind, ending: Ending) {
    let entered = Arc::new(Notify::new());
    let server = hanging_server(kind, &entered);
    let mut harness = serve(server, Observed::default(), Setup::new(kind)).await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("the handler runs");
    // Let the request pump start reading.
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
    match ending {
        Ending::ResponseStopped => harness.stop.notify_one(),
        Ending::RequestReset => harness.fail.notify_one(),
        Ending::Shutdown => harness.shutdown.send(true).expect("shutdown"),
    }
    ends(&mut harness).await;

    let case = format!("{kind:?}/{ending:?}");
    let started = harness.observed.started.load(Ordering::SeqCst);
    assert_eq!(started, 1, "{case}: started");
    assert_eq!(
        harness.observed.finishes(),
        vec![ending.code()],
        "{case}: interceptor finish functions; metrics saw {:?} of {started} started",
        harness.observed.metrics(),
    );
    assert_eq!(
        harness.observed.metrics(),
        vec![ending.code()],
        "{case}: metrics"
    );
    let wire = harness.wire();
    assert!(wire.reset, "{case}: the response was left without a reset");
    assert!(!wire.finished, "{case}: the response ended cleanly");
    assert!(wire.statuses().is_empty(), "{case}: a STATUS was written");
    assert_eq!(
        harness.request_slots.available_permits(),
        1,
        "{case}: the request slot"
    );
}

macro_rules! ends_report {
    ($name:ident, $kind:expr, $ending:expr) => {
        #[tokio::test]
        async fn $name() {
            handler_running_call_ends($kind, $ending).await;
        }
    };
}

ends_report!(
    a_unary_call_stopped_in_its_handler_reports_its_end,
    RpcKind::Unary,
    Ending::ResponseStopped
);
ends_report!(
    a_unary_call_reset_in_its_handler_reports_its_end,
    RpcKind::Unary,
    Ending::RequestReset
);
ends_report!(
    a_unary_call_shut_down_in_its_handler_reports_its_end,
    RpcKind::Unary,
    Ending::Shutdown
);
ends_report!(
    a_client_streaming_call_stopped_in_its_handler_reports_its_end,
    RpcKind::ClientStreaming,
    Ending::ResponseStopped
);
ends_report!(
    a_client_streaming_call_reset_in_its_handler_reports_its_end,
    RpcKind::ClientStreaming,
    Ending::RequestReset
);
ends_report!(
    a_client_streaming_call_shut_down_in_its_handler_reports_its_end,
    RpcKind::ClientStreaming,
    Ending::Shutdown
);
ends_report!(
    a_server_streaming_call_stopped_in_its_handler_reports_its_end,
    RpcKind::ServerStreaming,
    Ending::ResponseStopped
);
ends_report!(
    a_server_streaming_call_shut_down_in_its_handler_reports_its_end,
    RpcKind::ServerStreaming,
    Ending::Shutdown
);

/// A call whose response does not fit the frame limit.
async fn oversized_response(kind: RpcKind) -> Harness {
    let mut server = Server::new();
    if kind == RpcKind::Unary {
        server.route(PATH, |_body| async { Ok(vec![7_u8; 2000]) });
    } else {
        server.route_streaming(PATH, kind, |_body, _requests| async {
            let replies: crate::BoxStream<Vec<u8>> =
                crate::stream::from_iter([b"ok".to_vec(), vec![7_u8; 2000]]);
            Ok(replies)
        });
    }
    let mut setup = Setup::new(kind);
    setup.max_frame_size = 1024;
    let mut harness = serve(server, Observed::default(), setup).await;
    ends(&mut harness).await;
    harness
}

#[tokio::test]
async fn a_unary_response_over_the_frame_limit_ends_with_resource_exhausted() {
    let harness = oversized_response(RpcKind::Unary).await;
    let wire = harness.wire();
    assert_eq!(
        wire.status_codes(),
        vec![Code::ResourceExhausted],
        "frames written {:?}",
        wire.kinds(),
    );
    assert!(wire.finished && !wire.reset);
    assert_eq!(harness.observed.finishes(), vec![Code::ResourceExhausted]);
    assert_eq!(harness.observed.metrics(), vec![Code::ResourceExhausted]);
}

#[tokio::test]
async fn a_streaming_response_over_the_frame_limit_keeps_the_messages_before_it() {
    let harness = oversized_response(RpcKind::ServerStreaming).await;
    let wire = harness.wire();
    assert_eq!(
        wire.kinds(),
        vec![frame_type::MESSAGE, frame_type::STATUS],
        "the message before the oversized one goes out, then the STATUS"
    );
    assert_eq!(wire.status_codes(), vec![Code::ResourceExhausted]);
    assert!(wire.finished && !wire.reset);
    assert_eq!(harness.observed.finishes(), vec![Code::ResourceExhausted]);
    assert_eq!(harness.observed.metrics(), vec![Code::ResourceExhausted]);
}

/// The safety net under the checks that fail a call before it reports its end: a frame that the
/// server accepted but its writer cannot encode still ends with a STATUS, not with a clean end
/// of stream that the client would take for a protocol error.
#[tokio::test]
async fn a_frame_the_writer_cannot_encode_ends_with_a_lone_status() {
    let mut server = Server::new();
    server.route(PATH, |_body| async { Ok(vec![7_u8; 2000]) });
    let mut setup = Setup::new(RpcKind::Unary);
    setup.writer_max_frame_size = Some(1024);
    let mut harness = serve(server, Observed::default(), setup).await;
    ends(&mut harness).await;
    let wire = harness.wire();
    assert_eq!(wire.kinds(), vec![frame_type::STATUS]);
    assert_eq!(wire.status_codes(), vec![Code::ResourceExhausted]);
    assert!(wire.finished && !wire.reset);
    // The call is reported after its write, which failed: the hooks do not hear the `Ok` the
    // handler meant.
    assert_eq!(harness.observed.finishes(), vec![Code::ResourceExhausted]);
    assert_eq!(harness.observed.metrics(), vec![Code::ResourceExhausted]);
}

/// A healthy unary call is reported once its response has been written and finished.
#[tokio::test]
async fn a_unary_call_is_reported_after_its_response_went_out() {
    let mut server = Server::new();
    server.route(PATH, |_body| async { Ok(b"reply".to_vec()) });
    let mut harness = serve(server, Observed::default(), Setup::new(RpcKind::Unary)).await;
    ends(&mut harness).await;
    let wire = harness.wire();
    assert!(wire.finished && !wire.reset);
    assert_eq!(harness.observed.finishes(), vec![Code::Ok]);
    assert_eq!(harness.observed.metrics(), vec![Code::Ok]);
}

/// A server-streaming call whose transport stalls at its first write, as one does once a client
/// that stopped reading has used up its flow control.
async fn stalled_streaming_call(timeout_nanos: u64) -> Harness {
    let mut setup = Setup::new(RpcKind::ServerStreaming);
    setup.timeout_nanos = timeout_nanos;
    setup.writes_before_stall = 0;
    serve(one_reply_then_silence(), Observed::default(), setup).await
}

#[tokio::test(start_paused = true)]
async fn a_deadline_ends_a_streaming_call_whose_write_is_stalled() {
    let mut harness = stalled_streaming_call(1_000_000_000).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        harness.request_slots.available_permits(),
        0,
        "the call holds its request slot while it is writing"
    );
    tokio::time::timeout(Duration::from_secs(60), &mut harness.task)
        .await
        .expect("the call outlived its 1 s deadline by a minute")
        .expect("the call task");
    assert_eq!(harness.observed.finishes(), vec![Code::DeadlineExceeded]);
    assert_eq!(harness.observed.metrics(), vec![Code::DeadlineExceeded]);
    let wire = harness.wire();
    assert!(
        wire.reset,
        "a client that is not reading cannot be sent a STATUS"
    );
    assert_eq!(wire.bytes, Vec::<u8>::new());
    assert_eq!(harness.request_slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_deadline_ends_a_unary_call_whose_write_is_stalled() {
    let mut server = Server::new();
    server.route(PATH, |_body| async { Ok(b"reply".to_vec()) });
    let mut setup = Setup::new(RpcKind::Unary);
    setup.timeout_nanos = 1_000_000_000;
    setup.writes_before_stall = 0;
    let mut harness = serve(server, Observed::default(), setup).await;
    tokio::time::timeout(Duration::from_secs(60), &mut harness.task)
        .await
        .expect("the call outlived its 1 s deadline by a minute")
        .expect("the call task");
    assert!(harness.wire().reset);
    // The handler had answered `Ok`, but the response never went out: the hooks hear the deadline.
    assert_eq!(harness.observed.finishes(), vec![Code::DeadlineExceeded]);
    assert_eq!(harness.observed.metrics(), vec![Code::DeadlineExceeded]);
}

#[tokio::test(start_paused = true)]
async fn a_deadline_ends_a_streaming_call_whose_final_write_is_stalled() {
    let mut server = Server::new();
    server.route_streaming(PATH, RpcKind::ServerStreaming, |_body, _requests| async {
        let replies: crate::BoxStream<Vec<u8>> = crate::stream::from_iter([b"one".to_vec()]);
        Ok(replies)
    });
    let mut setup = Setup::new(RpcKind::ServerStreaming);
    setup.timeout_nanos = 1_000_000_000;
    setup.writes_before_stall = 0;
    let mut harness = serve(server, Observed::default(), setup).await;
    tokio::time::timeout(Duration::from_secs(60), &mut harness.task)
        .await
        .expect("the call outlived its 1 s deadline by a minute")
        .expect("the call task");
    // The reply and the STATUS(OK) are one write, which never completes.
    assert!(harness.wire().reset);
    assert_eq!(harness.observed.finishes(), vec![Code::DeadlineExceeded]);
    assert_eq!(harness.observed.metrics(), vec![Code::DeadlineExceeded]);
    assert_eq!(harness.request_slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn shutdown_ends_a_unary_call_whose_write_is_stalled() {
    let mut server = Server::new();
    server.route(PATH, |_body| async { Ok(b"reply".to_vec()) });
    let mut setup = Setup::new(RpcKind::Unary);
    setup.writes_before_stall = 0;
    let mut harness = serve(server, Observed::default(), setup).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    harness.shutdown.send(true).expect("shutdown");
    tokio::time::timeout(Duration::from_secs(60), &mut harness.task)
        .await
        .expect("shutdown did not end the stalled call in a minute")
        .expect("the call task");
    assert!(harness.wire().reset);
    assert_eq!(harness.observed.finishes(), vec![Code::Unavailable]);
    assert_eq!(harness.observed.metrics(), vec![Code::Unavailable]);
}

/// Control for the stalled-write tests: the same call ends at its deadline when writes complete.
#[tokio::test(start_paused = true)]
async fn a_deadline_ends_a_streaming_call_whose_writes_complete_with_a_status() {
    let mut setup = Setup::new(RpcKind::ServerStreaming);
    setup.timeout_nanos = 1_000_000_000;
    let mut harness = serve(one_reply_then_silence(), Observed::default(), setup).await;
    tokio::time::timeout(Duration::from_secs(60), &mut harness.task)
        .await
        .expect("the call ends at its deadline")
        .expect("the call task");
    let wire = harness.wire();
    assert_eq!(wire.status_codes(), vec![Code::DeadlineExceeded]);
    assert!(wire.finished && !wire.reset);
    assert_eq!(harness.observed.finishes(), vec![Code::DeadlineExceeded]);
}

#[tokio::test(start_paused = true)]
async fn shutdown_ends_a_streaming_call_whose_write_is_stalled() {
    let mut harness = stalled_streaming_call(0).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    harness.shutdown.send(true).expect("shutdown");
    tokio::time::timeout(Duration::from_secs(60), &mut harness.task)
        .await
        .expect("shutdown did not end the stalled call in a minute")
        .expect("the call task");
    assert!(harness.wire().reset);
    assert_eq!(harness.observed.finishes(), vec![Code::Unavailable]);
    assert_eq!(harness.observed.metrics(), vec![Code::Unavailable]);
    assert_eq!(harness.request_slots.available_permits(), 1);
}

/// A request stream that fails with an `Internal` protocol error while the handler runs.
async fn failing_request(kind: RpcKind, failure: RequestFailure) -> Harness {
    let entered = Arc::new(Notify::new());
    let server = hanging_server(kind, &entered);
    let mut setup = Setup::new(kind);
    setup.failure = failure;
    let mut harness = serve(server, Observed::default(), setup).await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("the handler runs");
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
    harness.fail.notify_one();
    ends(&mut harness).await;
    harness
}

fn status_messages(harness: &Harness) -> Vec<String> {
    harness
        .wire()
        .statuses()
        .into_iter()
        .map(|status| status.message)
        .collect()
}

#[tokio::test]
async fn a_unary_request_failure_with_an_internal_status_is_redacted() {
    let harness = failing_request(
        RpcKind::Unary,
        RequestFailure::Protocol(Status::internal("secret transport detail")),
    )
    .await;
    assert_eq!(
        status_messages(&harness),
        vec![crate::server::INTERNAL_SERVER_ERROR.to_owned()]
    );
    // The hooks hear the failure itself, which stays on the server.
    assert_eq!(harness.observed.finishes(), vec![Code::Internal]);
}

#[tokio::test]
async fn a_streaming_request_failure_with_an_internal_status_is_redacted() {
    let harness = failing_request(
        RpcKind::ClientStreaming,
        RequestFailure::Protocol(Status::internal("secret transport detail")),
    )
    .await;
    assert_eq!(
        status_messages(&harness),
        vec![crate::server::INTERNAL_SERVER_ERROR.to_owned()]
    );
    assert_eq!(harness.observed.finishes(), vec![Code::Internal]);
}

/// A client that finishes its request stream in the middle of a frame has broken the protocol
/// on a connection that is still up: the call is answered, not treated as a lost connection.
async fn truncated_request_is_answered(kind: RpcKind) {
    let harness = failing_request(kind, RequestFailure::Truncated).await;
    let wire = harness.wire();
    assert_eq!(wire.status_codes(), vec![Code::InvalidArgument]);
    assert!(wire.finished && !wire.reset);
    assert_eq!(harness.observed.finishes(), vec![Code::InvalidArgument]);
    assert_eq!(harness.observed.metrics(), vec![Code::InvalidArgument]);
}

#[tokio::test]
async fn a_unary_request_cut_in_a_frame_is_answered_with_invalid_argument() {
    truncated_request_is_answered(RpcKind::Unary).await;
}

#[tokio::test]
async fn a_streaming_request_cut_in_a_frame_is_answered_with_invalid_argument() {
    truncated_request_is_answered(RpcKind::ClientStreaming).await;
}

/// A server whose unary route has the default priority `route`, and whose handler sets `handler`
/// when it is given one.
fn prioritized_unary(route: Option<Priority>, handler: Option<Priority>) -> Server {
    let mut server = Server::new();
    let mut options = RouteOptions::new();
    if let Some(route) = route {
        options = options.with_priority(route);
    }
    server.route_with_options(PATH, options, move |context, _body| async move {
        if let Some(handler) = handler {
            context.set_priority(handler);
        }
        Ok(b"reply".to_vec())
    });
    server
}

/// Serves one unary call carrying `request`, on a transport with stream priorities unless
/// `prioritizes` is false, and returns the priorities the response stream was given.
async fn response_priorities(
    server: Server,
    request: Option<Priority>,
    prioritizes: bool,
) -> Vec<Priority> {
    let mut harness = serve(
        server,
        Observed::default(),
        Setup {
            priority: request,
            prioritizes,
            ..Setup::new(RpcKind::Unary)
        },
    )
    .await;
    ends(&mut harness).await;
    assert_eq!(harness.wire().status_codes(), [Code::Ok]);
    harness.priorities.lock().expect("priorities lock").clone()
}

#[tokio::test]
async fn the_response_takes_the_request_priority() {
    let priority = Priority::new(2, false);
    let route = Some(Priority::new(6, true));
    assert_eq!(
        response_priorities(prioritized_unary(route, None), Some(priority), true).await,
        [priority]
    );
}

#[tokio::test]
async fn the_response_takes_the_route_priority_when_the_request_has_none() {
    let route = Priority::new(6, true);
    assert_eq!(
        response_priorities(prioritized_unary(Some(route), None), None, true).await,
        [route]
    );
}

#[tokio::test]
async fn the_response_keeps_the_transport_default_without_a_priority() {
    assert_eq!(
        response_priorities(prioritized_unary(None, None), None, true).await,
        []
    );
}

#[tokio::test]
async fn the_handler_changes_the_response_priority() {
    let handler = Priority::new(7, true);
    assert_eq!(
        response_priorities(
            prioritized_unary(None, Some(handler)),
            Some(Priority::new(1, false)),
            true
        )
        .await,
        [handler]
    );
}

#[tokio::test]
async fn a_transport_without_stream_priorities_ignores_them() {
    let server = prioritized_unary(Some(Priority::new(6, true)), Some(Priority::new(7, true)));
    assert_eq!(
        response_priorities(server, Some(Priority::new(1, false)), false).await,
        []
    );
}

/// A handler's change reaches a streaming response between its messages.
#[tokio::test]
async fn the_handler_changes_the_priority_of_a_streaming_response_between_writes() {
    let wrote = Arc::new(Notify::new());
    let first_written = Arc::clone(&wrote);
    let mut server = Server::new();
    server.route_streaming_with_context(
        PATH,
        RpcKind::ServerStreaming,
        move |context, _body, _requests| {
            let first_written = Arc::clone(&first_written);
            async move {
                let replies: crate::BoxStream<Vec<u8>> =
                    Box::pin(futures_util::stream::unfold(0, move |sent| {
                        let context = context.clone();
                        let first_written = Arc::clone(&first_written);
                        async move {
                            match sent {
                                0 => Some((Ok(b"one".to_vec()), 1)),
                                1 => {
                                    // The change comes after the first message was written.
                                    first_written.notified().await;
                                    context.set_priority(Priority::new(0, true));
                                    Some((Ok(b"two".to_vec()), 2))
                                }
                                _ => None,
                            }
                        }
                    }));
                Ok(replies)
            }
        },
    );
    let mut harness = serve(
        server,
        Observed::default(),
        Setup {
            priority: Some(Priority::new(5, false)),
            wrote,
            ..Setup::new(RpcKind::ServerStreaming)
        },
    )
    .await;
    ends(&mut harness).await;
    assert_eq!(harness.wire().status_codes(), [Code::Ok]);
    assert_eq!(
        *harness.priorities.lock().expect("priorities lock"),
        [Priority::new(5, false), Priority::new(0, true)]
    );
}

/// A `PRIORITY_UPDATE` frame of `priority`.
fn priority_update(priority: Priority) -> Vec<u8> {
    let mut frame = Vec::new();
    crate::framing::put_priority_update_frame(&mut frame, priority).expect("update encodes");
    frame
}

/// Waits until the handler's context reports `priority` as the client's, failing the test if it
/// does not within 5 s. The update reaches the context through an atomic that nothing signals, so
/// the wait polls it.
async fn client_priority(context: &RequestContext, priority: Priority) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while context.request_priority() != Some(priority) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the client's priority update to {priority:?} never arrived"));
}

/// A client that holds back the FIN of a server-streaming call updates its priority while the
/// response is arriving: the response stream takes the update from its next write, the handler
/// sees it as the client's priority, and a later change of the handler's wins.
#[tokio::test]
async fn a_priority_update_reaches_a_running_server_stream() {
    let update = Priority::new(1, false);
    let handler = Priority::new(5, true);
    // The handler changes the priority once the test has seen the second write.
    let go = Arc::new(Notify::new());
    let handler_go = Arc::clone(&go);
    let mut server = Server::new();
    server.route_streaming_with_context(
        PATH,
        RpcKind::ServerStreaming,
        move |context, _body, _requests| {
            let go = Arc::clone(&handler_go);
            async move {
                let replies: crate::BoxStream<Vec<u8>> =
                    Box::pin(futures_util::stream::unfold(0, move |sent| {
                        let context = context.clone();
                        let go = Arc::clone(&go);
                        async move {
                            match sent {
                                0 => Some((Ok(b"one".to_vec()), 1)),
                                1 => {
                                    client_priority(&context, update).await;
                                    Some((Ok(b"two".to_vec()), 2))
                                }
                                2 => {
                                    go.notified().await;
                                    context.set_priority(handler);
                                    Some((Ok(b"three".to_vec()), 3))
                                }
                                _ => None,
                            }
                        }
                    }));
                Ok(replies)
            }
        },
    );
    let wrote = Arc::new(Notify::new());
    let mut harness = serve(
        server,
        Observed::default(),
        Setup {
            priority: Some(Priority::new(6, true)),
            wrote: Arc::clone(&wrote),
            rest: priority_update(update),
            ..Setup::new(RpcKind::ServerStreaming)
        },
    )
    .await;
    // The update goes out once the first message has been written.
    wrote.notified().await;
    harness.release.notify_one();
    wrote.notified().await;
    go.notify_one();
    ends(&mut harness).await;
    assert_eq!(harness.wire().status_codes(), [Code::Ok]);
    assert_eq!(
        *harness.priorities.lock().expect("priorities lock"),
        [Priority::new(6, true), update, handler]
    );
}

/// What follows the message of a running server-streaming call must be updates: a second message,
/// or an update that does not decode, fails the call.
#[tokio::test]
async fn a_server_stream_fails_on_a_bad_frame_after_its_message() {
    let second = encode_message_frame(b"again", DEFAULT_MAX_FRAME_SIZE).expect("message");
    let malformed = vec![
        u8::try_from(frame_type::PRIORITY_UPDATE).expect("one byte"),
        1,
        0xff,
    ];
    for rest in [second, malformed] {
        let entered = Arc::new(Notify::new());
        let mut harness = serve(
            hanging_server(RpcKind::ServerStreaming, &entered),
            Observed::default(),
            Setup {
                rest,
                ..Setup::new(RpcKind::ServerStreaming)
            },
        )
        .await;
        entered.notified().await;
        harness.release.notify_one();
        ends(&mut harness).await;
        assert_eq!(harness.wire().status_codes(), [Code::InvalidArgument]);
    }
}

/// The updates among the messages of a streaming request reach the handler's context, and the
/// handler receives only the messages. The request is read ahead of the handler, so the context
/// may report an update before the handler reads the messages before it.
#[tokio::test]
async fn priority_updates_among_request_messages_are_taken_in() {
    let first = Priority::new(0, false);
    let second = Priority::new(6, true);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&seen);
    let mut server = Server::new();
    server.route_streaming_with_context(
        PATH,
        RpcKind::BidirectionalStreaming,
        move |context, _body, mut requests| {
            let recorded = Arc::clone(&recorded);
            async move {
                use futures_util::StreamExt as _;
                for _ in 0..2 {
                    let message = requests.next().await.expect("a request")?;
                    recorded.lock().expect("seen lock").push(message);
                }
                client_priority(&context, second).await;
                let replies: crate::BoxStream<Vec<u8>> = Box::pin(futures_util::stream::empty());
                Ok(replies)
            }
        },
    );
    let rest = [
        priority_update(first),
        encode_message_frame(b"a", DEFAULT_MAX_FRAME_SIZE).expect("message"),
        priority_update(second),
        encode_message_frame(b"b", DEFAULT_MAX_FRAME_SIZE).expect("message"),
    ]
    .concat();
    let mut harness = serve(
        server,
        Observed::default(),
        Setup {
            rest,
            ..Setup::new(RpcKind::BidirectionalStreaming)
        },
    )
    .await;
    harness.release.notify_one();
    ends(&mut harness).await;
    assert_eq!(harness.wire().status_codes(), [Code::Ok]);
    assert_eq!(
        *seen.lock().expect("seen lock"),
        [Bytes::from_static(b"a"), Bytes::from_static(b"b")]
    );
}
