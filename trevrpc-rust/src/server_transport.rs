use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use futures_util::{FutureExt, StreamExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::call_completion::CallCompletion;
use crate::compression::{self, Accept, MessageEncoder, ServerCall, ServerStream};
use crate::connection_metadata::ConnectionMetadataStore;
use crate::connection_stats::StatsSource;
use crate::datagram::{Demux, FlowSender, MergedRequests, MessageCount, ServerFlow};
use crate::framed::{self, FrameRead, MESSAGE_FRAME_BATCH, RequestFrame, ResponseCodec};
use crate::message_flow::{Outgoing, Sent, StreamSender};
use crate::message_options::MessageOptions;
use crate::priority::{PriorityUpdates, SharedPriority, StreamPriority};
use crate::request_pump::{
    RequestInputKind, RequestPumpFailure, RequestPumpReader, RequestPumpSettle, UnaryRequestEnd,
    start_request_pump,
};
use crate::serve::unless_shutting_down;
use crate::server::{
    Admitted, CallInfo, CancellationSource, CancellationToken, RequestBudget, Server, wire_status,
};
use crate::{
    Code, Error, Metadata, Priority, ResponseEnvelope, ResponseFrame, Result, RpcAnswer, RpcKind,
    RpcRequest, Status, TransportKind, varint,
};

/// Sends response frames without imposing a transport framing format.
///
/// A transport adapter owns encoding, length prefixes, tracing, and the concrete stream
/// cancellation operations. The server driver only deals in logical response frames.
pub trait ResponseWriter: Send + 'static {
    /// Writes `frames` in order, as one write where the transport allows, draining the vector.
    fn write_frames(
        &mut self,
        frames: &mut Vec<ResponseFrame>,
    ) -> impl Future<Output = Result<()>> + Send;

    fn stopped(&mut self) -> impl Future<Output = Result<()>> + Send;

    fn reset(&mut self);

    fn finish(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// How the call's frames are written: how its messages are compressed, the ANSWER that goes
    /// out first, and the datagrams that its STATUS announces; see
    /// [`framed::write_response_frames`].
    fn codec(&mut self) -> &mut ResponseCodec;

    /// Whether the transport schedules the response stream by [`ResponseWriter::set_priority`].
    fn prioritizes(&self) -> bool {
        false
    }

    /// Gives the response stream `priority`, for the data written after it.
    fn set_priority(&mut self, _priority: Priority) {}

    /// What the message streams of the response take their priorities from: the transport
    /// priority the response stream was last given, and the mapping that gave it. `None` where
    /// the transport has no stream priorities.
    fn stream_priority(&self) -> Option<StreamPriority> {
        None
    }
}

/// The priority of the response of `request`, where `send` has stream priorities: the request's,
/// or else its route's default, or else the transport's.
fn response_priority<W: ResponseWriter>(
    server: &Server,
    request: &RpcRequest,
    send: &W,
) -> Option<SharedPriority> {
    send.prioritizes().then(|| {
        SharedPriority::new(
            request
                .priority()
                .or_else(|| server.route_priority(&request.method)),
        )
    })
}

/// Makes the client's `PRIORITY_UPDATE` frames of a streaming call reach its priorities: the
/// request reader hands them, through `budget`, to `response`, the response's priority where the
/// transport has stream priorities, and to the returned priority the client gave the call, which
/// the handler reads. A unary call's response is one message, so its updates are ignored.
fn take_priority_updates(
    request: &RpcRequest,
    response: Option<&SharedPriority>,
    budget: &mut RequestBudget,
) -> SharedPriority {
    let client = SharedPriority::new(request.priority());
    budget.priority_updates = Some(PriorityUpdates {
        client: client.clone(),
        response: response.cloned(),
    });
    client
}

/// A request whose REQUEST frame, and the single message of a unary or server-streaming call,
/// have been read.
pub struct IncomingRequest {
    pub(crate) request: RpcRequest,
    /// The request message of a unary or server-streaming call, empty for the other kinds.
    pub(crate) body: Bytes,
    /// What the rest of the request stream may still send.
    pub(crate) budget: RequestBudget,
    /// The call's datagram flow, once [`open_flow`] has registered it.
    pub(crate) flow: Option<ServerFlow>,
    /// What negotiation decided about compressed messages.
    pub(crate) compression: ServerCall,
    /// What negotiation decided about stream compression, once [`handle_stream`] has authorized
    /// the call.
    pub(crate) stream: ServerStream,
    /// Set once [`handle_stream`] has validated and authorized a streaming call.
    pub(crate) admitted: Option<Admitted>,
    /// The connection metadata set the request offered and the connection stored, which the
    /// call's ANSWER confirms; zero for none. See [`resolve_connection_metadata`].
    pub(crate) connection_metadata: u32,
    /// The client's address, which the transport sets once the REQUEST frame is read.
    pub(crate) remote_addr: Option<SocketAddr>,
    /// The transport the request arrived over, which the transport sets with the address.
    pub(crate) transport: Option<TransportKind>,
    /// Where the stats of the request's connection come from, which the transport sets with the
    /// address.
    pub(crate) stats: Option<StatsSource>,
    /// Whether the call runs from 0-RTT early data, before the handshake of its connection
    /// completed, which the transport sets with the address.
    pub(crate) early_data: bool,
}

/// Merges the connection metadata the REQUEST offers or refers to into its metadata, and stores
/// an offered set in the connection's `store`, `None` for the ordinary HTTP mapping. It runs
/// before anything reads the metadata.
///
/// # Errors
///
/// `InvalidArgument` for an invalid offer or an unknown reference.
pub fn resolve_connection_metadata(
    store: Option<&ConnectionMetadataStore>,
    incoming: &mut IncomingRequest,
) -> Result<()> {
    incoming.connection_metadata =
        crate::connection_metadata::resolve(store, &mut incoming.request)?;
    Ok(())
}

/// Registers the flow that a streaming REQUEST asks for on the connection's `demux`, claiming the
/// datagrams that overtook the REQUEST. The flow takes the call's request message streams if the
/// REQUEST asked for them, and sends its response message streams if `server`'s route marks the
/// responses unreliable or droppable.
///
/// Calls without a flow, unary calls, and connections without datagrams or message streams
/// (`demux` is `None`) get none. Fails with `InvalidArgument` when the flow is out of range or
/// already live on the connection.
pub fn open_flow(
    server: &Server,
    demux: Option<&Demux>,
    incoming: &mut IncomingRequest,
) -> Result<()> {
    let request = &incoming.request;
    let flow = request.datagram_flow;
    let kind = request.rpc_kind();
    let streams = request.message_streams;
    let Some(demux) = demux else {
        return Ok(());
    };
    if flow == 0 || kind == RpcKind::Unary {
        return Ok(());
    }
    let responses = server.route_delivery(&request.method).responses;
    if flow > varint::MAX {
        return Err(Error::from(Status::invalid_argument(
            "datagram flow is out of range",
        )));
    }
    let accept = incoming.budget.accept.clone();
    let opened = demux
        .open_server_flow_with(
            flow,
            kind,
            &accept,
            &mut incoming.budget,
            streams,
            responses,
        )
        .map_err(|_| {
            Error::from(Status::invalid_argument(format!(
                "datagram flow {flow} is already in use on the connection"
            )))
        })?;
    incoming.flow = Some(opened);
    Ok(())
}

/// Reads the REQUEST frame and, for calls with a single request message, that message, bounded by
/// the server's initial request timeout and by `shutdown`.
///
/// Unknown frames are skipped. Failures here are protocol errors the caller answers with a lone
/// STATUS frame. A request that has not arrived when the server begins shutting down fails as
/// unavailable: no handler has run, so there is nothing to drain, and the client may retry the
/// call elsewhere.
pub async fn read_initial_request<R>(
    server: &Server,
    recv: &mut R,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<IncomingRequest>
where
    R: FrameRead,
{
    let read = async {
        let read = read_request_and_message(server, recv);
        if let Some(timeout) = server.options().initial_request_timeout() {
            tokio::time::timeout(timeout, read).await.map_err(|_| {
                Error::from(Status::deadline_exceeded("initial request frame timeout"))
            })?
        } else {
            read.await
        }
    };
    unless_shutting_down(shutdown, read)
        .await
        .unwrap_or_else(|| Err(Error::from(Status::unavailable("server is shutting down"))))
}

async fn read_request_and_message<R>(server: &Server, recv: &mut R) -> Result<IncomingRequest>
where
    R: FrameRead,
{
    let max_frame_size = server.max_frame_size();
    let mut budget = RequestBudget::from_options(server.options());
    // Compressed request messages may use any dictionary the server holds.
    budget.accept = Accept::server(server.compression());
    let mut request =
        framed::read_request(recv, max_frame_size, |len| budget.charge_skipped(len)).await?;
    let compression = compression::negotiate(
        server.compression(),
        &request,
        server
            .route_message_types(&request.method)
            .map(|types| types.response),
        server.route_compress(&request.method),
    );
    let body = if request.rpc_kind().has_single_request_message() {
        let accept = budget.accept.clone();
        // A PRIORITY_UPDATE before the message replaces the priority the REQUEST carries.
        let mut updated = None;
        // The single request message is never stream-compressed.
        let frame = framed::read_request_frame(
            recv,
            max_frame_size,
            &accept,
            None,
            |len| budget.charge_skipped(len),
            |priority| updated = Some(priority),
        )
        .await?;
        if let Some(priority) = updated {
            request.priority = Some(priority.into());
        }
        match frame {
            RequestFrame::Message(body) => body,
            RequestFrame::End(_) => {
                return Err(Error::from(Status::invalid_argument(
                    "request stream ended before the request message",
                )));
            }
        }
    } else {
        Bytes::new()
    };
    Ok(IncomingRequest {
        request,
        body,
        budget,
        flow: None,
        compression,
        stream: ServerStream::default(),
        admitted: None,
        connection_metadata: 0,
        remote_addr: None,
        transport: None,
        stats: None,
        early_data: false,
    })
}

/// Handles one already-decoded RPC stream using a transport-neutral response writer and reader.
///
/// `stream_permit` is the connection's stream slot. It and the server-wide request slot are
/// released before the call's terminal STATUS is written or its stream is reset, never after, so
/// a client that sees the call end can start the next one without finding the slot still taken.
///
/// It is a plain function returning an `async` block rather than an `async fn`: an `async fn`
/// keeps its arguments twice in its future, as arguments and as the locals they move into, and
/// this future is moved into a task for every stream.
#[allow(clippy::too_many_lines)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the slots and the call are moved on and end with the call, whichever way it ends"
)]
pub fn handle_stream<W, R>(
    server: Server,
    request_limit: Option<Arc<Semaphore>>,
    stream_permit: Permit,
    mut send: W,
    mut recv: R,
    incoming: IncomingRequest,
    shutdown: watch::Receiver<bool>,
) -> impl Future<Output = ()>
where
    W: ResponseWriter,
    R: RequestPumpReader,
{
    let IncomingRequest {
        request,
        body,
        mut budget,
        flow,
        mut compression,
        stream: _,
        admitted: _,
        connection_metadata,
        remote_addr,
        transport,
        stats,
        early_data,
    } = incoming;
    async move {
        let cancellation = CancellationToken::new();
        // A streaming call is validated and authorized first, so callers the authorizer rejects can
        // neither probe its methods nor make it reserve stream compression memory. Unary calls never
        // use stream compression, and their handlers authorize them as before.
        let admitted = if request.rpc_kind() == RpcKind::Unary {
            None
        } else {
            match server
                .admit(&request, remote_addr, transport, &cancellation)
                .await
            {
                Ok(admitted) => Some(admitted),
                Err(status) => {
                    drop(stream_permit);
                    server.record_rejected_request(&request, body.len(), transport, &status);
                    reject_with_status(&server, &mut send, &mut recv, &request, budget, status)
                        .await;
                    return;
                }
            }
        };
        let mut stream = compression::negotiate_stream(
            &request,
            server.route_compress_stream(&request.method),
            server.stream_budget(),
            server.compression(),
        );
        if server.refuses_optimistic(&request, &stream) {
            drop(stream_permit);
            refuse(&server, &mut send, &request, body.len(), transport).await;
            tokio::spawn(crate::request_pump::discard_request(recv));
            return;
        }
        budget.stream = stream.requests.take();
        // A call that takes request message streams answers so.
        let message_streams = flow.as_ref().is_some_and(|flow| flow.answers_streams);
        let answer = (compression.answer.is_some()
            || stream.answer
            || stream.answer_fields
            || connection_metadata != 0
            || message_streams)
            .then(|| RpcAnswer {
                dictionaries: compression.answer.take().unwrap_or_default(),
                stream_compression: stream.answer,
                connection_metadata,
                message_streams,
                field_compression: stream.answer_fields,
            });
        *send.codec() = ResponseCodec {
            encoder: MessageEncoder::new(compression.responses.clone())
                .with_stream(stream.responses.take())
                .with_fields(stream.response_fields.take()),
            answer,
            datagrams: 0,
            streams: 0,
        };
        let request_body_len = body.len();
        let mut slots = StreamSlots::new(stream_permit);
        if !slots.acquire_request(request_limit.as_ref()) {
            let status = Status::unavailable("too many concurrent RPCs");
            server.record_rejected_request(&request, request_body_len, transport, &status);
            slots.release();
            reject_with_status(&server, &mut send, &mut recv, &request, budget, status).await;
            return;
        }

        if admitted.is_some() {
            let incoming = IncomingRequest {
                request,
                body,
                budget,
                flow,
                compression,
                stream,
                admitted,
                connection_metadata,
                remote_addr,
                transport,
                stats,
                early_data,
            };
            // Boxed, so that the futures of unary calls do not hold room for a streaming call's.
            Box::pin(handle_streaming_rpc(
                server,
                slots,
                send,
                recv,
                incoming,
                cancellation,
                shutdown,
            ))
            .await;
            return;
        }

        let completion =
            server.start_call(&request, request_body_len, &cancellation, false, transport);
        let priority = response_priority(&server, &request, &send);
        let info = CallInfo {
            plain_compressed: budget.accept.plain_count(),
            remote_addr,
            transport,
            stats,
            early_data,
            priority: priority.clone(),
            ..CallInfo::default()
        };
        let mut request_end = UnaryRequestEnd::new(recv, server.max_frame_size(), budget);
        let mut call = Call::new(send, slots, completion, cancellation.clone(), shutdown);
        call.priority = priority;
        let response = tokio::select! {
            biased;
            response = server.handle_request_with_cancellation(request, body, cancellation, info, &mut call.completion) => response,
            failure = request_end.failure() => {
                if let Some(settle) = call.fail_request(&failure) {
                    request_end.settle(settle);
                    return;
                }
                Err(failure.status().clone())
            },
            stopped = call.send.stopped() => {
                request_end.settle(call.response_stopped(&stopped));
                return;
            }
            _ = call.shutdown.changed() => {
                request_end.settle(call.shut_down());
                return;
            }
        };

        let mut frames = unary_response_frames(response);
        // The STATUS ends the call from the client's point of view.
        call.slots.release();
        let settle = match call.write(&mut frames, None).await {
            Ok(()) => call.end().await,
            Err(settle) => settle,
        };
        request_end.settle(settle);
    }
}

/// Frames a unary response: `[HEADERS] MESSAGE STATUS` on success, a lone STATUS on failure.
fn unary_response_frames(
    response: std::result::Result<ResponseEnvelope<Vec<u8>>, Status>,
) -> Vec<ResponseFrame> {
    match response {
        Ok(response) => {
            let (body, headers, metadata) = response.into_parts();
            let mut frames = Vec::with_capacity(3);
            if !headers.is_empty() {
                frames.push(ResponseFrame::Headers(headers));
            }
            frames.push(ResponseFrame::Message(Bytes::from(body)));
            frames.push(ResponseFrame::Status(Status::ok().with_metadata(metadata)));
            frames
        }
        Err(status) => vec![ResponseFrame::Status(wire_status(status))],
    }
}

/// Rejects an already-decoded RPC because the connection stream limit was reached.
pub async fn reject_stream<W, R>(
    server: Server,
    mut send: W,
    mut recv: R,
    incoming: IncomingRequest,
) where
    W: ResponseWriter,
    R: RequestPumpReader,
{
    let IncomingRequest {
        request,
        body,
        budget,
        flow: _,
        compression: _,
        stream: _,
        admitted: _,
        connection_metadata: _,
        remote_addr: _,
        transport,
        stats: _,
        early_data: _,
    } = incoming;
    let status = Status::unavailable("too many concurrent streams on connection");
    server.record_rejected_request(&request, body.len(), transport, &status);
    reject_with_status(&server, &mut send, &mut recv, &request, budget, status).await;
}

/// Refuses an optimistic call whose stream-compressed requests the server does not decode, with a
/// lone STATUS, after authorizing it but before anything else runs for it: the client replays it
/// without stream compression. The caller then discards the request stream rather than stopping
/// it, since Firefox fails the unread response, STATUS included, when the request side is stopped.
async fn refuse<W>(
    server: &Server,
    send: &mut W,
    request: &RpcRequest,
    len: usize,
    transport: Option<TransportKind>,
) where
    W: ResponseWriter,
{
    let status = Status::refused_stream_compression();
    server.record_rejected_request(request, len, transport, &status);
    if send
        .write_frames(&mut vec![ResponseFrame::Status(status)])
        .await
        .is_ok()
    {
        let _ = send.finish().await;
    }
}

/// Answers a request with a lone STATUS, then lets a request that is not left open finish.
async fn reject_with_status<W, R>(
    server: &Server,
    send: &mut W,
    recv: &mut R,
    request: &RpcRequest,
    mut budget: RequestBudget,
    status: Status,
) where
    W: ResponseWriter,
    R: RequestPumpReader,
{
    if send
        .write_frames(&mut vec![ResponseFrame::Status(status)])
        .await
        .is_ok()
    {
        if request.rpc_kind().has_single_request_message() {
            drain_request_end_or_stop(server, recv, &mut budget).await;
        }
        let _ = send.finish().await;
    }
}

async fn drain_request_end_or_stop<R>(server: &Server, recv: &mut R, budget: &mut RequestBudget)
where
    R: RequestPumpReader,
{
    let read = recv.read_request_end(
        server.max_frame_size(),
        budget,
        "request stream contained a frame after the request message",
    );
    let result = if let Some(timeout) = server.options().initial_request_timeout() {
        tokio::time::timeout(timeout, read)
            .await
            .map_err(|_| {
                Error::from(Status::deadline_exceeded(
                    "unary request stream finish timeout",
                ))
            })
            .and_then(std::convert::identity)
    } else {
        read.await
    };
    if let Err(error) = result {
        recv.stop_trevrpc();
        tracing::debug!(%error, "failed to drain unary request stream");
    }
}

/// Why a write or finish gave up before it completed.
enum Interruption {
    /// The call's deadline passed.
    Deadline,
    /// The server began shutting down.
    Shutdown,
}

/// How a write ended without completing.
enum Stopped {
    Failed(Error),
    Interrupted(Interruption),
}

/// What serving one call owns, and how every way it can end leaves it.
///
/// The call's response is open until it is finished after its STATUS, or reset. Whatever else
/// ends the call, including a task that is dropped or aborted, resets it: dropping a stream
/// would finish it cleanly instead, and the client would take the missing STATUS for a protocol
/// error. Every method that ends the call without writing a STATUS returns how the request side
/// is to be settled.
struct Call<W: ResponseWriter> {
    send: W,
    slots: StreamSlots,
    /// Reports the end of the call; it outlives the handler, which the call may end inside.
    completion: CallCompletion,
    cancellation: CancellationToken,
    shutdown: watch::Receiver<bool>,
    /// The timer of the call's deadline, made the first time a write has to wait for it.
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    /// The response has been finished or reset.
    closed: bool,
    /// The priority of the response, which the handler may change, `None` where the transport
    /// has no stream priorities.
    priority: Option<SharedPriority>,
    /// The priority the response stream was last given, encoded.
    applied_priority: u8,
}

impl<W: ResponseWriter> Call<W> {
    fn new(
        send: W,
        slots: StreamSlots,
        mut completion: CallCompletion,
        cancellation: CancellationToken,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        // The call is reported once its response has gone out, or has not.
        completion.report_after_write();
        Self {
            send,
            slots,
            completion,
            cancellation,
            shutdown,
            deadline: None,
            closed: false,
            priority: None,
            applied_priority: SharedPriority::unapplied(),
        }
    }

    /// Ends a call that `source` cancelled, if one did, without a STATUS: its slots are given
    /// back first, then its response is reset, and the completion reports the cancellation unless
    /// the call had ended already.
    fn abandon(
        &mut self,
        source: Option<CancellationSource>,
        settle: RequestPumpSettle,
    ) -> RequestPumpSettle {
        if let Some(source) = source {
            self.cancellation.cancel(source);
        }
        self.slots.release();
        self.send.reset();
        self.closed = true;
        self.completion.cancelled();
        settle
    }

    /// Ends the call because the client stopped reading its response, or the connection was lost.
    fn response_stopped(&mut self, stopped: &Result<()>) -> RequestPumpSettle {
        tracing::debug!("client stopped the response stream before the RPC completed");
        let source = if stopped.is_ok() {
            CancellationSource::PeerReset
        } else {
            CancellationSource::ConnectionLost
        };
        self.abandon(Some(source), RequestPumpSettle::ResponseStopped)
    }

    /// Ends the call because the server is shutting down. The client sees a cancelled call: a
    /// response never ends without its STATUS or a reset.
    fn shut_down(&mut self) -> RequestPumpSettle {
        self.abandon(
            Some(CancellationSource::ServerShutdown),
            RequestPumpSettle::ServerShutdown,
        )
    }

    fn interrupted(&mut self, interruption: &Interruption) -> RequestPumpSettle {
        match interruption {
            Interruption::Deadline => {
                tracing::debug!("RPC deadline passed while the response was being sent");
                self.abandon(
                    Some(CancellationSource::Deadline),
                    RequestPumpSettle::ResponseStopped,
                )
            }
            Interruption::Shutdown => self.shut_down(),
        }
    }

    /// Ends the call because its request side failed. Returns how to settle the request side if
    /// the response can no longer be written, and `None` if the caller is to answer with the
    /// failure's status.
    fn fail_request(&mut self, failure: &RequestPumpFailure) -> Option<RequestPumpSettle> {
        if failure.response_writable() {
            self.completion.conclude(Some(failure.status()));
            return None;
        }
        self.completion.finish(Some(failure.status()));
        Some(self.abandon(
            failure.cancellation_source(),
            RequestPumpSettle::ResponseStopped,
        ))
    }

    async fn select_write(
        &mut self,
        frames: &mut Vec<ResponseFrame>,
        flow: Option<&mut ResponseFlow>,
    ) -> std::result::Result<(), Stopped> {
        // The handler may have changed the priority since the last write.
        if let Some(priority) = self
            .priority
            .as_ref()
            .and_then(|priority| priority.changed(&mut self.applied_priority))
        {
            self.send.set_priority(priority);
        }
        let Self {
            send,
            completion,
            cancellation,
            shutdown,
            deadline,
            ..
        } = self;
        let write = async {
            match flow {
                Some(flow) => flow.write(send, frames, cancellation).await,
                None => send.write_frames(frames).await,
            }
        };
        match until_interrupted(write, deadline, completion.deadline(), shutdown).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(Stopped::Failed(error)),
            Err(interruption) => Err(Stopped::Interrupted(interruption)),
        }
    }

    /// Writes `frames`, draining them. Fails with how to settle the request side once the call
    /// has ended: the write was interrupted, or the transport failed, or `frames` could not be
    /// sent and a lone STATUS said so instead.
    async fn write(
        &mut self,
        frames: &mut Vec<ResponseFrame>,
        flow: Option<&mut ResponseFlow>,
    ) -> std::result::Result<(), RequestPumpSettle> {
        match self.select_write(frames, flow).await {
            Ok(()) => Ok(()),
            Err(Stopped::Failed(error)) if error.transport_code().is_none() => {
                Err(self.answer_unsendable(&error).await)
            }
            Err(stopped) => Err(self.end_after_failed_write(stopped)),
        }
    }

    /// Ends the call after a write that did not complete, which no STATUS follows.
    fn end_after_failed_write(&mut self, stopped: Stopped) -> RequestPumpSettle {
        match stopped {
            Stopped::Failed(error) => {
                cancel_from_transport_error(&self.cancellation, &error);
                self.completion.cancelled();
                RequestPumpSettle::ConnectionLost
            }
            Stopped::Interrupted(interruption) => self.interrupted(&interruption),
        }
    }

    /// Ends a call whose frames cannot be sent, as an oversized message cannot, with a lone STATUS
    /// that says why, in place of the clean end of stream that would look to the client like a
    /// protocol error.
    ///
    /// The server checks what it can before it reports the call as ended, so this is for what it
    /// missed. If the completion has reported the call already, that report stands.
    async fn answer_unsendable(&mut self, error: &Error) -> RequestPumpSettle {
        let status = error.status();
        tracing::error!(%error, "a response frame cannot be sent; ending the call with a lone STATUS");
        self.completion.finish(Some(&status));
        let mut frames = vec![ResponseFrame::Status(wire_status(status))];
        match self.select_write(&mut frames, None).await {
            Ok(()) => self.end().await,
            Err(stopped) => self.end_after_failed_write(stopped),
        }
    }

    /// Finishes the response after its STATUS, and returns how to settle the request side.
    async fn end(&mut self) -> RequestPumpSettle {
        let Self {
            send,
            completion,
            shutdown,
            deadline,
            ..
        } = self;
        let finish = async {
            let _ = send.finish().await;
        };
        match until_interrupted(finish, deadline, completion.deadline(), shutdown).await {
            Ok(()) => {
                self.closed = true;
                // Only now has the call's outcome gone out.
                self.completion.commit();
                RequestPumpSettle::ResponseCommitted
            }
            Err(interruption) => self.interrupted(&interruption),
        }
    }
}

impl<W: ResponseWriter> Drop for Call<W> {
    fn drop(&mut self) {
        if !self.closed {
            self.send.reset();
        }
    }
}

/// Runs `operation` on a call's response unless the call's `deadline` passes or the server begins
/// shutting down first.
///
/// The operation is polled first, so the other two cost nothing while it makes progress, and the
/// deadline's timer is made once, and only for a call that has to wait. A peer that stops reading
/// fails the operation itself, on every transport, so it needs no arm of its own.
async fn until_interrupted<T>(
    operation: impl Future<Output = T>,
    timer: &mut Option<Pin<Box<tokio::time::Sleep>>>,
    deadline: Option<Instant>,
    shutdown: &mut watch::Receiver<bool>,
) -> std::result::Result<T, Interruption> {
    tokio::select! {
        biased;
        output = operation => Ok(output),
        () = deadline_elapsed(timer, deadline) => Err(Interruption::Deadline),
        _ = shutdown.changed() => Err(Interruption::Shutdown),
    }
}

/// Resolves when `deadline` passes, never without one. The timer lives in `timer`, so a later wait
/// continues with it.
async fn deadline_elapsed(
    timer: &mut Option<Pin<Box<tokio::time::Sleep>>>,
    deadline: Option<Instant>,
) {
    let Some(deadline) = deadline else {
        return std::future::pending().await;
    };
    timer
        .get_or_insert_with(|| {
            Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(
                deadline,
            )))
        })
        .as_mut()
        .await;
}

/// Frames pulled from a handler's response stream, written together.
struct ResponseBatch {
    frames: Vec<ResponseFrame>,
    /// The batch ends with the terminal STATUS.
    terminal: bool,
}

#[allow(clippy::too_many_lines)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the call ends with the function, whichever way it ends"
)]
async fn handle_streaming_rpc<W, R>(
    server: Server,
    slots: StreamSlots,
    send: W,
    recv: R,
    incoming: IncomingRequest,
    cancellation: CancellationToken,
    shutdown: watch::Receiver<bool>,
) where
    W: ResponseWriter,
    R: RequestPumpReader,
{
    let IncomingRequest {
        request,
        body,
        mut budget,
        flow,
        compression,
        stream,
        admitted,
        connection_metadata: _,
        remote_addr,
        transport,
        stats,
        early_data,
    } = incoming;
    let completion = server.start_call(&request, body.len(), &cancellation, true, transport);
    let priority = response_priority(&server, &request, &send);
    let client_priority = take_priority_updates(&request, priority.as_ref(), &mut budget);
    let mut call = Call::new(send, slots, completion, cancellation.clone(), shutdown);
    call.priority = priority.clone();
    // Calls whose requests may be stream-compressed, and calls that take request message
    // streams, get their ANSWER at dispatch, before any request message is read, so the client
    // learns it while it still streams. Other calls get theirs with their first response frames.
    let takes_request_streams = flow.as_ref().is_some_and(|flow| flow.answers_streams);
    if (server.answers_at_dispatch(&request.method) || takes_request_streams)
        && call.write(&mut Vec::new(), None).await.is_err()
    {
        return;
    }
    let max_frame_size = server.max_frame_size();
    let plain_compressed = budget.accept.plain_count();
    if let Some(flow) = &flow {
        // The request pump records the DATAGRAM_COUNT and STREAM_COUNT its stream ends with.
        budget.datagrams = flow.expected.announced();
        budget.streams = flow.expected.announced_streams();
    }
    let (request_body, mut request_pump) = start_request_pump(
        recv,
        RequestInputKind::for_rpc_kind(request.rpc_kind()),
        max_frame_size,
        budget,
    );
    // The flow is unregistered when the call ends, however it ends.
    let (
        request_body,
        (datagram_count, stream_messages, stream_count),
        mut response_flow,
        supersede,
        _flow_guard,
    ) = match flow {
        Some(flow) => {
            let count = flow.datagram_messages.clone();
            let message_streams = flow.stream_messages.clone();
            let stream_count = flow.expected.announced_streams();
            let request_body = match flow.requests {
                Some(datagrams) => MergedRequests::boxed(request_body, datagrams, flow.expected),
                None => request_body,
            };
            let delivery = server.route_delivery(&request.method).responses;
            let datagrams = delivery
                .is_unreliable()
                .then(|| flow.sender.with_compression(compression.responses.clone()));
            let streams = flow
                .streams
                .map(|streams| streams.with_compression(compression.responses.clone()));
            let supersede = streams.as_ref().map(StreamSender::supersede_handle);
            let responses = (datagrams.is_some() || streams.is_some())
                .then(|| ResponseFlow::new(datagrams, streams));
            (
                request_body,
                (count, message_streams, stream_count),
                responses,
                supersede,
                Some(flow.guard),
            )
        }
        None => (
            request_body,
            (
                MessageCount::default(),
                MessageCount::default(),
                crate::datagram::Announced::none(),
            ),
            None,
            None,
            None,
        ),
    };
    let mut response = tokio::select! {
        biased;
        response = server.handle_streaming_request_with_cancellation(
            request,
            body,
            request_body,
            admitted,
            cancellation,
            CallInfo {
                datagrams: datagram_count,
                message_streams: stream_messages,
                stream_count,
                stream_compressed: stream.count,
                field_compressed: stream.field_count,
                plain_compressed,
                remote_addr,
                transport,
                stats,
                early_data,
                priority,
                client_priority: Some(client_priority),
                supersede,
            },
            &mut call.completion,
        ) => response,
        failure = request_pump.failure() => {
            if let Some(settle) = call.fail_request(&failure) {
                let _ = request_pump.settle(settle).await;
                return;
            }
            crate::stream::from_iter([ResponseFrame::Status(failure.status().clone())])
        },
        stopped = call.send.stopped() => {
            let settle = call.response_stopped(&stopped);
            let _ = request_pump.settle(settle).await;
            return;
        }
        _ = call.shutdown.changed() => {
            let settle = call.shut_down();
            let _ = request_pump.settle(settle).await;
            return;
        }
    };

    let mut batch = ResponseBatch {
        frames: Vec::with_capacity(MESSAGE_FRAME_BATCH),
        terminal: false,
    };
    let settle = loop {
        let frame = tokio::select! {
            biased;
            failure = request_pump.failure() => {
                if let Some(settle) = call.fail_request(&failure) {
                    break settle;
                }
                Some(Ok(ResponseFrame::Status(failure.status().clone())))
            },
            frame = response.next() => frame,
            stopped = call.send.stopped() => break call.response_stopped(&stopped),
            _ = call.shutdown.changed() => break call.shut_down(),
        };

        // A response stream always ends with its STATUS; one that does not still gets one.
        let frame = frame.unwrap_or_else(|| {
            Err(Error::from(Status::internal(
                "response stream ended without a STATUS",
            )))
        });
        batch.terminal = false;
        push_response_frame(
            &mut batch,
            &mut call.completion,
            response_flow.as_mut(),
            frame,
        );
        // Frames that are ready now go out in the same write; a frame that is not ready never
        // delays the ones before it.
        while !batch.terminal && batch.frames.len() < MESSAGE_FRAME_BATCH {
            match response.next().now_or_never() {
                Some(Some(frame)) => push_response_frame(
                    &mut batch,
                    &mut call.completion,
                    response_flow.as_mut(),
                    frame,
                ),
                Some(None) | None => break,
            }
        }

        if batch.terminal {
            // The STATUS ends the call from the client's point of view.
            call.slots.release();
        }
        if let Err(settle) = call.write(&mut batch.frames, response_flow.as_mut()).await {
            break settle;
        }
        if batch.terminal {
            break call.end().await;
        }
    };
    let _ = request_pump.settle(settle).await;
}

/// Sends a call's response messages as datagrams where they fit, on message streams where they do
/// not or where the direction is droppable, and the rest on the call's stream.
struct ResponseFlow {
    /// Sends the messages of an unreliable direction as datagrams.
    datagrams: Option<FlowSender>,
    /// Sends the messages that are not datagrams on message streams of their own, when the call
    /// negotiated them.
    streams: Option<StreamSender>,
    /// The call's HEADERS frame has been handed to the transport.
    headers_flushed: bool,
    /// The call's cancellation fired while a message stream waited: the rest of the call's
    /// messages that would go on message streams are dropped.
    cancelled: bool,
    /// The options that the handler had set when each message of the batch being assembled was
    /// taken from its stream, oldest first; see [`Self::took`].
    options: Vec<MessageOptions>,
}

impl ResponseFlow {
    const fn new(datagrams: Option<FlowSender>, streams: Option<StreamSender>) -> Self {
        Self {
            datagrams,
            streams,
            headers_flushed: false,
            cancelled: false,
            options: Vec::new(),
        }
    }

    /// Notes the options that the message `frame` has, if it is one that may go on a message
    /// stream, right after the handler's response stream yielded it: a handler sets them before
    /// it yields the message they are for, and the stream is polled on this task only, so they
    /// are the message's. The next [`Self::write`] takes them.
    fn took(&mut self, frame: &ResponseFrame) {
        if let (Some(streams), ResponseFrame::Message(_)) = (&self.streams, frame) {
            self.options.push(streams.current_options());
        }
    }

    /// Writes a batch of response frames, draining `frames`.
    ///
    /// HEADERS, even empty ones, are written and flushed before the call's first datagram or
    /// message stream. The messages of an unreliable direction go out packed into datagrams, in
    /// order; those that cannot, and those of a droppable direction, go on message streams of
    /// their own where the call has them, one each, in order, and otherwise are written to the call's
    /// stream with the batch's other frames, after the datagrams. The terminal STATUS is
    /// written after every datagram and message stream of its batch, and nothing follows it. The
    /// writer's codec counts the datagrams the transport accepted and the message streams that
    /// were finished and not abandoned, and announces them in a `DATAGRAM_COUNT` and a
    /// `STREAM_COUNT` in the write of the STATUS.
    async fn write<W: ResponseWriter>(
        &mut self,
        send: &mut W,
        frames: &mut Vec<ResponseFrame>,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let has_message = frames
            .iter()
            .any(|frame| matches!(frame, ResponseFrame::Message(_)));
        if has_message && !self.headers_flushed {
            let headers = if matches!(frames.first(), Some(ResponseFrame::Headers(_))) {
                frames.remove(0)
            } else {
                ResponseFrame::Headers(Metadata::new())
            };
            send.write_frames(&mut vec![headers]).await?;
        }
        if has_message || matches!(frames.first(), Some(ResponseFrame::Headers(_))) {
            self.headers_flushed = true;
        }

        // Only HEADERS and the terminal STATUS can accompany the messages of a batch, and they
        // stay on the stream, after the messages that could not travel as datagrams.
        let mut messages = Vec::with_capacity(frames.len());
        let mut other = Vec::new();
        let mut options = std::mem::take(&mut self.options).into_iter();
        for frame in frames.drain(..) {
            match frame {
                ResponseFrame::Message(body) => messages.push(Outgoing {
                    body,
                    options: options.next().unwrap_or_default(),
                }),
                frame => other.push(frame),
            }
        }
        let mut not_datagrams = Vec::new();
        match &self.datagrams {
            Some(datagrams) => {
                let accepted = datagrams
                    .send_batch(&mut messages, &mut not_datagrams, async {
                        cancellation.cancelled().await;
                    })
                    .await;
                let codec = send.codec();
                codec.datagrams = codec.datagrams.saturating_add(accepted);
            }
            None => not_datagrams = messages,
        }
        let mut frames_on_stream = Vec::new();
        if self.streams.is_some() {
            self.send_streams(send, &mut not_datagrams, cancellation)
                .await?;
        } else {
            frames_on_stream.extend(
                not_datagrams
                    .into_iter()
                    .map(|message| ResponseFrame::Message(message.body)),
            );
        }
        if let Some(streams) = &self.streams
            && other.iter().any(ResponseFrame::is_status)
        {
            // The STATUS ends the direction: no stream is opened or abandoned after the count. The
            // wait for the writer ends as the sends' waits do.
            let count = {
                let cancelled = stream_waits_end(send, cancellation);
                tokio::pin!(cancelled);
                streams.seal(cancelled.as_mut()).await
            };
            send.codec().streams = count;
        }
        frames_on_stream.append(&mut other);
        if frames_on_stream.is_empty() {
            Ok(())
        } else {
            send.write_frames(&mut frames_on_stream).await
        }
    }

    /// Sends `messages` on message streams, in order. A wait for stream credit or for room ends
    /// with the call's cancellation, or when the client stops reading the response: the messages
    /// not sent by then are dropped, and the writes that follow fail as they would anyway.
    async fn send_streams<W: ResponseWriter>(
        &mut self,
        send: &mut W,
        messages: &mut Vec<Outgoing>,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let Some(streams) = &mut self.streams else {
            return Ok(());
        };
        streams.set_priority(send.stream_priority());
        let cancelled = stream_waits_end(send, cancellation);
        tokio::pin!(cancelled);
        for message in messages.drain(..) {
            if self.cancelled {
                break;
            }
            if streams
                .send(&message.body, message.options, cancelled.as_mut())
                .await?
                == Sent::Cancelled
            {
                self.cancelled = true;
            }
        }
        Ok(())
    }
}

/// Resolves when the waits of a call's response message streams end: the waits of the sends for
/// room, and the wait of the STATUS for the direction's writer. That is when the call is cancelled,
/// or the client stops reading the call's stream.
async fn stream_waits_end<W: ResponseWriter>(send: &mut W, cancellation: &CancellationToken) {
    tokio::select! {
        _ = cancellation.cancelled() => {}
        _ = send.stopped() => {}
    }
}

/// Adds a frame to a batch. The completion takes the frame first: a failed response stream
/// becomes the terminal STATUS, which ends the call.
fn push_response_frame(
    batch: &mut ResponseBatch,
    completion: &mut CallCompletion,
    flow: Option<&mut ResponseFlow>,
    frame: Result<ResponseFrame>,
) {
    let frame = completion.frame(frame);
    if let Some(flow) = flow {
        flow.took(&frame);
    }
    batch.terminal = frame.is_status();
    batch.frames.push(frame);
}

/// Answers a stream with a lone STATUS and finishes it.
pub async fn write_status<W>(mut send: W, status: Status)
where
    W: ResponseWriter,
{
    if send
        .write_frames(&mut vec![ResponseFrame::Status(status)])
        .await
        .is_ok()
    {
        let _ = send.finish().await;
    }
}

/// A reserved slot in a concurrency limit, given back when released or dropped.
#[derive(Debug)]
pub struct Permit(Option<OwnedSemaphorePermit>);

impl Permit {
    /// A permit that holds nothing, for streams admitted without a slot.
    pub const fn none() -> Self {
        Self(None)
    }

    /// Gives the slot back now. Releasing again, or dropping afterwards, does nothing.
    pub fn release(&mut self) {
        self.0 = None;
    }
}

pub fn try_acquire_permit(limit: Option<&Arc<Semaphore>>) -> Option<Permit> {
    limit.map_or(Some(Permit(None)), |semaphore| {
        semaphore
            .clone()
            .try_acquire_owned()
            .ok()
            .map(|permit| Permit(Some(permit)))
    })
}

/// The server capacity one RPC holds: its connection stream slot and its server-wide request slot.
struct StreamSlots {
    stream: Permit,
    request: Permit,
}

impl StreamSlots {
    const fn new(stream: Permit) -> Self {
        Self {
            stream,
            request: Permit::none(),
        }
    }

    /// Takes the server-wide request slot, or reports that the limit is reached.
    fn acquire_request(&mut self, limit: Option<&Arc<Semaphore>>) -> bool {
        try_acquire_permit(limit).is_some_and(|permit| {
            self.request = permit;
            true
        })
    }

    fn release(&mut self) {
        self.stream.release();
        self.request.release();
    }
}

/// Answers a request that could not be read with its failure status, after giving back the
/// stream slot. The stream knows the `transport` it arrived over even though its request is bad,
/// and the call is reported with it.
pub async fn reject_unreadable<W>(
    server: &Server,
    stream_permit: &mut Permit,
    send: W,
    transport: Option<TransportKind>,
    error: Error,
) where
    W: ResponseWriter,
{
    let status = error.into_status();
    server.record_pre_handler_failure(transport, &status);
    stream_permit.release();
    write_status(send, status).await;
}

fn cancel_from_transport_error(cancellation: &CancellationToken, error: &Error) {
    if let Some(code) = error.transport_code() {
        cancellation.cancel(if code == Code::Cancelled {
            CancellationSource::PeerReset
        } else {
            CancellationSource::ConnectionLost
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{ResponseWriter, read_initial_request, try_acquire_permit, unary_response_frames};
    use crate::framed::{self, ResponseCodec};
    use crate::framing::{
        DEFAULT_MAX_FRAME_SIZE, encode_frame, encode_message_frame, encode_protobuf_frame,
        frame_type,
    };
    use crate::server::{Server, ServerOptions};
    use crate::test_io::{Script, Sink};
    use crate::{Code, Metadata, ResponseEnvelope, ResponseFrame, RpcKind, RpcRequest, Status};
    use std::sync::Arc;
    use tokio::sync::{Semaphore, watch};

    #[test]
    fn permit_admission_preserves_unlimited_and_bounded_behavior() {
        assert!(try_acquire_permit(None).is_some());
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = try_acquire_permit(Some(&semaphore));
        assert!(permit.is_some());
        assert!(try_acquire_permit(Some(&semaphore)).is_none());
        drop(permit);
    }

    #[test]
    fn released_permit_frees_its_slot_once() {
        let semaphore = Arc::new(Semaphore::new(1));
        let mut permit = try_acquire_permit(Some(&semaphore)).expect("the slot is free");
        assert_eq!(semaphore.available_permits(), 0);

        permit.release();
        assert_eq!(semaphore.available_permits(), 1);

        // A second release, and the drop after it, must not give the slot back again.
        let held = try_acquire_permit(Some(&semaphore)).expect("the slot is free again");
        permit.release();
        drop(permit);
        assert_eq!(semaphore.available_permits(), 0);
        drop(held);
        assert_eq!(semaphore.available_permits(), 1);
    }

    fn request_frame(kind: RpcKind) -> Vec<u8> {
        encode_protobuf_frame(
            frame_type::REQUEST,
            &RpcRequest::new("/svc/m").with_kind(kind),
            DEFAULT_MAX_FRAME_SIZE,
        )
        .expect("request should encode")
    }

    fn message_frame(body: &[u8]) -> Vec<u8> {
        encode_message_frame(body, DEFAULT_MAX_FRAME_SIZE).expect("message should encode")
    }

    fn grease(payload: usize) -> Vec<u8> {
        encode_frame(0x21, &vec![0; payload], DEFAULT_MAX_FRAME_SIZE).expect("grease should encode")
    }

    async fn read(server: &Server, wire: Vec<Vec<u8>>) -> crate::Result<super::IncomingRequest> {
        let (_shutdown, mut shutting_down) = watch::channel(false);
        read_initial_request(server, &mut Script::new(wire.concat()), &mut shutting_down).await
    }

    #[tokio::test]
    async fn unary_and_server_streaming_requests_carry_one_message() {
        let server = Server::new();
        for kind in [RpcKind::Unary, RpcKind::ServerStreaming] {
            let incoming = read(&server, vec![request_frame(kind), message_frame(b"hi")])
                .await
                .expect("request should read");
            assert_eq!(incoming.request.rpc_kind(), kind);
            assert_eq!(incoming.body, &b"hi"[..]);
        }
    }

    #[tokio::test]
    async fn streaming_requests_read_no_message_before_dispatch() {
        let server = Server::new();
        for kind in [RpcKind::ClientStreaming, RpcKind::BidirectionalStreaming] {
            let incoming = read(&server, vec![request_frame(kind), message_frame(b"later")])
                .await
                .expect("request should read");
            assert!(incoming.body.is_empty());
        }
    }

    #[tokio::test]
    async fn unknown_frames_are_skipped_around_the_request_and_message() {
        let server = Server::new();
        let incoming = read(
            &server,
            vec![
                grease(3),
                request_frame(RpcKind::Unary),
                grease(0),
                encode_frame(0x1234, b"x", 1024).unwrap(),
                message_frame(b"hi"),
            ],
        )
        .await
        .expect("request should read");
        assert_eq!(incoming.body, &b"hi"[..]);
    }

    #[tokio::test]
    async fn unary_requests_without_a_message_are_invalid() {
        let server = Server::new();
        let ended = read(&server, vec![request_frame(RpcKind::Unary)]).await;
        let status_in_place = read(
            &server,
            vec![
                request_frame(RpcKind::Unary),
                encode_protobuf_frame(
                    frame_type::STATUS,
                    &crate::RpcStatus::from(Status::ok()),
                    1024,
                )
                .unwrap(),
            ],
        )
        .await;
        for result in [ended, status_in_place] {
            let status = result
                .err()
                .expect("a missing message must be rejected")
                .into_status();
            assert_eq!(status.code(), Code::InvalidArgument);
        }
    }

    #[tokio::test]
    async fn misplaced_frames_before_the_request_are_invalid() {
        let server = Server::new();
        let headers = encode_frame(frame_type::HEADERS, &[], 1024).unwrap();
        for first in [headers, message_frame(b"hi")] {
            let status = read(&server, vec![first, request_frame(RpcKind::Unary)])
                .await
                .err()
                .expect("a stream must open with REQUEST")
                .into_status();
            assert_eq!(status.code(), Code::InvalidArgument);
        }
    }

    #[tokio::test]
    async fn oversized_request_frames_are_rejected_before_their_payload() {
        let mut server = Server::new();
        server.set_options(ServerOptions::new().with_max_frame_size(16));
        // A MESSAGE declaring 17 bytes against a 16-byte limit, with no payload.
        let status = read(
            &server,
            vec![
                request_frame(RpcKind::Unary),
                vec![frame_type::MESSAGE.try_into().unwrap(), 17],
            ],
        )
        .await
        .err()
        .expect("oversized frame must be rejected")
        .into_status();
        assert_eq!(status.code(), Code::ResourceExhausted);
    }

    #[tokio::test]
    async fn grease_before_the_message_is_charged_to_the_body_limit() {
        let mut server = Server::new();
        server.set_options(ServerOptions::new().with_max_stream_body_size(Some(100)));
        let status = read(
            &server,
            vec![
                request_frame(RpcKind::Unary),
                grease(60),
                grease(60),
                message_frame(b"hi"),
            ],
        )
        .await
        .err()
        .expect("grease must not be free")
        .into_status();
        assert_eq!(status.code(), Code::ResourceExhausted);

        // The request message itself is bounded by the frame size, not the stream body limit.
        let incoming = read(
            &server,
            vec![request_frame(RpcKind::Unary), message_frame(&[7; 200])],
        )
        .await
        .expect("a large unary message is fine");
        assert_eq!(incoming.body.len(), 200);
    }

    #[test]
    fn unary_responses_are_headers_message_status() {
        let headers = Metadata::from([("x-a".to_owned(), b"1".to_vec())]);
        let trailers = Metadata::from([("x-t".to_owned(), b"2".to_vec())]);
        let frames = unary_response_frames(Ok(ResponseEnvelope::new(b"reply".to_vec())
            .with_headers(headers.clone())
            .with_metadata(trailers.clone())));
        assert_eq!(
            frames,
            [
                ResponseFrame::Headers(headers),
                ResponseFrame::message(&b"reply"[..]),
                ResponseFrame::Status(Status::ok().with_metadata(trailers)),
            ]
        );

        // Without headers there is no HEADERS frame.
        let frames = unary_response_frames(Ok(ResponseEnvelope::new(Vec::new())));
        assert_eq!(
            frames,
            [
                ResponseFrame::message(Vec::new()),
                ResponseFrame::Status(Status::ok()),
            ]
        );

        // Failures are a lone STATUS.
        let frames = unary_response_frames(Err(Status::not_found("gone")));
        assert_eq!(frames, [ResponseFrame::Status(Status::not_found("gone"))]);
    }

    /// A response writer that records each write, with the codec the server sets.
    struct Recorder {
        sink: Sink,
        codec: ResponseCodec,
    }

    impl ResponseWriter for Recorder {
        async fn write_frames(&mut self, frames: &mut Vec<ResponseFrame>) -> crate::Result<()> {
            framed::write_response_frames(
                &mut self.sink,
                frames,
                DEFAULT_MAX_FRAME_SIZE,
                &mut self.codec,
            )
            .await
        }

        async fn stopped(&mut self) -> crate::Result<()> {
            std::future::pending().await
        }

        fn reset(&mut self) {}

        fn finish(&mut self) -> impl Future<Output = crate::Result<()>> + Send {
            std::future::ready(Ok(()))
        }

        fn codec(&mut self) -> &mut ResponseCodec {
            &mut self.codec
        }
    }

    /// The frame types of each write a response writer got, and each `DATAGRAM_COUNT`'s and
    /// `STREAM_COUNT`'s count.
    async fn written_frames(sink: &Sink) -> Vec<Vec<(u64, Option<u64>)>> {
        let mut writes = Vec::new();
        for write in &sink.0 {
            let mut recv = Script::new(write.clone());
            let mut frames = Vec::new();
            while let Some(header) =
                framed::next_known_header(&mut recv, DEFAULT_MAX_FRAME_SIZE, &mut |_| Ok(()))
                    .await
                    .expect("the write should parse")
            {
                let payload = framed::read_payload(&mut recv, header.payload_len)
                    .await
                    .expect("the payload should read");
                let count = match header.frame_type {
                    frame_type::DATAGRAM_COUNT => crate::framing::decode_datagram_count(&payload),
                    frame_type::STREAM_COUNT => crate::framing::decode_stream_count(&payload),
                    _ => None,
                };
                frames.push((header.frame_type, count));
            }
            writes.push(frames);
        }
        writes
    }

    /// Writes `batches` of response frames through the response datagrams of a call whose
    /// transport takes `room` datagrams of up to `max` bytes, and returns what the writer wrote
    /// and how many datagrams the transport took.
    async fn write_datagram_response(
        max: usize,
        room: usize,
        batches: Vec<Vec<ResponseFrame>>,
    ) -> (Vec<Vec<(u64, Option<u64>)>>, usize) {
        use crate::compression::Accept;
        use crate::datagram::Demux;
        use crate::test_io::Datagrams;

        let transport = Datagrams::new(max, room);
        let demux = Demux::server(transport.clone(), None, None, DEFAULT_MAX_FRAME_SIZE);
        let mut budget = crate::server::RequestBudget::new(None, None);
        let flow = demux
            .open_server_flow_with(
                1,
                RpcKind::ServerStreaming,
                &Accept::None,
                &mut budget,
                false,
                crate::Delivery::Unreliable,
            )
            .expect("the flow opens");
        let mut datagrams = super::ResponseFlow::new(Some(flow.sender), None);
        let mut writer = Recorder {
            sink: Sink::default(),
            codec: ResponseCodec::default(),
        };
        let cancellation = crate::server::CancellationToken::new();
        for mut frames in batches {
            datagrams
                .write(&mut writer, &mut frames, &cancellation)
                .await
                .expect("the batch should write");
        }
        (written_frames(&writer.sink).await, transport.sent().len())
    }

    fn reply(body: &'static [u8]) -> ResponseFrame {
        ResponseFrame::message(body)
    }

    fn ok() -> ResponseFrame {
        ResponseFrame::Status(Status::ok())
    }

    #[tokio::test]
    async fn a_response_that_sent_datagrams_announces_them_in_the_write_of_its_status() {
        // The messages of the two batches go as two datagrams (a datagram holds one of them), and
        // the second batch ends the call.
        let (writes, sent) = write_datagram_response(
            8,
            usize::MAX,
            vec![vec![reply(b"abc")], vec![reply(b"def"), ok()]],
        )
        .await;

        assert_eq!(sent, 2);
        // The empty HEADERS go first, alone; then the count and the STATUS share the last write.
        assert_eq!(
            writes,
            [
                vec![(frame_type::HEADERS, None)],
                vec![
                    (frame_type::DATAGRAM_COUNT, Some(2)),
                    (frame_type::STATUS, None)
                ]
            ]
        );
    }

    #[tokio::test]
    async fn a_response_counts_only_the_datagrams_the_transport_took() {
        // The transport takes one of the three datagrams; the other messages go on the stream,
        // ahead of the count and the STATUS.
        let (writes, sent) = write_datagram_response(
            8,
            1,
            vec![vec![reply(b"abc"), reply(b"def"), reply(b"ghi"), ok()]],
        )
        .await;

        assert_eq!(sent, 1);
        assert_eq!(
            writes,
            [
                vec![(frame_type::HEADERS, None)],
                vec![
                    (frame_type::MESSAGE, None),
                    (frame_type::MESSAGE, None),
                    (frame_type::DATAGRAM_COUNT, Some(1)),
                    (frame_type::STATUS, None)
                ]
            ]
        );
    }

    #[tokio::test]
    async fn a_response_announces_nothing_when_it_sent_no_datagram() {
        // The transport takes none, so every message goes on the stream.
        let (writes, sent) = write_datagram_response(8, 0, vec![vec![reply(b"abc"), ok()]]).await;
        assert_eq!(sent, 0);
        assert_eq!(
            writes,
            [
                vec![(frame_type::HEADERS, None)],
                vec![(frame_type::MESSAGE, None), (frame_type::STATUS, None)]
            ]
        );

        // Neither does a call that ends without a message.
        let (writes, sent) = write_datagram_response(8, usize::MAX, vec![vec![ok()]]).await;
        assert_eq!(sent, 0);
        assert_eq!(writes, [vec![(frame_type::STATUS, None)]]);
    }

    /// Writes `batches` of response frames of a call whose responses are droppable, which go on
    /// message streams of the connection's server end, and returns what the writer wrote and what
    /// arrived on the client's end, one entry per stream.
    async fn write_droppable_response(
        batches: Vec<Vec<ResponseFrame>>,
    ) -> (Vec<Vec<(u64, Option<u64>)>>, Vec<Vec<u8>>) {
        use crate::message_flow::{StreamLink, StreamSender};

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let sender = StreamSender::new(
            StreamLink::native(server.clone(), 1),
            1,
            DEFAULT_MAX_FRAME_SIZE,
            None,
        )
        .expect("a sender");
        let mut flow = super::ResponseFlow::new(None, Some(sender));
        let mut writer = Recorder {
            sink: Sink::default(),
            codec: ResponseCodec::default(),
        };
        let cancellation = crate::server::CancellationToken::new();
        let mut streams = 0_usize;
        for mut frames in batches {
            streams = streams.saturating_add(
                frames
                    .iter()
                    .filter(|frame| matches!(frame, ResponseFrame::Message(_)))
                    .count(),
            );
            flow.write(&mut writer, &mut frames, &cancellation)
                .await
                .expect("the batch should write");
        }
        let mut arrived = Vec::new();
        for _ in 0..streams {
            let mut recv = client.accept_uni().await.expect("a stream");
            arrived.push(recv.read_to_end(1024).await.expect("the stream ends"));
        }
        (written_frames(&writer.sink).await, arrived)
    }

    #[tokio::test]
    async fn a_droppable_response_sends_each_message_on_a_stream_and_counts_them_with_its_status() {
        let (writes, mut arrived) =
            write_droppable_response(vec![vec![reply(b"abc")], vec![reply(b"def"), ok()]]).await;

        // The empty HEADERS go first, alone, before the first stream; the messages are on streams
        // and none on the call's stream; the count and the STATUS share the last write.
        assert_eq!(
            writes,
            [
                vec![(frame_type::HEADERS, None)],
                vec![
                    (frame_type::STREAM_COUNT, Some(2)),
                    (frame_type::STATUS, None)
                ]
            ]
        );
        arrived.sort();
        assert_eq!(
            arrived,
            [
                [&[0x00, 0x01, 0x00, 0x03][..], b"abc"].concat(),
                [&[0x00, 0x01, 0x00, 0x03][..], b"def"].concat(),
            ]
        );
    }

    #[tokio::test]
    async fn the_options_a_handler_sets_are_taken_with_each_message_it_yields() {
        use crate::message_flow::{StreamLink, StreamSender};

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let sender = StreamSender::new(
            StreamLink::native(server.clone(), 1),
            1,
            DEFAULT_MAX_FRAME_SIZE,
            None,
        )
        .expect("a sender");
        let handle = sender.supersede_handle();
        let mut flow = super::ResponseFlow::new(None, Some(sender));
        let tagged = crate::MessageOptions::new().with_group(3).with_layer(1);

        flow.took(&reply(b"untagged"));
        handle.set_message_options(tagged);
        flow.took(&ResponseFrame::Headers(Metadata::new()));
        flow.took(&reply(b"tagged"));
        flow.took(&reply(b"tagged too"));
        assert_eq!(
            flow.options,
            [crate::MessageOptions::default(), tagged, tagged]
        );

        // The write takes them, so that the next batch starts clean.
        let mut writer = Recorder {
            sink: Sink::default(),
            codec: ResponseCodec::default(),
        };
        let mut frames = vec![reply(b"untagged"), reply(b"tagged"), reply(b"tagged too")];
        flow.write(
            &mut writer,
            &mut frames,
            &crate::server::CancellationToken::new(),
        )
        .await
        .expect("the batch should write");
        assert_eq!(flow.options.len(), 0);
        for _ in 0..3 {
            let mut recv = client.accept_uni().await.expect("a stream");
            recv.read_to_end(1024).await.expect("the stream ends");
        }
    }

    #[tokio::test]
    async fn a_batch_that_was_taken_before_a_supersede_by_group_drops_the_older_groups() {
        use crate::message_flow::{StreamLink, StreamSender};
        use crate::message_options::SupersedeFilter;

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let sender = StreamSender::new(
            StreamLink::native(server.clone(), 1),
            1,
            DEFAULT_MAX_FRAME_SIZE,
            None,
        )
        .expect("a sender");
        let handle = sender.supersede_handle();
        let mut flow = super::ResponseFlow::new(None, Some(sender));
        let tag = |group: u64| crate::MessageOptions::new().with_group(group);

        // The loop took four responses from the handler's stream into one batch. The handler
        // superseded the groups before 2 as it yielded the third, the first of group 2, and the
        // fourth is of the older group once more.
        let mut frames = Vec::new();
        for (group, body) in [(1, &b"one"[..]), (1, b"two"), (2, b"key"), (1, b"late")] {
            handle.set_message_options(tag(group));
            if body == b"key" {
                handle.supersede_matching(&[SupersedeFilter::before_group(2)]);
            }
            let frame = reply(body);
            flow.took(&frame);
            frames.push(frame);
        }
        frames.push(ok());
        let mut writer = Recorder {
            sink: Sink::default(),
            codec: ResponseCodec::default(),
        };
        flow.write(
            &mut writer,
            &mut frames,
            &crate::server::CancellationToken::new(),
        )
        .await
        .expect("the batch should write");

        // One stream, and the count says so.
        let mut recv = client.accept_uni().await.expect("a stream");
        let bytes = recv.read_to_end(1024).await.expect("the stream ends");
        assert_eq!(bytes, [&[0x00, 0x01, 0x00, 0x03][..], b"key"].concat());
        assert_eq!(
            written_frames(&writer.sink).await,
            [
                vec![(frame_type::HEADERS, None)],
                vec![
                    (frame_type::STREAM_COUNT, Some(1)),
                    (frame_type::STATUS, None)
                ]
            ]
        );
    }

    #[tokio::test]
    async fn a_response_that_sent_no_message_stream_announces_none() {
        let (writes, arrived) = write_droppable_response(vec![vec![ok()]]).await;
        assert_eq!(writes, [vec![(frame_type::STATUS, None)]]);
        assert_eq!(arrived, Vec::<Vec<u8>>::new());
    }

    #[tokio::test]
    async fn an_unreliable_response_sends_what_fits_a_datagram_in_one_and_the_rest_on_a_stream() {
        use crate::compression::Accept;
        use crate::datagram::Demux;
        use crate::message_flow::{StreamLink, StreamSender};
        use crate::test_io::Datagrams;

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let transport = Datagrams::new(8, usize::MAX);
        let demux = Demux::server(transport.clone(), None, None, DEFAULT_MAX_FRAME_SIZE);
        let mut budget = crate::server::RequestBudget::new(None, None);
        let opened = demux
            .open_server_flow_with(
                1,
                RpcKind::ServerStreaming,
                &Accept::None,
                &mut budget,
                false,
                crate::Delivery::Unreliable,
            )
            .expect("the flow opens");
        let streams = StreamSender::new(
            StreamLink::native(server.clone(), 1),
            1,
            DEFAULT_MAX_FRAME_SIZE,
            None,
        )
        .expect("a sender");
        let mut flow = super::ResponseFlow::new(Some(opened.sender), Some(streams));
        let mut writer = Recorder {
            sink: Sink::default(),
            codec: ResponseCodec::default(),
        };
        let cancellation = crate::server::CancellationToken::new();
        // The first message fits a datagram of eight bytes, the second does not.
        let mut frames = vec![reply(b"abc"), reply(b"abcdefghij"), ok()];
        flow.write(&mut writer, &mut frames, &cancellation)
            .await
            .expect("the batch should write");

        assert_eq!(transport.sent().len(), 1);
        let mut recv = client.accept_uni().await.expect("a stream");
        let bytes = recv.read_to_end(1024).await.expect("the stream ends");
        assert_eq!(
            bytes,
            [&[0x00, 0x01, 0x00, 0x0a][..], b"abcdefghij"].concat()
        );
        // Both counts, the datagrams first, share the write of the STATUS, after the HEADERS.
        assert_eq!(
            written_frames(&writer.sink).await,
            [
                vec![(frame_type::HEADERS, None)],
                vec![
                    (frame_type::DATAGRAM_COUNT, Some(1)),
                    (frame_type::STREAM_COUNT, Some(1)),
                    (frame_type::STATUS, None)
                ]
            ]
        );
    }
}
