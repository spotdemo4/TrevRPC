//! Native `TrevRPC` call transport over one established multiplexed connection: QUIC or `QMux`.

use std::sync::{Arc, OnceLock};
use std::time::Instant;

use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::future::BoxFuture;

use crate::compression::{
    CallDict, ClientCall, ClientCompression, CompressionConfig, DEFAULT_CLIENT_MEMORY,
    MessageEncoder, StreamBudget, offer_stream,
};
use crate::connection_metadata::{
    ClientConnectionMetadata, ConnectionMetadataSet, ConnectionMetadataSource, OfferedSet,
};
use crate::datagram::{ClientFlow, Demux, MergedResponses};
use crate::framed::{self, FrameRead as _, RequestFlow, ResponseReading};
use crate::message_flow::Accepted;
use crate::mux::{CANCELLED_STREAM_CODE, MuxConnection, MuxRecvStream, MuxSendStream};
use crate::priority::{PriorityOrder, RequestPriority, StreamPriority};
use crate::response_state::UnaryResponse;
use crate::{BoxStream, Error, ResponseEnvelope, ResponseFrame, Result, RpcKind, RpcRequest};

use super::replay::{Optimism, Replay};
use super::upload::{Finish, UploadWriter};
use super::{CallInfo, RpcTransport, StreamingRpcTransport};
use crate::Status;

/// A native `TrevRPC` transport over any multiplexed connection: one RPC per bidirectional
/// stream.
#[derive(Clone)]
pub struct NativeTransport<C> {
    pub(crate) connection: C,
    pub(crate) max_frame_size: usize,
    /// The connection's datagram demultiplexer, created by the first call that needs it. It is
    /// `None` for connections without datagrams.
    datagrams: Arc<OnceLock<Option<Demux>>>,
    /// The connection's compression state: its dictionaries, if any, and compression without
    /// one.
    compression: Arc<ClientCompression>,
    /// The zstd level of outgoing messages.
    level: i32,
    /// The memory stream compression may hold, `None` when it is disabled.
    stream_budget: Option<Arc<StreamBudget>>,
    /// Whether calls on this connection stream-compress their requests optimistically.
    optimism: Arc<Optimism>,
    /// The channel's connection metadata as this connection knows it, `None` without a channel.
    connection_metadata: Option<Arc<ClientConnectionMetadata>>,
    /// Maps the priorities of the connection's calls onto its stream priorities.
    order: Arc<PriorityOrder>,
}

/// Opens the replay of a refused optimistic call with the requests to send on it.
type Retry = Box<
    dyn FnOnce(BoxStream<Vec<u8>>) -> BoxFuture<'static, Result<BoxStream<ResponseFrame>>> + Send,
>;

impl<C: MuxConnection> NativeTransport<C> {
    pub(crate) fn new(connection: C, max_frame_size: usize) -> Self {
        Self {
            connection,
            max_frame_size,
            datagrams: Arc::new(OnceLock::new()),
            compression: ClientCompression::new(CompressionConfig::plain_only()),
            level: CompressionConfig::level(None),
            stream_budget: StreamBudget::new(DEFAULT_CLIENT_MEMORY, true),
            optimism: Arc::new(Optimism::default()),
            connection_metadata: None,
            order: Arc::new(PriorityOrder::default()),
        }
    }

    /// Opens the stream of a call of `request` and gives it the request's priority, which it
    /// returns as the stream priority too, for the call's message streams. A request without one
    /// leaves the stream at the transport's default, which ranks as
    /// [`Priority::DEFAULT`](crate::Priority::DEFAULT).
    async fn open_prioritized(
        &self,
        request: &RpcRequest,
    ) -> Result<(C::SendStream, C::RecvStream, Option<i32>)> {
        let (mut send, recv) = self.connection.open_stream().await?;
        let order = request
            .priority()
            .map(|priority| self.order.order(priority));
        if let Some(order) = order {
            send.set_priority(order);
        }
        Ok((send, recv, order))
    }

    /// Gives the connection the dictionaries of `config`, which it negotiates afresh; `None`
    /// leaves it compression without a dictionary only.
    pub(crate) fn set_compression(&mut self, config: Option<Arc<CompressionConfig>>) {
        self.level = CompressionConfig::level(config.as_ref());
        self.compression =
            ClientCompression::new(config.unwrap_or_else(CompressionConfig::plain_only));
    }

    /// Makes stream compression hold memory from `budget`, which channels share between their
    /// connections; `None` disables it.
    pub(crate) fn set_stream_budget(&mut self, budget: Option<Arc<StreamBudget>>) {
        self.stream_budget = budget;
    }

    /// Makes calls carry the connection metadata of `source`, which this connection, new,
    /// offers until the server confirms it.
    pub(crate) fn set_connection_metadata(&mut self, source: Arc<ConnectionMetadataSource>) {
        self.connection_metadata = Some(ClientConnectionMetadata::new(source));
    }

    /// The connection metadata set a call that starts now carries for its whole life, replays
    /// included, or `None`.
    fn connection_metadata_set(&self) -> Option<Arc<ConnectionMetadataSet>> {
        self.connection_metadata
            .as_ref()
            .and_then(|connection| connection.current())
    }

    /// Fills the negotiation fields of `request` for a call described by `info` that carries the
    /// connection metadata `set`, returning the call's compression and the set it offered.
    fn prepare(
        &self,
        request: &mut RpcRequest,
        info: &CallInfo,
        set: Option<&ConnectionMetadataSet>,
    ) -> (ClientCall, Option<OfferedSet>) {
        let offered = self
            .connection_metadata
            .as_ref()
            .and_then(|connection| connection.prepare(request, set));
        let call = self
            .compression
            .prepare(request, info.message_types, info.compress);
        (call, offered)
    }

    fn demux(&self) -> Option<&Demux> {
        self.datagrams
            .get_or_init(|| {
                self.connection.datagrams().map(|transport| {
                    Demux::client(
                        transport,
                        self.connection.message_streams(),
                        self.max_frame_size,
                    )
                })
            })
            .as_ref()
    }

    /// Opens a streaming call. A call whose requests may be stream-compressed is optimistic while
    /// the connection is: it compresses them without waiting for the server's answer, and is
    /// replayed without stream compression if the server refuses it.
    ///
    /// Calls with a flow are never optimistic, since a replay would need a second flow.
    async fn open_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        let set = self.connection_metadata_set();
        let directions = info
            .compress_stream
            .effective(request.rpc_kind())
            .without_unreliable_or_droppable(info.delivery);
        let budget = self
            .stream_budget
            .as_ref()
            .filter(|_| directions.requests && !info.delivery.uses_flow() && self.optimism.get());
        let Some(budget) = budget else {
            return self
                .open_stream(request, request_body, info, set.as_deref(), None)
                .await;
        };
        let (replay, requests) = Replay::new(request_body, Arc::clone(budget));
        let transport = self.clone();
        let original = request.clone();
        let started = Instant::now();
        let replayed_set = set.clone();
        let replayed_info = info.clone();
        let retry: Retry = Box::new(move |requests| {
            Box::pin(async move {
                transport
                    .replay(
                        original,
                        requests,
                        replayed_info,
                        replayed_set.as_deref(),
                        started,
                    )
                    .await
            })
        });
        self.open_stream(
            request,
            requests,
            info,
            set.as_deref(),
            Some((replay, retry)),
        )
        .await
    }

    /// Opens the replay of a refused optimistic call, not optimistic, with the time left of the
    /// original deadline and the connection metadata `set` the call started with.
    async fn replay(
        &self,
        mut request: RpcRequest,
        requests: BoxStream<Vec<u8>>,
        info: CallInfo,
        set: Option<&ConnectionMetadataSet>,
        started: Instant,
    ) -> Result<BoxStream<ResponseFrame>> {
        if request.timeout_nanos != 0 {
            let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            request.timeout_nanos = request.timeout_nanos.saturating_sub(elapsed);
            if request.timeout_nanos == 0 {
                let status = Status::deadline_exceeded("deadline exceeded before the replay");
                return Ok(Box::pin(futures_util::stream::once(async move {
                    Ok(ResponseFrame::Status(status))
                })));
            }
        }
        self.open_stream(request, requests, info, set, None).await
    }

    /// Opens the call's stream, giving it a flow first if it has an unreliable or droppable
    /// direction and this connection supports datagrams or message streams. The decision is made
    /// here, on the connection that carries the call. `set` is the connection metadata the call
    /// carries, and `optimistic` the replay of an optimistic call and how to open it again.
    async fn open_stream(
        &self,
        mut request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
        set: Option<&ConnectionMetadataSet>,
        optimistic: Option<(Replay, Retry)>,
    ) -> Result<BoxStream<ResponseFrame>> {
        let (call, offered) = self.prepare(&mut request, &info, set);
        let directions = info
            .compress_stream
            .effective(request.rpc_kind())
            .without_unreliable_or_droppable(info.delivery);
        let mut stream = offer_stream(
            &mut request,
            directions,
            self.stream_budget.as_ref(),
            &call.accept,
            self.level,
            optimistic.is_some(),
        );
        // A call that could not offer is not optimistic after all: it keeps no copies.
        let (replay, retry) = match optimistic {
            Some((replay, retry)) if stream.optimistic => (Some(replay), Some(retry)),
            Some((replay, _)) => {
                replay.settle();
                (None, None)
            }
            None => (None, None),
        };
        let flow = if info.delivery.uses_flow() {
            self.demux().and_then(|demux| {
                demux.open_client_flow_with(
                    request.rpc_kind(),
                    info.delivery,
                    call.accept.clone(),
                    info.limits,
                    info.supersede.as_ref(),
                    info.message_timing,
                )
            })
        } else {
            None
        };
        if let Some(flow) = &flow {
            request.datagram_flow = flow.flow;
            request.message_streams = flow.message_streams;
        }

        let (send, mut recv, priority) = self.open_prioritized(&request).await?;
        if info.message_timing {
            recv.record_arrivals();
        }
        let max_frame_size = self.max_frame_size;
        let stream_priority = StreamPriority::new(priority, Arc::clone(&self.order));
        let (requests, responses, accepted) = split_flow(flow, &call.requests, stream_priority);
        let encoder = stream.encoder(call.requests.clone());
        let changes = info
            .priority_changes
            .map(|changes| RequestPriority::new(changes, Arc::clone(&self.order)));
        let writer = RequestWriter {
            request,
            request_body,
            max_frame_size,
            flow: requests,
            encoder,
            priority: changes,
        };
        // A server-streaming call whose priority may change holds its request stream open after
        // its message, for the updates, until its response ends.
        let upload =
            if writer.priority.is_some() && writer.request.rpc_kind() == RpcKind::ServerStreaming {
                UploadWriter::spawn_held(move |finish| writer.write(send, Some(finish)))
            } else {
                UploadWriter::spawn(writer.write(send, None))
            };

        let frames = response_stream(StreamingCall {
            recv,
            upload,
            max_frame_size,
            reading: ResponseReading {
                accept: call.accept,
                learn: call.learn,
                stream: stream.responses,
                enable_requests: stream.enable_requests,
                enable_fields: stream.enable_fields,
                replay,
                refused: None,
                optimism: directions.requests.then(|| Arc::clone(&self.optimism)),
                connection_metadata: offered,
                datagrams: responses
                    .as_ref()
                    .map(|(_, expected, _)| expected.announced())
                    .unwrap_or_default(),
                streams: responses
                    .as_ref()
                    .map(|(_, expected, _)| expected.announced_streams())
                    .unwrap_or_default(),
                accepted,
                ..ResponseReading::default()
            },
            complete: false,
            retry,
        });
        Ok(match responses {
            Some((responses, expected, guard)) => {
                MergedResponses::boxed(frames, responses, expected, guard)
            }
            None => frames,
        })
    }
}

#[crate::async_trait]
impl<C: MuxConnection> RpcTransport for NativeTransport<C> {
    async fn call(&self, request: RpcRequest, body: Vec<u8>) -> Result<ResponseEnvelope<Bytes>> {
        self.call_with_info(request, body, CallInfo::default())
            .await
    }

    async fn call_with_info(
        &self,
        mut request: RpcRequest,
        body: Vec<u8>,
        info: CallInfo,
    ) -> Result<ResponseEnvelope<Bytes>> {
        let set = self.connection_metadata_set();
        let (negotiated, offered) = self.prepare(&mut request, &info, set.as_deref());
        let (send, recv, _) = self.open_prioritized(&request).await?;
        let mut call = UnaryCall {
            send,
            recv,
            complete: false,
        };

        framed::write_unary_request(
            &mut call.send,
            &request,
            Bytes::from(body),
            self.max_frame_size,
            negotiated.requests.get().as_ref(),
        )
        .await?;
        call.send.finish_stream()?;

        let mut reading = ResponseReading {
            accept: negotiated.accept,
            learn: negotiated.learn,
            connection_metadata: offered,
            ..ResponseReading::default()
        };
        let mut response = UnaryResponse::default();
        while let Some(frame) =
            framed::read_response_frame(&mut call.recv, self.max_frame_size, &mut reading).await?
        {
            if response.accept(frame).map_err(Error::from)? {
                framed::drain_fin_after_terminal_status(&mut call.recv, self.max_frame_size)
                    .await?;
                break;
            }
        }
        call.complete = true;
        response.finish().map_err(Error::from)
    }
}

#[crate::async_trait]
impl<C: MuxConnection> StreamingRpcTransport for NativeTransport<C> {
    async fn streaming_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.open_call(request, request_body, CallInfo::default())
            .await
    }

    async fn streaming_call_with_info(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.open_call(request, request_body, info).await
    }
}

/// What a call does with its flow: how it sends its requests that do not go on the call's stream,
/// what it receives of its responses beside the call's stream, and whether the server's ANSWER
/// accepted request message streams. The requests are compressed with `dict`, and their message
/// streams take their priorities from `priority`.
#[allow(clippy::type_complexity)]
fn split_flow(
    flow: Option<ClientFlow>,
    dict: &CallDict,
    priority: StreamPriority,
) -> (
    Option<RequestFlow>,
    Option<(
        Option<crate::queue::Receiver<crate::message_timing::Arrived>>,
        crate::datagram::Expected,
        crate::datagram::FlowGuard,
    )>,
    Option<Accepted>,
) {
    let Some(ClientFlow {
        requests,
        mut request_streams,
        accepted,
        responses,
        expected,
        guard,
        ..
    }) = flow
    else {
        return (None, None, None);
    };
    if let Some(streams) = &mut request_streams {
        streams.set_priority(Some(priority));
    }
    let request_flow = RequestFlow {
        datagrams: requests.map(|sender| sender.with_compression(dict.clone())),
        streams: request_streams.map(|streams| streams.with_compression(dict.clone())),
        accepted: accepted.clone(),
    };
    (
        Some(request_flow).filter(|flow| flow.datagrams.is_some() || flow.streams.is_some()),
        Some((responses, expected, guard)),
        Some(accepted),
    )
}

/// Resets both halves of a unary call's stream if the call is dropped before completing.
struct UnaryCall<S: MuxSendStream, R: MuxRecvStream> {
    send: S,
    recv: R,
    complete: bool,
}

impl<S: MuxSendStream, R: MuxRecvStream> Drop for UnaryCall<S, R> {
    fn drop(&mut self) {
        if !self.complete {
            self.send.reset_stream(CANCELLED_STREAM_CODE);
            self.recv.stop_stream(CANCELLED_STREAM_CODE);
        }
    }
}

/// Resets a streaming call's request stream if the upload is dropped before it finishes.
struct UploadStream<S: MuxSendStream> {
    send: S,
    complete: bool,
}

impl<S: MuxSendStream> Drop for UploadStream<S> {
    fn drop(&mut self) {
        if !self.complete {
            self.send.reset_stream(CANCELLED_STREAM_CODE);
        }
    }
}

/// The request half of a streaming call, which its upload task writes.
struct RequestWriter {
    request: RpcRequest,
    request_body: BoxStream<Vec<u8>>,
    max_frame_size: usize,
    flow: Option<RequestFlow>,
    encoder: MessageEncoder,
    /// Sends the call's priority changes, for a call whose priority may change.
    priority: Option<RequestPriority>,
}

impl RequestWriter {
    /// Writes the request half to `send` and finishes it, sending the call's priority changes
    /// until the request side ends.
    ///
    /// With `hold`, the request stream stays open after the requests, sending the changes, until
    /// the response ends: a graceful end finishes it, and a cancelled call resets it, as does a
    /// graceful end while an update is blocked. Once the requests are out, nothing that happens to
    /// the stream is the call's error: the server stops the request side after its STATUS, and
    /// the updates are advisory.
    async fn write<S: MuxSendStream>(mut self, send: S, hold: Option<Finish>) -> Result<()> {
        let mut upload = UploadStream {
            send,
            complete: false,
        };
        let Some(mut finish) = hold else {
            self.write_requests(&mut upload.send).await?;
            upload.send.finish_stream()?;
            upload.complete = true;
            return Ok(());
        };
        // An end of the response before the requests are out stops writing them; a graceful one
        // still resets the stream, which may hold a partial frame.
        let counted = tokio::select! {
            biased;
            _ = finish.requested() => return Ok(()),
            counted = self.write_requests(&mut upload.send) => counted?,
        };
        // No frame may follow the counts.
        let updates = self.priority.as_mut().filter(|_| !counted);
        if hold_request_stream(&mut upload.send, updates, &mut finish).await {
            // An error finishing the stream is no error of the call.
            let _ = upload.send.finish_stream();
            upload.complete = true;
        }
        Ok(())
    }

    /// Writes the REQUEST and the requests to `send`, with the priority changes on the way.
    /// Returns whether it ended them with counts.
    async fn write_requests<S: MuxSendStream>(&mut self, send: &mut S) -> Result<bool> {
        match &mut self.flow {
            Some(flow) => {
                framed::write_request_stream_flow(
                    send,
                    &self.request,
                    &mut self.request_body,
                    self.max_frame_size,
                    flow,
                    &mut self.encoder,
                    self.priority.as_mut(),
                )
                .await
            }
            None => framed::write_request_stream(
                send,
                &self.request,
                &mut self.request_body,
                self.max_frame_size,
                &mut self.encoder,
                self.priority.as_mut(),
            )
            .await
            .map(|()| false),
        }
    }
}

/// Holds a request stream whose requests are out open, sending the call's priority changes on it
/// with `updates`, until `finish` resolves. Returns whether to finish the stream gracefully:
/// `false` when the call was dropped, when an update failed, and when the response ended while
/// an update was blocked.
async fn hold_request_stream<S: MuxSendStream>(
    send: &mut S,
    mut updates: Option<&mut RequestPriority>,
    finish: &mut Finish,
) -> bool {
    loop {
        let changed = async {
            match updates.as_deref() {
                Some(updates) => updates.changed().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            graceful = finish.requested() => return graceful,
            () = changed => {}
        }
        let Some(update) = framed::take_priority_change(send, updates.as_deref_mut(), None) else {
            continue;
        };
        tokio::select! {
            biased;
            _ = finish.requested() => return false,
            written = framed::write_priority_update(send, update) => if written.is_err() {
                return false;
            },
        }
    }
}

/// The response half of a streaming call and the upload task feeding its request half.
struct StreamingCall<R: MuxRecvStream> {
    recv: R,
    upload: UploadWriter,
    max_frame_size: usize,
    reading: ResponseReading,
    complete: bool,
    /// How to replay the call if the server refuses it, for an optimistic call.
    retry: Option<Retry>,
}

/// Where a streaming response stands.
///
/// Boxing the call would cost every streaming call an allocation; a replayed call is rare.
#[allow(clippy::large_enum_variant)]
enum Response<R: MuxRecvStream> {
    Call(StreamingCall<R>),
    /// The server refused the optimistic call; its replay answers instead.
    Replayed(BoxStream<ResponseFrame>),
    Done,
}

impl<R: MuxRecvStream> Drop for StreamingCall<R> {
    fn drop(&mut self) {
        if !self.complete {
            self.recv.stop_stream(CANCELLED_STREAM_CODE);
        }
    }
}

/// Drives the logical lifecycle of a streaming response: upload settlement, terminal-status
/// precedence, and the clean end of the response stream.
fn response_stream<R: MuxRecvStream>(call: StreamingCall<R>) -> BoxStream<ResponseFrame> {
    Box::pin(futures_util::stream::unfold(
        Response::Call(call),
        |state| async move {
            match state {
                Response::Call(call) => next_response(call).await,
                Response::Replayed(mut frames) => {
                    let item = frames.next().await?;
                    Some((item, Response::Replayed(frames)))
                }
                Response::Done => None,
            }
        },
    ))
}

async fn next_response<R: MuxRecvStream>(
    mut call: StreamingCall<R>,
) -> Option<(Result<ResponseFrame>, Response<R>)> {
    if call.complete {
        return None;
    }

    let max_frame_size = call.max_frame_size;
    let item = match framed::read_response_frame(&mut call.recv, max_frame_size, &mut call.reading)
        .await
    {
        Ok(Some(ResponseFrame::Status(status))) => {
            if let Some(replay) = call.reading.refused.take()
                && let Some(retry) = call.retry.take()
            {
                // Nothing of the call reached application code: replay it, with the
                // requests sent so far and then the rest.
                let _ = call.upload.abort_and_settle().await;
                let requests = replay.refuse();
                drop(call);
                return match retry(requests).await {
                    Ok(mut frames) => {
                        let item = frames.next().await?;
                        Some((item, Response::Replayed(frames)))
                    }
                    Err(error) => Some((Err(error), Response::Done)),
                };
            }
            // A held request stream ends gracefully with the response; any other upload stops.
            let upload_result = call.upload.finish_and_settle().await;
            let drain_result =
                framed::drain_fin_after_terminal_status(&mut call.recv, max_frame_size).await;
            call.complete = true;

            if let Err(error) = drain_result {
                Err(error)
            } else if status.is_ok() {
                upload_result.map(|()| ResponseFrame::Status(status))
            } else {
                Ok(ResponseFrame::Status(status))
            }
        }
        Ok(Some(frame)) => Ok(frame),
        Ok(None) => {
            let _ = call.upload.abort_and_settle().await;
            return None;
        }
        Err(error) => {
            let _ = call.upload.abort_and_settle().await;
            call.complete = true;
            Err(error)
        }
    };

    Some((item, Response::Call(call)))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::StreamExt as _;

    use super::NativeTransport;
    use crate::client::{CallInfo, CallOptions, StreamingRpcTransport as _, server_streaming};
    use crate::codec::Prost;
    use crate::compression::Accept;
    use crate::framed::{self, Chunked, RequestFrame};
    use crate::framing::{self, DEFAULT_MAX_FRAME_SIZE, frame_type};
    use crate::priority::{PriorityChanges, PriorityOrder};
    use crate::{
        BoxStream, Priority, ResponseFrame, Result, RpcKind, RpcRequest, RpcStatus, Status,
    };

    const WAIT: Duration = Duration::from_secs(5);

    /// The server's side of a server-streaming call: the stream to respond on, and the request
    /// side, read to its end in a task that reports the client's updates on the way.
    struct ServerSide {
        send: quinn::SendStream,
        /// The priority the REQUEST carried, as updates before the message replaced it.
        priority: Option<Priority>,
        updates: tokio::sync::mpsc::UnboundedReceiver<Priority>,
        request_end: tokio::task::JoinHandle<Result<()>>,
    }

    /// Starts a server-streaming call over a fresh QUIC connection, with `changes` if its
    /// priority may change, and reads its REQUEST and message on the server's side.
    async fn server_stream(
        changes: Option<PriorityChanges>,
    ) -> (
        (quinn::Endpoint, quinn::Endpoint),
        BoxStream<ResponseFrame>,
        ServerSide,
    ) {
        let (client, server, connection, server_connection) = crate::test_io::quic_pair().await;
        let transport = NativeTransport::new(connection, DEFAULT_MAX_FRAME_SIZE);
        let info = CallInfo {
            priority_changes: changes,
            ..CallInfo::default()
        };
        let request = RpcRequest::new("/svc/m")
            .with_kind(RpcKind::ServerStreaming)
            .with_priority(Some(Priority::new(4, true)));
        let frames = transport
            .streaming_call_with_info(request, crate::stream::from_iter([b"hi".to_vec()]), info)
            .await
            .expect("the call starts");
        let side = server_side(&server_connection, b"hi").await;
        ((client, server), frames, side)
    }

    /// Accepts a server-streaming call on `connection` and reads its REQUEST and its message,
    /// which must be `body`.
    async fn server_side(connection: &quinn::Connection, body: &[u8]) -> ServerSide {
        let (send, recv) = connection.accept_bi().await.expect("the call's stream");
        let mut recv = Chunked::new(recv);
        let mut request = framed::read_request(&mut recv, DEFAULT_MAX_FRAME_SIZE, |_| Ok(()))
            .await
            .expect("a REQUEST");
        let message = framed::read_request_frame(
            &mut recv,
            DEFAULT_MAX_FRAME_SIZE,
            &Accept::None,
            None,
            |_| Ok(()),
            |priority| request.priority = Some(priority.into()),
        )
        .await
        .expect("the message");
        assert!(matches!(message, RequestFrame::Message(message) if message.as_ref() == body));
        let (report, updates) = tokio::sync::mpsc::unbounded_channel();
        let request_end = tokio::spawn(async move {
            framed::read_request_end(
                &mut recv,
                DEFAULT_MAX_FRAME_SIZE,
                |_| Ok(()),
                |priority| {
                    let _ = report.send(priority);
                },
                "only updates follow the message",
            )
            .await
        });
        ServerSide {
            send,
            priority: request.priority(),
            updates,
            request_end,
        }
    }

    async fn respond_ok(send: &mut quinn::SendStream) {
        let status = framing::encode_protobuf_frame(
            frame_type::STATUS,
            &RpcStatus::from(Status::ok()),
            DEFAULT_MAX_FRAME_SIZE,
        )
        .expect("a STATUS");
        send.write_all(&status).await.expect("the STATUS is sent");
        send.finish().expect("the response finishes");
    }

    /// A server-streaming call whose priority may change holds its request stream open after its
    /// message and sends its changes on it: one made before the call started right after the
    /// REQUEST, later ones as they come. Once its response ends cleanly, it finishes the request
    /// stream, and the server reads a clean end.
    #[tokio::test]
    async fn a_held_server_stream_finishes_its_request_after_the_status() {
        let changes = PriorityChanges::default();
        changes.set(Priority::new(5, true));
        let (_endpoints, mut frames, mut server) = server_stream(Some(changes.clone())).await;
        assert_eq!(server.priority, Some(Priority::new(5, true)));
        assert!(!server.request_end.is_finished(), "the FIN is held back");

        changes.set(Priority::new(0, false));
        let update = tokio::time::timeout(WAIT, server.updates.recv())
            .await
            .expect("the update arrives in time");
        assert_eq!(update, Some(Priority::new(0, false)));

        respond_ok(&mut server.send).await;
        let status = frames.next().await.expect("a frame").expect("no error");
        assert!(matches!(status, ResponseFrame::Status(status) if status.is_ok()));
        assert!(frames.next().await.is_none());
        tokio::time::timeout(WAIT, server.request_end)
            .await
            .expect("the request side ends in time")
            .expect("the reading task")
            .expect("the request side ends with a clean FIN");
        // After the end a change goes nowhere.
        changes.set(Priority::new(7, true));
    }

    /// A server-streaming call that is dropped while its request stream is held resets it.
    #[tokio::test]
    async fn a_dropped_server_stream_resets_its_held_request() {
        let (_endpoints, frames, server) = server_stream(Some(PriorityChanges::default())).await;
        assert_eq!(server.priority, Some(Priority::new(4, true)));
        drop(frames);
        let end = tokio::time::timeout(WAIT, server.request_end)
            .await
            .expect("the request side ends in time")
            .expect("the reading task");
        assert!(end.is_err(), "the request side is reset, not finished");
    }

    /// A server-streaming call that cannot change its priority sends its FIN with its message.
    #[tokio::test]
    async fn a_server_stream_without_changes_finishes_with_its_message() {
        let (_endpoints, _frames, server) = server_stream(None).await;
        tokio::time::timeout(WAIT, server.request_end)
            .await
            .expect("the request side ends before any response")
            .expect("the reading task")
            .expect("a clean FIN");
    }

    /// Through the call API, a server-streaming call holds its request stream open for priority
    /// updates only when its options ask for it: without
    /// [`CallOptions::with_priority_updates`](crate::client::CallOptions::with_priority_updates)
    /// it finishes the request stream with its message and `set_priority` sends nothing, and with
    /// it a change reaches the server after the message, and the request stream finishes once the
    /// response ends.
    #[tokio::test]
    async fn a_server_stream_holds_its_request_for_updates_only_when_asked() {
        let options = CallOptions::new().with_priority(Priority::new(4, true));
        let message = prost::Message::encode_to_vec(&"hi".to_owned());

        let (_client, _server, connection, server_connection) = crate::test_io::quic_pair().await;
        let transport = NativeTransport::new(connection, DEFAULT_MAX_FRAME_SIZE);
        let replies = server_streaming::<_, String, String, _>(
            &transport,
            "/svc/m",
            &"hi".to_owned(),
            options.clone(),
            Prost,
        )
        .await
        .expect("the call starts");
        replies.set_priority(Priority::new(0, false));
        let mut server = server_side(&server_connection, &message).await;
        assert_eq!(server.priority, Some(Priority::new(4, true)));
        tokio::time::timeout(WAIT, server.request_end)
            .await
            .expect("the request side ends before any response")
            .expect("the reading task")
            .expect("a clean FIN");
        assert!(server.updates.try_recv().is_err(), "no update is sent");

        let (_client, _server, connection, server_connection) = crate::test_io::quic_pair().await;
        let transport = NativeTransport::new(connection, DEFAULT_MAX_FRAME_SIZE);
        let mut replies = server_streaming::<_, String, String, _>(
            &transport,
            "/svc/m",
            &"hi".to_owned(),
            options.with_priority_updates(),
            Prost,
        )
        .await
        .expect("the call starts");
        let mut server = server_side(&server_connection, &message).await;
        assert_eq!(server.priority, Some(Priority::new(4, true)));
        // The message is out, so the change follows it, which it can only while the request
        // stream is open.
        replies.set_priority(Priority::new(0, false));
        let update = tokio::time::timeout(WAIT, server.updates.recv())
            .await
            .expect("the update arrives in time");
        assert_eq!(update, Some(Priority::new(0, false)));
        assert!(!server.request_end.is_finished(), "the FIN is held back");
        respond_ok(&mut server.send).await;
        assert!(replies.next().await.is_none());
        assert!(replies.terminal_status().is_some_and(Status::is_ok));
        tokio::time::timeout(WAIT, server.request_end)
            .await
            .expect("the request side ends in time")
            .expect("the reading task")
            .expect("the request side ends with a clean FIN");
    }

    /// A call's stream takes the transport priority of the request's priority, and a request
    /// without one leaves it at the default.
    #[tokio::test]
    async fn a_call_stream_takes_the_request_priority() {
        let (_client, _server, connection, _server_connection) = crate::test_io::quic_pair().await;
        let transport = NativeTransport::new(connection, DEFAULT_MAX_FRAME_SIZE);
        let expected = PriorityOrder::default();
        for priority in [Priority::new(6, true), Priority::new(1, false)] {
            let request = RpcRequest::new("/svc/m").with_priority(Some(priority));
            let (send, _recv, order) = transport
                .open_prioritized(&request)
                .await
                .expect("a stream");
            // The order is the one the stream took, and the call's message streams take it too.
            assert_eq!(order, send.stream.priority().ok(), "{priority:?}");
            assert_eq!(
                send.stream.priority().ok(),
                Some(expected.order(priority)),
                "{priority:?}"
            );
        }
        let (send, _recv, order) = transport
            .open_prioritized(&RpcRequest::new("/svc/m"))
            .await
            .expect("a stream");
        assert_eq!(send.stream.priority().ok(), Some(0));
        assert_eq!(order, None);
    }
}
