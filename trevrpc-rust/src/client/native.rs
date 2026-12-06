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
use crate::priority::PriorityOrder;
use crate::response_state::UnaryResponse;
use crate::{BoxStream, Error, ResponseEnvelope, ResponseFrame, Result, RpcRequest};

use super::replay::{Optimism, Replay};
use super::upload::UploadWriter;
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
            stream_budget: StreamBudget::new(DEFAULT_CLIENT_MEMORY),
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
        let stream = offer_stream(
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
        let (requests, responses, accepted) = split_flow(flow, &call.requests, priority);
        let encoder = MessageEncoder::new(call.requests.clone()).with_stream(stream.requests);
        let upload = UploadWriter::spawn(async move {
            write_streaming_request(
                send,
                request,
                request_body,
                max_frame_size,
                requests,
                encoder,
            )
            .await
        });

        let frames = response_stream(StreamingCall {
            recv,
            upload,
            max_frame_size,
            reading: ResponseReading {
                accept: call.accept,
                learn: call.learn,
                stream: stream.responses,
                enable_requests: stream.enable_requests,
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
/// streams take `priority`.
#[allow(clippy::type_complexity)]
fn split_flow(
    flow: Option<ClientFlow>,
    dict: &CallDict,
    priority: Option<i32>,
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
        streams.set_priority(priority);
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

async fn write_streaming_request<S: MuxSendStream>(
    send: S,
    request: RpcRequest,
    mut request_body: BoxStream<Vec<u8>>,
    max_frame_size: usize,
    mut flow: Option<RequestFlow>,
    mut encoder: MessageEncoder,
) -> Result<()> {
    let mut upload = UploadStream {
        send,
        complete: false,
    };
    match &mut flow {
        Some(flow) => {
            framed::write_request_stream_flow(
                &mut upload.send,
                &request,
                &mut request_body,
                max_frame_size,
                flow,
                &mut encoder,
            )
            .await?;
        }
        None => {
            framed::write_request_stream(
                &mut upload.send,
                &request,
                &mut request_body,
                max_frame_size,
                &mut encoder,
            )
            .await?;
        }
    }
    upload.send.finish_stream()?;
    upload.complete = true;
    Ok(())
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
            let upload_result = call.upload.abort_and_settle().await;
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
    use super::NativeTransport;
    use crate::framing::DEFAULT_MAX_FRAME_SIZE;
    use crate::priority::PriorityOrder;
    use crate::{Priority, RpcRequest};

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
