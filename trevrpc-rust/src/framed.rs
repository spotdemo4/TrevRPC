//! Reading and writing frames on a byte stream.
//!
//! The reader decodes the HTTP/3-style frame header (a QUIC varint type and length), checks the
//! declared length against the maximum frame size before allocating anything, and skips frames of
//! unknown type. The writer assembles whole batches of frames and writes them with one call.

use std::io;
use std::sync::Arc;

use crate::client::replay::{Optimism, Replay};
use crate::compression::{
    Accept, ClientCompression, Dict, Inflater, MessageEncoder, StreamEnable, inflate,
};
use crate::connection_metadata::OfferedSet;
use crate::datagram::Packable;
use crate::datagram::{Announced, FlowSender};
use crate::framing::{
    self, MAX_FRAME_HEADER_LEN, ResponseFrame, decode_payload, frame_type, is_known_frame_type,
};
use crate::message_flow::{Accepted, Outgoing, StreamSender};
use crate::message_timing::ReadTimes;
use crate::priority::RequestPriority;
use crate::response_state::require_end;
use crate::{
    BoxStream, Error, MessageTiming, Priority, Result, RpcAnswer, RpcHeaders, RpcRequest,
    RpcStatus, Status, varint,
};
use bytes::{Bytes, BytesMut};
use futures_util::{FutureExt, StreamExt};
use prost::Message;

pub const MESSAGE_FRAME_BATCH: usize = 32;

/// Bytes of an unknown frame's payload discarded per read.
const DISCARD_CHUNK: usize = 4096;

pub trait FrameWrite {
    fn write_frame_chunks(
        &mut self,
        chunks: &mut [Bytes],
    ) -> impl std::future::Future<Output = Result<()>> + Send;

    /// Gives the stream the transport priority `priority`, as a
    /// [`PriorityOrder`](crate::priority::PriorityOrder) maps call priorities, for the data not
    /// written yet. A stream without priorities ignores it.
    fn set_stream_priority(&mut self, priority: i32) {
        let _ = priority;
    }
}

pub trait FrameRead: Send + Sized {
    fn read_frame_bytes(
        &mut self,
        bytes: &mut [u8],
    ) -> impl std::future::Future<Output = Result<Option<usize>>> + Send;

    /// Reads exactly `len` bytes, the payload of a frame. The stream ending first is an
    /// unexpected end.
    ///
    /// A stream that holds the bytes already can hand them over without copying.
    fn read_payload_bytes(
        &mut self,
        len: usize,
    ) -> impl std::future::Future<Output = Result<Bytes>> + Send {
        read_payload_copy(self, len)
    }

    /// Starts recording when the reads of the stream return, which [`FrameRead::frame_timing`]
    /// turns into the timing of the message frames read from here on. A reader that cannot
    /// record does nothing, and every frame is then untimed.
    fn record_arrivals(&mut self) {}

    /// Notes that the next frame header is about to be read, which the reads of a stream that
    /// records arrivals need to know to tell where a frame starts.
    fn begin_frame(&mut self) {}

    /// The timing of the frame that was read last, if the stream records arrivals.
    fn frame_timing(&self) -> Option<MessageTiming> {
        None
    }
}

/// Reads `len` bytes into a new buffer.
async fn read_payload_copy<R: FrameRead>(recv: &mut R, len: usize) -> Result<Bytes> {
    let mut payload = vec![0; len];
    read_exact_body(recv, &mut payload).await?;
    Ok(Bytes::from(payload))
}

/// A byte stream that delivers its bytes in chunks.
pub trait ChunkSource: Send {
    /// The next chunk, or `None` at the end of the stream.
    fn next_chunk(&mut self) -> impl std::future::Future<Output = Result<Option<Bytes>>> + Send;

    /// Reads into `bytes`, as [`FrameRead::read_frame_bytes`] does.
    fn read_into(
        &mut self,
        bytes: &mut [u8],
    ) -> impl std::future::Future<Output = Result<Option<usize>>> + Send;
}

/// Reads at most this many bytes from the chunk buffer even when it is empty; larger reads go to
/// the stream directly.
const BUFFERED_READ_MAX: usize = 16;

/// A [`ChunkSource`] read as frames.
///
/// A frame is a few header bytes and a payload. Reading each of them from the stream costs a
/// round of locking and bookkeeping in the transport, which for small messages dominates reading
/// them. This reader instead takes whole chunks from the stream and serves headers and payloads
/// from the chunk, so one read of the stream serves as many frames as the chunk holds, and a
/// payload inside the chunk is handed out without being copied.
pub struct Chunked<S> {
    pub(crate) source: S,
    /// The part of the latest chunk that has not been read.
    pending: Bytes,
    /// When the reads of the stream returned, for a call that asked for message timing. Other
    /// streams stamp nothing, which costs them this check per read.
    times: Option<Box<ReadTimes>>,
}

impl<S> Chunked<S> {
    pub const fn new(source: S) -> Self {
        Self {
            source,
            pending: Bytes::new(),
            times: None,
        }
    }
}

impl<S: ChunkSource> FrameRead for Chunked<S> {
    async fn read_frame_bytes(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        if self.pending.is_empty() {
            if bytes.len() > BUFFERED_READ_MAX {
                let read = self.source.read_into(bytes).await?;
                if let (Some(times), Some(len)) = (&mut self.times, read) {
                    times.read(len);
                }
                return Ok(read);
            }
            match self.source.next_chunk().await? {
                Some(chunk) => {
                    if let Some(times) = &mut self.times {
                        times.read(chunk.len());
                    }
                    self.pending = chunk;
                }
                None => return Ok(None),
            }
        }
        let len = bytes.len().min(self.pending.len());
        let (head, _) = bytes.split_at_mut(len);
        head.copy_from_slice(&self.pending.split_to(len));
        Ok(Some(len))
    }

    async fn read_payload_bytes(&mut self, len: usize) -> Result<Bytes> {
        if self.pending.len() >= len {
            return Ok(self.pending.split_to(len));
        }
        read_payload_copy(self, len).await
    }

    fn record_arrivals(&mut self) {
        self.times.get_or_insert_with(|| Box::new(ReadTimes::new()));
    }

    fn begin_frame(&mut self) {
        if let Some(times) = &mut self.times {
            times.begin(self.pending.len());
        }
    }

    fn frame_timing(&self) -> Option<MessageTiming> {
        self.times
            .as_ref()
            .map(|times| times.frame(self.pending.len()))
    }
}

// ---------------------------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------------------------

/// The largest MESSAGE payload that is copied next to its header. Larger payloads are written
/// as chunks of their own, so they are never copied.
const COALESCE_MAX: usize = 2048;

/// Accumulates frames as write chunks.
///
/// Frame headers, protobuf payloads and small MESSAGE payloads share one scratch allocation: the
/// transport then has one chunk to queue and packetize for a whole batch of small messages
/// instead of two per message. Larger MESSAGE payloads are chained as their own chunk.
pub struct FrameChunks {
    scratch: BytesMut,
    chunks: Vec<Bytes>,
    max_frame_size: usize,
}

impl FrameChunks {
    /// Creates a writer whose scratch buffer holds `scratch` bytes without growing.
    pub fn with_capacity(max_frame_size: usize, scratch: usize) -> Self {
        Self {
            scratch: BytesMut::with_capacity(scratch),
            chunks: Vec::new(),
            max_frame_size,
        }
    }

    /// The scratch bytes a MESSAGE frame with a payload of `len` bytes needs.
    pub const fn scratch_len(len: usize) -> usize {
        if len <= COALESCE_MAX {
            len.saturating_add(MAX_FRAME_HEADER_LEN)
        } else {
            MAX_FRAME_HEADER_LEN
        }
    }

    fn seal_scratch(&mut self) {
        if !self.scratch.is_empty() {
            self.chunks.push(self.scratch.split().freeze());
        }
    }

    pub fn protobuf<M: Message>(&mut self, frame_type: u64, message: &M) -> Result<()> {
        framing::put_protobuf_frame(&mut self.scratch, frame_type, message, self.max_frame_size)
    }

    /// Adds a `DATAGRAM_COUNT` frame that announces `count` datagrams.
    pub fn datagram_count(&mut self, count: u64) -> Result<()> {
        framing::put_datagram_count_frame(&mut self.scratch, count)
    }

    /// Adds a `STREAM_COUNT` frame that announces `count` message streams.
    pub fn stream_count(&mut self, count: u64) -> Result<()> {
        framing::put_stream_count_frame(&mut self.scratch, count)
    }

    /// Adds a `PRIORITY_UPDATE` frame of `priority`.
    pub fn priority_update(&mut self, priority: Priority) -> Result<()> {
        framing::put_priority_update_frame(&mut self.scratch, priority)
    }

    /// Adds a message frame, which `encoder` compresses as its direction may.
    pub fn message(&mut self, body: Bytes, encoder: &mut MessageEncoder) -> Result<()> {
        // A message is checked against the frame size limit uncompressed, which limits the
        // message the receiver decompresses.
        framing::validate_payload_len(body.len(), self.max_frame_size)?;
        let (frame_type, body) = encoder.encode(body, self.max_frame_size);
        framing::put_frame_header(
            &mut self.scratch,
            frame_type,
            body.len(),
            self.max_frame_size,
        )?;
        if body.len() <= COALESCE_MAX {
            self.scratch.extend_from_slice(&body);
        } else {
            self.seal_scratch();
            self.chunks.push(body);
        }
        Ok(())
    }

    pub fn response_frame(
        &mut self,
        frame: ResponseFrame,
        encoder: &mut MessageEncoder,
    ) -> Result<()> {
        match frame {
            ResponseFrame::Message(body) | ResponseFrame::TimedMessage(body, _) => {
                self.message(body, encoder)
            }
            ResponseFrame::Headers(metadata) => {
                self.protobuf(frame_type::HEADERS, &RpcHeaders { metadata })
            }
            ResponseFrame::Status(status) => self.protobuf(
                frame_type::STATUS,
                &RpcStatus::from(status).fit_frame(self.max_frame_size),
            ),
        }
    }

    pub async fn write<W: FrameWrite>(mut self, send: &mut W) -> Result<()> {
        self.seal_scratch();
        send.write_frame_chunks(&mut self.chunks).await
    }
}

/// What an ANSWER, HEADERS or STATUS frame is expected to need in the scratch buffer. Larger
/// frames grow it.
const FRAME_ESTIMATE: usize = 64;

/// How a server call writes its response frames.
#[derive(Debug, Default)]
pub struct ResponseCodec {
    /// How the response messages are compressed.
    pub(crate) encoder: MessageEncoder,
    /// The call's ANSWER, until it is written: set only when the server has something to answer.
    pub(crate) answer: Option<RpcAnswer>,
    /// The datagrams the call has sent so far, which go out in a `DATAGRAM_COUNT` right before the
    /// STATUS when there are any.
    pub(crate) datagrams: u64,
    /// The message streams the call finished and did not abandon, which go out in a
    /// `STREAM_COUNT` right before the STATUS, after the `DATAGRAM_COUNT`, when there are any.
    pub(crate) streams: u64,
}

/// Writes response frames, draining `frames`, with one write.
///
/// The call's pending ANSWER goes out first, with the first frames that are not a lone STATUS: a
/// call that fails before responding may go unanswered. With `frames` empty, only the pending
/// ANSWER is written, if there is one. If the call has sent datagrams, a `DATAGRAM_COUNT` goes out
/// right before its STATUS, in the same write, and if it has finished message streams, a
/// `STREAM_COUNT` follows it.
pub async fn write_response_frames<W: FrameWrite>(
    send: &mut W,
    frames: &mut Vec<ResponseFrame>,
    max_frame_size: usize,
    codec: &mut ResponseCodec,
) -> Result<()> {
    let answer = codec
        .answer
        .take_if(|_| frames.is_empty() || !frames.iter().all(ResponseFrame::is_status));
    if frames.is_empty() && answer.is_none() {
        return Ok(());
    }
    let scratch = frames.iter().fold(
        if answer.is_some() { FRAME_ESTIMATE } else { 0 },
        |total, frame| {
            total.saturating_add(match frame {
                ResponseFrame::Message(body) | ResponseFrame::TimedMessage(body, _) => {
                    FrameChunks::scratch_len(body.len())
                }
                ResponseFrame::Headers(_) | ResponseFrame::Status(_) => FRAME_ESTIMATE,
            })
        },
    );
    let mut chunks = FrameChunks::with_capacity(max_frame_size, scratch);
    if let Some(answer) = answer {
        chunks.protobuf(frame_type::ANSWER, &answer)?;
    }
    for frame in frames.drain(..) {
        if frame.is_status() {
            if codec.datagrams > 0 {
                chunks.datagram_count(codec.datagrams)?;
            }
            if codec.streams > 0 {
                chunks.stream_count(codec.streams)?;
            }
        }
        chunks.response_frame(frame, &mut codec.encoder)?;
    }
    chunks.write(send).await
}

/// Writes a REQUEST frame followed by `messages` with one write, the messages encoded by
/// `encoder`.
pub async fn write_request<W: FrameWrite>(
    send: &mut W,
    request: &RpcRequest,
    messages: Vec<Bytes>,
    max_frame_size: usize,
    encoder: &mut MessageEncoder,
) -> Result<()> {
    write_request_updated(send, request, None, messages, max_frame_size, encoder).await
}

/// The bytes a `PRIORITY_UPDATE` frame takes at most: a two-byte header and an `RpcPriority` of
/// an urgency and an incremental flag.
const PRIORITY_UPDATE_ESTIMATE: usize = 8;

/// Writes a REQUEST frame, then a `PRIORITY_UPDATE` of `update` if there is one, then `messages`,
/// with one write, the messages encoded by `encoder`.
async fn write_request_updated<W: FrameWrite>(
    send: &mut W,
    request: &RpcRequest,
    update: Option<Priority>,
    messages: Vec<Bytes>,
    max_frame_size: usize,
    encoder: &mut MessageEncoder,
) -> Result<()> {
    let scratch = messages.iter().fold(
        MAX_FRAME_HEADER_LEN
            .saturating_add(request.encoded_len())
            .saturating_add(PRIORITY_UPDATE_ESTIMATE),
        |total, message| total.saturating_add(FrameChunks::scratch_len(message.len())),
    );
    let mut chunks = FrameChunks::with_capacity(max_frame_size, scratch);
    chunks.protobuf(frame_type::REQUEST, request)?;
    if let Some(priority) = update {
        chunks.priority_update(priority)?;
    }
    for message in messages {
        chunks.message(message, encoder)?;
    }
    chunks.write(send).await
}

/// Writes a REQUEST frame and the one request message of a unary call with one write,
/// compressing the message with `compress` when set.
pub async fn write_unary_request<W: FrameWrite>(
    send: &mut W,
    request: &RpcRequest,
    message: Bytes,
    max_frame_size: usize,
    compress: Option<&Arc<Dict>>,
) -> Result<()> {
    let mut encoder = MessageEncoder::new(compress.cloned());
    write_request(send, request, vec![message], max_frame_size, &mut encoder).await
}

/// Writes `messages` as message frames with one write, draining them, encoded by `encoder`. Only
/// the bytes of a message are written, whatever else it carries.
async fn write_message_frames<W: FrameWrite, M: Packable + Into<Bytes>>(
    send: &mut W,
    messages: &mut Vec<M>,
    max_frame_size: usize,
    encoder: &mut MessageEncoder,
) -> Result<()> {
    let scratch = messages.iter().fold(0_usize, |total, message| {
        total.saturating_add(FrameChunks::scratch_len(message.bytes().len()))
    });
    let mut chunks = FrameChunks::with_capacity(max_frame_size, scratch);
    for message in messages.drain(..) {
        chunks.message(message.into(), encoder)?;
    }
    chunks.write(send).await
}

/// Moves the request messages that are ready right now into `batch`, each made from its encoded
/// body by `wrap` right after the stream yielded it.
///
/// Returns whether the request stream has ended.
fn take_ready_messages<M>(
    request_body: &mut BoxStream<Vec<u8>>,
    batch: &mut Vec<M>,
    mut wrap: impl FnMut(Vec<u8>) -> M,
) -> Result<bool> {
    while batch.len() < MESSAGE_FRAME_BATCH {
        match request_body.next().now_or_never() {
            Some(Some(Ok(body))) => batch.push(wrap(body)),
            Some(Some(Err(error))) => return Err(error),
            Some(None) => return Ok(true),
            None => return Ok(false),
        }
    }
    Ok(false)
}

/// Takes the latest priority change of a call that `priority` has not sent yet, and applies it to
/// the call's stream `send` and to the request message streams of `flow` opened from now on. The
/// caller sends the returned priority as a `PRIORITY_UPDATE` frame, right away.
pub(crate) fn take_priority_change<W: FrameWrite>(
    send: &mut W,
    priority: Option<&mut RequestPriority>,
    flow: Option<&mut RequestFlow>,
) -> Option<Priority> {
    let request_priority = priority?;
    let (priority, order) = request_priority.take()?;
    send.set_stream_priority(order);
    if let Some(streams) = flow.and_then(|flow| flow.streams.as_mut()) {
        streams.set_priority(Some(request_priority.stream_priority(order)));
    }
    Some(priority)
}

/// Writes a `PRIORITY_UPDATE` frame of `priority`.
pub(crate) async fn write_priority_update<W: FrameWrite>(
    send: &mut W,
    priority: Priority,
) -> Result<()> {
    let mut chunks = FrameChunks::with_capacity(usize::MAX, PRIORITY_UPDATE_ESTIMATE);
    chunks.priority_update(priority)?;
    chunks.write(send).await
}

/// What a request writer waits for next.
enum Next {
    Message(Vec<u8>),
    /// The call's priority may have changed.
    PriorityChanged,
    End,
}

/// Waits for the next request message, or the end of the request, or a change of the call's
/// priority, if `priority` sends them.
async fn next_request(
    request_body: &mut BoxStream<Vec<u8>>,
    priority: Option<&RequestPriority>,
) -> Result<Next> {
    let changed = async {
        match priority {
            Some(priority) => priority.changed().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        () = changed => Ok(Next::PriorityChanged),
        next = request_body.next() => match next {
            Some(Ok(body)) => Ok(Next::Message(body)),
            Some(Err(error)) => Err(error),
            None => Ok(Next::End),
        },
    }
}

/// Writes a call's request half: the REQUEST frame, then every request message.
///
/// The REQUEST frame and the messages that are already available (the one message of a unary or
/// server-streaming call) share the first write. Messages are encoded by `encoder`.
///
/// With `priority`, the call's priority changes go out as `PRIORITY_UPDATE` frames in order with
/// the messages until the request ends: one made before the REQUEST right after it, in the first
/// write, and later ones between message writes and after the last. Changes made while a write
/// is blocked are sent after it, the latest only.
pub async fn write_request_stream<W: FrameWrite>(
    send: &mut W,
    request: &RpcRequest,
    request_body: &mut BoxStream<Vec<u8>>,
    max_frame_size: usize,
    encoder: &mut MessageEncoder,
    mut priority: Option<&mut RequestPriority>,
) -> Result<()> {
    let mut batch = Vec::with_capacity(MESSAGE_FRAME_BATCH);
    let mut done = take_ready_messages(request_body, &mut batch, Bytes::from)?;
    let update = take_priority_change(send, priority.as_deref_mut(), None);
    write_request_updated(
        send,
        request,
        update,
        std::mem::take(&mut batch),
        max_frame_size,
        encoder,
    )
    .await?;

    while !done {
        match next_request(request_body, priority.as_deref()).await? {
            Next::Message(body) => batch.push(Bytes::from(body)),
            Next::PriorityChanged => {
                if let Some(update) = take_priority_change(send, priority.as_deref_mut(), None) {
                    write_priority_update(send, update).await?;
                }
                continue;
            }
            Next::End => break,
        }
        done = take_ready_messages(request_body, &mut batch, Bytes::from)?;
        write_message_frames(send, &mut batch, max_frame_size, encoder).await?;
    }
    // A change made while the writer took the last messages goes out after them.
    if let Some(update) = take_priority_change(send, priority, None) {
        write_priority_update(send, update).await?;
    }
    Ok(())
}

/// How a client call sends the request messages that do not go on the call's stream.
pub struct RequestFlow {
    /// Sends the messages of an unreliable direction as datagrams where they fit.
    pub(crate) datagrams: Option<FlowSender>,
    /// Sends the messages that are not datagrams on message streams, once `accepted`.
    pub(crate) streams: Option<StreamSender>,
    /// Set when the call's ANSWER accepts request message streams.
    pub(crate) accepted: Accepted,
}

impl RequestFlow {
    /// The request message whose encoded body the request stream yielded just now, with the
    /// options it was sent with.
    fn outgoing(&self, body: Vec<u8>) -> Outgoing {
        Outgoing {
            body: Bytes::from(body),
            options: self
                .streams
                .as_ref()
                .map(StreamSender::current_options)
                .unwrap_or_default(),
        }
    }
}

/// Writes a call's request half like [`write_request_stream`], sending each request message as a
/// datagram when it fits, and on a message stream of its own when it does not or when the
/// requests are droppable, once the server's ANSWER has accepted them.
///
/// The REQUEST frame is written alone and flushed first, as the first datagram or message stream
/// may not precede it. A message that cannot travel either way, or travels before the ANSWER
/// accepted message streams, is written to the stream, after the datagrams of its batch. If any
/// datagram was sent, a `DATAGRAM_COUNT` ends the request stream's frames, and if any message
/// stream was finished and not abandoned, a `STREAM_COUNT` follows it; the caller finishes the
/// stream after them, and a call that fails sends neither. No message stream is opened after the
/// counts. Returns whether it wrote counts, after which no frame may follow.
///
/// With `priority`, the call's priority changes go out as with [`write_request_stream`], the last
/// in the write of the counts, ahead of them, and the request message streams opened after one
/// take its priority.
pub async fn write_request_stream_flow<W: FrameWrite>(
    send: &mut W,
    request: &RpcRequest,
    request_body: &mut BoxStream<Vec<u8>>,
    max_frame_size: usize,
    flow: &mut RequestFlow,
    encoder: &mut MessageEncoder,
    mut priority: Option<&mut RequestPriority>,
) -> Result<bool> {
    let update = take_priority_change(send, priority.as_deref_mut(), Some(&mut *flow));
    write_request_updated(send, request, update, Vec::new(), max_frame_size, encoder).await?;

    let mut batch: Vec<Outgoing> = Vec::with_capacity(MESSAGE_FRAME_BATCH);
    let mut not_datagrams = Vec::new();
    let mut datagrams_sent = 0_u64;
    // The upload is dropped to cancel the call, which also ends a send that waits.
    let mut never = std::pin::pin!(std::future::pending::<()>());
    let mut done = false;
    while !done {
        // The request stream sets the options of each message as it yields it, and they are read
        // right after, here, before the stream is polled again.
        match next_request(request_body, priority.as_deref()).await? {
            Next::Message(body) => batch.push(flow.outgoing(body)),
            Next::PriorityChanged => {
                if let Some(update) =
                    take_priority_change(send, priority.as_deref_mut(), Some(&mut *flow))
                {
                    write_priority_update(send, update).await?;
                }
                continue;
            }
            Next::End => break,
        }
        done = take_ready_messages(request_body, &mut batch, |body| flow.outgoing(body))?;
        match &flow.datagrams {
            Some(datagrams) => {
                datagrams_sent = datagrams_sent.saturating_add(
                    datagrams
                        .send_batch(&mut batch, &mut not_datagrams, std::future::pending())
                        .await,
                );
            }
            None => not_datagrams.append(&mut batch),
        }
        if flow.accepted.get()
            && let Some(streams) = &mut flow.streams
        {
            for message in std::mem::take(&mut not_datagrams) {
                streams
                    .send(&message.body, message.options, never.as_mut())
                    .await?;
            }
        } else if !not_datagrams.is_empty() {
            write_message_frames(send, &mut not_datagrams, max_frame_size, encoder).await?;
        }
    }
    // The server waits for the datagrams and the streams that the FIN may overtake.
    let streams_finished = match &flow.streams {
        // Dropping the upload cancels the call, which also ends the wait for the writer.
        Some(streams) => streams.seal(never.as_mut()).await,
        None => 0,
    };
    // A change made while the writer took the last messages or sealed the streams goes out
    // ahead of the counts, after which no frame may follow.
    let update = take_priority_change(send, priority, Some(&mut *flow));
    let counted = datagrams_sent > 0 || streams_finished > 0;
    if counted || update.is_some() {
        let mut chunks = FrameChunks::with_capacity(
            max_frame_size,
            MAX_FRAME_HEADER_LEN * 2 + PRIORITY_UPDATE_ESTIMATE,
        );
        if let Some(update) = update {
            chunks.priority_update(update)?;
        }
        if datagrams_sent > 0 {
            chunks.datagram_count(datagrams_sent)?;
        }
        if streams_finished > 0 {
            chunks.stream_count(streams_finished)?;
        }
        chunks.write(send).await?;
    }
    Ok(counted)
}

// ---------------------------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------------------------

/// A decoded frame header.
pub struct FrameHeader {
    pub frame_type: u64,
    pub payload_len: usize,
    /// Bytes the header occupied on the wire.
    pub header_len: usize,
}

impl FrameHeader {
    /// Bytes the whole frame occupies on the wire.
    const fn wire_len(&self) -> usize {
        self.header_len.saturating_add(self.payload_len)
    }
}

/// Reads one frame header, or `None` at a clean end of stream before it.
///
/// The declared payload length is checked against `max_frame_size` here, before any payload is
/// read or allocated. Both integers may use any valid encoding.
pub async fn read_frame_header<R: FrameRead>(
    recv: &mut R,
    max_frame_size: usize,
) -> Result<Option<FrameHeader>> {
    recv.begin_frame();
    // Every frame has at least two header bytes, and most have exactly two.
    let mut head = [0_u8; 2];
    if !read_exact_or_eof(recv, &mut head).await? {
        return Ok(None);
    }
    let [first, second] = head;

    let (frame_type, length, header_len) = if varint::len_from_first_byte(first) == 1 {
        let frame_type = u64::from(first);
        let (length, length_len) = if varint::len_from_first_byte(second) == 1 {
            (u64::from(second), 1)
        } else {
            varint::read_continued(recv, &[second]).await?
        };
        (frame_type, length, length_len.saturating_add(1))
    } else {
        let (frame_type, type_len) = varint::read_continued(recv, &head).await?;
        let (length, length_len) = varint::read(recv).await?.ok_or_else(unexpected_eof)?;
        (frame_type, length, type_len.saturating_add(length_len))
    };

    let payload_len = usize::try_from(length).unwrap_or(usize::MAX);
    framing::validate_payload_len(payload_len, max_frame_size)?;
    Ok(Some(FrameHeader {
        frame_type,
        payload_len,
        header_len,
    }))
}

/// Reads the next frame header of a defined type, discarding frames of any other type.
///
/// Each discarded frame's wire length is passed to `on_skipped`, which may fail the read, so a
/// caller can bound the bytes unknown frames consume.
pub async fn next_known_header<R, F>(
    recv: &mut R,
    max_frame_size: usize,
    on_skipped: &mut F,
) -> Result<Option<FrameHeader>>
where
    R: FrameRead,
    F: FnMut(usize) -> Result<()> + Send,
{
    loop {
        let Some(header) = read_frame_header(recv, max_frame_size).await? else {
            return Ok(None);
        };
        if is_known_frame_type(header.frame_type) {
            return Ok(Some(header));
        }
        discard_payload(recv, header.payload_len).await?;
        on_skipped(header.wire_len())?;
    }
}

/// Reads a frame's payload.
pub async fn read_payload<R: FrameRead>(recv: &mut R, len: usize) -> Result<Bytes> {
    if len == 0 {
        return Ok(Bytes::new());
    }

    recv.read_payload_bytes(len).await
}

/// Discards a frame's payload without buffering it.
async fn discard_payload<R: FrameRead>(recv: &mut R, len: usize) -> Result<()> {
    // Unknown frames are rare, so the buffer lives on the heap: on the stack it would sit in every
    // future that reads frames, which are copied whenever a task is spawned or moved.
    let mut buffer = vec![0_u8; len.min(DISCARD_CHUNK)];
    let mut remaining = len;
    while remaining > 0 {
        let chunk = buffer
            .get_mut(..remaining.min(DISCARD_CHUNK))
            .ok_or_else(unexpected_eof)?;
        match recv.read_frame_bytes(chunk).await? {
            Some(read) => remaining = remaining.saturating_sub(read),
            None => return Err(unexpected_eof()),
        }
    }
    Ok(())
}

/// How a client call reads its response frames.
#[derive(Debug, Default)]
pub struct ResponseReading {
    /// The dictionaries the call accepts on compressed messages.
    pub(crate) accept: Accept,
    /// The connection to teach the answer in the call's ANSWER, when the request queried.
    pub(crate) learn: Option<Arc<ClientCompression>>,
    /// The decompressing state of stream-compressed responses, when the request offered them.
    pub(crate) stream: Option<Inflater>,
    /// The request direction to enable when the call's ANSWER accepts stream-compressed
    /// requests.
    pub(crate) enable_requests: Option<Arc<StreamEnable>>,
    /// The request direction to enable when the call's ANSWER accepts field-compressed
    /// requests.
    pub(crate) enable_fields: Option<Arc<StreamEnable>>,
    /// The requests of an optimistic call, until its ANSWER or STATUS decide it.
    pub(crate) replay: Option<Replay>,
    /// Set when the server refused the optimistic call, which the client then replays.
    pub(crate) refused: Option<Replay>,
    /// The connection to tell when an ANSWER accepts stream-compressed requests.
    pub(crate) optimism: Option<Arc<Optimism>>,
    /// The connection metadata set the request offered, which its ANSWER may confirm.
    pub(crate) connection_metadata: Option<OfferedSet>,
    /// An ANSWER, HEADERS, message or STATUS has arrived, after which no ANSWER may.
    pub(crate) answer_closed: bool,
    /// Where the response's `DATAGRAM_COUNT` is recorded, for a call that receives datagrams.
    pub(crate) datagrams: Announced,
    /// The response's `DATAGRAM_COUNT` has arrived, after which only a `STREAM_COUNT` and the
    /// STATUS may.
    pub(crate) counted: bool,
    /// The response's `STREAM_COUNT` has arrived, after which only the STATUS may.
    pub(crate) streams_counted: bool,
    /// Where the response's `STREAM_COUNT` is recorded, for a call that receives message streams.
    pub(crate) streams: Announced,
    /// Set when the call's ANSWER accepts request message streams.
    pub(crate) accepted: Option<Accepted>,
}

impl ResponseReading {
    /// Notes the first frame of the response that is not an ANSWER. On an optimistic call it
    /// must be the STATUS that settles the call: an accepted call is answered first.
    fn start(&mut self, frame_type: u64) -> Result<()> {
        let is_status = frame_type == frame_type::STATUS;
        if self.streams_counted && !is_status {
            return Err(Error::from(Status::internal(
                "response stream contained a frame after STREAM_COUNT",
            )));
        }
        if self.counted && !is_status && frame_type != frame_type::STREAM_COUNT {
            return Err(Error::from(Status::internal(
                "response stream contained a frame after DATAGRAM_COUNT",
            )));
        }
        if !self.answer_closed {
            self.answer_closed = true;
            if self.replay.is_some() && !is_status {
                return Err(Error::from(Status::internal(
                    "optimistic call responded without an ANSWER",
                )));
            }
        }
        Ok(())
    }

    /// Learns the call's `DATAGRAM_COUNT`, which may be followed only by a `STREAM_COUNT` and the
    /// STATUS. Like every frame but an ANSWER, it closes the ANSWER.
    fn datagram_count(&mut self, payload: &[u8]) -> Result<()> {
        self.start(frame_type::DATAGRAM_COUNT)?;
        let count = framing::decode_datagram_count(payload)
            .ok_or_else(|| Error::from(Status::internal(BAD_DATAGRAM_COUNT)))?;
        self.counted = true;
        self.datagrams.set(count);
        Ok(())
    }

    /// Learns the call's `STREAM_COUNT`, which may be followed only by the STATUS. Like every frame
    /// but an ANSWER, it closes the ANSWER.
    fn stream_count(&mut self, payload: &[u8]) -> Result<()> {
        self.start(frame_type::STREAM_COUNT)?;
        let count = framing::decode_stream_count(payload)
            .ok_or_else(|| Error::from(Status::internal(BAD_STREAM_COUNT)))?;
        self.streams_counted = true;
        self.streams.set(count);
        Ok(())
    }

    /// Learns the call's ANSWER: the shared dictionaries, the stored connection metadata set, and
    /// whether requests may be stream-compressed, which settles an optimistic call.
    fn answer(&mut self, answer: &RpcAnswer) -> Result<()> {
        if std::mem::replace(&mut self.answer_closed, true) {
            return Err(Error::from(Status::internal(
                "response stream contained an ANSWER after its first frame",
            )));
        }
        if let Some(connection) = self.learn.take() {
            connection.learn(&answer.dictionaries);
        }
        if let Some(offered) = self.connection_metadata.take() {
            offered.learn(answer.connection_metadata);
        }
        if let Some(requests) = self.enable_requests.take() {
            requests.enable(answer.stream_compression);
        }
        if let Some(fields) = self.enable_fields.take() {
            fields.enable(answer.field_compression);
        }
        if answer.message_streams
            && let Some(accepted) = &self.accepted
        {
            accepted.set();
        }
        if let Some(replay) = self.replay.take() {
            if !answer.stream_compression {
                return Err(Error::from(Status::internal(
                    "optimistic call answered without accepting stream compression",
                )));
            }
            replay.settle();
        }
        if answer.stream_compression
            && let Some(optimism) = &self.optimism
        {
            optimism.answered();
        }
        Ok(())
    }
}

/// Decodes a frame received on a response stream, decompressing a `ZSTD_MESSAGE` with the
/// dictionaries `reading` accepts and a `ZSTD_STREAM_MESSAGE` with its stream state. An ANSWER
/// and a `DATAGRAM_COUNT` are learned into `reading`, and a `STREAM_COUNT` is checked, and they
/// yield `None`.
///
/// A REQUEST frame has no place on a response stream.
pub fn decode_response_frame(
    frame_type: u64,
    payload: Bytes,
    reading: &mut ResponseReading,
    max_frame_size: usize,
) -> Result<Option<ResponseFrame>> {
    if frame_type == frame_type::ANSWER {
        reading.answer(&decode_payload::<RpcAnswer>(&payload)?)?;
        return Ok(None);
    }
    if frame_type == frame_type::DATAGRAM_COUNT {
        reading.datagram_count(&payload)?;
        return Ok(None);
    }
    if frame_type == frame_type::STREAM_COUNT {
        reading.stream_count(&payload)?;
        return Ok(None);
    }
    reading.start(frame_type)?;
    match frame_type {
        frame_type::MESSAGE => Ok(ResponseFrame::Message(payload)),
        frame_type::ZSTD_MESSAGE => inflate(&reading.accept, &payload, max_frame_size)
            .map(ResponseFrame::Message)
            .map_err(|rejected| rejected.into_error(Status::internal)),
        frame_type::ZSTD_STREAM_MESSAGE
        | frame_type::FIELD_MESSAGE
        | frame_type::ZSTD_FIELD_MESSAGE => reading
            .stream
            .as_mut()
            .ok_or_else(|| Error::from(Status::internal(NOT_STREAM_COMPRESSED)))?
            .decode_frame(frame_type, &payload, max_frame_size)
            .map(ResponseFrame::Message)
            .map_err(|rejected| rejected.into_error(Status::internal)),
        frame_type::HEADERS => decode_payload::<RpcHeaders>(&payload)
            .map(|headers| ResponseFrame::Headers(headers.metadata)),
        frame_type::PRIORITY_UPDATE => Err(Error::from(Status::internal(
            "response stream contained a PRIORITY_UPDATE frame",
        ))),
        frame_type::STATUS => {
            let status = decode_payload::<RpcStatus>(&payload)?;
            // Only a STATUS before any ANSWER of an optimistic call can refuse it.
            if let Some(replay) = reading.replay.take() {
                if status.refused_stream_compression {
                    if let Some(optimism) = &reading.optimism {
                        optimism.refused();
                    }
                    reading.refused = Some(replay);
                } else {
                    replay.settle();
                }
            }
            Ok(ResponseFrame::Status(Status::from(status)))
        }
        _ => Err(Error::from(Status::internal(
            "response stream contained a REQUEST frame",
        ))),
    }
    .map(Some)
}

/// Reads the next frame of a response stream, skipping unknown frames and learning its ANSWER,
/// or `None` at a clean end of stream.
pub async fn read_response_frame<R: FrameRead>(
    recv: &mut R,
    max_frame_size: usize,
    reading: &mut ResponseReading,
) -> Result<Option<ResponseFrame>> {
    loop {
        let Some(header) = next_known_header(recv, max_frame_size, &mut |_| Ok(())).await? else {
            return Ok(None);
        };
        // A frame that is rejected whatever its payload is not read: a REQUEST, a
        // PRIORITY_UPDATE, and a DATAGRAM_COUNT or STREAM_COUNT too long to be an integer.
        let payload = if matches!(
            header.frame_type,
            frame_type::REQUEST | frame_type::PRIORITY_UPDATE
        ) || bad_count_len(&header)
        {
            Bytes::new()
        } else {
            read_payload(recv, header.payload_len).await?
        };
        // The frame ended with its payload, whatever decoding it takes.
        let timing = if is_message_frame(header.frame_type) {
            recv.frame_timing()
        } else {
            None
        };
        if let Some(frame) =
            decode_response_frame(header.frame_type, payload, reading, max_frame_size)?
        {
            return Ok(Some(match (frame, timing) {
                (ResponseFrame::Message(body), Some(timing)) => {
                    ResponseFrame::TimedMessage(body, timing)
                }
                (frame, _) => frame,
            }));
        }
    }
}

/// Whether a frame of this type is a message, which the reader of a response hands on as one.
const fn is_message_frame(frame_type: u64) -> bool {
    matches!(
        frame_type,
        frame_type::MESSAGE
            | frame_type::ZSTD_MESSAGE
            | frame_type::ZSTD_STREAM_MESSAGE
            | frame_type::FIELD_MESSAGE
            | frame_type::ZSTD_FIELD_MESSAGE
    )
}

/// The error for a `DATAGRAM_COUNT` payload that is not exactly one variable-length integer.
const BAD_DATAGRAM_COUNT: &str = "DATAGRAM_COUNT payload is not one variable-length integer";

/// The error for a `STREAM_COUNT` payload that is not exactly one variable-length integer.
const BAD_STREAM_COUNT: &str = "STREAM_COUNT payload is not one variable-length integer";

/// Whether `header` is that of a `DATAGRAM_COUNT` or `STREAM_COUNT` whose payload is longer than
/// any integer, which no reader needs to read to reject it.
const fn bad_count_len(header: &FrameHeader) -> bool {
    matches!(
        header.frame_type,
        frame_type::DATAGRAM_COUNT | frame_type::STREAM_COUNT
    ) && header.payload_len > varint::MAX_LEN
}

/// A `ZSTD_STREAM_MESSAGE`, `FIELD_MESSAGE` or `ZSTD_FIELD_MESSAGE` in a direction whose
/// receiver enabled neither stream nor field compression.
const NOT_STREAM_COMPRESSED: &str =
    "stream-compressed message where stream compression is not enabled";

/// Reads the REQUEST frame that opens a request stream, skipping unknown frames.
///
/// Any other known frame first is a protocol error; the stream ending first is an unexpected EOF.
pub async fn read_request<R, F>(
    recv: &mut R,
    max_frame_size: usize,
    mut on_skipped: F,
) -> Result<RpcRequest>
where
    R: FrameRead,
    F: FnMut(usize) -> Result<()> + Send,
{
    let header = next_known_header(recv, max_frame_size, &mut on_skipped)
        .await?
        .ok_or_else(unexpected_eof)?;
    if header.frame_type != frame_type::REQUEST {
        return Err(invalid_argument(
            "request stream must begin with a REQUEST frame",
        ));
    }
    let payload = read_payload(recv, header.payload_len).await?;
    decode_payload::<RpcRequest>(&payload)
}

/// The counts a request stream ends with: how many datagrams and how many message streams its
/// sender sent in the direction, if it said.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// The `DATAGRAM_COUNT`.
    pub datagrams: Option<u64>,
    /// The `STREAM_COUNT`.
    pub streams: Option<u64>,
}

/// What a request stream holds after REQUEST: a message, or its end.
#[derive(Debug, PartialEq, Eq)]
pub enum RequestFrame {
    /// A request message.
    Message(Bytes),
    /// A clean end of the stream, with the counts it ended with, if it had any.
    End(Counts),
}

/// Reads the next request message after REQUEST on a request stream, skipping unknown frames, or
/// the clean end of the stream.
///
/// Each `PRIORITY_UPDATE` on the way is handed to `on_priority`, and charged to `on_skipped` like
/// an unknown frame. A `DATAGRAM_COUNT` and a `STREAM_COUNT`, in that order, must be followed by
/// the end of the stream, and their counts are reported with it.
/// Any other known frame is a protocol error, rejected before its payload is read. A
/// `ZSTD_MESSAGE` is decompressed with the dictionaries `accept` holds, and a
/// `ZSTD_STREAM_MESSAGE` with `stream`, the direction's state when the server enabled it.
pub async fn read_request_frame<R, F, P>(
    recv: &mut R,
    max_frame_size: usize,
    accept: &Accept,
    stream: Option<&mut Inflater>,
    mut on_skipped: F,
    mut on_priority: P,
) -> Result<RequestFrame>
where
    R: FrameRead,
    F: FnMut(usize) -> Result<()> + Send,
    P: FnMut(Priority) + Send,
{
    let header = loop {
        let Some(header) = next_known_header(recv, max_frame_size, &mut on_skipped).await? else {
            return Ok(RequestFrame::End(Counts::default()));
        };
        if header.frame_type != frame_type::PRIORITY_UPDATE {
            break header;
        }
        read_priority_update(recv, &header, &mut on_skipped, &mut on_priority).await?;
    };
    match header.frame_type {
        frame_type::MESSAGE => read_payload(recv, header.payload_len)
            .await
            .map(RequestFrame::Message),
        frame_type::DATAGRAM_COUNT | frame_type::STREAM_COUNT => {
            read_request_counts_and_end(recv, header, max_frame_size, &mut on_skipped)
                .await
                .map(RequestFrame::End)
        }
        frame_type::ZSTD_MESSAGE => {
            let payload = read_payload(recv, header.payload_len).await?;
            let message = inflate(accept, &payload, max_frame_size)
                .map_err(|rejected| rejected.into_error(Status::invalid_argument))?;
            Ok(RequestFrame::Message(message))
        }
        frame_type::ZSTD_STREAM_MESSAGE
        | frame_type::FIELD_MESSAGE
        | frame_type::ZSTD_FIELD_MESSAGE => {
            let Some(stream) = stream else {
                return Err(Error::from(Status::invalid_argument(NOT_STREAM_COMPRESSED)));
            };
            let payload = read_payload(recv, header.payload_len).await?;
            let message = stream
                .decode_frame(header.frame_type, &payload, max_frame_size)
                .map_err(|rejected| rejected.into_error(Status::invalid_argument))?;
            Ok(RequestFrame::Message(message))
        }
        frame_type::REQUEST => Err(invalid_argument(
            "request stream contained a second REQUEST",
        )),
        frame_type::HEADERS => Err(invalid_argument("request stream contained a HEADERS frame")),
        frame_type::STATUS => Err(invalid_argument("request stream contained a STATUS frame")),
        _ => Err(invalid_argument("request stream contained an ANSWER frame")),
    }
}

/// Reads to the end of a request stream, skipping unknown frames and handing each
/// `PRIORITY_UPDATE` to `on_priority`, which is charged to `on_skipped` like an unknown frame.
///
/// Any other known frame is a protocol error described by `unexpected`; it is rejected before its
/// payload is read. A `DATAGRAM_COUNT` and a `STREAM_COUNT` are no error, as long as the stream
/// ends after them, in that order. They are ignored: a request stream that has one message has no
/// datagrams or message streams to wait for.
pub async fn read_request_end<R, F, P>(
    recv: &mut R,
    max_frame_size: usize,
    mut on_skipped: F,
    mut on_priority: P,
    unexpected: &'static str,
) -> Result<()>
where
    R: FrameRead,
    F: FnMut(usize) -> Result<()> + Send,
    P: FnMut(Priority) + Send,
{
    loop {
        match next_known_header(recv, max_frame_size, &mut on_skipped).await? {
            Some(header) if header.frame_type == frame_type::PRIORITY_UPDATE => {
                read_priority_update(recv, &header, &mut on_skipped, &mut on_priority).await?;
            }
            Some(header)
                if matches!(
                    header.frame_type,
                    frame_type::DATAGRAM_COUNT | frame_type::STREAM_COUNT
                ) =>
            {
                return read_request_counts_and_end(recv, header, max_frame_size, &mut on_skipped)
                    .await
                    .map(|_| ());
            }
            Some(_) => return Err(invalid_argument(unexpected)),
            None => return Ok(()),
        }
    }
}

/// Reads the `PRIORITY_UPDATE` frame `header` and hands its priority to `on_priority`. The frame
/// is charged to `on_skipped`, so updates cannot keep a request stream busy for free.
async fn read_priority_update<R, F, P>(
    recv: &mut R,
    header: &FrameHeader,
    on_skipped: &mut F,
    on_priority: &mut P,
) -> Result<()>
where
    R: FrameRead,
    F: FnMut(usize) -> Result<()> + Send,
    P: FnMut(Priority) + Send,
{
    on_skipped(header.wire_len())?;
    let payload = read_payload(recv, header.payload_len).await?;
    let priority = framing::decode_priority_update(&payload)
        .map_err(|_| invalid_argument("PRIORITY_UPDATE payload is not an RpcPriority"))?;
    on_priority(priority);
    Ok(())
}

/// Reads the counts that end a request stream, from `header`, the `DATAGRAM_COUNT` or
/// `STREAM_COUNT` frame that starts them, and requires the stream to end after them, skipping
/// unknown frames. A `STREAM_COUNT` may follow a `DATAGRAM_COUNT`, and nothing may follow it.
/// Returns the counts the stream ended with.
async fn read_request_counts_and_end<R, F>(
    recv: &mut R,
    mut header: FrameHeader,
    max_frame_size: usize,
    on_skipped: &mut F,
) -> Result<Counts>
where
    R: FrameRead,
    F: FnMut(usize) -> Result<()> + Send,
{
    let mut counts = Counts::default();
    if header.frame_type == frame_type::DATAGRAM_COUNT {
        let payload = read_count_payload(recv, &header, BAD_DATAGRAM_COUNT).await?;
        counts.datagrams = Some(
            framing::decode_datagram_count(&payload)
                .ok_or_else(|| invalid_argument(BAD_DATAGRAM_COUNT))?,
        );
        match next_known_header(recv, max_frame_size, on_skipped).await? {
            None => return Ok(counts),
            Some(next) if next.frame_type == frame_type::STREAM_COUNT => header = next,
            Some(_) => {
                return Err(invalid_argument(
                    "request stream contained a frame after DATAGRAM_COUNT",
                ));
            }
        }
    }
    let payload = read_count_payload(recv, &header, BAD_STREAM_COUNT).await?;
    counts.streams = Some(
        framing::decode_stream_count(&payload).ok_or_else(|| invalid_argument(BAD_STREAM_COUNT))?,
    );
    match next_known_header(recv, max_frame_size, on_skipped).await? {
        Some(_) => Err(invalid_argument(
            "request stream contained a frame after STREAM_COUNT",
        )),
        None => Ok(counts),
    }
}

/// Reads the payload of the `DATAGRAM_COUNT` or `STREAM_COUNT` frame `header`, which is rejected
/// with `bad` unread when it is longer than any integer.
async fn read_count_payload<R: FrameRead>(
    recv: &mut R,
    header: &FrameHeader,
    bad: &'static str,
) -> Result<Bytes> {
    if bad_count_len(header) {
        return Err(invalid_argument(bad));
    }
    read_payload(recv, header.payload_len).await
}

/// Requires the response stream to end after its terminal status, skipping unknown frames.
///
/// What follows STATUS is classified by [`require_end`], like on every other path.
pub async fn drain_fin_after_terminal_status<R: FrameRead>(
    recv: &mut R,
    max_frame_size: usize,
) -> Result<()> {
    require_end(
        next_known_header(recv, max_frame_size, &mut |_| Ok(()))
            .await
            .transpose(),
    )
}

fn invalid_argument(message: &'static str) -> Error {
    Error::from(Status::invalid_argument(message))
}

async fn read_exact_body<R: FrameRead>(recv: &mut R, buf: &mut [u8]) -> Result<()> {
    if read_exact_or_eof(recv, buf).await? {
        Ok(())
    } else {
        Err(unexpected_eof())
    }
}

/// Fills `buf`, returning `false` if the stream ended before the first byte.
pub async fn read_exact_or_eof<R: FrameRead>(recv: &mut R, buf: &mut [u8]) -> Result<bool> {
    let total = buf.len();
    let mut remaining = buf;

    while !remaining.is_empty() {
        match recv.read_frame_bytes(remaining).await? {
            Some(0) => {}
            Some(read) => {
                remaining = std::mem::take(&mut remaining)
                    .split_at_mut_checked(read)
                    .map_or_else(Default::default, |(_, rest)| rest);
            }
            None if remaining.len() == total => return Ok(false),
            None => return Err(unexpected_eof()),
        }
    }

    Ok(true)
}

pub fn unexpected_eof() -> Error {
    Error::transport(io::Error::new(io::ErrorKind::UnexpectedEof, TruncatedFrame))
}

/// The source of the `UnexpectedEof` error of a stream that ended in the middle of a frame, which
/// tells it from an `UnexpectedEof` of the transport.
#[derive(Debug)]
struct TruncatedFrame;

impl std::fmt::Display for TruncatedFrame {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("stream ended in the middle of a frame")
    }
}

impl std::error::Error for TruncatedFrame {}

/// Reports a request stream that its peer finished in the middle of a frame as what it is, a
/// protocol error of the client on a connection that is still up, rather than as the transport
/// failure that [`unexpected_eof`] stands for. Other errors pass.
pub fn request_read_error(error: Error) -> Error {
    let truncated = match &error {
        Error::Transport(source) => source
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
            .is_some_and(<dyn std::error::Error + Send + Sync>::is::<TruncatedFrame>),
        _ => false,
    };
    if truncated {
        Error::from(Status::invalid_argument(
            "request stream ended in the middle of a frame",
        ))
    } else {
        error
    }
}

impl FrameWrite for crate::quic::QuicSendStream {
    async fn write_frame_chunks(&mut self, chunks: &mut [Bytes]) -> Result<()> {
        self.stream
            .write_all_chunks(chunks)
            .await
            .map_err(Error::transport)
    }

    fn set_stream_priority(&mut self, priority: i32) {
        crate::mux::MuxSendStream::set_priority(self, priority);
    }
}

impl ChunkSource for quinn::RecvStream {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>> {
        let chunk = self
            .read_chunk(usize::MAX, true)
            .await
            .map_err(Error::transport)?;
        Ok(chunk.map(|chunk| chunk.bytes))
    }

    async fn read_into(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        self.read(bytes).await.map_err(Error::transport)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::Chunked;
    use super::{
        Counts, FrameChunks, RequestFlow, RequestFrame, ResponseCodec, ResponseReading,
        drain_fin_after_terminal_status, next_known_header, read_frame_header, read_request,
        read_request_end, read_request_frame, read_response_frame, write_request_stream_flow,
    };
    use crate::compression::{Accept, MessageEncoder};
    use crate::framing::{
        self, DEFAULT_MAX_FRAME_SIZE, ResponseFrame, encode_frame, encode_message_frame,
        encode_protobuf_frame, frame_type,
    };
    use crate::test_io::{Chunks, Script, Sink};
    use crate::{Code, Metadata, RpcAnswer, RpcRequest, RpcStatus, Status};

    fn status_frame(status: Status) -> Vec<u8> {
        encode_protobuf_frame(
            frame_type::STATUS,
            &RpcStatus::from(status),
            DEFAULT_MAX_FRAME_SIZE,
        )
        .expect("status frame should encode")
    }

    fn grease(payload: usize) -> Vec<u8> {
        encode_frame(0x21, &vec![7; payload], DEFAULT_MAX_FRAME_SIZE)
            .expect("grease frame should encode")
    }

    #[tokio::test]
    async fn writer_assembles_a_batch_into_one_write() {
        let mut headers = Metadata::new();
        headers.insert("x-a".to_owned(), b"1".to_vec());
        let mut frames = vec![
            ResponseFrame::Headers(headers.clone()),
            ResponseFrame::message(&b"hi"[..]),
            ResponseFrame::message(Bytes::new()),
            ResponseFrame::Status(Status::ok()),
        ];
        let mut sink = Sink::default();
        super::write_response_frames(
            &mut sink,
            &mut frames,
            DEFAULT_MAX_FRAME_SIZE,
            &mut ResponseCodec::default(),
        )
        .await
        .expect("frames should write");

        assert_eq!(frames, []);
        assert_eq!(sink.0.len(), 1, "one write per batch");
        let mut wire = Script::new(sink.0.remove(0));
        for expected in [
            ResponseFrame::Headers(headers),
            ResponseFrame::message(&b"hi"[..]),
            ResponseFrame::message(Bytes::new()),
            ResponseFrame::Status(Status::ok()),
        ] {
            assert_eq!(
                read_response_frame(&mut wire, 1024, &mut ResponseReading::default())
                    .await
                    .expect("frame should read"),
                Some(expected)
            );
        }
        assert!(
            read_response_frame(&mut wire, 1024, &mut ResponseReading::default())
                .await
                .unwrap()
                .is_none()
        );
    }

    fn message_frame(body: &[u8]) -> Vec<u8> {
        encode_message_frame(body, DEFAULT_MAX_FRAME_SIZE).expect("message frame should encode")
    }

    #[tokio::test]
    async fn chunked_reader_serves_many_frames_from_one_chunk() {
        let wire = [
            message_frame(b"one"),
            message_frame(&[7; 100]),
            status_frame(Status::ok()),
        ]
        .concat();
        let mut recv = Chunked::new(Chunks::new([Bytes::from(wire)]));

        for expected in [
            ResponseFrame::message(&b"one"[..]),
            ResponseFrame::message(vec![7; 100]),
            ResponseFrame::Status(Status::ok()),
        ] {
            assert_eq!(
                read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                    .await
                    .unwrap(),
                Some(expected)
            );
        }
        assert!(
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap()
                .is_none()
        );
        // One read for the chunk, one that finds the end.
        assert_eq!(recv.source.chunk_reads, 2);
        assert_eq!(recv.source.direct_reads, 0);
    }

    #[tokio::test]
    async fn chunked_reader_hands_out_a_payload_inside_the_chunk_without_copying() {
        let wire = Bytes::from(message_frame(b"payload"));
        let memory = wire.as_ptr_range();
        let mut recv = Chunked::new(Chunks::new([wire]));

        let Some(ResponseFrame::Message(body)) =
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap()
        else {
            panic!("a message frame was written");
        };

        assert_eq!(&body[..], b"payload");
        assert!(
            memory.contains(&body.as_ptr()),
            "the payload shares the chunk"
        );
    }

    #[tokio::test]
    async fn chunked_reader_assembles_frames_that_span_chunks() {
        let body = vec![9_u8; 300];
        let wire = [message_frame(&body), message_frame(b"after")].concat();
        // Split inside the header, inside the payload, and between frames.
        let cuts = [1, 2, 150, 305];
        let mut chunks = Vec::new();
        let mut start = 0;
        for cut in cuts {
            chunks.push(Bytes::copy_from_slice(&wire[start..cut]));
            start = cut;
        }
        chunks.push(Bytes::copy_from_slice(&wire[start..]));
        let mut recv = Chunked::new(Chunks::new(chunks));

        assert_eq!(
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap(),
            Some(ResponseFrame::message(body))
        );
        assert_eq!(
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap(),
            Some(ResponseFrame::message(&b"after"[..]))
        );
        assert!(
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            recv.source.direct_reads > 0,
            "the payload tail is read directly"
        );
    }

    #[tokio::test]
    async fn chunked_reader_reports_a_stream_that_ends_inside_a_frame() {
        let mut wire = message_frame(&[1; 50]);
        wire.truncate(20);
        let mut recv = Chunked::new(Chunks::new([Bytes::from(wire)]));

        let error = read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
            .await
            .expect_err("a truncated frame must fail");

        assert_eq!(error.into_status().code(), Code::Unavailable);
    }

    #[test]
    fn writer_chains_large_messages_and_joins_small_ones() {
        let large = Bytes::from(vec![9_u8; super::COALESCE_MAX + 1]);
        let mut chunks = FrameChunks::with_capacity(DEFAULT_MAX_FRAME_SIZE, 0);
        chunks
            .message(Bytes::from_static(b"a"), &mut MessageEncoder::default())
            .unwrap();
        chunks
            .message(Bytes::from_static(b"b"), &mut MessageEncoder::default())
            .unwrap();
        chunks
            .message(large.clone(), &mut MessageEncoder::default())
            .unwrap();
        chunks
            .message(Bytes::from_static(b"c"), &mut MessageEncoder::default())
            .unwrap();
        chunks.seal_scratch();

        // The small frames and the large frame's header, the large payload, the last frame.
        assert_eq!(chunks.chunks.len(), 3);
        assert_eq!(
            chunks.chunks.get(1).map(|chunk| chunk.as_ptr()),
            Some(large.as_ptr()),
            "a large message is chained, not copied"
        );
    }

    #[test]
    fn writer_rejects_oversized_messages_before_writing() {
        let mut chunks = FrameChunks::with_capacity(3, 0);
        let error = chunks
            .message(Bytes::from_static(b"four"), &mut MessageEncoder::default())
            .expect_err("oversized message must fail");
        assert_eq!(error.into_status().code(), Code::ResourceExhausted);
        assert!(chunks.chunks.is_empty() && chunks.scratch.is_empty());
    }

    #[tokio::test]
    async fn request_and_first_message_share_one_write() {
        let request = RpcRequest::new("/svc/m");
        let mut sink = Sink::default();
        let mut body = crate::stream::from_iter([b"hi".to_vec()]);
        super::write_request_stream(
            &mut sink,
            &request,
            &mut body,
            DEFAULT_MAX_FRAME_SIZE,
            &mut MessageEncoder::default(),
            None,
        )
        .await
        .expect("request should write");

        assert_eq!(sink.0.len(), 1);
        let mut expected =
            encode_protobuf_frame(frame_type::REQUEST, &request, DEFAULT_MAX_FRAME_SIZE).unwrap();
        expected.extend(encode_message_frame(b"hi", DEFAULT_MAX_FRAME_SIZE).unwrap());
        assert_eq!(sink.0.remove(0), expected);
    }

    #[tokio::test]
    async fn headers_decode_with_any_varint_widths() {
        // MESSAGE with a 2-byte length, then HEADERS with a 2-byte type and 4-byte length.
        let wire = [
            &[0x00, 0x40, 0x02, b'h', b'i'][..],
            &[0x40, 0x02, 0x80, 0x00, 0x00, 0x00],
            &[0x03, 0x00],
        ]
        .concat();
        let mut recv = Script::new(wire);
        assert_eq!(
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap(),
            Some(ResponseFrame::message(&b"hi"[..]))
        );
        assert_eq!(
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap(),
            Some(ResponseFrame::Headers(Metadata::new()))
        );
        assert_eq!(
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap(),
            Some(ResponseFrame::Status(Status::ok()))
        );
        assert!(
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap()
                .is_none()
        );
    }

    fn answer_frame(answer: &RpcAnswer) -> Vec<u8> {
        encode_protobuf_frame(frame_type::ANSWER, answer, 1024).unwrap()
    }

    #[tokio::test]
    async fn the_answer_goes_out_first_with_the_first_frames_that_are_not_a_lone_status() {
        let answer = RpcAnswer {
            connection_metadata: 1,
            ..RpcAnswer::default()
        };
        let pending = || ResponseCodec {
            answer: Some(answer.clone()),
            ..ResponseCodec::default()
        };
        let write = |mut frames: Vec<ResponseFrame>, mut codec: ResponseCodec| async move {
            let mut sink = Sink::default();
            super::write_response_frames(&mut sink, &mut frames, 1024, &mut codec)
                .await
                .unwrap();
            (sink.0.concat(), codec)
        };

        // A lone STATUS goes unanswered, and the answer stays pending.
        let (wire, codec) = write(vec![ResponseFrame::Status(Status::ok())], pending()).await;
        assert_eq!(wire, status_frame(Status::ok()));
        assert!(codec.answer.is_some());

        // The first message takes it along, ahead of itself, once.
        let (wire, codec) = write(vec![ResponseFrame::message(&b"m"[..])], codec).await;
        assert_eq!(
            wire,
            [
                answer_frame(&answer),
                encode_message_frame(b"m", 1024).unwrap()
            ]
            .concat()
        );
        assert!(codec.answer.is_none());
        let (wire, _) = write(vec![ResponseFrame::message(&b"m"[..])], codec).await;
        assert_eq!(wire, encode_message_frame(b"m", 1024).unwrap());

        // No frames at all write the answer alone, and nothing without one.
        let (wire, codec) = write(Vec::new(), pending()).await;
        assert_eq!(wire, answer_frame(&answer));
        let (wire, _) = write(Vec::new(), codec).await;
        assert_eq!(wire, Vec::<u8>::new());
    }

    #[tokio::test]
    async fn readers_learn_the_answer_and_reject_it_out_of_place() {
        let answer = answer_frame(&RpcAnswer::default());
        let headers = encode_frame(frame_type::HEADERS, &[], 1024).unwrap();
        let message = encode_message_frame(b"m", 1024).unwrap();
        let read_all = |wire: Vec<u8>| async move {
            let mut recv = Script::new(wire);
            let mut reading = ResponseReading::default();
            let mut frames = Vec::new();
            loop {
                match read_response_frame(&mut recv, 1024, &mut reading).await {
                    Ok(Some(frame)) => frames.push(frame),
                    Ok(None) => return Ok(frames),
                    Err(error) => return Err(error.into_status()),
                }
            }
        };

        // The answer is not a frame of the call.
        let frames =
            read_all([answer.clone(), headers.clone(), status_frame(Status::ok())].concat())
                .await
                .unwrap();
        assert_eq!(
            frames,
            [
                ResponseFrame::Headers(Metadata::new()),
                ResponseFrame::Status(Status::ok())
            ]
        );

        // A second answer, or one after HEADERS or a message, is a protocol error.
        for wire in [
            [answer.clone(), answer.clone()].concat(),
            [headers.clone(), answer.clone()].concat(),
            [message.clone(), answer.clone()].concat(),
        ] {
            let status = read_all(wire).await.expect_err("misplaced ANSWER");
            assert_eq!(status.code(), Code::Internal);
        }
    }

    #[tokio::test]
    async fn unknown_and_grease_frames_are_skipped_anywhere_on_a_response() {
        let mut wire = grease(5);
        // An unknown field in HEADERS is ignored too.
        wire.extend(encode_frame(frame_type::HEADERS, &[0x10, 0x01], 1024).unwrap());
        wire.extend(encode_frame(0x1234, b"unknown", 1024).unwrap());
        wire.extend(encode_message_frame(b"m", 1024).unwrap());
        wire.extend(grease(0));
        wire.extend(status_frame(Status::unavailable("down")));
        wire.extend(grease(9));
        let mut recv = Script::new(wire);

        let mut frames = Vec::new();
        while let Some(frame) =
            read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .unwrap()
        {
            frames.push(frame);
        }
        assert_eq!(
            frames,
            [
                ResponseFrame::Headers(Metadata::new()),
                ResponseFrame::message(&b"m"[..]),
                ResponseFrame::Status(Status::unavailable("down")),
            ]
        );
    }

    #[tokio::test]
    async fn oversized_length_is_rejected_before_the_payload_is_read() {
        for frame_type in [frame_type::MESSAGE, 0x21] {
            // Declares 17 bytes against a limit of 16 and provides none of them.
            let mut recv = Script::with_read_size(vec![u8::try_from(frame_type).unwrap(), 17], 1);
            let error = read_frame_header(&mut recv, 16)
                .await
                .err()
                .expect("oversized frame must be rejected");
            assert_eq!(error.into_status().code(), Code::ResourceExhausted);
            assert_eq!(recv.served, 2, "only the header may be consumed");
        }

        // A 62-bit length cannot even be represented as an allocation.
        let mut recv = Script::new(vec![0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
        let error = read_frame_header(&mut recv, DEFAULT_MAX_FRAME_SIZE)
            .await
            .err()
            .expect("huge length must be rejected");
        assert_eq!(error.into_status().code(), Code::ResourceExhausted);
    }

    #[tokio::test]
    async fn a_frame_exactly_at_the_limit_is_accepted() {
        let mut recv = Script::new(encode_message_frame(&[9; 16], 16).unwrap());
        assert_eq!(
            read_response_frame(&mut recv, 16, &mut ResponseReading::default())
                .await
                .unwrap(),
            Some(ResponseFrame::message(vec![9; 16]))
        );
    }

    #[tokio::test]
    async fn stream_ending_inside_a_frame_is_unexpected_eof() {
        let whole = encode_message_frame(b"payload", 1024).unwrap();
        for cut in 1..whole.len() {
            let mut recv = Script::new(whole.get(..cut).unwrap().to_vec());
            let error = read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                .await
                .expect_err("a truncated frame must fail");
            assert_eq!(
                error.into_status().code(),
                Code::Unavailable,
                "cut at {cut}"
            );
        }
        // A cut inside a multi-byte header.
        for wire in [&[0x40][..], &[0x00, 0x40], &[0x80, 0x00, 0x00, 0x21, 0x40]] {
            let mut recv = Script::new(wire.to_vec());
            assert!(
                read_response_frame(&mut recv, 1024, &mut ResponseReading::default())
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn unknown_frames_report_their_wire_length() {
        let mut wire = grease(10);
        wire.extend(encode_frame(0x40, &[1, 2, 3], 1024).unwrap());
        wire.extend(encode_message_frame(b"m", 1024).unwrap());
        let mut recv = Script::new(wire);
        let mut skipped = Vec::new();
        let frame = read_request_frame(
            &mut recv,
            1024,
            &Accept::None,
            None,
            |len| {
                skipped.push(len);
                Ok(())
            },
            |_| {},
        )
        .await
        .unwrap();

        // 1 type + 1 length + 10 payload, then 2 type + 1 length + 3 payload.
        assert_eq!(skipped, [12, 6]);
        assert_eq!(frame, RequestFrame::Message(Bytes::from_static(b"m")));
    }

    #[tokio::test]
    async fn skipped_frames_can_fail_the_read() {
        let mut recv = Script::new([grease(10), grease(10)].concat());
        let error = read_request_frame(
            &mut recv,
            1024,
            &Accept::None,
            None,
            |_| Err(Status::resource_exhausted("too much").into()),
            |_| {},
        )
        .await
        .expect_err("budget failure should surface");
        assert_eq!(error.into_status().code(), Code::ResourceExhausted);
    }

    #[tokio::test]
    async fn request_streams_reject_misplaced_known_frames() {
        let request =
            encode_protobuf_frame(frame_type::REQUEST, &RpcRequest::new("/svc/m"), 1024).unwrap();
        let headers = encode_frame(frame_type::HEADERS, &[], 1024).unwrap();
        let answer = encode_frame(frame_type::ANSWER, &[], 1024).unwrap();
        let status = status_frame(Status::ok());
        let message = encode_message_frame(b"m", 1024).unwrap();

        // The first known frame must be REQUEST.
        for wire in [&headers, &message, &status_frame(Status::ok())] {
            let error = read_request(&mut Script::new(wire.clone()), 1024, |_| Ok(()))
                .await
                .expect_err("non-REQUEST first frame must fail");
            assert_eq!(error.into_status().code(), Code::InvalidArgument);
        }
        assert_eq!(
            read_request(&mut Script::new(request.clone()), 1024, |_| Ok(()))
                .await
                .unwrap(),
            RpcRequest::new("/svc/m")
        );

        // Afterwards only messages may follow.
        for wire in [&request, &headers, &answer, &status] {
            let error = read_request_frame(
                &mut Script::new(wire.clone()),
                1024,
                &Accept::None,
                None,
                |_| Ok(()),
                |_| {},
            )
            .await
            .expect_err("REQUEST, HEADERS, ANSWER and STATUS must be rejected");
            assert_eq!(error.into_status().code(), Code::InvalidArgument);
        }
    }

    #[tokio::test]
    async fn request_end_rejects_known_frames_without_reading_their_payload() {
        let mut recv = Script::with_read_size(
            [grease(1), vec![frame_type::MESSAGE.try_into().unwrap(), 9]].concat(),
            1,
        );
        let error = read_request_end(&mut recv, 1024, |_| Ok(()), |_| {}, "extra data")
            .await
            .expect_err("a known frame must be rejected");
        assert_eq!(error.into_status().message(), "extra data");
        assert_eq!(recv.served, 5, "the 9 payload bytes were never read");

        let mut recv = Script::new(grease(4));
        read_request_end(&mut recv, 1024, |_| Ok(()), |_| {}, "extra data")
            .await
            .expect("unknown frames are tolerated");
    }

    #[tokio::test]
    async fn only_unknown_frames_may_follow_a_terminal_status() {
        let mut recv = Script::new([grease(3), grease(0)].concat());
        drain_fin_after_terminal_status(&mut recv, 1024)
            .await
            .expect("unknown frames after STATUS are accepted");

        let mut recv = Script::new(encode_message_frame(b"late", 1024).unwrap());
        let error = drain_fin_after_terminal_status(&mut recv, 1024)
            .await
            .expect_err("a known frame after STATUS is a protocol error");
        let status = error.into_status();
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(
            status.message(),
            "response stream continued after terminal status"
        );
    }

    /// A frame cut off after STATUS is malformed trailing data, as on the generic stream path,
    /// not a retryable transport failure (see `data_after_the_terminal_status_is_classified_alike_everywhere`
    /// in `client`).
    #[tokio::test]
    async fn a_truncated_frame_after_a_terminal_status_is_malformed_trailing_data() {
        // One stray byte, then the end of the stream: half a frame header.
        let mut recv = Script::new(vec![0x00]);
        let status = drain_fin_after_terminal_status(&mut recv, 1024)
            .await
            .expect_err("a truncated frame must fail")
            .into_status();

        assert_eq!(status.code(), Code::Internal);
        assert_eq!(
            status.message(),
            "response stream contained malformed trailing data after terminal status"
        );
    }

    #[tokio::test]
    async fn request_frames_on_a_response_stream_are_internal_errors() {
        let wire =
            encode_protobuf_frame(frame_type::REQUEST, &RpcRequest::new("/s/m"), 1024).unwrap();
        let error = read_response_frame(
            &mut Script::new(wire),
            1024,
            &mut ResponseReading::default(),
        )
        .await
        .expect_err("REQUEST has no place on a response stream");
        assert_eq!(error.into_status().code(), Code::Internal);
    }

    fn count_frame(count: u64) -> Vec<u8> {
        let mut frame = Vec::new();
        framing::put_datagram_count_frame(&mut frame, count).expect("count should encode");
        frame
    }

    fn stream_count_frame(count: u64) -> Vec<u8> {
        let mut frame = Vec::new();
        framing::put_stream_count_frame(&mut frame, count).expect("count should encode");
        frame
    }

    /// The known frames of `wire`, as type and payload.
    async fn known_frames(wire: Vec<u8>) -> Vec<(u64, Vec<u8>)> {
        let mut recv = Script::new(wire);
        let mut frames = Vec::new();
        while let Some(header) = next_known_header(&mut recv, 1024, &mut |_| Ok(()))
            .await
            .expect("the wire should parse")
        {
            let payload = super::read_payload(&mut recv, header.payload_len)
                .await
                .expect("the payload should read");
            frames.push((header.frame_type, payload.to_vec()));
        }
        frames
    }

    /// Reads a request stream's frames, through the end.
    async fn read_request_frames(wire: Vec<u8>) -> crate::Result<Vec<RequestFrame>> {
        let mut recv = Script::new(wire);
        let mut frames = Vec::new();
        loop {
            let frame =
                read_request_frame(&mut recv, 1024, &Accept::None, None, |_| Ok(()), |_| {})
                    .await?;
            let end = matches!(frame, RequestFrame::End(_));
            frames.push(frame);
            if end {
                return Ok(frames);
            }
        }
    }

    #[tokio::test]
    async fn a_request_stream_may_end_with_a_datagram_count() {
        let message = message_frame(b"m");
        let one = RequestFrame::Message(Bytes::from_static(b"m"));
        // The count may stand anywhere the end may, with unknown frames around it, and may be
        // a non-minimal integer.
        let non_minimal = encode_frame(frame_type::DATAGRAM_COUNT, &[0x40, 0x03], 1024).unwrap();
        for (wire, expected) in [
            (
                [message.clone(), count_frame(2)].concat(),
                vec![one, RequestFrame::End(datagrams(2))],
            ),
            (count_frame(0), vec![RequestFrame::End(datagrams(0))]),
            (non_minimal, vec![RequestFrame::End(datagrams(3))]),
            (
                [grease(2), count_frame(300), grease(0)].concat(),
                vec![RequestFrame::End(datagrams(300))],
            ),
            (
                message,
                vec![
                    RequestFrame::Message(Bytes::from_static(b"m")),
                    RequestFrame::End(Counts::default()),
                ],
            ),
        ] {
            assert_eq!(read_request_frames(wire).await.unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn a_request_stream_rejects_a_malformed_or_misplaced_datagram_count() {
        let bad = |payload: &[u8]| encode_frame(frame_type::DATAGRAM_COUNT, payload, 1024).unwrap();
        let after = |frame: Vec<u8>| [count_frame(1), frame].concat();
        for (name, wire) in [
            ("empty", bad(&[])),
            ("two integers", bad(&[0x01, 0x01])),
            ("cut inside the integer", bad(&[0x40])),
            ("bytes after the integer", bad(&[0x41, 0x2c, 0x00])),
            ("a second count", after(count_frame(1))),
            ("a message", after(message_frame(b"m"))),
            (
                "a compressed message",
                after(encode_frame(frame_type::ZSTD_MESSAGE, &[], 1024).unwrap()),
            ),
            (
                "HEADERS",
                after(encode_frame(frame_type::HEADERS, &[], 1024).unwrap()),
            ),
            ("STATUS", after(status_frame(Status::ok()))),
            (
                "ANSWER",
                after(encode_frame(frame_type::ANSWER, &[], 1024).unwrap()),
            ),
            (
                "REQUEST",
                after(
                    encode_protobuf_frame(frame_type::REQUEST, &RpcRequest::new("/s/m"), 1024)
                        .unwrap(),
                ),
            ),
        ] {
            let error = read_request_frames(wire)
                .await
                .expect_err("the stream must be rejected");
            assert_eq!(error.into_status().code(), Code::InvalidArgument, "{name}");
        }
    }

    #[tokio::test]
    async fn a_request_stream_may_end_with_a_stream_count_after_its_datagram_count() {
        let one = || RequestFrame::Message(Bytes::from_static(b"m"));
        let non_minimal = encode_frame(frame_type::STREAM_COUNT, &[0x40, 0x03], 1024).unwrap();
        let streams = |count: u64| Counts {
            datagrams: None,
            streams: Some(count),
        };
        let both = |datagrams: u64, streams: u64| Counts {
            datagrams: Some(datagrams),
            streams: Some(streams),
        };
        for (wire, expected) in [
            (
                [message_frame(b"m"), stream_count_frame(2)].concat(),
                vec![one(), RequestFrame::End(streams(2))],
            ),
            // The count is read whatever its encoding.
            (non_minimal.clone(), vec![RequestFrame::End(streams(3))]),
            (
                [count_frame(2), stream_count_frame(1)].concat(),
                vec![RequestFrame::End(both(2, 1))],
            ),
            (
                [
                    count_frame(2),
                    grease(2),
                    stream_count_frame(300),
                    grease(0),
                ]
                .concat(),
                vec![RequestFrame::End(both(2, 300))],
            ),
            (
                [message_frame(b"m"), count_frame(0), non_minimal].concat(),
                vec![one(), RequestFrame::End(both(0, 3))],
            ),
        ] {
            assert_eq!(read_request_frames(wire).await.unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn a_request_stream_rejects_a_malformed_or_misplaced_stream_count() {
        let bad = |payload: &[u8]| encode_frame(frame_type::STREAM_COUNT, payload, 1024).unwrap();
        let after = |frame: Vec<u8>| [stream_count_frame(1), frame].concat();
        for (name, wire, expected) in [
            ("empty", bad(&[]), "STREAM_COUNT payload"),
            ("two integers", bad(&[0x01, 0x01]), "STREAM_COUNT payload"),
            (
                "cut inside the integer",
                bad(&[0x40]),
                "STREAM_COUNT payload",
            ),
            (
                "too long for an integer",
                bad(&[0; 9]),
                "STREAM_COUNT payload",
            ),
            (
                "bytes after a datagram count",
                [count_frame(1), bad(&[0x41, 0x2c, 0x00])].concat(),
                "STREAM_COUNT payload",
            ),
            (
                "a second count",
                after(stream_count_frame(1)),
                "frame after STREAM_COUNT",
            ),
            (
                "a datagram count",
                after(count_frame(1)),
                "frame after STREAM_COUNT",
            ),
            (
                "a message",
                after(message_frame(b"m")),
                "frame after STREAM_COUNT",
            ),
            (
                "STATUS",
                after(status_frame(Status::ok())),
                "frame after STREAM_COUNT",
            ),
            (
                "a datagram count after both",
                [count_frame(1), stream_count_frame(1), count_frame(1)].concat(),
                "frame after STREAM_COUNT",
            ),
            (
                "a message after a datagram count",
                [count_frame(1), message_frame(b"m")].concat(),
                "frame after DATAGRAM_COUNT",
            ),
        ] {
            let error = read_request_frames(wire)
                .await
                .expect_err("the stream must be rejected");
            let status = error.into_status();
            assert_eq!(status.code(), Code::InvalidArgument, "{name}");
            assert!(status.message().contains(expected), "{name}: {status:?}");
        }
    }

    #[tokio::test]
    async fn a_stream_count_too_long_for_an_integer_is_rejected_unread() {
        let mut wire = vec![frame_type::STREAM_COUNT.try_into().unwrap(), 9];
        wire.extend([0_u8; 9]);
        let mut recv = Script::with_read_size(wire, 1);
        let error = read_request_frame(&mut recv, 1024, &Accept::None, None, |_| Ok(()), |_| {})
            .await
            .expect_err("nine bytes are no integer");
        assert_eq!(error.into_status().code(), Code::InvalidArgument);
        assert_eq!(recv.served, 2, "the payload was never read");
    }

    #[tokio::test]
    async fn a_datagram_count_too_long_for_an_integer_is_rejected_unread() {
        let mut wire = vec![frame_type::DATAGRAM_COUNT.try_into().unwrap(), 9];
        wire.extend([0_u8; 9]);
        let mut recv = Script::with_read_size(wire, 1);
        let error = read_request_frame(&mut recv, 1024, &Accept::None, None, |_| Ok(()), |_| {})
            .await
            .expect_err("nine bytes are no integer");
        assert_eq!(error.into_status().code(), Code::InvalidArgument);
        assert_eq!(recv.served, 2, "the payload was never read");
    }

    #[tokio::test]
    async fn the_request_end_accepts_a_datagram_count_before_the_end_only() {
        let mut recv = Script::new([grease(1), count_frame(2), grease(1)].concat());
        read_request_end(&mut recv, 1024, |_| Ok(()), |_| {}, "extra data")
            .await
            .expect("a count then the end is no error");

        for wire in [
            [count_frame(2), message_frame(b"m")].concat(),
            [count_frame(2), count_frame(2)].concat(),
        ] {
            let error = read_request_end(
                &mut Script::new(wire),
                1024,
                |_| Ok(()),
                |_| {},
                "extra data",
            )
            .await
            .expect_err("a known frame after the count is an error");
            let status = error.into_status();
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(
                status.message(),
                "request stream contained a frame after DATAGRAM_COUNT"
            );
        }
        let error = read_request_end(
            &mut Script::new(encode_frame(frame_type::DATAGRAM_COUNT, &[], 1024).unwrap()),
            1024,
            |_| Ok(()),
            |_| {},
            "extra data",
        )
        .await
        .expect_err("an empty count is malformed");
        assert_eq!(error.into_status().code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn the_request_end_accepts_a_stream_count_after_the_datagram_count() {
        for wire in [
            [grease(1), stream_count_frame(2), grease(1)].concat(),
            [count_frame(2), stream_count_frame(2)].concat(),
        ] {
            read_request_end(
                &mut Script::new(wire),
                1024,
                |_| Ok(()),
                |_| {},
                "extra data",
            )
            .await
            .expect("the counts then the end are no error");
        }

        for (wire, expected) in [
            (
                [stream_count_frame(2), message_frame(b"m")].concat(),
                "request stream contained a frame after STREAM_COUNT",
            ),
            (
                [stream_count_frame(2), count_frame(2)].concat(),
                "request stream contained a frame after STREAM_COUNT",
            ),
            (
                [stream_count_frame(2), stream_count_frame(2)].concat(),
                "request stream contained a frame after STREAM_COUNT",
            ),
            (
                [count_frame(2), count_frame(2), stream_count_frame(2)].concat(),
                "request stream contained a frame after DATAGRAM_COUNT",
            ),
        ] {
            let error = read_request_end(
                &mut Script::new(wire),
                1024,
                |_| Ok(()),
                |_| {},
                "extra data",
            )
            .await
            .expect_err("a known frame after the counts is an error");
            let status = error.into_status();
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), expected);
        }
        let error = read_request_end(
            &mut Script::new(encode_frame(frame_type::STREAM_COUNT, &[], 1024).unwrap()),
            1024,
            |_| Ok(()),
            |_| {},
            "extra data",
        )
        .await
        .expect_err("an empty count is malformed");
        assert_eq!(error.into_status().code(), Code::InvalidArgument);
    }

    /// Reads a response stream's frames, through the end.
    async fn read_response_frames(
        wire: Vec<u8>,
        reading: &mut ResponseReading,
    ) -> crate::Result<Vec<ResponseFrame>> {
        let mut recv = Script::new(wire);
        let mut frames = Vec::new();
        while let Some(frame) = read_response_frame(&mut recv, 1024, reading).await? {
            frames.push(frame);
        }
        Ok(frames)
    }

    /// A `PRIORITY_UPDATE` belongs on a request stream: on a response stream it is a protocol
    /// error wherever it comes, whatever its payload.
    #[tokio::test]
    async fn a_response_rejects_a_priority_update() {
        let mut update = Vec::new();
        crate::framing::put_priority_update_frame(&mut update, crate::Priority::new(1, false))
            .unwrap();
        let headers = encode_frame(frame_type::HEADERS, &[], 1024).unwrap();
        for wire in [
            [update.clone(), status_frame(Status::ok())].concat(),
            [headers, message_frame(b"m"), update.clone()].concat(),
            [count_frame(3), update, status_frame(Status::ok())].concat(),
        ] {
            let error = read_response_frames(wire, &mut ResponseReading::default())
                .await
                .expect_err("a PRIORITY_UPDATE must fail the response");
            assert_eq!(error.into_status().code(), Code::Internal);
        }
    }

    #[tokio::test]
    async fn a_response_may_announce_its_datagrams_right_before_its_status() {
        let headers = encode_frame(frame_type::HEADERS, &[], 1024).unwrap();
        for wire in [
            [
                headers.clone(),
                message_frame(b"m"),
                count_frame(3),
                status_frame(Status::ok()),
            ]
            .concat(),
            // Without HEADERS, with unknown frames around the count.
            [
                grease(1),
                count_frame(3),
                grease(0),
                status_frame(Status::ok()),
            ]
            .concat(),
        ] {
            let announced = crate::datagram::Expected::default().announced();
            let mut reading = ResponseReading {
                datagrams: announced.clone(),
                ..ResponseReading::default()
            };
            let frames = read_response_frames(wire, &mut reading).await.unwrap();

            assert_eq!(frames.last(), Some(&ResponseFrame::Status(Status::ok())));
            assert!(
                !frames
                    .iter()
                    .any(|frame| matches!(frame, ResponseFrame::Message(m) if m.is_empty()))
            );
            assert_eq!(announced.get(), Some(3));
        }

        // A call that receives no datagrams reads the same frames and records nothing.
        let wire = [count_frame(3), status_frame(Status::ok())].concat();
        let frames = read_response_frames(wire, &mut ResponseReading::default())
            .await
            .unwrap();
        assert_eq!(frames, [ResponseFrame::Status(Status::ok())]);
    }

    #[tokio::test]
    async fn a_response_may_announce_its_message_streams_right_before_its_status() {
        let ok = status_frame(Status::ok());
        for wire in [
            [message_frame(b"m"), stream_count_frame(3), ok.clone()].concat(),
            // After the datagram count, around unknown frames, in any encoding.
            [
                count_frame(2),
                grease(1),
                encode_frame(frame_type::STREAM_COUNT, &[0x40, 0x03], 1024).unwrap(),
                grease(0),
                ok.clone(),
            ]
            .concat(),
        ] {
            let frames = read_response_frames(wire, &mut ResponseReading::default())
                .await
                .unwrap();
            // The count is no frame of the response.
            assert_eq!(frames.last(), Some(&ResponseFrame::Status(Status::ok())));
            assert!(frames.iter().all(|frame| !matches!(
                frame,
                ResponseFrame::Message(message) if message.is_empty()
            )));
        }

        let announced = crate::datagram::Expected::default().announced();
        let mut reading = ResponseReading {
            datagrams: announced.clone(),
            ..ResponseReading::default()
        };
        let wire = [count_frame(2), stream_count_frame(9), ok].concat();
        read_response_frames(wire, &mut reading).await.unwrap();
        assert_eq!(announced.get(), Some(2));
    }

    #[tokio::test]
    async fn a_response_rejects_a_malformed_or_misplaced_stream_count() {
        let bad = |payload: &[u8]| encode_frame(frame_type::STREAM_COUNT, payload, 1024).unwrap();
        let after = |frame: Vec<u8>| [stream_count_frame(1), frame].concat();
        for (name, wire) in [
            ("empty", bad(&[])),
            ("two integers", bad(&[0x01, 0x01])),
            ("cut inside the integer", bad(&[0x80, 0x00])),
            ("too long for an integer", bad(&[0; 9])),
            ("a second count", after(stream_count_frame(1))),
            ("a datagram count", after(count_frame(1))),
            ("a message", after(message_frame(b"m"))),
            (
                "HEADERS",
                after(encode_frame(frame_type::HEADERS, &[], 1024).unwrap()),
            ),
            (
                "ANSWER",
                after(encode_frame(frame_type::ANSWER, &[], 1024).unwrap()),
            ),
            (
                "a message after both",
                [count_frame(1), stream_count_frame(1), message_frame(b"m")].concat(),
            ),
            (
                "a datagram count after both",
                [count_frame(1), stream_count_frame(1), count_frame(1)].concat(),
            ),
        ] {
            let error = read_response_frames(wire, &mut ResponseReading::default())
                .await
                .expect_err("the stream must be rejected");
            assert_eq!(error.into_status().code(), Code::Internal, "{name}");
        }
    }

    #[tokio::test]
    async fn a_response_may_end_with_a_stream_count_alone() {
        let wire = [stream_count_frame(1), status_frame(Status::ok())].concat();
        let frames = read_response_frames(wire, &mut ResponseReading::default())
            .await
            .unwrap();
        assert_eq!(frames, [ResponseFrame::Status(Status::ok())]);
    }

    #[tokio::test]
    async fn a_response_rejects_a_malformed_or_misplaced_datagram_count() {
        let bad = |payload: &[u8]| encode_frame(frame_type::DATAGRAM_COUNT, payload, 1024).unwrap();
        let after = |frame: Vec<u8>| [count_frame(1), frame].concat();
        for (name, wire) in [
            ("empty", bad(&[])),
            ("two integers", bad(&[0x01, 0x01])),
            ("cut inside the integer", bad(&[0x80, 0x00])),
            ("too long for an integer", bad(&[0; 9])),
            ("a second count", after(count_frame(1))),
            ("a message", after(message_frame(b"m"))),
            (
                "HEADERS",
                after(encode_frame(frame_type::HEADERS, &[], 1024).unwrap()),
            ),
            (
                "ANSWER",
                after(encode_frame(frame_type::ANSWER, &[], 1024).unwrap()),
            ),
        ] {
            let error = read_response_frames(wire, &mut ResponseReading::default())
                .await
                .expect_err("the stream must be rejected");
            assert_eq!(error.into_status().code(), Code::Internal, "{name}");
        }
    }

    #[tokio::test]
    async fn a_status_is_written_with_the_count_of_the_datagrams_the_call_sent() {
        let written = |codec_datagrams, mut frames: Vec<ResponseFrame>| async move {
            let mut sink = Sink::default();
            let mut codec = ResponseCodec {
                datagrams: codec_datagrams,
                ..ResponseCodec::default()
            };
            super::write_response_frames(&mut sink, &mut frames, 1024, &mut codec)
                .await
                .expect("frames should write");
            assert_eq!(sink.0.len(), 1, "one write");
            known_frames(sink.0.remove(0)).await
        };
        let types = |frames: &[(u64, Vec<u8>)]| {
            frames
                .iter()
                .map(|(frame_type, _)| *frame_type)
                .collect::<Vec<_>>()
        };
        let message = || ResponseFrame::message(&b"m"[..]);
        let status = || ResponseFrame::Status(Status::ok());

        // The count is right before the STATUS, in the same write.
        let frames = written(3, vec![message(), status()]).await;
        assert_eq!(
            types(&frames),
            [
                frame_type::MESSAGE,
                frame_type::DATAGRAM_COUNT,
                frame_type::STATUS
            ]
        );
        assert_eq!(
            frames.get(1).map(|(_, payload)| payload.as_slice()),
            Some(&[3_u8][..])
        );
        // A call that sent none announces none, and a batch without the STATUS announces nothing.
        let frames = written(0, vec![message(), status()]).await;
        assert_eq!(types(&frames), [frame_type::MESSAGE, frame_type::STATUS]);
        let frames = written(3, vec![message()]).await;
        assert_eq!(types(&frames), [frame_type::MESSAGE]);
    }

    /// The counts of a request stream that ended with a `DATAGRAM_COUNT` of `count`.
    fn datagrams(count: u64) -> Counts {
        Counts {
            datagrams: Some(count),
            streams: None,
        }
    }

    /// The frames a request writer wrote, and how many datagrams its transport took.
    async fn write_datagram_request(room: usize, messages: usize) -> (Vec<(u64, Vec<u8>)>, usize) {
        use crate::MethodDelivery;
        use crate::datagram::Demux;
        use crate::test_io::Datagrams;

        // A datagram of seven bytes holds the flow ID and one four-byte message.
        let transport = Datagrams::new(7, room);
        let demux = Demux::client(transport.clone(), None, DEFAULT_MAX_FRAME_SIZE);
        let flow = demux
            .open_client_flow(
                crate::RpcKind::ClientStreaming,
                MethodDelivery::UNRELIABLE_REQUESTS,
                Accept::None,
            )
            .expect("the call gets a flow");
        let sender = flow.requests.expect("requests are unreliable");
        let mut request_flow = RequestFlow {
            datagrams: Some(sender),
            streams: None,
            accepted: crate::message_flow::Accepted::default(),
        };
        let mut body = crate::stream::from_iter(vec![vec![7_u8; 4]; messages]);
        let mut sink = Sink::default();
        write_request_stream_flow(
            &mut sink,
            &RpcRequest::new("/s/m"),
            &mut body,
            DEFAULT_MAX_FRAME_SIZE,
            &mut request_flow,
            &mut MessageEncoder::default(),
            None,
        )
        .await
        .expect("the request should write");
        let wire = sink.0.concat();
        let mut recv = Script::new(wire);
        let mut frames = Vec::new();
        while let Some(header) =
            next_known_header(&mut recv, DEFAULT_MAX_FRAME_SIZE, &mut |_| Ok(()))
                .await
                .expect("the wire should parse")
        {
            let payload = super::read_payload(&mut recv, header.payload_len)
                .await
                .unwrap();
            frames.push((header.frame_type, payload.to_vec()));
        }
        drop(flow.guard);
        (frames, transport.sent().len())
    }

    #[tokio::test]
    async fn a_request_stream_ends_with_the_count_of_the_datagrams_the_transport_took() {
        // Three messages, a datagram each; the transport takes two, and the third goes on the
        // stream, where it is not counted.
        let (frames, sent) = write_datagram_request(2, 3).await;
        assert_eq!(sent, 2);
        let types: Vec<u64> = frames.iter().map(|(frame_type, _)| *frame_type).collect();
        assert_eq!(
            types,
            [
                frame_type::REQUEST,
                frame_type::MESSAGE,
                frame_type::DATAGRAM_COUNT
            ]
        );
        assert_eq!(
            frames.last().map(|(_, payload)| payload.as_slice()),
            Some(&[2_u8][..])
        );

        // All of them taken: no message on the stream, and the count of all three.
        let (frames, sent) = write_datagram_request(3, 3).await;
        assert_eq!(sent, 3);
        let types: Vec<u64> = frames.iter().map(|(frame_type, _)| *frame_type).collect();
        assert_eq!(types, [frame_type::REQUEST, frame_type::DATAGRAM_COUNT]);
        assert_eq!(
            frames.last().map(|(_, payload)| payload.as_slice()),
            Some(&[3_u8][..])
        );
    }

    #[tokio::test]
    async fn a_request_stream_sends_no_count_when_no_datagram_was_sent() {
        // The transport takes none, so every message is on the stream.
        let (frames, sent) = write_datagram_request(0, 2).await;
        assert_eq!(sent, 0);
        let types: Vec<u64> = frames.iter().map(|(frame_type, _)| *frame_type).collect();
        assert_eq!(
            types,
            [
                frame_type::REQUEST,
                frame_type::MESSAGE,
                frame_type::MESSAGE
            ]
        );

        // A call with no messages sends none either.
        let (frames, sent) = write_datagram_request(2, 0).await;
        assert_eq!(sent, 0);
        let types: Vec<u64> = frames.iter().map(|(frame_type, _)| *frame_type).collect();
        assert_eq!(types, [frame_type::REQUEST]);
    }

    /// The frames a request writer wrote for `messages` droppable messages through a flow whose
    /// ANSWER accepted message streams if `accepted` is set, and the streams that arrived at the
    /// peer.
    async fn write_droppable_request(
        accepted: bool,
        messages: usize,
    ) -> (Vec<(u64, Vec<u8>)>, Vec<Vec<u8>>) {
        use crate::message_flow::{Accepted, StreamLink, StreamSender};

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let streams = StreamSender::new(
            StreamLink::native(client.clone(), 1),
            4,
            DEFAULT_MAX_FRAME_SIZE,
            None,
        )
        .expect("a sender");
        let flag = Accepted::default();
        if accepted {
            flag.set();
        }
        let mut flow = RequestFlow {
            datagrams: None,
            streams: Some(streams),
            accepted: flag,
        };
        let mut body = crate::stream::from_iter(vec![vec![7_u8; 4]; messages]);
        let mut sink = Sink::default();
        write_request_stream_flow(
            &mut sink,
            &RpcRequest::new("/s/m"),
            &mut body,
            DEFAULT_MAX_FRAME_SIZE,
            &mut flow,
            &mut MessageEncoder::default(),
            None,
        )
        .await
        .expect("the request should write");
        let mut recv = Script::new(sink.0.concat());
        let mut frames = Vec::new();
        while let Some(header) =
            next_known_header(&mut recv, DEFAULT_MAX_FRAME_SIZE, &mut |_| Ok(()))
                .await
                .expect("the wire should parse")
        {
            let payload = super::read_payload(&mut recv, header.payload_len)
                .await
                .unwrap();
            frames.push((header.frame_type, payload.to_vec()));
        }
        let mut arrived = Vec::new();
        if accepted {
            for _ in 0..messages {
                let mut recv = server.accept_uni().await.expect("a stream");
                arrived.push(recv.read_to_end(1024).await.expect("the stream ends"));
            }
        }
        (frames, arrived)
    }

    #[tokio::test]
    async fn droppable_requests_go_on_streams_once_accepted_and_end_with_their_count() {
        let (frames, arrived) = write_droppable_request(true, 3).await;
        let types: Vec<u64> = frames.iter().map(|(frame_type, _)| *frame_type).collect();
        // Nothing on the call's stream but the REQUEST and the count.
        assert_eq!(types, [frame_type::REQUEST, frame_type::STREAM_COUNT]);
        assert_eq!(
            frames.last().map(|(_, payload)| payload.as_slice()),
            Some(&[3_u8][..])
        );
        assert_eq!(arrived.len(), 3);
        for stream in arrived {
            assert_eq!(stream, [0x00, 0x04, 0x00, 0x04, 7, 7, 7, 7]);
        }
    }

    #[tokio::test]
    async fn droppable_requests_stay_on_the_call_stream_until_the_answer_accepts_streams() {
        let (frames, _) = write_droppable_request(false, 2).await;
        let types: Vec<u64> = frames.iter().map(|(frame_type, _)| *frame_type).collect();
        assert_eq!(
            types,
            [
                frame_type::REQUEST,
                frame_type::MESSAGE,
                frame_type::MESSAGE
            ]
        );
    }

    #[tokio::test]
    async fn a_supersede_by_group_reaches_the_requests_the_writer_had_already_taken() {
        use crate::BoxStream;
        use crate::message_flow::{Accepted, StreamLink, StreamSender};
        use crate::message_options::SupersedeFilter;
        use futures_util::StreamExt as _;

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let streams = StreamSender::new(
            StreamLink::native(client.clone(), 1),
            4,
            DEFAULT_MAX_FRAME_SIZE,
            None,
        )
        .expect("a sender");
        let handle = streams.supersede_handle();
        let accepted = Accepted::default();
        accepted.set();
        let mut flow = RequestFlow {
            datagrams: None,
            streams: Some(streams),
            accepted,
        };
        // The application's stream: the writer takes all four messages in one batch, and the
        // third is the first of group 2, which supersedes the groups before it as it is taken.
        // The first two are in the batch by then, and the fourth is of the older group again.
        let tag = |group: u64| crate::MessageOptions::new().with_group(group);
        let messages = [(1, 1_u8), (1, 2), (2, 3), (1, 4), (2, 5)];
        let supersede = handle.clone();
        let mut body: BoxStream<Vec<u8>> = Box::pin(futures_util::stream::iter(messages).map(
            move |(group, number)| {
                if number == 3 {
                    supersede.supersede_matching(&[SupersedeFilter::before_group(2)]);
                }
                supersede.set_message_options(tag(group));
                Ok(vec![number; 4])
            },
        ));
        let mut sink = Sink::default();
        write_request_stream_flow(
            &mut sink,
            &RpcRequest::new("/s/m"),
            &mut body,
            DEFAULT_MAX_FRAME_SIZE,
            &mut flow,
            &mut MessageEncoder::default(),
            None,
        )
        .await
        .expect("the request should write");

        // Only the messages of group 2 got a stream, and only they are announced.
        let mut recv = Script::new(sink.0.concat());
        let mut frames = Vec::new();
        while let Some(header) =
            next_known_header(&mut recv, DEFAULT_MAX_FRAME_SIZE, &mut |_| Ok(()))
                .await
                .expect("the wire should parse")
        {
            let payload = super::read_payload(&mut recv, header.payload_len)
                .await
                .unwrap();
            frames.push((header.frame_type, payload.to_vec()));
        }
        assert_eq!(
            frames,
            [
                (frame_type::REQUEST, frames[0].1.clone()),
                (frame_type::STREAM_COUNT, vec![2])
            ]
        );
        let mut arrived = Vec::new();
        for _ in 0..2 {
            let mut recv = server.accept_uni().await.expect("a stream");
            arrived.push(recv.read_to_end(1024).await.expect("the stream ends"));
        }
        arrived.sort();
        assert_eq!(
            arrived,
            [
                [0x00, 0x04, 0x00, 0x04, 3, 3, 3, 3],
                [0x00, 0x04, 0x00, 0x04, 5, 5, 5, 5]
            ]
        );
    }

    /// What a [`Recorder`] saw, in order.
    #[derive(Debug, PartialEq, Eq)]
    enum Written {
        Bytes(Vec<u8>),
        StreamPriority(i32),
    }

    /// A request stream that records its writes and the stream priorities it was given, and
    /// reports each write on `wrote`.
    struct Recorder {
        seen: Vec<Written>,
        wrote: tokio::sync::mpsc::UnboundedSender<()>,
    }

    #[allow(clippy::unused_async_trait_impl)]
    impl super::FrameWrite for Recorder {
        async fn write_frame_chunks(&mut self, chunks: &mut [Bytes]) -> crate::Result<()> {
            self.seen.push(Written::Bytes(
                chunks.iter().flat_map(|chunk| chunk.to_vec()).collect(),
            ));
            let _ = self.wrote.send(());
            Ok(())
        }

        fn set_stream_priority(&mut self, priority: i32) {
            self.seen.push(Written::StreamPriority(priority));
        }
    }

    fn priority_update(priority: crate::Priority) -> Vec<u8> {
        let mut frame = Vec::new();
        framing::put_priority_update_frame(&mut frame, priority).expect("an update encodes");
        frame
    }

    /// The priority changes of a streaming call go out in order with its messages: one made
    /// before the REQUEST right after it, in the first write, and later ones between the writes
    /// of messages, the latest only when several came while the writer was busy. The call's stream
    /// takes each one's transport priority as it is sent.
    #[tokio::test]
    async fn priority_changes_go_out_in_order_with_the_requests() {
        use crate::Priority;
        use crate::priority::{PriorityChanges, PriorityOrder, RequestPriority};
        use std::sync::Arc;

        let changes = PriorityChanges::default();
        let (messages, received) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        let mut body: crate::BoxStream<Vec<u8>> = Box::pin(futures_util::stream::unfold(
            received,
            |mut received| async move { received.recv().await.map(|message| (Ok(message), received)) },
        ));
        let (wrote, mut written) = tokio::sync::mpsc::unbounded_channel();
        let request = RpcRequest::new("/svc/m").with_kind(crate::RpcKind::BidirectionalStreaming);

        changes.set(Priority::new(6, true));
        messages.send(b"a".to_vec()).unwrap();
        let mut priority = RequestPriority::new(changes.clone(), Arc::default());
        let writer_request = request.clone();
        let writer = tokio::spawn(async move {
            let mut recorder = Recorder {
                seen: Vec::new(),
                wrote,
            };
            super::write_request_stream(
                &mut recorder,
                &writer_request,
                &mut body,
                DEFAULT_MAX_FRAME_SIZE,
                &mut MessageEncoder::default(),
                Some(&mut priority),
            )
            .await
            .map(|()| recorder.seen)
        });
        written.recv().await.expect("the first write");
        // The writer cannot run between these: it sends the latest only.
        changes.set(Priority::new(2, true));
        changes.set(Priority::new(1, true));
        written.recv().await.expect("the update");
        messages.send(b"b".to_vec()).unwrap();
        written.recv().await.expect("the second message");
        drop(messages);
        let seen = writer.await.unwrap().expect("the request should write");

        let order = PriorityOrder::default();
        let first = [
            encode_protobuf_frame(frame_type::REQUEST, &request, DEFAULT_MAX_FRAME_SIZE).unwrap(),
            priority_update(Priority::new(6, true)),
            encode_message_frame(b"a", DEFAULT_MAX_FRAME_SIZE).unwrap(),
        ]
        .concat();
        assert_eq!(
            seen,
            [
                Written::StreamPriority(order.order(Priority::new(6, true))),
                Written::Bytes(first),
                Written::StreamPriority(order.order(Priority::new(1, true))),
                Written::Bytes(priority_update(Priority::new(1, true))),
                Written::Bytes(encode_message_frame(b"b", DEFAULT_MAX_FRAME_SIZE).unwrap()),
            ]
        );
    }

    /// A call without priority changes writes just what it did before: the REQUEST and its
    /// messages.
    #[tokio::test]
    async fn a_request_without_priority_changes_has_no_updates() {
        let request = RpcRequest::new("/svc/m");
        let mut sink = Sink::default();
        let mut body = crate::stream::from_iter([b"hi".to_vec(), b"ho".to_vec()]);
        super::write_request_stream(
            &mut sink,
            &request,
            &mut body,
            DEFAULT_MAX_FRAME_SIZE,
            &mut MessageEncoder::default(),
            Some(&mut crate::priority::RequestPriority::new(
                crate::priority::PriorityChanges::default(),
                std::sync::Arc::default(),
            )),
        )
        .await
        .expect("request should write");
        let mut expected =
            encode_protobuf_frame(frame_type::REQUEST, &request, DEFAULT_MAX_FRAME_SIZE).unwrap();
        expected.extend(encode_message_frame(b"hi", DEFAULT_MAX_FRAME_SIZE).unwrap());
        expected.extend(encode_message_frame(b"ho", DEFAULT_MAX_FRAME_SIZE).unwrap());
        assert_eq!(sink.0.concat(), expected);
    }

    /// A request body of `messages` whose first message is not ready at once, so that the writer
    /// waits for it, and whose last one sets `change` on `changes` as the writer takes it. The
    /// writer takes that message and the end of the body in one go, after the wait.
    fn body_changing_at_its_end(
        messages: Vec<Vec<u8>>,
        changes: crate::priority::PriorityChanges,
        change: crate::Priority,
    ) -> crate::BoxStream<Vec<u8>> {
        let mut waited = false;
        let mut messages = messages.into_iter().peekable();
        Box::pin(futures_util::stream::poll_fn(move |context| {
            if !waited {
                waited = true;
                context.waker().wake_by_ref();
                return std::task::Poll::Pending;
            }
            let message = messages.next();
            if message.is_some() && messages.peek().is_none() {
                changes.set(change);
            }
            std::task::Poll::Ready(message.map(Ok))
        }))
    }

    /// A change made as the writer takes the last request message, with the end of the requests,
    /// still goes out, after the messages.
    #[tokio::test]
    async fn a_change_made_as_the_requests_end_goes_out() {
        use crate::Priority;
        use crate::priority::{PriorityChanges, PriorityOrder, RequestPriority};

        let changes = PriorityChanges::default();
        let change = Priority::new(2, false);
        let mut body =
            body_changing_at_its_end(vec![b"a".to_vec(), b"b".to_vec()], changes.clone(), change);
        let request = RpcRequest::new("/svc/m").with_kind(crate::RpcKind::BidirectionalStreaming);
        let (wrote, _written) = tokio::sync::mpsc::unbounded_channel();
        let mut recorder = Recorder {
            seen: Vec::new(),
            wrote,
        };
        super::write_request_stream(
            &mut recorder,
            &request,
            &mut body,
            DEFAULT_MAX_FRAME_SIZE,
            &mut MessageEncoder::default(),
            Some(&mut RequestPriority::new(
                changes,
                std::sync::Arc::default(),
            )),
        )
        .await
        .expect("the request should write");

        let messages = [
            encode_message_frame(b"a", DEFAULT_MAX_FRAME_SIZE).unwrap(),
            encode_message_frame(b"b", DEFAULT_MAX_FRAME_SIZE).unwrap(),
        ]
        .concat();
        assert_eq!(
            recorder.seen,
            [
                Written::Bytes(
                    encode_protobuf_frame(frame_type::REQUEST, &request, DEFAULT_MAX_FRAME_SIZE)
                        .unwrap()
                ),
                Written::Bytes(messages),
                Written::StreamPriority(PriorityOrder::default().order(change)),
                Written::Bytes(priority_update(change)),
            ]
        );
    }

    /// A change made as the writer of a call with a flow takes the last request message still
    /// goes out, ahead of the counts that end the frames of the call's stream.
    #[tokio::test]
    async fn a_change_made_as_flow_requests_end_goes_out_before_the_counts() {
        use crate::datagram::Demux;
        use crate::priority::{PriorityChanges, RequestPriority};
        use crate::test_io::Datagrams;
        use crate::{MethodDelivery, Priority};

        let transport = Datagrams::new(7, 4);
        let demux = Demux::client(transport.clone(), None, DEFAULT_MAX_FRAME_SIZE);
        let flow = demux
            .open_client_flow(
                crate::RpcKind::ClientStreaming,
                MethodDelivery::UNRELIABLE_REQUESTS,
                Accept::None,
            )
            .expect("the call gets a flow");
        let mut request_flow = RequestFlow {
            datagrams: Some(flow.requests.expect("requests are unreliable")),
            streams: None,
            accepted: crate::message_flow::Accepted::default(),
        };
        let changes = PriorityChanges::default();
        let change = Priority::new(2, false);
        let mut body = body_changing_at_its_end(vec![vec![7_u8; 4]; 2], changes.clone(), change);
        let mut sink = Sink::default();
        let counted = write_request_stream_flow(
            &mut sink,
            &RpcRequest::new("/s/m"),
            &mut body,
            DEFAULT_MAX_FRAME_SIZE,
            &mut request_flow,
            &mut MessageEncoder::default(),
            Some(&mut RequestPriority::new(
                changes,
                std::sync::Arc::default(),
            )),
        )
        .await
        .expect("the request should write");
        assert!(counted, "the datagrams are counted");
        assert_eq!(transport.sent().len(), 2, "both messages are datagrams");

        let mut recv = Script::new(sink.0.concat());
        let mut frames = Vec::new();
        while let Some(header) =
            next_known_header(&mut recv, DEFAULT_MAX_FRAME_SIZE, &mut |_| Ok(()))
                .await
                .expect("the wire should parse")
        {
            super::read_payload(&mut recv, header.payload_len)
                .await
                .unwrap();
            frames.push(header.frame_type);
        }
        assert_eq!(
            frames,
            [
                frame_type::REQUEST,
                frame_type::PRIORITY_UPDATE,
                frame_type::DATAGRAM_COUNT
            ]
        );
        drop(flow.guard);
    }
}

/// When the reads of a response stream returned, which a call that asked for message timing
/// reports with each message. The tests pause tokio's clock, so a pause between the parts of a
/// stream is exact and costs nothing.
#[cfg(test)]
mod timing_tests {
    use std::time::Duration;

    use super::{Chunked, FrameRead as _, ResponseReading, read_response_frame};
    use crate::framing::{
        DEFAULT_MAX_FRAME_SIZE, ResponseFrame, encode_frame, encode_message_frame,
        encode_protobuf_frame, frame_type,
    };
    use crate::test_io::Paced;
    use crate::{MessageTiming, Metadata, RpcHeaders, RpcStatus, Status};

    const PAUSE: Duration = Duration::from_millis(30);

    fn message_frame(size: usize) -> Vec<u8> {
        encode_message_frame(&vec![b'm'; size], DEFAULT_MAX_FRAME_SIZE).expect("a message frame")
    }

    fn headers_frame() -> Vec<u8> {
        encode_protobuf_frame(
            frame_type::HEADERS,
            &RpcHeaders {
                metadata: Metadata::from([("x-h".to_owned(), b"1".to_vec())]),
            },
            DEFAULT_MAX_FRAME_SIZE,
        )
        .expect("a headers frame")
    }

    fn status_frame() -> Vec<u8> {
        encode_protobuf_frame(
            frame_type::STATUS,
            &RpcStatus::from(Status::ok()),
            DEFAULT_MAX_FRAME_SIZE,
        )
        .expect("a status frame")
    }

    /// A reader of `source` that records arrivals, like a call that asked for them.
    fn timed_reader(source: Paced) -> Chunked<Paced> {
        let mut recv = Chunked::new(source);
        recv.record_arrivals();
        recv
    }

    async fn next(recv: &mut Chunked<Paced>) -> ResponseFrame {
        read_response_frame(
            recv,
            DEFAULT_MAX_FRAME_SIZE,
            &mut ResponseReading::default(),
        )
        .await
        .expect("a frame")
        .expect("not the end")
    }

    /// Reads the next frame, which must be a timed message.
    async fn next_timed(recv: &mut Chunked<Paced>) -> MessageTiming {
        match next(recv).await {
            ResponseFrame::TimedMessage(_, timing) => timing,
            other => panic!("expected a timed message, got {other:?}"),
        }
    }

    #[track_caller]
    fn check(timing: MessageTiming, wire_size: usize, later_bytes: usize, apart: Duration) {
        assert_eq!(
            (timing.wire_size, timing.later_bytes),
            (wire_size, later_bytes)
        );
        let took = timing.last_byte_at.duration_since(timing.first_byte_at);
        if apart.is_zero() {
            assert_eq!(took, Duration::ZERO, "the message came in one read");
        } else {
            assert!(took >= apart, "took {took:?}, less than {apart:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_message_written_in_two_parts_reports_the_pause_between_them() {
        // A payload past the header buffer, so the rest of it is read straight into the message.
        let frame = message_frame(100);
        let mut recv = timed_reader(Paced::split(&frame, PAUSE, &[10]));
        check(
            next_timed(&mut recv).await,
            frame.len(),
            frame.len() - 10,
            PAUSE,
        );

        // A payload the chunk holds is read from the chunk.
        let frame = message_frame(10);
        let mut recv = timed_reader(Paced::split(&frame, PAUSE, &[5]));
        check(
            next_timed(&mut recv).await,
            frame.len(),
            frame.len() - 5,
            PAUSE,
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_message_that_came_in_one_read_has_no_later_bytes() {
        let frame = message_frame(40);
        let mut recv = timed_reader(Paced::split(&frame, PAUSE, &[]));
        check(next_timed(&mut recv).await, frame.len(), 0, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_message_started_in_an_earlier_read_counts_from_that_read() {
        let (first, second) = (message_frame(20), message_frame(30));
        // Both frames come in one read, the second one's first byte included, and the rest of
        // the second after a pause.
        let data = [first.clone(), second.clone()].concat();
        let mut recv = timed_reader(Paced::split(&data, PAUSE, &[first.len() + 1]));
        check(next_timed(&mut recv).await, first.len(), 0, Duration::ZERO);
        // The second frame started in the read that brought the first.
        check(
            next_timed(&mut recv).await,
            second.len(),
            second.len() - 1,
            PAUSE,
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_large_message_counts_every_read_after_its_first() {
        // The payload is read in several reads straight into the message.
        let frame = message_frame(12 * 1024);
        let mut recv = timed_reader(Paced::split(&frame, PAUSE, &[5, 4096, 8192]));
        check(
            next_timed(&mut recv).await,
            frame.len(),
            frame.len() - 5,
            PAUSE * 3,
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_timing_of_a_message_leaves_out_the_frames_before_it() {
        let grease = encode_frame(0x21, &[7; 8], DEFAULT_MAX_FRAME_SIZE).expect("a frame");
        let headers = headers_frame();
        let frame = message_frame(40);
        // The unknown frame and the headers come first, then the message after a pause: its
        // times start at the read that brought it, not before.
        let before = [grease, headers].concat();
        let data = [before.clone(), frame.clone()].concat();
        let mut recv = timed_reader(Paced::split(&data, PAUSE, &[before.len()]));
        assert!(matches!(next(&mut recv).await, ResponseFrame::Headers(_)));
        check(next_timed(&mut recv).await, frame.len(), 0, Duration::ZERO);

        // The message starts in the read that brought the headers, so it counts from there.
        let mut recv = timed_reader(Paced::split(&data, PAUSE, &[before.len() + 3]));
        assert!(matches!(next(&mut recv).await, ResponseFrame::Headers(_)));
        check(
            next_timed(&mut recv).await,
            frame.len(),
            frame.len() - 3,
            PAUSE,
        );
    }

    #[tokio::test(start_paused = true)]
    async fn frames_that_are_not_messages_carry_no_timing() {
        let data = [headers_frame(), message_frame(4), status_frame()].concat();
        let mut recv = timed_reader(Paced::split(&data, PAUSE, &[]));
        assert!(matches!(next(&mut recv).await, ResponseFrame::Headers(_)));
        assert!(matches!(
            next(&mut recv).await,
            ResponseFrame::TimedMessage(..)
        ));
        assert!(matches!(next(&mut recv).await, ResponseFrame::Status(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_that_does_not_record_arrivals_yields_plain_messages() {
        let frame = message_frame(100);
        let mut recv = Chunked::new(Paced::split(&frame, PAUSE, &[10]));
        let ResponseFrame::Message(body) = next(&mut recv).await else {
            panic!("expected a plain message");
        };
        assert_eq!(body.len(), 100);
        assert!(recv.times.is_none());
    }
}
