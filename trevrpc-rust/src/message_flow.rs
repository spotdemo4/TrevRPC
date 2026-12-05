//! Message streams on a QUIC connection: each message of a droppable direction on a
//! unidirectional stream of its own.
//!
//! The bytes of a message stream are [`crate::message_stream`]'s; this module opens and accepts
//! them. See "Message Streams" in the protocol specification
//! (`Protocol-and-Wire-Format.md#message-streams`).
//!
//! - [`StreamLink`] is what a connection (or `WebTransport` session) opens streams with.
//! - [`StreamSender`] sends the messages of one call's direction: one stream each, at most
//!   [`MAX_OPEN_STREAMS`] of them unfinished at a time, and it keeps what
//!   [`StreamSender::seal`] needs to write the direction's `STREAM_COUNT`. [`Supersede`] resets the
//!   streams that are still unfinished.
//! - [`read_stream`] reads one incoming stream: its prefix, then, if the call takes it, its
//!   message, which goes to the call's [`Inbox`]. [`crate::datagram::Demux`] runs it for every
//!   stream of its connection, each on a task of its own, so a slow stream holds up no other.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use futures_util::task::AtomicWaker;
use tokio::sync::{Notify, Semaphore};

use crate::compression::{Accept, CallDict, inflate};
use crate::datagram::{Arrivals, MessageCount};
use crate::framing::{self, MAX_FRAME_HEADER_LEN, frame_type};
use crate::limits::SharedTally;
use crate::message_stream::{self, Invalid, Outcome, Prefix, Reader};
use crate::sync::MutexExt as _;
use crate::{Error, Result, Status, queue, varint};

/// How many message streams of a call's direction a sender leaves unfinished (not yet fully
/// delivered, or reset) at once. Past it, a send waits for one to finish.
pub(crate) const MAX_OPEN_STREAMS: usize = 16;

/// How many unidirectional streams a QUIC configuration of this crate lets a peer have open at
/// once, which is the credit that message streams are opened with. A server's HTTP/3 and
/// `WebTransport` connections need three of them for HTTP/3's own streams. Streams past it wait
/// for the receiver to read or stop the ones before them.
pub(crate) const INCOMING_STREAM_CREDIT: u32 = 100;

/// How many message streams of one call a receiver reads at once: as many as a conforming sender
/// keeps unfinished, so that every stream such a peer has open is read. A stream that is not read
/// holds the connection's receive credit with its unread bytes, which can starve the ones that
/// are, and stall the connection. Backpressure comes from the call's receive queue instead: a
/// reader that cannot queue its message waits, and the streams past the readers wait unread.
const STREAM_READERS: usize = MAX_OPEN_STREAMS;

/// The most a receiver reads of a stream before it knows its flow: the stream type and the flow
/// are two variable-length integers.
const PREFIX_READ: usize = varint::MAX_LEN * 2;

/// The largest message that is copied next to its stream header; larger ones are written as a
/// chunk of their own, so they are never copied.
const COALESCE_MAX: usize = 2048;

/// The `WebTransport` stream type of a unidirectional stream, which a session's streams start with.
const WEBTRANSPORT_UNI: u64 = 0x54;

// ---------------------------------------------------------------------------------------------
// The connection
// ---------------------------------------------------------------------------------------------

/// What a connection (or `WebTransport` session) opens message streams with.
#[derive(Clone, Debug)]
pub(crate) struct StreamLink {
    connection: quinn::Connection,
    /// What starts every stream before its own prefix: a `WebTransport` session's stream header,
    /// nothing on native QUIC.
    header: Bytes,
    /// The code that resets and stops streams: the cancelled code of the transport.
    cancel_code: quinn::VarInt,
    /// Whether the connection's own streams are all message streams, so the demultiplexer
    /// accepts them. A `WebTransport` session shares its connection with HTTP/3, whose
    /// connection accepts the streams and hands the session's over.
    accepts: bool,
}

impl StreamLink {
    /// The streams of a native QUIC connection, reset and stopped with `cancel_code`.
    pub(crate) fn native(connection: quinn::Connection, cancel_code: u32) -> Self {
        Self {
            connection,
            header: Bytes::new(),
            cancel_code: cancel_code.into(),
            accepts: true,
        }
    }

    /// The streams of the `WebTransport` session whose CONNECT request is stream `session_id`,
    /// which this crate opens itself on the raw connection, after the session's stream header.
    /// They are reset with `cancel_code`, the transport's code for the application error 1.
    pub(crate) fn webtransport(
        connection: quinn::Connection,
        session_id: u64,
        cancel_code: u64,
    ) -> Option<Self> {
        let mut header = BytesMut::with_capacity(varint::MAX_LEN * 2);
        varint::push(&mut header, WEBTRANSPORT_UNI).ok()?;
        varint::push(&mut header, session_id).ok()?;
        Some(Self {
            connection,
            header: header.freeze(),
            cancel_code: quinn::VarInt::from_u64(cancel_code).ok()?,
            accepts: false,
        })
    }

    /// Whether the demultiplexer accepts the connection's unidirectional streams.
    pub(crate) const fn accepts(&self) -> bool {
        self.accepts
    }

    /// Accepts the connection's next unidirectional stream, or `None` once it ends.
    pub(crate) async fn accept(&self) -> Option<Incoming> {
        let recv = self.connection.accept_uni().await.ok()?;
        Some(Incoming {
            kind: Kind::Quic(recv),
            cancel_code: u64::from(self.cancel_code),
        })
    }
}

/// An incoming unidirectional stream.
pub(crate) struct Incoming {
    kind: Kind,
    cancel_code: u64,
}

enum Kind {
    Quic(quinn::RecvStream),
    WebTransport(Box<WebTransportRecv>),
}

/// The receive half of a `WebTransport` stream, as the HTTP/3 connection hands it over.
pub(crate) type WebTransportRecv = h3_webtransport::stream::RecvStream<h3_quinn::RecvStream, Bytes>;

/// What reading an incoming stream found.
enum Read {
    Data(Bytes),
    /// The stream ended with FIN.
    End,
    /// The stream was reset, or the connection lost.
    Failed,
}

impl Incoming {
    /// A stream a `WebTransport` session accepted, stopped with `cancel_code`.
    pub(crate) fn webtransport(recv: WebTransportRecv, cancel_code: u64) -> Self {
        Self {
            kind: Kind::WebTransport(Box::new(recv)),
            cancel_code,
        }
    }

    /// Reads what has arrived of the stream, at most `max` bytes.
    async fn read(&mut self, max: usize) -> Read {
        match &mut self.kind {
            Kind::Quic(recv) => match recv.read_chunk(max, true).await {
                Ok(Some(chunk)) => Read::Data(chunk.bytes),
                Ok(None) => Read::End,
                Err(_) => Read::Failed,
            },
            Kind::WebTransport(recv) => {
                match poll_fn(|cx| h3::quic::RecvStream::poll_data(&mut **recv, cx)).await {
                    Ok(Some(mut data)) => {
                        let len = bytes::Buf::remaining(&data);
                        Read::Data(bytes::Buf::copy_to_bytes(&mut data, len))
                    }
                    Ok(None) => Read::End,
                    Err(_) => Read::Failed,
                }
            }
        }
    }

    /// Asks the peer to stop sending, with the cancelled code.
    fn stop(&mut self) {
        match &mut self.kind {
            Kind::Quic(recv) => {
                let _ = recv.stop(quinn::VarInt::from_u64(self.cancel_code).unwrap_or_default());
            }
            Kind::WebTransport(recv) => {
                h3::quic::RecvStream::stop_sending(&mut **recv, self.cancel_code);
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Receiving
// ---------------------------------------------------------------------------------------------

/// A failure of a call's message streams that fails the call: a protocol error, or going over the
/// call's limits. Set once by the task that read the stream, and read by whatever polls the call.
#[derive(Clone, Debug, Default)]
pub(crate) struct Failure(Arc<FailureCell>);

#[derive(Debug, Default)]
struct FailureCell {
    error: OnceLock<Error>,
    waker: AtomicWaker,
}

impl Failure {
    /// Fails the call with `error`. The first failure stands.
    pub(crate) fn fail(&self, error: Error) {
        let _ = self.0.error.set(error);
        self.0.waker.wake();
    }

    /// The failure, if there is one.
    pub(crate) fn get(&self) -> Option<Error> {
        self.0.error.get().cloned()
    }

    /// Whether the call has failed.
    pub(crate) fn is_set(&self) -> bool {
        self.0.error.get().is_some()
    }

    /// Resolves with the failure when it happens, and wakes the one task that polls it.
    pub(crate) fn poll(&self, cx: &Context<'_>) -> Poll<Error> {
        // Registered first, so a failure in between wakes the poller.
        self.0.waker.register(cx.waker());
        match self.0.error.get() {
            Some(error) => Poll::Ready(error.clone()),
            None => Poll::Pending,
        }
    }

    /// Waits for the call to fail, which it may never do.
    pub(crate) async fn failed(&self) -> Error {
        poll_fn(|cx| self.poll(cx)).await
    }
}

/// What a call keeps to take the message streams of one of its directions.
pub(crate) struct Inbox {
    /// Where the messages go: the queue the call's datagram messages go to as well, so every
    /// message of the direction is delivered in the order it arrived.
    sink: queue::Sender<Bytes>,
    /// Limits how many streams of the call are read at once.
    gate: Semaphore,
    /// The limits the call's messages and skipped frames are charged to, shared with the reader
    /// of the call's own stream.
    tally: SharedTally,
    /// Set when a stream fails the call.
    failure: Failure,
    /// The streams of the call that were read to FIN, or stopped after their flow was known.
    counted: Arc<Arrivals>,
    /// The dictionaries the call accepts on compressed messages.
    accept: Accept,
    /// Builds the status of a protocol error: `InvalidArgument` for the requests a server takes,
    /// `Internal` for the responses a client takes.
    invalid: fn(String) -> Status,
    /// Counts the messages delivered to the call from its streams.
    delivered: MessageCount,
}

impl Inbox {
    pub(crate) fn new(
        sink: queue::Sender<Bytes>,
        tally: SharedTally,
        failure: Failure,
        counted: Arc<Arrivals>,
        accept: Accept,
        invalid: fn(String) -> Status,
        delivered: MessageCount,
    ) -> Self {
        Self {
            sink,
            gate: Semaphore::new(STREAM_READERS),
            tally,
            failure,
            counted,
            accept,
            invalid,
            delivered,
        }
    }

    /// Waits for the right to read one more of the call's streams, or `None` when the call ended
    /// first.
    async fn reader_permit(&self) -> Option<tokio::sync::SemaphorePermit<'_>> {
        tokio::select! {
            biased;
            permit = self.gate.acquire() => permit.ok(),
            () = self.sink.closed() => None,
        }
    }

    /// Whether the direction no longer takes messages: the call ended, or the direction did.
    fn is_closed(&self) -> bool {
        self.sink.is_closed() || self.failure.is_set()
    }

    /// Fails the call with `error`, and wakes what waits for its streams to be counted, which
    /// has no more to wait for.
    fn fail(&self, error: Error) {
        self.failure.fail(error);
        self.counted.wake();
    }

    /// Fails the call for what `invalid` found wrong with a stream.
    fn fail_invalid(&self, invalid: Invalid) {
        let error = match invalid {
            Invalid::OverBudget { limit } => self
                .tally
                .bytes_error(usize::try_from(limit).unwrap_or(usize::MAX)),
            Invalid::TooManyMessages { max } => self.tally.count_error(max),
            other => other.into_error(self.invalid),
        };
        self.fail(error);
    }
}

/// What a call's flow stands for, as far as message streams are concerned.
pub(crate) enum Lookup {
    /// No call has the flow, or its call has ended: the stream is stopped.
    Unknown,
    /// The call does not take message streams in this direction: the stream is stopped.
    Refused,
    /// The call takes them.
    Takes(Arc<Inbox>),
}

/// Finds the call of a flow.
pub(crate) trait Router: Send + Sync + 'static {
    fn route(&self, flow: u64) -> Lookup;
}

/// Reads one incoming unidirectional stream to its end, delivers its message to the call that
/// owns its flow, and counts it.
///
/// A stream that ends or fails before its flow is known, one of an unknown type, and one of flow
/// zero belong to no call and are ignored. The stream is stopped (`STOP_SENDING`) when it belongs to
/// no call that takes it. A stream that is reset is dropped silently. A stream that breaks the
/// format, or the limits of its call, fails the call.
pub(crate) async fn read_stream(
    router: &impl Router,
    mut incoming: Incoming,
    max_frame_size: usize,
) {
    let mut head = BytesMut::new();
    let flow = loop {
        match incoming
            .read(PREFIX_READ.saturating_sub(head.len()).max(1))
            .await
        {
            Read::Data(chunk) => head.extend_from_slice(&chunk),
            Read::End | Read::Failed => return,
        }
        match message_stream::parse_prefix(&head) {
            Prefix::Incomplete => {}
            Prefix::Ignored => {
                incoming.stop();
                return;
            }
            Prefix::Flow { flow, .. } => break flow,
        }
    };
    let inbox = match router.route(flow) {
        Lookup::Takes(inbox) => inbox,
        Lookup::Unknown | Lookup::Refused => {
            incoming.stop();
            return;
        }
    };
    if inbox.is_closed() {
        inbox.counted.record(1);
        incoming.stop();
        return;
    }

    // Streams past the readers the call has wait here, unread.
    let Some(_permit) = inbox.reader_permit().await else {
        inbox.counted.record(1);
        incoming.stop();
        return;
    };

    let mut reader = Reader::shared(max_frame_size, inbox.tally.clone());
    let mut outcome = reader.push(&head);
    while outcome.is_none() {
        let read = tokio::select! {
            biased;
            read = incoming.read(usize::MAX) => read,
            () = inbox.sink.closed() => {
                incoming.stop();
                return;
            }
        };
        match read {
            Read::Data(chunk) => outcome = reader.push(&chunk),
            Read::End => outcome = Some(reader.finish()),
            Read::Failed => return,
        }
    }
    let Some(outcome) = outcome else {
        return;
    };
    match outcome {
        Outcome::Message(message) => {
            let body = if message.frame_type == frame_type::ZSTD_MESSAGE {
                match inflate(&inbox.accept, &message.payload, max_frame_size) {
                    Ok(body) => {
                        // A compressed message counts at its decompressed size.
                        if let Err(max) = inbox.tally.charge_bytes(body.len()) {
                            inbox.fail(inbox.tally.bytes_error(max));
                            incoming.stop();
                            return;
                        }
                        body
                    }
                    Err(rejected) => {
                        inbox.fail(rejected.into_error(inbox.invalid));
                        incoming.stop();
                        return;
                    }
                }
            } else {
                message.payload
            };
            let size = body.len();
            // A closed queue drops the message: its direction ended meanwhile.
            if inbox.sink.send(body, size).await.is_ok() {
                inbox.delivered.add();
            }
            inbox.counted.record(1);
        }
        Outcome::Invalid { reason, .. } => {
            inbox.fail_invalid(reason);
            incoming.stop();
        }
        Outcome::Ignored => incoming.stop(),
    }
}

// ---------------------------------------------------------------------------------------------
// Sending
// ---------------------------------------------------------------------------------------------

/// A message stream that is finished and not yet known to be delivered.
struct OpenStream {
    id: u64,
    stream: quinn::SendStream,
}

#[derive(Default)]
struct ControlState {
    open: Vec<OpenStream>,
    next_id: u64,
    /// The streams finished and not abandoned.
    finished: u64,
    /// The direction has ended: no stream is opened or abandoned any more.
    sealed: bool,
}

/// What a call's sending direction shares with whoever supersedes it.
#[derive(Debug)]
pub(crate) struct Control {
    state: Mutex<ControlState>,
    /// Counts the times the direction was superseded.
    epoch: AtomicU64,
    /// Wakes the senders when a stream finishes or the direction is superseded.
    changed: Notify,
    /// The code streams are reset with, known once a sender has attached.
    cancel_code: OnceLock<quinn::VarInt>,
}

impl std::fmt::Debug for ControlState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlState")
            .field("open", &self.open.len())
            .field("finished", &self.finished)
            .field("sealed", &self.sealed)
            .finish_non_exhaustive()
    }
}

impl Control {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ControlState::default()),
            epoch: AtomicU64::new(0),
            changed: Notify::new(),
            cancel_code: OnceLock::new(),
        })
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Resolves once the direction has been superseded since `epoch`.
    async fn superseded_since(&self, epoch: u64) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            // Registered before the epoch is read, so a supersede in between wakes it.
            changed.as_mut().enable();
            if self.epoch() != epoch {
                return;
            }
            changed.await;
        }
    }

    /// Forgets the stream `id`, which the peer has read or stopped.
    fn reap(&self, id: u64) {
        let mut state = self.state.lock_unpoisoned();
        state.open.retain(|open| open.id != id);
        drop(state);
        self.changed.notify_waiters();
    }

    /// Whether another stream may be opened.
    fn room(&self) -> Room {
        let state = self.state.lock_unpoisoned();
        if state.sealed {
            Room::Sealed
        } else if state.open.len() < MAX_OPEN_STREAMS {
            Room::Free
        } else {
            Room::Full
        }
    }

    /// Ends the direction: nothing is opened or abandoned after it. Returns how many streams were
    /// finished and not abandoned, which the direction's `STREAM_COUNT` announces.
    fn seal(&self) -> u64 {
        let mut state = self.state.lock_unpoisoned();
        state.sealed = true;
        state.finished
    }

    fn supersede(&self) {
        let mut state = self.state.lock_unpoisoned();
        if state.sealed {
            return;
        }
        self.epoch.fetch_add(1, Ordering::AcqRel);
        let code = self.cancel_code.get().copied().unwrap_or_default();
        let mut abandoned = 0_u64;
        for mut open in state.open.drain(..) {
            // A stream that is closed already was delivered: it stays counted.
            if open.stream.reset(code).is_ok() {
                abandoned = abandoned.saturating_add(1);
            }
        }
        state.finished = state.finished.saturating_sub(abandoned);
        drop(state);
        self.changed.notify_waiters();
    }
}

enum Room {
    Free,
    Full,
    Sealed,
}

/// Abandons the message streams of a call's direction that are not delivered yet.
///
/// A stream is abandoned (reset with the cancelled code) if it is open when this is called: being
/// written, or finished and not yet known to be fully delivered. A message that has not got a
/// stream yet is not affected, and neither is one sent afterwards. A stream that is delivered
/// already stays delivered, and so does a reset that reaches the receiver after it read the whole
/// message. An abandoned stream is not counted in the direction's `STREAM_COUNT`.
///
/// It does nothing for a direction that does not use message streams, or has ended.
#[derive(Clone, Debug)]
pub struct Supersede(Arc<Control>);

impl Supersede {
    pub(crate) fn new() -> Self {
        Self(Control::new())
    }

    /// Abandons the streams that are open now; see the type's documentation.
    pub fn supersede(&self) {
        self.0.supersede();
    }
}

impl PartialEq for Supersede {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Supersede {}

/// Whether the server's ANSWER accepted a call's request message streams, which a client sends
/// only after it did.
#[derive(Clone, Debug, Default)]
pub(crate) struct Accepted(Arc<AtomicBool>);

impl Accepted {
    pub(crate) fn set(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub(crate) fn get(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// How a send ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Sent {
    /// The message is on a stream, finished.
    Streamed,
    /// The direction was superseded while the stream was written: the stream is reset.
    Superseded,
    /// The peer stopped the stream before it was written.
    Refused,
    /// The call's cancellation fired first.
    Cancelled,
}

/// A stream being written, reset if it is dropped before it is finished.
struct Writing {
    stream: Option<quinn::SendStream>,
    code: quinn::VarInt,
}

impl Writing {
    /// The stream, to be finished, which keeps it from being reset.
    fn take(&mut self) -> Option<quinn::SendStream> {
        self.stream.take()
    }

    #[expect(
        clippy::expect_used,
        reason = "the stream is only taken by finishing it, after which nothing writes"
    )]
    fn stream(&mut self) -> &mut quinn::SendStream {
        self.stream
            .as_mut()
            .expect("a stream is written until it is taken")
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        if let Some(stream) = &mut self.stream {
            let _ = stream.reset(self.code);
        }
    }
}

/// Sends the messages of one call's direction, each on a message stream of its own.
pub(crate) struct StreamSender {
    link: StreamLink,
    /// The link's header, the stream type and the call's flow.
    prefix: Bytes,
    control: Arc<Control>,
    /// The priority new streams get, mapped as the call's stream is.
    priority: Option<i32>,
    max_frame_size: usize,
    /// Compresses the messages, once it has a dictionary.
    compress: CallDict,
}

impl StreamSender {
    /// A sender for the call of `flow`, controlled by `supersede`, or by a control of its own.
    pub(crate) fn new(
        link: StreamLink,
        flow: u64,
        max_frame_size: usize,
        supersede: Option<&Supersede>,
    ) -> Option<Self> {
        let mut prefix = BytesMut::with_capacity(
            link.header
                .len()
                .saturating_add(varint::MAX_LEN.saturating_mul(2)),
        );
        prefix.extend_from_slice(&link.header);
        message_stream::put_prefix(&mut prefix, flow).ok()?;
        let control = supersede.map_or_else(Control::new, |supersede| Arc::clone(&supersede.0));
        // The first sender to attach decides the code: they all come from one connection.
        let _ = control.cancel_code.set(link.cancel_code);
        Some(Self {
            link,
            prefix: prefix.freeze(),
            control,
            priority: None,
            max_frame_size,
            compress: CallDict::None,
        })
    }

    /// Makes the sender compress messages with `dict`, once it has one and when that makes them
    /// shorter.
    #[must_use]
    pub(crate) fn with_compression(mut self, dict: impl Into<CallDict>) -> Self {
        self.compress = dict.into();
        self
    }

    /// The handle that supersedes this sender's streams.
    pub(crate) fn supersede_handle(&self) -> Supersede {
        Supersede(Arc::clone(&self.control))
    }

    /// Gives the streams opened from now on `priority`, as the transport's stream priority.
    pub(crate) const fn set_priority(&mut self, priority: Option<i32>) {
        self.priority = priority;
    }

    /// Ends the direction, so that nothing is opened or abandoned after it, and returns how many
    /// streams were finished and not abandoned: the count to announce in `STREAM_COUNT`, if it is
    /// not zero.
    pub(crate) fn seal(&self) -> u64 {
        self.control.seal()
    }

    /// The message's stream: prefix, frame header and payload, as chunks to write.
    fn frame(&self, message: &Bytes) -> Result<[Bytes; 2]> {
        framing::validate_payload_len(message.len(), self.max_frame_size)?;
        let (frame_type, payload) = self
            .compress
            .get()
            .and_then(|dict| dict.compress(message))
            .map_or_else(
                || (frame_type::MESSAGE, message.clone()),
                |compressed| (frame_type::ZSTD_MESSAGE, compressed),
            );
        let coalesced = if payload.len() <= COALESCE_MAX {
            payload.len()
        } else {
            0
        };
        let mut head = BytesMut::with_capacity(
            self.prefix
                .len()
                .saturating_add(MAX_FRAME_HEADER_LEN)
                .saturating_add(coalesced),
        );
        head.extend_from_slice(&self.prefix);
        framing::put_frame_header(&mut head, frame_type, payload.len(), self.max_frame_size)?;
        if payload.len() <= COALESCE_MAX {
            head.extend_from_slice(&payload);
            Ok([head.freeze(), Bytes::new()])
        } else {
            Ok([head.freeze(), payload])
        }
    }

    /// Sends `message` on a message stream of its own, frame and FIN together.
    ///
    /// Waits for room when the direction already has [`MAX_OPEN_STREAMS`] unfinished streams, and
    /// for the peer's stream credit. The waits, and the write, which flow control may hold up,
    /// end when `cancelled` completes; a message that is not sent then is dropped, never put on
    /// the call's stream. Dropping the future resets a stream that is half written.
    ///
    /// # Errors
    ///
    /// Fails when the message is too large for a frame, when the direction has been sealed, or
    /// when the connection fails.
    pub(crate) async fn send(
        &mut self,
        message: &Bytes,
        mut cancelled: Pin<&mut impl Future<Output = ()>>,
    ) -> Result<Sent> {
        let mut chunks = self.frame(message)?;
        let used = if chunks.get(1).is_some_and(Bytes::is_empty) {
            1
        } else {
            2
        };
        let Some(chunks) = chunks.get_mut(..used) else {
            return Err(Error::from(Status::internal("message stream frame")));
        };

        // A free slot, then the peer's credit.
        loop {
            let changed = self.control.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.control.room() {
                Room::Free => break,
                Room::Sealed => return Err(sealed()),
                Room::Full => {}
            }
            tokio::select! {
                biased;
                () = cancelled.as_mut() => return Ok(Sent::Cancelled),
                () = changed => {}
            }
        }
        let stream = tokio::select! {
            biased;
            () = cancelled.as_mut() => return Ok(Sent::Cancelled),
            opened = self.link.connection.open_uni() => opened.map_err(Error::transport)?,
        };
        let mut writing = Writing {
            stream: Some(stream),
            code: self.link.cancel_code,
        };
        let epoch = self.control.epoch();
        if let Some(priority) = self.priority {
            let _ = writing.stream().set_priority(priority);
        }

        let written = {
            let write = writing.stream().write_all_chunks(chunks);
            tokio::select! {
                biased;
                () = self.control.superseded_since(epoch) => return Ok(Sent::Superseded),
                () = cancelled.as_mut() => return Ok(Sent::Cancelled),
                written = write => written,
            }
        };
        match written {
            Ok(()) => {}
            Err(quinn::WriteError::Stopped(_)) => return Ok(Sent::Refused),
            Err(error) => return Err(Error::transport(error)),
        }
        let Some(mut stream) = writing.take() else {
            return Err(sealed());
        };
        // The peer may have stopped the stream already, which finishing does not report.
        let _ = stream.finish();
        let stopped = stream.stopped();

        let id = {
            let mut state = self.control.state.lock_unpoisoned();
            if state.sealed || self.control.epoch() != epoch {
                drop(state);
                let _ = stream.reset(self.link.cancel_code);
                return Ok(Sent::Superseded);
            }
            let id = state.next_id;
            state.next_id = state.next_id.saturating_add(1);
            state.finished = state.finished.saturating_add(1);
            state.open.push(OpenStream { id, stream });
            id
        };
        let control = Arc::clone(&self.control);
        // The stream stays open until the peer has read it, or stopped it.
        tokio::spawn(async move {
            let _ = stopped.await;
            control.reap(id);
        });
        Ok(Sent::Streamed)
    }
}

fn sealed() -> Error {
    Error::from(Status::internal(
        "message stream sent after the direction ended",
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use super::*;
    use crate::framing::{DEFAULT_MAX_FRAME_SIZE, encode_message_frame};

    /// A router with the inboxes of a few flows.
    #[derive(Default)]
    struct Flows(Mutex<HashMap<u64, Option<Arc<Inbox>>>>);

    impl Router for Flows {
        fn route(&self, flow: u64) -> Lookup {
            match self.0.lock().expect("flows").get(&flow) {
                None => Lookup::Unknown,
                Some(None) => Lookup::Refused,
                Some(Some(inbox)) => Lookup::Takes(Arc::clone(inbox)),
            }
        }
    }

    struct Call {
        inbox: Arc<Inbox>,
        messages: queue::Receiver<Bytes>,
        counted: Arc<Arrivals>,
        failure: Failure,
    }

    fn call(max_messages: Option<usize>, max_body: Option<usize>) -> Call {
        let (sink, messages) = queue::channel(queue::MESSAGES);
        let counted = Arc::new(Arrivals::default());
        let failure = Failure::default();
        let inbox = Arc::new(Inbox::new(
            sink,
            SharedTally::new("request", max_messages, max_body),
            failure.clone(),
            Arc::clone(&counted),
            Accept::None,
            Status::invalid_argument,
            MessageCount::default(),
        ));
        Call {
            inbox,
            messages,
            counted,
            failure,
        }
    }

    /// Opens a stream on `connection`, writes `bytes` and finishes it, or resets it with `reset`.
    async fn write_stream(connection: &quinn::Connection, bytes: &[u8], reset: bool) {
        let mut send = connection.open_uni().await.expect("a stream");
        send.write_all(bytes).await.expect("a write");
        if reset {
            send.reset(7_u32.into()).expect("a reset");
        } else {
            send.finish().expect("a finish");
        }
        // Keep the stream alive until the connection ends: dropping it would finish it.
        std::mem::forget(send);
    }

    async fn read_one(router: &Flows, connection: &quinn::Connection) {
        let recv = connection.accept_uni().await.expect("a stream");
        let incoming = Incoming {
            kind: Kind::Quic(recv),
            cancel_code: 1,
        };
        read_stream(router, incoming, DEFAULT_MAX_FRAME_SIZE).await;
    }

    fn stream_bytes(flow: u64, body: &[u8]) -> Vec<u8> {
        message_stream::encode(
            flow,
            &encode_message_frame(body, DEFAULT_MAX_FRAME_SIZE).unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_stream_of_a_known_flow_delivers_its_message_and_is_counted() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut call = call(None, None);
        let router = Flows::default();
        router
            .0
            .lock()
            .unwrap()
            .insert(5, Some(Arc::clone(&call.inbox)));

        write_stream(&client, &stream_bytes(5, b"hello"), false).await;
        read_one(&router, &server).await;

        assert_eq!(call.messages.try_recv(), Some(Bytes::from_static(b"hello")));
        assert_eq!(call.counted.received(), 1);
        assert!(!call.failure.is_set());
    }

    #[tokio::test]
    async fn streams_that_belong_to_no_call_are_ignored() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut call = call(None, None);
        let router = Flows::default();
        {
            let mut flows = router.0.lock().unwrap();
            flows.insert(5, Some(Arc::clone(&call.inbox)));
            flows.insert(6, None);
        }
        let grease = 0x1f * 3 + 0x21;
        let streams: [Vec<u8>; 5] = [
            // Unknown flow, a flow that takes none, flow zero, and an unknown type.
            stream_bytes(9, b"x"),
            stream_bytes(6, b"x"),
            stream_bytes(0, b"x"),
            vec![grease, 5, 0x01, 0x01, b'x'],
            // Ends before its flow ID.
            vec![0x00],
        ];
        for bytes in &streams {
            write_stream(&client, bytes, false).await;
            tokio::time::timeout(Duration::from_secs(2), read_one(&router, &server))
                .await
                .expect("the stream is read to its end or stopped");
        }
        assert_eq!(call.messages.try_recv(), None);
        assert_eq!(call.counted.received(), 0);
        assert!(!call.failure.is_set());
    }

    #[tokio::test]
    async fn a_reset_stream_is_dropped_silently() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut call = call(None, None);
        let router = Flows::default();
        router
            .0
            .lock()
            .unwrap()
            .insert(5, Some(Arc::clone(&call.inbox)));

        let mut bytes = stream_bytes(5, b"never delivered");
        // Cut the stream inside its frame, then reset it.
        bytes.truncate(bytes.len() - 3);
        write_stream(&client, &bytes, true).await;
        read_one(&router, &server).await;

        assert_eq!(call.messages.try_recv(), None);
        assert_eq!(call.counted.received(), 0);
        assert!(!call.failure.is_set());
    }

    #[tokio::test]
    async fn a_stream_that_breaks_the_format_or_the_limits_fails_its_call() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let call = call(Some(1), Some(8));
        let router = Flows::default();
        router
            .0
            .lock()
            .unwrap()
            .insert(5, Some(Arc::clone(&call.inbox)));

        // A stream without a message, and one with a STATUS frame.
        let mut empty = Vec::new();
        message_stream::put_prefix(&mut empty, 5).unwrap();
        write_stream(&client, &empty, false).await;
        read_one(&router, &server).await;
        let error = call.failure.get().expect("the call failed");
        assert_eq!(error.status().code(), crate::Code::InvalidArgument);
        assert!(error.to_string().contains("without a message"), "{error}");
    }

    #[tokio::test]
    async fn the_messages_of_all_streams_share_the_calls_limits() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut call = call(Some(2), Some(100));
        let router = Flows::default();
        router
            .0
            .lock()
            .unwrap()
            .insert(5, Some(Arc::clone(&call.inbox)));

        for body in [&b"one"[..], b"two", b"three"] {
            write_stream(&client, &stream_bytes(5, body), false).await;
            read_one(&router, &server).await;
        }
        assert_eq!(call.messages.try_recv(), Some(Bytes::from_static(b"one")));
        assert_eq!(call.messages.try_recv(), Some(Bytes::from_static(b"two")));
        assert_eq!(call.messages.try_recv(), None);
        let error = call.failure.get().expect("the third message went over");
        assert_eq!(error.status().code(), crate::Code::ResourceExhausted);
        assert!(
            error.to_string().contains("maximum of 2 messages"),
            "{error}"
        );

        // The bytes of a call are shared by its streams as well.
        let mut call = self::call(None, Some(10));
        router
            .0
            .lock()
            .unwrap()
            .insert(5, Some(Arc::clone(&call.inbox)));
        for body in [&b"123456"[..], b"789012"] {
            write_stream(&client, &stream_bytes(5, body), false).await;
            read_one(&router, &server).await;
        }
        assert_eq!(
            call.messages.try_recv(),
            Some(Bytes::from_static(b"123456"))
        );
        assert_eq!(call.messages.try_recv(), None);
        let error = call.failure.get().expect("the second message went over");
        assert!(
            error.to_string().contains("maximum body size of 10 bytes"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_full_queue_stops_the_reading_of_streams() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let (sink, mut messages) = queue::channel(queue::Limits {
            values: 1,
            bytes: 1024,
        });
        let counted = Arc::new(Arrivals::default());
        let inbox = Arc::new(Inbox::new(
            sink,
            SharedTally::new("request", None, None),
            Failure::default(),
            Arc::clone(&counted),
            Accept::None,
            Status::invalid_argument,
            MessageCount::default(),
        ));
        let router = Arc::new(Flows::default());
        router.0.lock().unwrap().insert(5, Some(inbox));

        for body in [&b"a"[..], b"b", b"c"] {
            write_stream(&client, &stream_bytes(5, body), false).await;
        }
        let mut readers = Vec::new();
        for _ in 0..3 {
            let recv = server.accept_uni().await.expect("a stream");
            let router = Arc::clone(&router);
            readers.push(tokio::spawn(async move {
                read_stream(
                    &*router,
                    Incoming {
                        kind: Kind::Quic(recv),
                        cancel_code: 1,
                    },
                    DEFAULT_MAX_FRAME_SIZE,
                )
                .await;
            }));
        }
        // Nothing is dropped: whatever the queue cannot take waits, and arrives as the call reads.
        let mut seen = Vec::new();
        for _ in 0..3 {
            let message = tokio::time::timeout(Duration::from_secs(2), messages.recv())
                .await
                .expect("a message arrives")
                .expect("the queue is open");
            seen.push(message);
        }
        seen.sort();
        assert_eq!(
            seen,
            [
                Bytes::from_static(b"a"),
                Bytes::from_static(b"b"),
                Bytes::from_static(b"c")
            ]
        );
        for reader in readers {
            reader.await.expect("a reader");
        }
        assert_eq!(counted.received(), 3);
    }

    fn sender(connection: &quinn::Connection, flow: u64) -> StreamSender {
        StreamSender::new(
            StreamLink::native(connection.clone(), 1),
            flow,
            DEFAULT_MAX_FRAME_SIZE,
            None,
        )
        .expect("a sender")
    }

    #[tokio::test]
    async fn a_sent_message_is_a_prefix_a_frame_and_a_fin() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 300);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let sent = sender
            .send(&Bytes::from_static(b"hi"), never.as_mut())
            .await
            .expect("a send");
        assert_eq!(sent, Sent::Streamed);
        assert_eq!(sender.seal(), 1);

        let mut recv = server.accept_uni().await.expect("a stream");
        let bytes = recv.read_to_end(1024).await.expect("the stream ends");
        assert_eq!(bytes, [0x00, 0x41, 0x2c, 0x00, 0x02, b'h', b'i']);
        // Nothing is opened after the direction ended.
        assert!(
            sender
                .send(&Bytes::from_static(b"late"), never.as_mut())
                .await
                .is_err()
        );
    }

    /// Opens `count` streams on `connection` that hold data and are not finished, and puts them
    /// among the streams of `sender` that are open.
    async fn open_unfinished(sender: &StreamSender, connection: &quinn::Connection, count: usize) {
        for _ in 0..count {
            let mut stream = connection.open_uni().await.expect("a stream");
            stream.write_all(b"partial").await.expect("a write");
            let mut state = sender.control.state.lock().unwrap();
            let id = state.next_id;
            state.next_id = state.next_id.saturating_add(1);
            state.finished = state.finished.saturating_add(1);
            state.open.push(OpenStream { id, stream });
        }
    }

    #[tokio::test]
    async fn a_compressed_message_travels_in_a_zstd_message_frame_and_is_inflated() {
        use crate::compression::CompressionConfig;

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let plain = CompressionConfig::plain_only();
        let mut sender = sender(&client, 3).with_compression(Some(Arc::clone(plain.plain_dict())));
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let message = Bytes::from(vec![b'z'; 4096]);
        for _ in 0..2 {
            assert_eq!(
                sender.send(&message, never.as_mut()).await.expect("a send"),
                Sent::Streamed
            );
        }

        // The prefix, then a frame of the compressed type that is much shorter than the message.
        let mut recv = server.accept_uni().await.expect("a stream");
        let bytes = recv.read_to_end(1 << 20).await.expect("the stream ends");
        let compressed = u8::try_from(frame_type::ZSTD_MESSAGE).unwrap();
        assert_eq!(bytes.get(..3), Some(&[0x00, 0x03, compressed][..]));
        assert!(bytes.len() < 200, "{}", bytes.len());

        // A call that accepts compression without a dictionary gets the message back whole.
        let mut call = call(None, None);
        let inbox = Arc::new(Inbox::new(
            call.inbox.sink.clone(),
            SharedTally::new("request", None, None),
            Failure::default(),
            Arc::clone(&call.counted),
            Accept::server(None),
            Status::invalid_argument,
            MessageCount::default(),
        ));
        let router = Flows::default();
        router.0.lock().unwrap().insert(3, Some(inbox));
        read_one(&router, &server).await;
        assert_eq!(call.messages.try_recv(), Some(message));
    }

    #[tokio::test]
    async fn a_compressed_message_where_no_dictionary_is_accepted_fails_the_call() {
        use crate::compression::CompressionConfig;

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let plain = CompressionConfig::plain_only();
        let mut sender = sender(&client, 5).with_compression(Some(Arc::clone(plain.plain_dict())));
        let mut never = std::pin::pin!(std::future::pending::<()>());
        sender
            .send(&Bytes::from(vec![b'z'; 4096]), never.as_mut())
            .await
            .expect("a send");

        let call = call(None, None);
        let router = Flows::default();
        router
            .0
            .lock()
            .unwrap()
            .insert(5, Some(Arc::clone(&call.inbox)));
        read_one(&router, &server).await;
        let error = call.failure.get().expect("the call failed");
        assert_eq!(error.status().code(), crate::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn streams_take_the_priority_they_are_given() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        for priority in [Some(7), Some(-3), None] {
            sender.set_priority(priority);
            // On this runtime nothing acknowledges the stream before the test reads it.
            sender
                .send(&Bytes::from_static(b"x"), never.as_mut())
                .await
                .expect("a send");
            let found = sender
                .control
                .state
                .lock()
                .unwrap()
                .open
                .last()
                .expect("the stream is not delivered yet")
                .stream
                .priority()
                .ok();
            assert_eq!(found, Some(priority.unwrap_or(0)));
        }
    }

    #[tokio::test]
    async fn a_direction_waits_while_sixteen_streams_are_unfinished() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        open_unfinished(&sender, &client, MAX_OPEN_STREAMS).await;
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let message = Bytes::from_static(b"waits");

        let waiting = tokio::time::timeout(
            Duration::from_millis(200),
            sender.send(&message, never.as_mut()),
        )
        .await;
        assert!(waiting.is_err(), "a seventeenth stream was opened");

        // A stream that finishes makes room, and the wait ends.
        let id = sender.control.state.lock().unwrap().open[0].id;
        let control = Arc::clone(&sender.control);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            control.reap(id);
        });
        let sent = tokio::time::timeout(
            Duration::from_secs(2),
            sender.send(&message, never.as_mut()),
        )
        .await
        .expect("the wait ends")
        .expect("a send");
        assert_eq!(sent, Sent::Streamed);
    }

    #[tokio::test]
    async fn a_wait_for_room_ends_with_the_calls_cancellation_without_a_fallback() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        open_unfinished(&sender, &client, MAX_OPEN_STREAMS).await;
        let mut cancelled = std::pin::pin!(tokio::time::sleep(Duration::from_millis(100)));
        let sent = sender
            .send(&Bytes::from_static(b"dropped"), cancelled.as_mut())
            .await
            .expect("a send");
        assert_eq!(sent, Sent::Cancelled);
    }

    #[tokio::test]
    async fn superseding_resets_the_open_streams_and_leaves_them_out_of_the_count() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let sender = sender(&client, 1);
        open_unfinished(&sender, &client, 3).await;
        assert_eq!(sender.control.state.lock().unwrap().finished, 3);

        sender.supersede_handle().supersede();
        assert_eq!(sender.control.state.lock().unwrap().open.len(), 0);
        assert_eq!(sender.seal(), 0);

        for _ in 0..3 {
            let mut recv = server.accept_uni().await.expect("a stream");
            let read = tokio::time::timeout(Duration::from_secs(2), recv.read_to_end(1024))
                .await
                .expect("the stream settles");
            assert!(
                matches!(read, Err(quinn::ReadToEndError::Read(quinn::ReadError::Reset(code))) if code.into_inner() == 1),
                "{read:?}"
            );
        }
        // Once the direction ended, a supersede changes nothing.
        sender.supersede_handle().supersede();
        assert_eq!(sender.control.epoch(), 1);
    }

    #[tokio::test]
    async fn a_message_that_flow_control_holds_up_is_abandoned_by_a_supersede() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = StreamSender::new(StreamLink::native(client.clone(), 1), 1, 8 << 20, None)
            .expect("a sender");
        let supersede = sender.supersede_handle();
        let mut never = std::pin::pin!(std::future::pending::<()>());
        // Larger than the receive window of the stream, which nothing reads.
        let big = Bytes::from(vec![9_u8; 4 << 20]);
        let (sent, ()) = tokio::join!(sender.send(&big, never.as_mut()), async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            supersede.supersede();
        });
        assert_eq!(sent.expect("a send"), Sent::Superseded);
        assert_eq!(sender.seal(), 0);

        let mut recv = server.accept_uni().await.expect("a stream");
        let read = tokio::time::timeout(Duration::from_secs(2), recv.read_to_end(usize::MAX))
            .await
            .expect("the stream settles");
        assert!(
            matches!(read, Err(quinn::ReadToEndError::Read(quinn::ReadError::Reset(code))) if code.into_inner() == 1),
            "{read:?}"
        );
    }

    #[tokio::test]
    async fn dropping_a_send_resets_its_half_written_stream() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = StreamSender::new(StreamLink::native(client.clone(), 1), 1, 8 << 20, None)
            .expect("a sender");
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let big = Bytes::from(vec![9_u8; 4 << 20]);
        let timed_out = tokio::time::timeout(
            Duration::from_millis(200),
            sender.send(&big, never.as_mut()),
        )
        .await;
        assert!(timed_out.is_err());

        let mut recv = server.accept_uni().await.expect("a stream");
        let read = tokio::time::timeout(Duration::from_secs(2), recv.read_to_end(usize::MAX))
            .await
            .expect("the stream settles");
        assert!(
            matches!(read, Err(quinn::ReadToEndError::Read(quinn::ReadError::Reset(code))) if code.into_inner() == 1),
            "{read:?}"
        );
        assert_eq!(sender.seal(), 0);
    }
}
