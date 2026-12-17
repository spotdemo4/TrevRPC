//! Message streams on a QUIC connection: each message of a droppable direction on a
//! unidirectional stream of its own.
//!
//! The bytes of a message stream are [`crate::message_stream`]'s; this module opens and accepts
//! them. See "Message Streams" in the protocol specification
//! (`Protocol-and-Wire-Format.md#message-streams`).
//!
//! - [`StreamLink`] is what a connection (or `WebTransport` session) opens streams with.
//! - [`StreamSender`] sends the messages of one call's direction: one stream each, at most
//!   [`MAX_OPEN_STREAMS`] of them open (not yet fully delivered) at a time, and it keeps what
//!   [`StreamSender::seal`] needs to write the direction's `STREAM_COUNT`. A writer task writes
//!   the messages it queues while the streams not yet acknowledged fit a budget of about two
//!   congestion windows. [`Supersede`] drops the messages that wait and resets the stream being
//!   written, and none that was finished; given [`SupersedeFilter`]s, only the messages whose
//!   [`MessageOptions`] they select.
//! - [`read_stream`] reads one incoming stream: its prefix, then, if the call takes it, its
//!   message, which goes to the call's [`Inbox`]. [`crate::datagram::Demux`] runs it for every
//!   stream of its connection, each on a task of its own, so a slow stream holds up no other.

use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use futures_util::task::AtomicWaker;
use tokio::sync::{Notify, Semaphore};

use crate::compression::{Accept, CallDict, inflate};
use crate::datagram::{Arrivals, MessageCount, Packable};
use crate::framing::{self, MAX_FRAME_HEADER_LEN, frame_type};
use crate::limits::SharedTally;
use crate::message_options::{self, CurrentOptions, MessageOptions, SupersedeFilter};
use crate::message_stream::{self, Invalid, Outcome, Prefix, Reader};
use crate::message_timing::{Arrived, StreamReads};
use crate::priority::StreamPriority;
use crate::sync::MutexExt as _;
use crate::{Error, MessageTiming, Result, Status, queue, varint};

/// How many message streams of a call's direction a sender has open at once: being written, or
/// finished and not yet fully delivered. Past it, a send waits for one to be delivered.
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
    sink: queue::Sender<Arrived>,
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
    /// The call records when its messages arrive, which only a client's call does.
    timed: bool,
}

impl Inbox {
    pub(crate) fn new(
        sink: queue::Sender<Arrived>,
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
            timed: false,
        }
    }

    /// Makes the inbox hand the arrival of each message to the call, if `timed`.
    pub(crate) const fn timed(mut self, timed: bool) -> Self {
        self.timed = timed;
        self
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

    /// Queues the `message` of a stream for the call, decompressed, with the `timing` of its
    /// arrival, and counts the stream. Returns `false` when the message fails the call instead,
    /// which leaves the stream to be stopped.
    async fn deliver(
        &self,
        message: message_stream::Message,
        timing: Option<MessageTiming>,
        max_frame_size: usize,
    ) -> bool {
        let body = if message.frame_type == frame_type::ZSTD_MESSAGE {
            match inflate(&self.accept, &message.payload, max_frame_size) {
                Ok(body) => {
                    // A compressed message counts at its decompressed size.
                    if let Err(max) = self.tally.charge_bytes(body.len()) {
                        self.fail(self.tally.bytes_error(max));
                        return false;
                    }
                    body
                }
                Err(rejected) => {
                    self.fail(rejected.into_error(self.invalid));
                    return false;
                }
            }
        } else {
            message.payload
        };
        let size = body.len();
        // A closed queue drops the message: its direction ended meanwhile.
        if self.sink.send(Arrived { body, timing }, size).await.is_ok() {
            self.delivered.add();
        }
        self.counted.record(1);
        true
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
///
/// A `timed` reader (a client's) records when the reads of the stream returned, and hands the
/// call the arrival of the message frame, not counting the stream's prefix, if the call asks for
/// it.
pub(crate) async fn read_stream(
    router: &impl Router,
    mut incoming: Incoming,
    max_frame_size: usize,
    timed: bool,
) {
    let mut reads = StreamReads::new(timed);
    let mut head = BytesMut::new();
    let flow = loop {
        match incoming
            .read(PREFIX_READ.saturating_sub(head.len()).max(1))
            .await
        {
            Read::Data(chunk) => {
                reads.read(chunk.len());
                head.extend_from_slice(&chunk);
            }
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
            Read::Data(chunk) => {
                reads.read(chunk.len());
                outcome = reader.push(&chunk);
            }
            Read::End => outcome = Some(reader.finish()),
            Read::Failed => return,
        }
    }
    let Some(outcome) = outcome else {
        return;
    };
    match outcome {
        Outcome::Message(message) => {
            let timing = if inbox.timed {
                reader
                    .message_wire()
                    .and_then(|(start, end)| reads.frame(start, end))
            } else {
                None
            };
            if !inbox.deliver(message, timing, max_frame_size).await {
                incoming.stop();
            }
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

/// How many congestion windows of a call's message streams may be finished and not yet
/// acknowledged before the writer holds the next message back: about one window in flight, and
/// one that QUIC sends as the first is acknowledged. quinn takes a write into its own buffer at
/// once, however long it then waits behind the congestion window, and a stream that is finished
/// cannot be abandoned any more. Held back, a message that went stale is still the call's to drop.
const BUDGET_WINDOWS: u64 = 2;

/// A message waiting for the writer: its stream's bytes.
struct Queued {
    chunks: [Bytes; 2],
    /// How many of `chunks` the stream has: the second is empty when the payload was copied next
    /// to the header.
    used: usize,
    /// The stream's length.
    len: u64,
    /// What the message was sent with: a supersede that selects it drops it.
    options: MessageOptions,
    /// The priority its stream gets, as it was when the message was sent.
    priority: Option<i32>,
}

/// What the writer task of a direction does.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Writer {
    /// No writer task runs.
    #[default]
    Stopped,
    /// It runs, between messages.
    Running,
    /// It holds a message: it waits for room in the budget, opens its stream or writes it.
    Holding,
}

#[derive(Default)]
struct ControlState {
    /// The messages waiting for the writer, oldest first. They have no stream yet.
    queue: VecDeque<Queued>,
    /// What the direction's writer task does.
    writer: Writer,
    /// What the message in the writer's hand was sent with, while it holds one.
    held: MessageOptions,
    /// A supersede selected the message in the writer's hand: it drops it, and resets the stream
    /// it has opened for it.
    held_abandoned: bool,
    /// The highest group that a supersede abandoned every message below: a message of a lower
    /// group is dropped when the sender takes it, so that the messages that the call had taken
    /// from the application ahead of the supersede, or that it sends after it, do not go out.
    /// It never goes down.
    group_floor: u64,
    /// Set for a client call's sender, which has no message streams until the server's ANSWER
    /// accepts them: until then a supersede does not set the floor, as it abandons nothing.
    gate: Option<Accepted>,
    /// The streams that are finished and not yet known to be delivered, with their lengths: they
    /// hold one of the direction's [`MAX_OPEN_STREAMS`] slots, and their bytes count toward the
    /// budget, until the peer has read or stopped them.
    open: Vec<(u64, u64)>,
    /// The bytes of the streams in `open`.
    outstanding: u64,
    next_id: u64,
    /// The streams finished with FIN. Superseding never takes one back: a stream that was
    /// finished may already be read, and counted, by the receiver.
    finished: u64,
    /// What the messages sent from now on take their streams' priorities from: the call's stream
    /// priority, which a message without an urgency of its own takes as it is.
    priority: Option<StreamPriority>,
    /// The direction has ended: no message is taken any more.
    sealed: bool,
    /// The sender was dropped before the direction ended: the writer drops what it has.
    aborted: bool,
    /// The connection failed under the writer: every send after it fails with this.
    failure: Option<Error>,
}

/// What a call's sending direction shares with its writer and with whoever supersedes it.
#[derive(Debug)]
pub(crate) struct Control {
    state: Mutex<ControlState>,
    /// The options of the message that the stream feeding the direction yielded last; see
    /// [`CurrentOptions`].
    options: CurrentOptions,
    /// Wakes the senders and the writer when a stream is delivered, the writer moves on, or the
    /// direction is superseded or dropped.
    changed: Notify,
}

impl std::fmt::Debug for ControlState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlState")
            .field("queue", &self.queue.len())
            .field("writer", &self.writer)
            .field("open", &self.open.len())
            .field("outstanding", &self.outstanding)
            .field("finished", &self.finished)
            .field("sealed", &self.sealed)
            .finish_non_exhaustive()
    }
}

/// How the writer got on with a message.
enum Written {
    /// Its stream is finished.
    Finished,
    /// It was superseded, the sender was dropped, or the peer stopped its stream: it is dropped,
    /// and a stream it had is reset.
    Dropped,
    /// The connection failed: the writer stops.
    Failed(Error),
}

impl Control {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ControlState::default()),
            options: CurrentOptions::default(),
            changed: Notify::new(),
        })
    }

    /// Whether the message in the writer's hand is to be dropped: a supersede selected it, or the
    /// sender was dropped.
    fn interrupted_now(&self) -> bool {
        let state = self.state.lock_unpoisoned();
        state.held_abandoned || state.aborted
    }

    /// Resolves once the message in the writer's hand is to be dropped; see
    /// [`Self::interrupted_now`].
    async fn interrupted(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            // Registered before the state is read, so a change in between wakes it.
            changed.as_mut().enable();
            if self.interrupted_now() {
                return;
            }
            changed.await;
        }
    }

    /// Resolves once `ready` holds for the state, which is read after every change.
    async fn until(&self, mut ready: impl FnMut(&ControlState) -> bool) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if ready(&self.state.lock_unpoisoned()) {
                return;
            }
            changed.await;
        }
    }

    /// Forgets the stream `id`, which the peer has read or stopped.
    fn reap(&self, id: u64) {
        let mut state = self.state.lock_unpoisoned();
        if let Some(at) = state.open.iter().position(|(open, _)| *open == id) {
            let (_, len) = state.open.swap_remove(at);
            state.outstanding = state.outstanding.saturating_sub(len);
        }
        drop(state);
        self.changed.notify_waiters();
    }

    /// Whether another message may be taken: the messages waiting, the one in the writer's hand
    /// and the streams not yet delivered take the direction's [`MAX_OPEN_STREAMS`] slots.
    fn room(&self) -> Room {
        let state = self.state.lock_unpoisoned();
        let taken = state
            .queue
            .len()
            .saturating_add(usize::from(state.writer == Writer::Holding))
            .saturating_add(state.open.len());
        if state.sealed {
            Room::Sealed
        } else if taken < MAX_OPEN_STREAMS {
            Room::Free
        } else {
            Room::Full
        }
    }

    /// Whether a stream of `len` bytes fits the budget of a connection whose congestion window is
    /// `cwnd`: it does when no stream is outstanding, so that a message larger than the budget
    /// still goes, alone.
    fn within_budget(&self, len: u64, cwnd: u64) -> bool {
        let state = self.state.lock_unpoisoned();
        state.outstanding == 0
            || state.outstanding.saturating_add(len) <= cwnd.saturating_mul(BUDGET_WINDOWS)
    }

    /// The writer's next message, or `None`, and the writer stops, when there is none or the
    /// sender was dropped.
    fn next(&self) -> Option<Queued> {
        let mut state = self.state.lock_unpoisoned();
        let next = if state.aborted {
            None
        } else {
            state.queue.pop_front()
        };
        if let Some(next) = &next {
            state.writer = Writer::Holding;
            state.held = next.options;
            state.held_abandoned = false;
        } else {
            state.writer = Writer::Stopped;
            state.queue.clear();
        }
        drop(state);
        self.changed.notify_waiters();
        next
    }

    /// Records that the writer finished a stream of `len` bytes, and returns its ID.
    fn finished(&self, len: u64) -> u64 {
        let mut state = self.state.lock_unpoisoned();
        let id = state.next_id;
        state.next_id = state.next_id.saturating_add(1);
        state.finished = state.finished.saturating_add(1);
        state.open.push((id, len));
        state.outstanding = state.outstanding.saturating_add(len);
        id
    }

    /// Records that the writer is done with the message in its hand.
    fn done(&self) {
        self.state.lock_unpoisoned().writer = Writer::Running;
        self.changed.notify_waiters();
    }

    /// Stops the writer after the connection failed with `error`: the messages waiting are
    /// dropped, and the sends that follow fail with it.
    fn stop_writer(&self, error: Error) {
        let mut state = self.state.lock_unpoisoned();
        state.failure = Some(error);
        state.queue.clear();
        state.writer = Writer::Stopped;
        drop(state);
        self.changed.notify_waiters();
    }

    /// Resolves once the writer has nothing left: no message waits and none is in its hand.
    async fn idle(&self) {
        self.until(|state| match state.writer {
            Writer::Stopped => true,
            Writer::Running => state.queue.is_empty(),
            Writer::Holding => false,
        })
        .await;
    }

    /// Ends the direction, so that no message is taken any more, waits for the writer to finish
    /// or drop the messages it has, and returns how many streams were finished, which the
    /// direction's `STREAM_COUNT` announces. If `cancelled` completes first, the writer drops what
    /// it has, as when the sender is dropped, and the count is of the streams finished by then.
    async fn seal(&self, cancelled: Pin<&mut impl Future<Output = ()>>) -> u64 {
        self.state.lock_unpoisoned().sealed = true;
        tokio::select! {
            biased;
            () = self.idle() => {}
            () = cancelled => {
                self.abort();
                // Every wait of the writer ends with the abort.
                self.idle().await;
            }
        }
        self.state.lock_unpoisoned().finished
    }

    /// Whether a message sent with `options` is dropped because its group was superseded.
    fn below_floor(&self, options: MessageOptions) -> bool {
        options.group() < self.state.lock_unpoisoned().group_floor
    }

    /// Abandons the messages of the direction that `filters` select, and that no stream was
    /// finished for: the waiting ones are dropped, and the writer drops the one in its hand and
    /// resets the stream it has opened for it. A stream that is finished is left alone, and so is
    /// every message that no filter selects. A [`SupersedeFilter::before_group`] also raises the
    /// group floor, below which every message taken from now on is dropped.
    fn supersede(&self, filters: &[SupersedeFilter]) {
        let mut state = self.state.lock_unpoisoned();
        if state.gate.as_ref().is_none_or(Accepted::get) {
            state.group_floor = state.group_floor.max(message_options::group_floor(filters));
        }
        if filters.is_empty() {
            state.queue.clear();
        } else {
            state
                .queue
                .retain(|queued| !message_options::selected(filters, queued.options));
        }
        if state.writer == Writer::Holding && message_options::selected(filters, state.held) {
            state.held_abandoned = true;
        }
        drop(state);
        self.changed.notify_waiters();
    }

    /// Drops what the writer has, as a supersede does, for a direction that ends without its
    /// `STREAM_COUNT`, and lets the writer stop.
    fn abort(&self) {
        let mut state = self.state.lock_unpoisoned();
        state.aborted = true;
        state.queue.clear();
        drop(state);
        self.changed.notify_waiters();
    }
}

enum Room {
    Free,
    Full,
    Sealed,
}

/// Abandons the message streams of a call's direction that are not finished yet, all of them or
/// those that [`SupersedeFilter`]s select by the [`MessageOptions`] the messages were sent with.
///
/// A message is abandoned if no stream was finished for it when this is called. The writer of
/// the direction holds a message back while the call's streams that are finished and not yet
/// acknowledged add up to about two congestion windows, since quinn would take it into its buffer
/// at once and the stream could not be abandoned any more however long it then waited there. A
/// message that waits is dropped, and the stream of the one being written, which flow control may
/// hold up, is reset with the cancelled code. A stream that was finished stays: it is delivered
/// however long it takes, and it stays in the direction's `STREAM_COUNT`, since the receiver may
/// have read and counted it already; taking it back could end the receiver's direction before the
/// newest message. A message sent afterwards is not affected, and always arrives, and neither is
/// a message that no filter selects, whether it waits, is being written or is finished. An
/// abandoned message is not counted.
///
/// A [`SupersedeFilter::before_group`] lasts, though: the direction keeps the highest group it was
/// given, and drops every message of a lower group that it takes afterwards, with no stream and
/// no count, and the send succeeds as if it went out. That reaches the messages of the older groups
/// that the call had taken from the application before the supersede and has not handed to the
/// sender yet, such as a batch of the response stream that was ready, or the requests that wait in
/// front of the writer of a client call, and those that wait for room, for the budget or for
/// stream credit. A call that supersedes by group should tag every message: an untagged one is
/// group 0, which any `before_group` above 0 drops. [`SupersedeFilter::from_layer`], and a
/// supersede with no filter, do not set it.
///
/// It does nothing for a direction that does not use message streams, or has ended.
#[derive(Clone, Debug)]
pub struct Supersede(Arc<Control>);

impl Supersede {
    pub(crate) fn new() -> Self {
        Self(Control::new())
    }

    /// Abandons the messages that no stream was finished for yet and that any of `filters`
    /// selects, or every one if there is none; see the type's documentation.
    pub fn supersede_matching(&self, filters: &[SupersedeFilter]) {
        self.0.supersede(filters);
    }

    /// Makes the messages that the stream feeding the direction yields from now on be sent with
    /// `options`, until the next call; see [`CurrentOptions`].
    pub(crate) fn set_message_options(&self, options: MessageOptions) {
        self.0.options.store(options);
    }

    /// The options last set with [`Self::set_message_options`].
    #[cfg(test)]
    pub(crate) fn message_options(&self) -> MessageOptions {
        self.0.options.load()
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
    /// The message waits for the direction's writer, which puts it on a stream of its own unless
    /// a supersede drops it first.
    Queued,
    /// The message's group was superseded before the sender took it: it is dropped, with no
    /// stream and no count, as if it went out.
    Superseded,
    /// The call's cancellation fired first.
    Cancelled,
}

/// A message waiting to be sent, with the options it was sent with.
#[derive(Clone, Debug)]
pub(crate) struct Outgoing {
    pub(crate) body: Bytes,
    pub(crate) options: MessageOptions,
}

impl From<Outgoing> for Bytes {
    fn from(message: Outgoing) -> Self {
        message.body
    }
}

impl Packable for Outgoing {
    fn bytes(&self) -> &Bytes {
        &self.body
    }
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

impl StreamLink {
    /// Opens a stream for a message, waiting for the peer's credit, with `priority`.
    async fn open_stream(&self, priority: Option<i32>) -> Result<Writing> {
        let stream = self.connection.open_uni().await.map_err(Error::transport)?;
        let mut writing = Writing {
            stream: Some(stream),
            code: self.cancel_code,
        };
        if let Some(priority) = priority {
            let _ = writing.stream().set_priority(priority);
        }
        Ok(writing)
    }

    /// The connection's congestion window, in bytes.
    fn congestion_window(&self) -> u64 {
        self.connection.stats().path.cwnd
    }
}

/// Sends the messages of one call's direction, each on a message stream of its own.
///
/// [`Self::send`] queues a message and returns, so that the call can go on to its next message,
/// and a supersede between the two reaches the first. A writer task of the direction's own writes
/// the queued messages in order, each on a stream that it opens and finishes, while the budget of
/// [`BUDGET_WINDOWS`] allows.
pub(crate) struct StreamSender {
    link: StreamLink,
    /// The link's header, the stream type and the call's flow.
    prefix: Bytes,
    control: Arc<Control>,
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
        Some(Self {
            link,
            prefix: prefix.freeze(),
            control,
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

    /// Makes a supersede set the group floor only once `accepted` is set, which is when the
    /// server's ANSWER accepts the call's message streams; before, the call's messages go on its
    /// stream and a supersede abandons none.
    #[must_use]
    pub(crate) fn gated_by(self, accepted: &Accepted) -> Self {
        self.control.state.lock_unpoisoned().gate = Some(accepted.clone());
        self
    }

    /// The handle that supersedes this sender's streams.
    pub(crate) fn supersede_handle(&self) -> Supersede {
        Supersede(Arc::clone(&self.control))
    }

    /// The options that the stream feeding the direction gave the message it yielded last, which
    /// the caller reads right after the stream yields it; see [`CurrentOptions`].
    pub(crate) fn current_options(&self) -> MessageOptions {
        self.control.options.load()
    }

    /// Gives the streams of the messages sent from now on the call's `priority`, as the
    /// transport's stream priority, except those of messages with an urgency of their own, which
    /// keep it; see [`StreamPriority`]. Messages already queued keep the priority they have.
    pub(crate) fn set_priority(&mut self, priority: Option<StreamPriority>) {
        self.control.state.lock_unpoisoned().priority = priority;
    }

    /// Ends the direction, so that no message is taken after it, waits until the writer has
    /// finished a stream for every message it still has, or dropped it, and returns how many
    /// streams were finished: the count to announce in `STREAM_COUNT`, if it is not zero.
    ///
    /// The wait ends when `cancelled` completes, the call's cancellation or the peer stopping the
    /// call's stream: the writer then drops what it has, since a peer that stopped granting stream
    /// credit would otherwise hold the call until its deadline, or forever.
    pub(crate) async fn seal(&self, cancelled: Pin<&mut impl Future<Output = ()>>) -> u64 {
        self.control.seal(cancelled).await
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

    /// Queues `message`, sent with `options`, for a message stream of its own, frame and FIN
    /// together, which the direction's writer opens and writes in turn. A supersede drops it, or
    /// resets its stream, if it selects `options`. A message of a group below the direction's
    /// group floor, which a [`SupersedeFilter::before_group`] raised, is dropped at once, or when
    /// the wait for room ends, and the result is [`Sent::Superseded`].
    ///
    /// Waits for room when the direction's [`MAX_OPEN_STREAMS`] slots are taken by messages that
    /// wait, the one being written and streams not yet delivered. The wait ends when `cancelled`
    /// completes; the message is then dropped, never put on the call's stream.
    ///
    /// # Errors
    ///
    /// Fails when the message is too large for a frame, when the direction has been sealed, or
    /// when the connection failed under the writer before.
    pub(crate) async fn send(
        &mut self,
        message: &Bytes,
        options: MessageOptions,
        mut cancelled: Pin<&mut impl Future<Output = ()>>,
    ) -> Result<Sent> {
        // Its group was superseded before the sender took it: nothing is encoded for it.
        if self.control.below_floor(options) {
            return Ok(Sent::Superseded);
        }
        let [head, payload] = self.frame(message)?;
        let used = if payload.is_empty() { 1 } else { 2 };
        let len = u64::try_from(head.len().saturating_add(payload.len())).unwrap_or(u64::MAX);

        // A free slot.
        loop {
            let changed = self.control.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            // A supersede while it waits drops it too.
            if self.control.below_floor(options) {
                return Ok(Sent::Superseded);
            }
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

        let mut state = self.control.state.lock_unpoisoned();
        if state.sealed {
            return Err(sealed());
        }
        if let Some(failure) = &state.failure {
            return Err(failure.clone());
        }
        // A supersede may have come while the send waited for room.
        if options.group() < state.group_floor {
            return Ok(Sent::Superseded);
        }
        let priority = state
            .priority
            .as_ref()
            .and_then(|priority| priority.of_message(options.urgency()));
        state.queue.push_back(Queued {
            chunks: [head, payload],
            used,
            len,
            options,
            priority,
        });
        if state.writer == Writer::Stopped {
            state.writer = Writer::Running;
            tokio::spawn(write_queue(Arc::clone(&self.control), self.link.clone()));
        }
        drop(state);
        self.control.changed.notify_waiters();
        Ok(Sent::Queued)
    }
}

impl Drop for StreamSender {
    /// A direction that ends without its `STREAM_COUNT`, as a call that fails or is cancelled
    /// does, sends nothing more: the writer drops the messages it still has.
    fn drop(&mut self) {
        self.control.abort();
    }
}

/// The writer of a direction: writes its queued messages, in order, until none is left.
async fn write_queue(control: Arc<Control>, link: StreamLink) {
    while let Some(message) = control.next() {
        let written = write_message(&control, &link, message).await;
        control.done();
        if let Written::Failed(error) = written {
            tracing::debug!(%error, "a message stream failed; its writer stops");
            control.stop_writer(error);
            return;
        }
    }
}

/// Writes `message` on a stream of its own once the budget allows, unless it is dropped first.
async fn write_message(control: &Arc<Control>, link: &StreamLink, mut message: Queued) -> Written {
    // The budget, which a stream that the peer acknowledges makes room in.
    loop {
        let changed = control.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if control.interrupted_now() {
            return Written::Dropped;
        }
        if control.within_budget(message.len, link.congestion_window()) {
            break;
        }
        changed.await;
    }

    let mut writing = tokio::select! {
        biased;
        () = control.interrupted() => return Written::Dropped,
        opened = link.open_stream(message.priority) => match opened {
            Ok(writing) => writing,
            Err(error) => return Written::Failed(error),
        },
    };
    let Some(chunks) = message.chunks.get_mut(..message.used) else {
        return Written::Failed(Error::from(Status::internal("message stream chunks")));
    };
    let written = tokio::select! {
        biased;
        // Dropping the stream half written resets it.
        () = control.interrupted() => return Written::Dropped,
        written = writing.stream().write_all_chunks(chunks) => written,
    };
    match written {
        Ok(()) => {}
        Err(quinn::WriteError::Stopped(_)) => return Written::Dropped,
        Err(error) => return Written::Failed(Error::transport(error)),
    }
    let Some(mut stream) = writing.take() else {
        return Written::Failed(Error::from(Status::internal("message stream taken")));
    };
    // The peer may have stopped the stream already, which finishing does not report.
    let _ = stream.finish();
    let stopped = stream.stopped();
    // The stream is finished: whatever supersedes the direction from now on leaves it alone.
    drop(stream);
    let id = control.finished(message.len);
    let control = Arc::clone(control);
    // The stream holds its slot, and its bytes the budget, until the peer has read it, or
    // stopped it.
    tokio::spawn(async move {
        let _ = stopped.await;
        control.reap(id);
    });
    Written::Finished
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

    use futures_util::FutureExt as _;

    use super::*;
    use crate::MessageTiming;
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
        messages: queue::Receiver<Arrived>,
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
        read_one_timed(router, connection, false).await;
    }

    /// Reads the next stream like a client does when it is `timed`.
    async fn read_one_timed(router: &Flows, connection: &quinn::Connection, timed: bool) {
        let recv = connection.accept_uni().await.expect("a stream");
        let incoming = Incoming {
            kind: Kind::Quic(recv),
            cancel_code: 1,
        };
        read_stream(router, incoming, DEFAULT_MAX_FRAME_SIZE, timed).await;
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

        assert_eq!(
            call.messages.try_recv().map(|arrived| arrived.body),
            Some(Bytes::from_static(b"hello"))
        );
        assert_eq!(call.counted.received(), 1);
        assert!(!call.failure.is_set());
    }

    /// Delivers a stream of flow 5 with `body` behind an unknown frame to an inbox that is
    /// `inbox_timed`, read by a reader that is `reader_timed`, and returns its arrival.
    async fn arrival_of_a_stream(
        reader_timed: bool,
        inbox_timed: bool,
        body: &[u8],
    ) -> (Option<MessageTiming>, usize) {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut call = call(None, None);
        let inbox = Arc::new(
            Inbox::new(
                call.inbox.sink.clone(),
                SharedTally::new("request", None, None),
                Failure::default(),
                Arc::clone(&call.counted),
                Accept::None,
                Status::invalid_argument,
                MessageCount::default(),
            )
            .timed(inbox_timed),
        );
        let router = Flows::default();
        router.0.lock().unwrap().insert(5, Some(inbox));

        // An unknown frame, then the message: the frame of the message alone is timed.
        let grease = framing::encode_frame(0x21, &[7; 9], DEFAULT_MAX_FRAME_SIZE).unwrap();
        let frame = encode_message_frame(body, DEFAULT_MAX_FRAME_SIZE).unwrap();
        let stream = message_stream::encode(5, &[grease, frame.clone()].concat()).unwrap();
        write_stream(&client, &stream, false).await;
        read_one_timed(&router, &server, reader_timed).await;

        let arrived = call.messages.try_recv().expect("the message");
        assert_eq!(&arrived.body[..], body);
        (arrived.timing, frame.len())
    }

    #[tokio::test]
    async fn a_timed_stream_hands_the_call_the_arrival_of_its_frame_alone() {
        let (timing, frame_len) = arrival_of_a_stream(true, true, &[b'm'; 300]).await;
        let timing = timing.expect("a timing");
        // Neither the stream's prefix nor the unknown frame before the message is part of it.
        assert_eq!(timing.wire_size, frame_len);
        assert!(timing.later_bytes <= timing.wire_size);
        assert!(timing.last_byte_at >= timing.first_byte_at);
    }

    #[tokio::test]
    async fn a_stream_read_by_a_server_or_for_a_call_that_is_not_timed_has_no_arrival() {
        for (reader_timed, inbox_timed) in [(false, true), (true, false), (false, false)] {
            let (timing, _) = arrival_of_a_stream(reader_timed, inbox_timed, b"hello").await;
            assert_eq!(timing, None, "reader {reader_timed}, inbox {inbox_timed}");
        }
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
        assert_eq!(call.messages.try_recv().map(|arrived| arrived.body), None);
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

        assert_eq!(call.messages.try_recv().map(|arrived| arrived.body), None);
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
        assert_eq!(
            call.messages.try_recv().map(|arrived| arrived.body),
            Some(Bytes::from_static(b"one"))
        );
        assert_eq!(
            call.messages.try_recv().map(|arrived| arrived.body),
            Some(Bytes::from_static(b"two"))
        );
        assert_eq!(call.messages.try_recv().map(|arrived| arrived.body), None);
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
            call.messages.try_recv().map(|arrived| arrived.body),
            Some(Bytes::from_static(b"123456"))
        );
        assert_eq!(call.messages.try_recv().map(|arrived| arrived.body), None);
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
                    false,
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
            seen.push(message.body);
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

    /// Seals `sender`, waiting for its writer as long as that takes.
    async fn seal(sender: &StreamSender) -> u64 {
        sender
            .seal(std::pin::pin!(std::future::pending::<()>()))
            .await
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
            .send(
                &Bytes::from_static(b"hi"),
                MessageOptions::default(),
                never.as_mut(),
            )
            .await
            .expect("a send");
        assert_eq!(sent, Sent::Queued);
        assert_eq!(seal(&sender).await, 1);

        let mut recv = server.accept_uni().await.expect("a stream");
        let bytes = recv.read_to_end(1024).await.expect("the stream ends");
        assert_eq!(bytes, [0x00, 0x41, 0x2c, 0x00, 0x02, b'h', b'i']);
        // Nothing is opened after the direction ended.
        assert!(
            sender
                .send(
                    &Bytes::from_static(b"late"),
                    MessageOptions::default(),
                    never.as_mut()
                )
                .await
                .is_err()
        );
    }

    /// Makes `count` streams of `sender` finished and not yet delivered, as far as its slots go.
    fn occupy(sender: &StreamSender, count: usize) -> Vec<u64> {
        let mut state = sender.control.state.lock().unwrap();
        (0..count)
            .map(|_| {
                let id = state.next_id;
                state.next_id = state.next_id.saturating_add(1);
                state.finished = state.finished.saturating_add(1);
                state.open.push((id, 0));
                id
            })
            .collect()
    }

    /// Polls `future` once, which is all that tells a wait that has not ended from one that has.
    async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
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
                sender
                    .send(&message, MessageOptions::default(), never.as_mut())
                    .await
                    .expect("a send"),
                Sent::Queued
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
        assert_eq!(
            call.messages.try_recv().map(|arrived| arrived.body),
            Some(message)
        );
    }

    #[tokio::test]
    async fn a_compressed_message_where_no_dictionary_is_accepted_fails_the_call() {
        use crate::compression::CompressionConfig;

        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let plain = CompressionConfig::plain_only();
        let mut sender = sender(&client, 5).with_compression(Some(Arc::clone(plain.plain_dict())));
        let mut never = std::pin::pin!(std::future::pending::<()>());
        sender
            .send(
                &Bytes::from(vec![b'z'; 4096]),
                MessageOptions::default(),
                never.as_mut(),
            )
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
        let sender = sender(&client, 1);
        for priority in [Some(7), Some(-3), None] {
            let mut writing = sender.link.open_stream(priority).await.expect("a stream");
            assert_eq!(
                writing.stream().priority().ok(),
                Some(priority.unwrap_or(0))
            );
        }
    }

    /// The priorities of the messages that wait in `sender`, oldest first.
    fn queued_priorities(sender: &StreamSender) -> Vec<Option<i32>> {
        let state = sender.control.state.lock().unwrap();
        state.queue.iter().map(|message| message.priority).collect()
    }

    #[tokio::test]
    async fn a_message_takes_its_own_urgency_and_a_call_change_moves_only_the_others() {
        use crate::Priority;
        use crate::priority::PriorityOrder;

        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let order = Arc::new(PriorityOrder::default());
        let fresh = PriorityOrder::default();
        let call = |priority: Option<Priority>| {
            Some(StreamPriority::new(
                priority.map(|priority| order.order(priority)),
                Arc::clone(&order),
            ))
        };
        let own = |urgency: u8| MessageOptions::new().with_urgency(urgency);
        let held = exhaust_budget(&sender);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let mut send = async |sender: &mut StreamSender, options: MessageOptions| {
            sender
                .send(&Bytes::from_static(b"m"), options, never.as_mut())
                .await
                .expect("a send");
        };

        // The writer holds this one back, so the rest wait in the queue.
        send(&mut sender, MessageOptions::default()).await;
        sender
            .control
            .until(|state| state.writer == Writer::Holding)
            .await;

        // A call without a priority: the message's urgency, incremental; none without.
        sender.set_priority(call(None));
        send(&mut sender, own(1)).await;
        send(&mut sender, MessageOptions::default()).await;

        // An incremental call at urgency 5: the message's urgency, and urgencies above 7 are 7.
        sender.set_priority(call(Some(Priority::new(5, true))));
        send(&mut sender, own(2)).await;
        send(&mut sender, own(200)).await;
        send(&mut sender, MessageOptions::default()).await;

        // The call becomes non-incremental at urgency 6: the messages after the change follow it
        // or keep their urgency, and the queued ones are as they were.
        sender.set_priority(call(Some(Priority::new(6, false))));
        send(&mut sender, own(0)).await;
        send(&mut sender, MessageOptions::default()).await;

        let queued = queued_priorities(&sender);
        let at = |urgency: u8| Some(fresh.order(Priority::new(urgency, true)));
        assert_eq!(queued.len(), 7);
        assert_eq!(queued[0], at(1));
        assert_eq!(queued[1], None);
        assert_eq!(queued[2], at(2));
        assert_eq!(queued[3], at(7));
        assert_eq!(queued[4], at(5));
        // A non-incremental call's message is one of its urgency's band, above the incremental
        // streams, and the message without an urgency is one of the call's band.
        let urgent = queued[5].expect("a priority");
        assert!(urgent > fresh.order(Priority::new(0, true)));
        assert!(!PriorityOrder::is_incremental(urgent));
        let follows = queued[6].expect("a priority");
        assert!(follows > fresh.order(Priority::new(6, true)));
        assert!(follows < fresh.order(Priority::new(5, true)));
        sender.control.reap(held);
    }

    #[tokio::test]
    async fn a_direction_waits_while_sixteen_streams_are_unfinished() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let control = Arc::clone(&sender.control);
        let ids = occupy(&sender, MAX_OPEN_STREAMS);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let message = Bytes::from_static(b"waits");

        let mut send = Box::pin(sender.send(&message, MessageOptions::default(), never.as_mut()));
        assert!(
            poll_once(&mut send).await.is_pending(),
            "a seventeenth stream was opened"
        );
        // A stream that is delivered makes room, and the wait ends.
        control.reap(ids[0]);
        assert_eq!(send.await.expect("a send"), Sent::Queued);
    }

    #[tokio::test]
    async fn a_wait_for_room_ends_with_the_calls_cancellation_without_a_fallback() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        occupy(&sender, MAX_OPEN_STREAMS);
        let mut cancelled = std::pin::pin!(std::future::ready(()));
        let sent = sender
            .send(
                &Bytes::from_static(b"dropped"),
                MessageOptions::default(),
                cancelled.as_mut(),
            )
            .await
            .expect("a send");
        assert_eq!(sent, Sent::Cancelled);
    }

    /// The streams of a stream's receiver ended: a reset with code 1, or what it read.
    async fn read_stream_to_end(
        recv: &mut quinn::RecvStream,
    ) -> std::result::Result<Vec<u8>, quinn::ReadError> {
        match tokio::time::timeout(Duration::from_secs(10), recv.read_to_end(usize::MAX))
            .await
            .expect("the stream settles")
        {
            Ok(bytes) => Ok(bytes),
            Err(quinn::ReadToEndError::Read(error)) => Err(error),
            Err(error) => panic!("{error:?}"),
        }
    }

    #[tokio::test]
    async fn a_finished_stream_is_neither_reset_nor_taken_out_of_the_count_by_a_supersede() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let mut never = std::pin::pin!(std::future::pending::<()>());

        let first = Bytes::from_static(b"first");
        assert_eq!(
            sender
                .send(&first, MessageOptions::default(), never.as_mut())
                .await
                .expect("a send"),
            Sent::Queued
        );
        // On this runtime nothing acknowledges the stream yet: it is finished, not delivered.
        sender.control.idle().await;
        assert_eq!(sender.control.state.lock().unwrap().open.len(), 1);
        supersede.supersede_matching(&[]);
        assert_eq!(sender.control.state.lock().unwrap().open.len(), 1);

        // The newest message, sent after the supersede, arrives as well, and both are counted.
        let newest = Bytes::from_static(b"newest");
        assert_eq!(
            sender
                .send(&newest, MessageOptions::default(), never.as_mut())
                .await
                .expect("a send"),
            Sent::Queued
        );
        assert_eq!(seal(&sender).await, 2);
        for expected in [&first, &newest] {
            let mut recv = server.accept_uni().await.expect("a stream");
            let bytes = read_stream_to_end(&mut recv).await.expect("not reset");
            assert_eq!(
                bytes.get(bytes.len() - expected.len()..),
                Some(&expected[..])
            );
        }
    }

    #[tokio::test]
    async fn a_message_that_flow_control_holds_up_is_abandoned_by_a_supersede() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = StreamSender::new(StreamLink::native(client.clone(), 1), 1, 8 << 20, None)
            .expect("a sender");
        let supersede = sender.supersede_handle();
        let mut never = std::pin::pin!(std::future::pending::<()>());
        // Larger than the receive window of the stream, which nothing reads: it is still being
        // written once the receiver has seen the stream.
        let big = Bytes::from(vec![9_u8; 4 << 20]);
        assert_eq!(
            sender
                .send(&big, MessageOptions::default(), never.as_mut())
                .await
                .expect("a send"),
            Sent::Queued
        );
        let mut recv = server.accept_uni().await.expect("a stream");
        supersede.supersede_matching(&[]);
        assert_eq!(seal(&sender).await, 0);

        let read = read_stream_to_end(&mut recv).await;
        assert!(
            matches!(read, Err(quinn::ReadError::Reset(code)) if code.into_inner() == 1),
            "{read:?}"
        );
    }

    #[tokio::test]
    async fn dropping_the_sender_resets_its_half_written_stream() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = StreamSender::new(StreamLink::native(client.clone(), 1), 1, 8 << 20, None)
            .expect("a sender");
        let control = Arc::clone(&sender.control);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let big = Bytes::from(vec![9_u8; 4 << 20]);
        sender
            .send(&big, MessageOptions::default(), never.as_mut())
            .await
            .expect("a send");
        // The sender is dropped once the receiver has seen its stream, which it cannot finish.
        let mut recv = server.accept_uni().await.expect("a stream");
        drop(sender);

        let read = read_stream_to_end(&mut recv).await;
        assert!(
            matches!(read, Err(quinn::ReadError::Reset(code)) if code.into_inner() == 1),
            "{read:?}"
        );
        control.idle().await;
        assert_eq!(control.state.lock().unwrap().finished, 0);
    }

    /// Makes the streams of `sender` that are finished and not yet delivered add up to more than
    /// its budget allows, with one stream that it returns.
    fn exhaust_budget(sender: &StreamSender) -> u64 {
        let mut state = sender.control.state.lock().unwrap();
        let id = state.next_id;
        state.next_id = state.next_id.saturating_add(1);
        state.open.push((id, u64::MAX / 2));
        state.outstanding = u64::MAX / 2;
        id
    }

    /// Whether the receiver gets no stream for a while.
    async fn no_stream_arrives(server: &quinn::Connection) -> bool {
        tokio::time::timeout(Duration::from_millis(100), server.accept_uni())
            .await
            .is_err()
    }

    #[tokio::test]
    async fn a_message_waits_while_the_streams_not_yet_delivered_exceed_the_budget() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let held = exhaust_budget(&sender);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let message = Bytes::from_static(b"waits");
        assert_eq!(
            sender
                .send(&message, MessageOptions::default(), never.as_mut())
                .await
                .expect("a send"),
            Sent::Queued
        );
        sender
            .control
            .until(|state| state.writer == Writer::Holding)
            .await;
        assert!(
            no_stream_arrives(&server).await,
            "a stream was opened beyond the budget"
        );
        // The stream that held the budget is delivered, and the message goes.
        sender.control.reap(held);
        let mut recv = server.accept_uni().await.expect("a stream");
        let bytes = read_stream_to_end(&mut recv).await.expect("not reset");
        assert_eq!(bytes.get(bytes.len() - message.len()..), Some(&message[..]));
        assert_eq!(seal(&sender).await, 1);
    }

    #[tokio::test]
    async fn a_supersede_drops_the_messages_that_wait_for_the_budget_and_opens_no_stream() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let held = exhaust_budget(&sender);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        for message in [b"old 1", b"old 2"] {
            sender
                .send(
                    &Bytes::from_static(message),
                    MessageOptions::default(),
                    never.as_mut(),
                )
                .await
                .expect("a send");
        }
        // The writer holds the first back, and the second waits behind it.
        sender
            .control
            .until(|state| state.writer == Writer::Holding && state.queue.len() == 1)
            .await;
        supersede.supersede_matching(&[]);
        // The newest message, sent after the supersede, waits for the budget in turn, and is the
        // only one that gets a stream.
        let newest = Bytes::from_static(b"newest");
        sender
            .send(&newest, MessageOptions::default(), never.as_mut())
            .await
            .expect("a send");
        sender.control.reap(held);
        let mut recv = server.accept_uni().await.expect("a stream");
        let bytes = read_stream_to_end(&mut recv).await.expect("not reset");
        assert_eq!(bytes.get(bytes.len() - newest.len()..), Some(&newest[..]));
        assert_eq!(seal(&sender).await, 1);
        assert!(
            no_stream_arrives(&server).await,
            "an old message got a stream"
        );
    }

    /// What `sender` sends a message with.
    fn tagged(group: u64, layer: u8) -> MessageOptions {
        MessageOptions::new().with_group(group).with_layer(layer)
    }

    /// Reads the message that the next stream of `server` carries, which must not be reset.
    async fn next_message(server: &quinn::Connection) -> Vec<u8> {
        let mut recv = server.accept_uni().await.expect("a stream");
        let bytes = read_stream_to_end(&mut recv).await.expect("not reset");
        // The stream's prefix is two bytes, the frame header two more, and the payload follows.
        bytes.get(4..).expect("a frame").to_vec()
    }

    /// Sends `messages` with their options, and waits until the writer holds the first back, with
    /// the rest queued behind it, for a sender whose budget `exhaust_budget` used up.
    async fn queue_behind_the_budget(
        sender: &mut StreamSender,
        messages: &[(&'static [u8], MessageOptions)],
    ) {
        let mut never = std::pin::pin!(std::future::pending::<()>());
        for (message, options) in messages {
            sender
                .send(&Bytes::from_static(message), *options, never.as_mut())
                .await
                .expect("a send");
        }
        let waiting = messages.len().saturating_sub(1);
        sender
            .control
            .until(|state| state.writer == Writer::Holding && state.queue.len() == waiting)
            .await;
    }

    #[tokio::test]
    async fn a_group_supersede_spares_the_messages_of_newer_groups_that_wait() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let held = exhaust_budget(&sender);
        queue_behind_the_budget(
            &mut sender,
            &[
                (b"old 1", tagged(1, 0)),
                (b"old 2", tagged(1, 1)),
                (b"keep 1", tagged(2, 0)),
                (b"keep 2", tagged(3, 1)),
            ],
        )
        .await;

        // The writer holds "old 1", and the others wait: the two of group 1 are abandoned.
        supersede.supersede_matching(&[SupersedeFilter::before_group(2)]);
        sender.control.reap(held);
        assert_eq!(next_message(&server).await, b"keep 1");
        assert_eq!(next_message(&server).await, b"keep 2");
        assert_eq!(seal(&sender).await, 2);
        assert!(
            no_stream_arrives(&server).await,
            "an old message got a stream"
        );
    }

    #[tokio::test]
    async fn a_layer_supersede_spares_the_lower_layers() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let held = exhaust_budget(&sender);
        queue_behind_the_budget(
            &mut sender,
            &[
                (b"base 1", tagged(1, 0)),
                (b"top 1", tagged(1, 2)),
                (b"mid", tagged(2, 1)),
                (b"base 2", tagged(2, 0)),
            ],
        )
        .await;

        supersede.supersede_matching(&[SupersedeFilter::from_layer(1)]);
        sender.control.reap(held);
        assert_eq!(next_message(&server).await, b"base 1");
        assert_eq!(next_message(&server).await, b"base 2");
        assert_eq!(seal(&sender).await, 2);
        assert!(
            no_stream_arrives(&server).await,
            "a shed message got a stream"
        );
    }

    #[tokio::test]
    async fn a_supersede_with_several_filters_abandons_what_any_of_them_selects() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let held = exhaust_budget(&sender);
        queue_behind_the_budget(
            &mut sender,
            &[
                (b"kept in hand", tagged(5, 0)),
                (b"old", tagged(1, 0)),
                (b"top", tagged(5, 1)),
                (b"kept", tagged(5, 0)),
            ],
        )
        .await;

        supersede.supersede_matching(&[
            SupersedeFilter::before_group(2),
            SupersedeFilter::from_layer(1),
        ]);
        sender.control.reap(held);
        assert_eq!(next_message(&server).await, b"kept in hand");
        assert_eq!(next_message(&server).await, b"kept");
        assert_eq!(seal(&sender).await, 2);
        assert!(
            no_stream_arrives(&server).await,
            "an abandoned message got a stream"
        );
    }

    #[tokio::test]
    async fn a_supersede_without_filters_abandons_every_message_whatever_its_tag() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let held = exhaust_budget(&sender);
        queue_behind_the_budget(
            &mut sender,
            &[
                (b"a", tagged(0, 0)),
                (b"b", tagged(9, 200)),
                (b"c", tagged(u64::MAX, 255)),
            ],
        )
        .await;

        supersede.supersede_matching(&[]);
        sender.control.reap(held);
        assert_eq!(seal(&sender).await, 0);
        assert!(
            no_stream_arrives(&server).await,
            "an abandoned message got a stream"
        );
    }

    #[tokio::test]
    async fn a_supersede_that_does_not_select_the_message_being_written_leaves_its_stream_alone() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = StreamSender::new(StreamLink::native(client.clone(), 1), 1, 8 << 20, None)
            .expect("a sender");
        let supersede = sender.supersede_handle();
        let mut never = std::pin::pin!(std::future::pending::<()>());
        // Larger than the receive window of the stream, which nothing reads: it is still being
        // written once the receiver has seen the stream.
        let big = Bytes::from(vec![9_u8; 4 << 20]);
        sender
            .send(&big, tagged(3, 1), never.as_mut())
            .await
            .expect("a send");
        let mut recv = server.accept_uni().await.expect("a stream");

        // Neither filter selects group 3 on layer 1 ...
        supersede.supersede_matching(&[
            SupersedeFilter::before_group(3),
            SupersedeFilter::from_layer(2),
        ]);
        // The supersede decides under the lock before it returns: no wait is needed to see that
        // it left the message alone.
        let (writer, abandoned) = {
            let state = sender.control.state.lock().unwrap();
            (state.writer, state.held_abandoned)
        };
        assert_eq!(writer, Writer::Holding, "the message was dropped");
        assert!(!abandoned, "the supersede selected the message");

        // ... and a filter that does reaches the stream the writer has opened.
        supersede.supersede_matching(&[SupersedeFilter::from_layer(1)]);
        assert_eq!(seal(&sender).await, 0);
        let read = read_stream_to_end(&mut recv).await;
        assert!(
            matches!(read, Err(quinn::ReadError::Reset(code)) if code.into_inner() == 1),
            "{read:?}"
        );
    }

    #[tokio::test]
    async fn a_message_that_is_sent_after_a_supersede_is_not_affected_unless_its_group_is_below_the_floor()
     {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let held = exhaust_budget(&sender);
        queue_behind_the_budget(
            &mut sender,
            &[(b"old", tagged(1, 0)), (b"old too", tagged(1, 1))],
        )
        .await;

        // A supersede of a layer, and one without filters, set no floor: whatever the tag, what
        // is sent after them goes out.
        supersede.supersede_matching(&[SupersedeFilter::from_layer(0)]);
        supersede.supersede_matching(&[]);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        for (message, options) in [
            (&b"untagged"[..], MessageOptions::default()),
            (b"newest", tagged(1, 0)),
        ] {
            assert_eq!(
                sender
                    .send(&Bytes::copy_from_slice(message), options, never.as_mut())
                    .await
                    .expect("a send"),
                Sent::Queued
            );
        }
        sender.control.reap(held);
        assert_eq!(next_message(&server).await, b"untagged");
        assert_eq!(next_message(&server).await, b"newest");
        assert_eq!(seal(&sender).await, 2);
    }

    /// A sender whose supersede handle has raised the group floor to 3, and the streams that
    /// `server` accepts of it.
    async fn sender_with_floor_3() -> (StreamSender, Supersede, quinn::Connection) {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        supersede.supersede_matching(&[SupersedeFilter::before_group(3)]);
        (sender, supersede, server)
    }

    #[tokio::test]
    async fn a_message_of_an_older_group_taken_after_a_group_supersede_is_dropped_and_not_counted()
    {
        let (mut sender, supersede, server) = sender_with_floor_3().await;
        // A lower group, a layer and no filter at all leave the floor where it is.
        supersede.supersede_matching(&[SupersedeFilter::before_group(1)]);
        supersede.supersede_matching(&[SupersedeFilter::from_layer(0)]);
        supersede.supersede_matching(&[]);
        assert_eq!(sender.control.state.lock().unwrap().group_floor, 3);

        let mut never = std::pin::pin!(std::future::pending::<()>());
        for (message, options, expected) in [
            (&b"older"[..], tagged(2, 0), Sent::Superseded),
            (b"older top", tagged(1, 2), Sent::Superseded),
            // An untagged message is group 0.
            (b"untagged", MessageOptions::default(), Sent::Superseded),
            (b"keyframe", tagged(3, 0), Sent::Queued),
            (b"newer", tagged(4, 1), Sent::Queued),
        ] {
            let sent = sender
                .send(&Bytes::copy_from_slice(message), options, never.as_mut())
                .await
                .expect("a send");
            assert_eq!(sent, expected, "{}", String::from_utf8_lossy(message));
        }
        // Only the two of group 3 and later got a stream, and only they are counted.
        assert_eq!(seal(&sender).await, 2);
        assert_eq!(next_message(&server).await, b"keyframe");
        assert_eq!(next_message(&server).await, b"newer");
    }

    #[tokio::test]
    async fn a_higher_group_supersede_raises_the_floor() {
        let (mut sender, supersede, _server) = sender_with_floor_3().await;
        supersede.supersede_matching(&[SupersedeFilter::before_group(5)]);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let sent = sender
            .send(&Bytes::from_static(b"four"), tagged(4, 0), never.as_mut())
            .await
            .expect("a send");
        assert_eq!(sent, Sent::Superseded);
        assert_eq!(seal(&sender).await, 0);
    }

    #[tokio::test]
    async fn a_supersede_of_a_layer_or_without_filters_sets_no_floor() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        supersede.supersede_matching(&[SupersedeFilter::from_layer(1)]);
        supersede.supersede_matching(&[]);
        supersede.supersede_matching(&[SupersedeFilter::before_group(0)]);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let sent = sender
            .send(
                &Bytes::from_static(b"untagged"),
                MessageOptions::default(),
                never.as_mut(),
            )
            .await
            .expect("a send");
        assert_eq!(sent, Sent::Queued);
        assert_eq!(seal(&sender).await, 1);
    }

    #[tokio::test]
    async fn a_send_that_waits_for_room_is_dropped_when_a_supersede_raises_the_floor_past_it() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        occupy(&sender, MAX_OPEN_STREAMS);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        let message = Bytes::from_static(b"waits");

        let mut send = Box::pin(sender.send(&message, tagged(1, 0), never.as_mut()));
        assert!(poll_once(&mut send).await.is_pending());
        // No room is made: the supersede alone ends the wait.
        supersede.supersede_matching(&[SupersedeFilter::before_group(2)]);
        assert_eq!(send.await.expect("a send"), Sent::Superseded);
        // Only the streams that `occupy` made are counted.
        assert_eq!(
            seal(&sender).await,
            u64::try_from(MAX_OPEN_STREAMS).unwrap()
        );
    }

    #[tokio::test]
    async fn messages_that_wait_for_the_budget_are_dropped_when_the_floor_rises_past_them() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let held = exhaust_budget(&sender);
        queue_behind_the_budget(
            &mut sender,
            &[
                (b"held", tagged(1, 0)),
                (b"queued", tagged(1, 1)),
                (b"keep", tagged(2, 0)),
            ],
        )
        .await;
        supersede.supersede_matching(&[SupersedeFilter::before_group(2)]);
        // One that is taken while the writer still holds the first is dropped as well.
        let mut never = std::pin::pin!(std::future::pending::<()>());
        assert_eq!(
            sender
                .send(&Bytes::from_static(b"late"), tagged(1, 0), never.as_mut())
                .await
                .expect("a send"),
            Sent::Superseded
        );
        sender.control.reap(held);
        assert_eq!(next_message(&server).await, b"keep");
        assert_eq!(seal(&sender).await, 1);
    }

    #[tokio::test]
    async fn a_message_that_waits_for_stream_credit_is_dropped_when_the_floor_rises_past_it() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        // Use up the peer's stream credit with streams that nothing reads.
        let mut taken = Vec::new();
        while let Some(opened) = client.open_uni().now_or_never() {
            taken.push(opened.expect("a stream"));
            assert!(taken.len() < 10_000, "the peer grants unlimited credit");
        }
        let mut sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        let mut never = std::pin::pin!(std::future::pending::<()>());
        sender
            .send(&Bytes::from_static(b"waits"), tagged(1, 0), never.as_mut())
            .await
            .expect("a send");
        sender
            .control
            .until(|state| state.writer == Writer::Holding)
            .await;

        supersede.supersede_matching(&[SupersedeFilter::before_group(2)]);
        // The writer ends its wait for credit and drops the message.
        sender
            .control
            .until(|state| state.writer != Writer::Holding)
            .await;
        assert_eq!(seal(&sender).await, 0);
        drop(taken);
        drop(server);
    }

    #[tokio::test]
    async fn a_client_sender_sets_no_floor_until_the_answer_accepts_message_streams() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let accepted = Accepted::default();
        let mut sender = sender(&client, 1).gated_by(&accepted);
        let supersede = sender.supersede_handle();
        let mut never = std::pin::pin!(std::future::pending::<()>());

        supersede.supersede_matching(&[SupersedeFilter::before_group(3)]);
        assert_eq!(
            sender
                .send(&Bytes::from_static(b"early"), tagged(1, 0), never.as_mut())
                .await
                .expect("a send"),
            Sent::Queued
        );
        accepted.set();
        supersede.supersede_matching(&[SupersedeFilter::before_group(3)]);
        assert_eq!(
            sender
                .send(&Bytes::from_static(b"late"), tagged(1, 0), never.as_mut())
                .await
                .expect("a send"),
            Sent::Superseded
        );
    }

    #[tokio::test]
    async fn the_options_a_stream_sets_reach_the_sender_that_reads_them() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let sender = sender(&client, 1);
        let supersede = sender.supersede_handle();
        assert_eq!(sender.current_options(), MessageOptions::default());
        supersede.set_message_options(tagged(4, 2));
        assert_eq!(sender.current_options(), tagged(4, 2));
        assert_eq!(supersede.message_options(), tagged(4, 2));
        supersede.set_message_options(MessageOptions::default());
        assert_eq!(sender.current_options(), MessageOptions::default());
    }

    #[tokio::test]
    async fn a_seal_that_is_cancelled_drops_a_message_that_waits_for_stream_credit() {
        let (_client, _server, client, server) = crate::test_io::quic_pair().await;
        // Use up the peer's stream credit with streams that nothing reads. Opening a stream is
        // ready at once while credit is left, and waits once it is gone.
        let mut taken = Vec::new();
        while let Some(opened) = client.open_uni().now_or_never() {
            taken.push(opened.expect("a stream"));
            assert!(taken.len() < 10_000, "the peer grants unlimited credit");
        }
        let mut sender = sender(&client, 1);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        sender
            .send(
                &Bytes::from_static(b"waits"),
                MessageOptions::default(),
                never.as_mut(),
            )
            .await
            .expect("a send");
        sender
            .control
            .until(|state| state.writer == Writer::Holding)
            .await;

        // The call is cancelled while the writer waits for credit: the seal ends, and counts
        // nothing.
        let mut cancelled = std::pin::pin!(std::future::ready(()));
        let count = tokio::time::timeout(Duration::from_secs(10), sender.seal(cancelled.as_mut()))
            .await
            .expect("the seal ends with the call's cancellation");
        assert_eq!(count, 0);
        assert_eq!(sender.control.state.lock().unwrap().writer, Writer::Stopped);
        drop(taken);
        drop(server);
    }

    #[tokio::test]
    async fn a_send_after_the_writer_failed_returns_its_error() {
        let (_client, _server, client, _server_connection) = crate::test_io::quic_pair().await;
        let mut sender = sender(&client, 1);
        let mut never = std::pin::pin!(std::future::pending::<()>());
        client.close(0_u32.into(), b"gone");
        // The send itself only queues the message; the writer finds the connection closed.
        assert_eq!(
            sender
                .send(
                    &Bytes::from_static(b"lost"),
                    MessageOptions::default(),
                    never.as_mut()
                )
                .await
                .expect("a send"),
            Sent::Queued
        );
        sender
            .control
            .until(|state| state.writer == Writer::Stopped)
            .await;
        let error = sender
            .send(
                &Bytes::from_static(b"next"),
                MessageOptions::default(),
                never.as_mut(),
            )
            .await
            .expect_err("the writer's failure");
        assert!(matches!(error, Error::Transport(_)), "{error:?}");
        assert_eq!(seal(&sender).await, 0);
    }
}
