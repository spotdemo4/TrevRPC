//! `QMux` sessions: the connection state, the tasks that read and write records and keep time, and
//! the [`Session`] handle.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Waker;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::sync::Notify;
use tokio::time::Instant;

use super::error::{Error, TransportError, TransportErrorCode};
use super::frame::{self, Frame, MAX_CONTROL_FRAME, MAX_STREAMS_LIMIT, Parser};
use super::params::{DEFAULT_MAX_RECORD_SIZE, Parameters};
use super::record::{HEADROOM, ReadError, RecordRead, RecordWrite};
use super::sched::{QUANTUM, SendQueue};
use super::stream::{self, RecvStream, SendStream, StreamState};

/// The side of a session. Clients open streams with even IDs, servers with odd ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Client,
    Server,
}

impl Role {
    const fn bit(self) -> u64 {
        match self {
            Self::Client => 0,
            Self::Server => 1,
        }
    }
}

const DEFAULT_STREAM_SEND_BUFFER: usize = 64 * 1024;
const DEFAULT_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
const DEFAULT_SEND_RECORD_SIZE: usize = 64 * 1024;
/// The smallest gap between two runs of the timer.
const MIN_TICK: Duration = Duration::from_millis(10);
/// How long a closing session may take to send the data it still can, beyond its close timeout,
/// before it gives up on a peer that does not read.
pub(super) const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
/// A STREAM frame is only started with this much room left in the record.
const MIN_STREAM_FRAME: usize = 32;

/// How a session behaves.
#[derive(Clone, Debug)]
pub struct Config {
    /// The transport parameters advertised to the peer. Unidirectional streams and datagrams are
    /// not supported, so their parameters must stay zero.
    pub parameters: Parameters,
    /// Sends a `QX_PING` after this long without sending a record, at most half the idle timeout.
    pub keep_alive: Option<Duration>,
    /// How long the peer's transport parameters may take to arrive.
    pub handshake_timeout: Option<Duration>,
    /// How long a closing session waits for the peer to end the connection.
    pub close_timeout: Duration,
    /// How many bytes each stream buffers before writes wait.
    pub stream_send_buffer: usize,
    /// The largest record this endpoint builds, below the peer's `max_record_size`. It is at least
    /// [`DEFAULT_MAX_RECORD_SIZE`], which every peer accepts.
    pub max_send_record_size: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            parameters: Parameters::default(),
            keep_alive: None,
            handshake_timeout: None,
            close_timeout: DEFAULT_CLOSE_TIMEOUT,
            stream_send_buffer: DEFAULT_STREAM_SEND_BUFFER,
            max_send_record_size: DEFAULT_SEND_RECORD_SIZE,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Open,
    /// Sends `CONNECTION_CLOSE` after the data that can still be sent, ends the sending direction
    /// and waits for the peer to end the connection.
    Close,
    /// Ends the sending direction without frames: the peer closed, or the idle timeout expired.
    Quiet,
    /// Releases the connection at once: it failed.
    Abort,
}

/// What the session tasks and handles share.
pub(super) struct Shared {
    state: Mutex<State>,
    /// Wakes the writer task, which keeps a permit when it is busy.
    writer: Notify,
    /// Wakes the waiters for session events: the handshake, streams to accept, stream credit,
    /// the end of the reader, and the end of the session.
    events: Notify,
    /// Stops the reader task.
    stop_reader: Notify,
    start: Instant,
    /// Milliseconds since `start` of the last record received and sent.
    last_received: AtomicU64,
    last_sent: AtomicU64,
    pin_budget: Arc<PinBudget>,
}

/// Bounds the memory that received records hold while parts of them are handed out without
/// copying.
///
/// A slice of a record keeps the whole record alive, so a peer could hold a large record with a
/// sliver of STREAM data in a stream nobody reads. Records own their allocation (see
/// [`RecordRead`]), so each is charged in full against the budget until its last slice is dropped,
/// and its data is handed out without copying while the budget has room. Once it is full, data is
/// copied instead, so memory stays within the budget plus what flow control admits.
struct PinBudget {
    pinned: AtomicUsize,
    limit: usize,
}

impl PinBudget {
    /// The smallest budget, whatever the connection window.
    const MIN: usize = 1 << 20;

    fn new(connection_window: u64) -> Self {
        Self {
            pinned: AtomicUsize::new(0),
            limit: usize::try_from(connection_window)
                .unwrap_or(usize::MAX)
                .max(Self::MIN),
        }
    }

    /// `record`, charged against the budget when it may be handed out in parts without copying,
    /// and whether it was.
    fn pin(self: &Arc<Self>, record: Bytes) -> (Bytes, bool) {
        let len = record.len();
        let mut pinned = self.pinned.load(Ordering::Acquire);
        loop {
            let Some(total) = pinned.checked_add(len).filter(|total| *total <= self.limit) else {
                return (record, false);
            };
            match self.pinned.compare_exchange_weak(
                pinned,
                total,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(current) => pinned = current,
            }
        }
        let owner = PinnedRecord {
            bytes: record,
            budget: Arc::clone(self),
        };
        (Bytes::from_owner(owner), true)
    }
}

/// A record charged against a [`PinBudget`], which gets the charge back once the last slice is
/// gone.
struct PinnedRecord {
    bytes: Bytes,
    budget: Arc<PinBudget>,
}

impl AsRef<[u8]> for PinnedRecord {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for PinnedRecord {
    fn drop(&mut self) {
        self.budget
            .pinned
            .fetch_sub(self.bytes.len(), Ordering::AcqRel);
    }
}

/// The connection-level flow control of a session.
#[derive(Debug, Default)]
struct Flow {
    send_max: u64,
    sent: u64,
    recv_max: u64,
    recv_window: u64,
    received: u64,
    consumed: u64,
    send_max_data: bool,
}

/// The state of a session, guarded by its lock.
#[allow(clippy::struct_excessive_bools)] // Protocol state: each flag is a frame owed or an event.
pub(super) struct State {
    role: Role,
    local: Parameters,
    peer: Parameters,
    params_received: bool,
    pub(super) idle_timeout: Option<Duration>,
    max_send_record_size: usize,
    pub(super) stream_send_buffer: usize,
    close_timeout: Duration,

    pub(super) close: Option<Error>,
    mode: Mode,
    close_frame: Bytes,
    reader_done: bool,
    /// Set when the writer has something new to act on, and when session waiters must wake.
    pub(super) wake_writer: bool,
    wake_events: bool,
    /// Tasks to wake once the lock is released.
    pub(super) wakers: Vec<Waker>,

    pub(super) streams: StreamMap,
    /// The bidirectional streams this endpoint opened, and the peer's limit on them.
    opened: u64,
    open_max: u64,
    /// The bidirectional streams the peer opened, and the limit advertised to it.
    incoming: u64,
    incoming_max: u64,
    send_max_streams: bool,
    accept: VecDeque<u64>,

    flow: Flow,
    control: VecDeque<Bytes>,
    pub(super) queue: SendQueue,
    ping_sent: u64,
    ping_received: Option<u64>,
    send_ping: bool,
    send_ping_reply: bool,
}

/// Hashes stream IDs. They are small integers that a peer can only open in order and up to the
/// stream limit, so they need none of `SipHash`'s defence against flooding, which costs a lock
/// holder time on every frame.
#[derive(Default)]
pub(super) struct StreamIdHasher(u64);

impl Hasher for StreamIdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(*byte);
        }
    }

    fn write_u64(&mut self, n: u64) {
        // Fibonacci hashing mixes an ID into the high bits of the product, while its low bits
        // depend only on the ID's own low bits, which in a stream ID are the initiator and
        // direction. The table picks a bucket from the low bits of the hash, and takes its tag from
        // the top 7, so the product is rotated to put the mixed bits there.
        self.0 = n.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(32);
    }
}

/// The streams of a session, by ID.
pub(super) type StreamMap = HashMap<u64, StreamState, BuildHasherDefault<StreamIdHasher>>;

/// The stream number of `id`, and whether it is bidirectional.
const fn stream_num(id: u64) -> u64 {
    id >> 2
}

const fn is_bidi(id: u64) -> bool {
    id & 2 == 0
}

fn protocol_error(code: TransportErrorCode, frame_type: u64, reason: String) -> TransportError {
    TransportError::new(code, frame_type, reason)
}

fn len_u64(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `f` on the state, then wakes the writer and the session waiters if it asked for them.
    pub(super) fn with_state<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        let mut state = self.lock();
        let result = f(&mut state);
        let wake_writer = std::mem::take(&mut state.wake_writer);
        let wake_events = std::mem::take(&mut state.wake_events);
        let wakers = if state.wakers.is_empty() {
            Vec::new()
        } else {
            std::mem::take(&mut state.wakers)
        };
        drop(state);
        // Woken outside the lock, so that scheduling the tasks does not lengthen it.
        for waker in wakers {
            waker.wake();
        }
        if wake_writer {
            self.writer.notify_one();
        }
        if wake_events {
            self.events.notify_waiters();
        }
        result
    }

    /// Waits until `check` returns a value, checking it again after each session event.
    async fn wait_for<T>(&self, mut check: impl FnMut(&mut State) -> Option<T>) -> T {
        loop {
            let notified = self.events.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            if let Some(value) = self.with_state(&mut check) {
                return value;
            }
            notified.await;
        }
    }

    fn now_millis(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn millis_since(&self, stamp: &AtomicU64) -> Duration {
        Duration::from_millis(
            self.now_millis()
                .saturating_sub(stamp.load(Ordering::Relaxed)),
        )
    }

    /// Ends the session with `error` unless it has ended already.
    fn close_with(&self, error: Error, close_frame: Option<Bytes>, mode: Mode) {
        self.with_state(|state| state.close_with(error, close_frame, mode));
        if mode == Mode::Abort {
            self.stop_reader.notify_one();
        }
    }

    /// Closes the session after a local protocol error.
    fn fail(&self, error: TransportError) {
        let mut close_frame = BytesMut::new();
        frame::put_connection_close(&mut close_frame, Some(&error), 0, error.reason.as_bytes());
        self.close_with(
            Error::Transport {
                error,
                remote: false,
            },
            Some(close_frame.freeze()),
            Mode::Close,
        );
    }
}

impl State {
    fn new(role: Role, config: &Config) -> Self {
        let local = config.parameters.clone();
        let flow = Flow {
            recv_max: local.initial_max_data,
            recv_window: local.initial_max_data,
            ..Flow::default()
        };
        let mut state = Self {
            role,
            incoming_max: local.initial_max_streams_bidi,
            local,
            peer: Parameters {
                max_record_size: DEFAULT_MAX_RECORD_SIZE,
                ..Parameters::default()
            },
            params_received: false,
            idle_timeout: None,
            max_send_record_size: config
                .max_send_record_size
                .max(usize::try_from(DEFAULT_MAX_RECORD_SIZE).unwrap_or(usize::MAX)),
            stream_send_buffer: config.stream_send_buffer.max(1),
            close_timeout: config.close_timeout,
            close: None,
            mode: Mode::Open,
            close_frame: Bytes::new(),
            reader_done: false,
            wake_writer: false,
            wake_events: false,
            wakers: Vec::new(),
            streams: StreamMap::default(),
            opened: 0,
            open_max: 0,
            incoming: 0,
            send_max_streams: false,
            accept: VecDeque::new(),
            flow,
            control: VecDeque::new(),
            queue: SendQueue::default(),
            ping_sent: 0,
            ping_received: None,
            send_ping: false,
            send_ping_reply: false,
        };
        // The transport parameters must be the first frame on the wire.
        let parameters = state.local.clone();
        state.queue_control(|buf| parameters.encode(buf));
        state
    }

    fn close_with(&mut self, error: Error, close_frame: Option<Bytes>, mode: Mode) {
        if self.close.is_some() {
            return;
        }
        self.close = Some(error);
        self.mode = mode;
        if let Some(close_frame) = close_frame {
            self.close_frame = close_frame;
        }
        for stream in self.streams.values_mut() {
            stream.wake_recv(&mut self.wakers);
            stream.wake_send(&mut self.wakers);
        }
        self.wake_writer = true;
        self.wake_events = true;
    }

    pub(super) fn queue_control(&mut self, encode: impl FnOnce(&mut BytesMut)) {
        let mut buf = BytesMut::new();
        encode(&mut buf);
        self.control.push_back(buf.freeze());
        self.wake_writer = true;
    }

    /// Returns `n` received bytes of connection credit to the peer.
    pub(super) fn connection_consumed(&mut self, n: u64) {
        let flow = &mut self.flow;
        flow.consumed = flow.consumed.saturating_add(n);
        if flow.recv_max.saturating_sub(flow.consumed) <= flow.recv_window / 2 {
            flow.recv_max = flow.consumed.saturating_add(flow.recv_window);
            flow.send_max_data = true;
            self.wake_writer = true;
        }
    }

    const fn is_local(&self, id: u64) -> bool {
        id & 1 == self.role.bit()
    }

    /// The largest record this endpoint sends.
    fn record_limit(&self) -> usize {
        usize::try_from(self.peer.record_size())
            .unwrap_or(usize::MAX)
            .min(self.max_send_record_size)
    }

    /// Creates stream `id` with the windows its initiator calls for.
    fn new_stream(&mut self, id: u64) {
        let (send_max, recv_window) = if self.is_local(id) {
            (
                self.peer.initial_max_stream_data_bidi_remote,
                self.local.initial_max_stream_data_bidi_local,
            )
        } else {
            (
                self.peer.initial_max_stream_data_bidi_local,
                self.local.initial_max_stream_data_bidi_remote,
            )
        };
        self.streams
            .insert(id, StreamState::new(send_max, recv_window));
    }

    /// Opens a bidirectional stream if the peer's limit allows it.
    fn open(&mut self) -> Option<u64> {
        if self.opened >= self.open_max {
            return None;
        }
        let id = self.opened.wrapping_shl(2) | self.role.bit();
        self.opened = self.opened.saturating_add(1);
        self.new_stream(id);
        Some(id)
    }

    /// Checks that a frame names a stream that exists or may exist, opening the peer's streams up
    /// to it. It reports whether the stream is still held; one that is not was released.
    fn resolve_stream(&mut self, id: u64, frame_type: u64) -> Result<bool, TransportError> {
        let num = stream_num(id);
        if !is_bidi(id) {
            // Unidirectional streams are never opened, and the peer may open none.
            return Err(if self.is_local(id) {
                protocol_error(
                    TransportErrorCode::STREAM_STATE_ERROR,
                    frame_type,
                    format!("stream {id} was never opened"),
                )
            } else {
                protocol_error(
                    TransportErrorCode::STREAM_LIMIT_ERROR,
                    frame_type,
                    format!("stream {id} exceeds the unidirectional stream limit 0"),
                )
            });
        }
        if self.is_local(id) {
            if num >= self.opened {
                return Err(protocol_error(
                    TransportErrorCode::STREAM_STATE_ERROR,
                    frame_type,
                    format!("stream {id} was never opened"),
                ));
            }
            return Ok(self.streams.contains_key(&id));
        }
        if num < self.incoming {
            return Ok(self.streams.contains_key(&id));
        }
        if num >= self.incoming_max {
            return Err(protocol_error(
                TransportErrorCode::STREAM_LIMIT_ERROR,
                frame_type,
                format!("stream {id} exceeds the stream limit {}", self.incoming_max),
            ));
        }
        let peer = 1_u64.wrapping_sub(self.role.bit());
        while self.incoming <= num {
            let new = self.incoming.wrapping_shl(2) | peer;
            self.new_stream(new);
            self.accept.push_back(new);
            self.incoming = self.incoming.saturating_add(1);
        }
        self.wake_events = true;
        Ok(true)
    }

    /// Grants the peer a new stream, once stream `id` has ended in both directions if it opened
    /// it, and forgets the stream once its halves are gone too.
    pub(super) fn check_complete(&mut self, id: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.completed || !stream.send_done() || !stream.recv_done() {
            return;
        }
        stream.completed = true;
        if stream.handles == 0 {
            self.streams.remove(&id);
        }
        if !self.is_local(id) {
            self.incoming_max = self.incoming_max.saturating_add(1);
            self.send_max_streams = true;
            self.wake_writer = true;
        }
    }

    // -----------------------------------------------------------------------------------------
    // Receiving
    // -----------------------------------------------------------------------------------------

    /// Applies the frames of one record. Once the session is closing, records are discarded.
    /// Its STREAM data is kept without copying when `zero_copy`, and copied otherwise.
    fn handle_record(&mut self, record: Bytes, zero_copy: bool) -> Result<(), TransportError> {
        if self.close.is_some() {
            return Ok(());
        }
        let mut parser = Parser::new(record);
        while parser.has_more() {
            let (frame_type, frame) = parser.next_frame()?;
            if !self.params_received && frame_type != frame::TRANSPORT_PARAMETERS {
                return Err(protocol_error(
                    TransportErrorCode::PROTOCOL_VIOLATION,
                    frame_type,
                    "first frame is not QX_TRANSPORT_PARAMETERS".into(),
                ));
            }
            self.handle_frame(frame_type, frame, zero_copy)?;
            if self.close.is_some() {
                return Ok(());
            }
        }
        Ok(())
    }

    fn handle_frame(
        &mut self,
        frame_type: u64,
        frame: Frame,
        zero_copy: bool,
    ) -> Result<(), TransportError> {
        match frame {
            Frame::TransportParameters(body) => self.handle_parameters(&body),
            Frame::Padding | Frame::DataBlocked(_) => Ok(()),
            Frame::Stream {
                id,
                offset,
                data,
                fin,
            } => self.handle_stream(frame_type, id, offset, data, fin, zero_copy),
            Frame::ResetStream {
                id,
                code,
                final_size,
            } => self.handle_reset_stream(frame_type, id, code, final_size),
            Frame::StopSending { id, code } => self.handle_stop_sending(frame_type, id, code),
            Frame::MaxData(_)
            | Frame::MaxStreamData { .. }
            | Frame::MaxStreams { .. }
            | Frame::StreamsBlocked { .. } => self.handle_limit(frame_type, &frame),
            Frame::StreamDataBlocked { id, .. } => self.resolve_stream(id, frame_type).map(drop),
            Frame::ConnectionClose { .. } | Frame::ApplicationClose { .. } => {
                self.handle_close(frame);
                Ok(())
            }
            Frame::Datagram { .. } => Err(protocol_error(
                TransportErrorCode::PROTOCOL_VIOLATION,
                frame_type,
                "DATAGRAM frame without max_datagram_frame_size".into(),
            )),
            Frame::Ping(_) | Frame::PingResponse(_) => self.handle_ping(frame_type, &frame),
        }
    }

    /// Applies a `MAX_DATA`, `MAX_STREAM_DATA`, `MAX_STREAMS` or `STREAMS_BLOCKED` frame.
    fn handle_limit(&mut self, frame_type: u64, frame: &Frame) -> Result<(), TransportError> {
        match *frame {
            Frame::MaxData(max) => {
                if max > self.flow.send_max {
                    self.flow.send_max = max;
                    self.wake_writer = true;
                }
            }
            Frame::MaxStreamData { id, max } => {
                if self.resolve_stream(id, frame_type)?
                    && let Some(stream) = self.streams.get_mut(&id)
                    && max > stream.send_max
                {
                    stream.send_max = max;
                    self.mark_ready(id);
                }
            }
            Frame::MaxStreams { max, .. } | Frame::StreamsBlocked { max, .. }
                if max > MAX_STREAMS_LIMIT =>
            {
                return Err(protocol_error(
                    TransportErrorCode::FRAME_ENCODING_ERROR,
                    frame_type,
                    format!("stream count {max} exceeds 2^60"),
                ));
            }
            Frame::MaxStreams { bidi: true, max } if max > self.open_max => {
                self.open_max = max;
                self.wake_events = true;
            }
            _ => {}
        }
        Ok(())
    }

    /// Ends the session on the peer's `CONNECTION_CLOSE`.
    fn handle_close(&mut self, frame: Frame) {
        let error = match frame {
            Frame::ConnectionClose {
                code,
                frame_type,
                reason,
            } => Error::Transport {
                error: TransportError::new(
                    TransportErrorCode(code),
                    frame_type,
                    String::from_utf8_lossy(&reason),
                ),
                remote: true,
            },
            Frame::ApplicationClose { code, reason } => Error::ApplicationClosed {
                code,
                reason: String::from_utf8_lossy(&reason).into_owned(),
                remote: true,
            },
            _ => return,
        };
        self.close_with(error, None, Mode::Quiet);
    }

    /// Answers a `QX_PING` request, and checks a response.
    fn handle_ping(&mut self, frame_type: u64, frame: &Frame) -> Result<(), TransportError> {
        match *frame {
            Frame::Ping(sequence) => {
                // Sequence numbers must strictly increase but may start anywhere, including 0.
                if self.ping_received.is_some_and(|last| sequence <= last) {
                    return Err(protocol_error(
                        TransportErrorCode::PROTOCOL_VIOLATION,
                        frame_type,
                        format!("QX_PING sequence number {sequence} is not increasing"),
                    ));
                }
                self.ping_received = Some(sequence);
                self.send_ping_reply = true;
                self.wake_writer = true;
            }
            Frame::PingResponse(sequence) if sequence > self.ping_sent => {
                return Err(protocol_error(
                    TransportErrorCode::PROTOCOL_VIOLATION,
                    frame_type,
                    format!("QX_PING response {sequence} was never requested"),
                ));
            }
            _ => {}
        }
        Ok(())
    }

    fn handle_parameters(&mut self, body: &[u8]) -> Result<(), TransportError> {
        if self.params_received {
            return Err(protocol_error(
                TransportErrorCode::PROTOCOL_VIOLATION,
                frame::TRANSPORT_PARAMETERS,
                "repeated QX_TRANSPORT_PARAMETERS".into(),
            ));
        }
        let peer = Parameters::decode(body)?;
        self.params_received = true;
        self.open_max = peer.initial_max_streams_bidi;
        self.flow.send_max = peer.initial_max_data;
        let local = Some(self.local.max_idle_timeout).filter(|idle| !idle.is_zero());
        let remote = Some(peer.max_idle_timeout).filter(|idle| !idle.is_zero());
        self.idle_timeout = match (local, remote) {
            (Some(local), Some(remote)) => Some(local.min(remote)),
            (local, remote) => local.or(remote),
        };
        self.peer = peer;
        self.wake_events = true;
        self.wake_writer = true;
        Ok(())
    }

    fn handle_stream(
        &mut self,
        frame_type: u64,
        id: u64,
        offset: u64,
        data: Bytes,
        fin: bool,
        zero_copy: bool,
    ) -> Result<(), TransportError> {
        if !self.resolve_stream(id, frame_type)? {
            // The stream was released, so its final size is known and every byte up to it was
            // received: a conforming peer sends nothing more. Data would lie beyond the final
            // size, while an empty frame costs nothing to ignore.
            if data.is_empty() {
                return Ok(());
            }
            return Err(protocol_error(
                TransportErrorCode::FINAL_SIZE_ERROR,
                frame_type,
                format!("stream {id} data beyond its final size"),
            ));
        }
        let Some(stream) = self.streams.get_mut(&id) else {
            return Ok(());
        };
        let len = len_u64(data.len());
        let end = offset.saturating_add(len);
        if stream
            .final_size
            .is_some_and(|final_size| end > final_size || (fin && end != final_size))
        {
            return Err(protocol_error(
                TransportErrorCode::FINAL_SIZE_ERROR,
                frame_type,
                format!("stream {id} data beyond its final size"),
            ));
        }
        if offset != stream.received {
            return Err(protocol_error(
                TransportErrorCode::PROTOCOL_VIOLATION,
                frame_type,
                format!(
                    "stream {id} data at offset {offset}, expected {}",
                    stream.received
                ),
            ));
        }
        if end > stream.recv_max {
            return Err(protocol_error(
                TransportErrorCode::FLOW_CONTROL_ERROR,
                frame_type,
                format!("stream {id} exceeds its flow control limit"),
            ));
        }
        self.flow.received = self.flow.received.saturating_add(len);
        if self.flow.received > self.flow.recv_max {
            return Err(protocol_error(
                TransportErrorCode::FLOW_CONTROL_ERROR,
                frame_type,
                "connection flow control limit exceeded".into(),
            ));
        }
        stream.received = end;
        if fin {
            stream.final_size = Some(end);
            stream.fin_received = true;
        }
        let discard = stream.read_stopped.is_some() || stream.reset_received.is_some();
        if discard {
            stream.read = end;
        } else if !data.is_empty() {
            // A part of a record keeps all of it alive, so data is only kept without copying
            // from a record the pin budget accounts for; see `PinBudget`.
            let data = if zero_copy {
                data
            } else {
                Bytes::copy_from_slice(&data)
            };
            stream.recv.push_back(data);
        }
        stream.wake_recv(&mut self.wakers);
        if discard {
            self.connection_consumed(len);
        }
        self.check_complete(id);
        Ok(())
    }

    fn handle_reset_stream(
        &mut self,
        frame_type: u64,
        id: u64,
        code: u64,
        final_size: u64,
    ) -> Result<(), TransportError> {
        if !self.resolve_stream(id, frame_type)? {
            return Ok(());
        }
        let Some(stream) = self.streams.get_mut(&id) else {
            return Ok(());
        };
        if stream.fin_received && stream.final_size == Some(final_size) {
            // Every byte has arrived already, so the reset changes nothing.
            return Ok(());
        }
        if stream.final_size.is_some_and(|known| known != final_size)
            || final_size < stream.received
        {
            return Err(protocol_error(
                TransportErrorCode::FINAL_SIZE_ERROR,
                frame_type,
                format!("stream {id} reset with an inconsistent final size"),
            ));
        }
        if final_size > stream.recv_max {
            return Err(protocol_error(
                TransportErrorCode::FLOW_CONTROL_ERROR,
                frame_type,
                format!("stream {id} final size exceeds its flow control limit"),
            ));
        }
        self.flow.received = self
            .flow
            .received
            .saturating_add(final_size.saturating_sub(stream.received));
        if self.flow.received > self.flow.recv_max {
            return Err(protocol_error(
                TransportErrorCode::FLOW_CONTROL_ERROR,
                frame_type,
                "connection flow control limit exceeded".into(),
            ));
        }
        stream.received = final_size;
        stream.final_size = Some(final_size);
        if stream.read_stopped.is_none() && stream.reset_received.is_none() {
            stream.reset_received = Some(code);
        }
        let unread = final_size.saturating_sub(stream.read);
        stream.read = final_size;
        stream.recv.clear();
        stream.wake_recv(&mut self.wakers);
        self.connection_consumed(unread);
        self.check_complete(id);
        Ok(())
    }

    fn handle_stop_sending(
        &mut self,
        frame_type: u64,
        id: u64,
        code: u64,
    ) -> Result<(), TransportError> {
        if !self.resolve_stream(id, frame_type)? {
            return Ok(());
        }
        let Some(stream) = self.streams.get_mut(&id) else {
            return Ok(());
        };
        if !stream.send_done() {
            stream.stop_received = Some(code);
            self.reset_send(id, code);
        }
        Ok(())
    }

    // -----------------------------------------------------------------------------------------
    // Sending
    // -----------------------------------------------------------------------------------------

    /// Appends the next record's frames to `buf`, which holds the transport's [`HEADROOM`]. It
    /// reports whether the record ran out of room with more to send, and a mode other than
    /// [`Mode::Open`] once the session is done sending after these frames.
    fn build_record(&mut self, buf: &mut BytesMut) -> (bool, Mode) {
        match self.mode {
            Mode::Abort | Mode::Quiet => return (false, self.mode),
            Mode::Open | Mode::Close => {}
        }
        let limit = self.record_limit().saturating_add(HEADROOM);
        while let Some(control) = self.control.front() {
            if buf.len().saturating_add(control.len()) > limit {
                return (true, Mode::Open);
            }
            buf.extend_from_slice(control);
            self.control.pop_front();
        }
        self.append_flow_control(buf, limit);
        let full = self.append_stream_data(buf, limit);
        if full || self.mode == Mode::Open {
            return (full, Mode::Open);
        }
        // Closing: everything that could be sent has been, so CONNECTION_CLOSE goes last.
        if buf.len().saturating_add(self.close_frame.len()) > limit {
            return (true, Mode::Open);
        }
        buf.extend_from_slice(&self.close_frame);
        (false, Mode::Close)
    }

    fn append_flow_control(&mut self, buf: &mut BytesMut, limit: usize) {
        let room = |buf: &BytesMut| buf.len().saturating_add(MAX_CONTROL_FRAME) <= limit;
        if self.flow.send_max_data && room(buf) {
            frame::put_max_data(buf, self.flow.recv_max);
            self.flow.send_max_data = false;
        }
        if self.send_max_streams && room(buf) {
            frame::put_max_streams(buf, true, self.incoming_max);
            self.send_max_streams = false;
        }
        if self.send_ping_reply && room(buf) {
            frame::put_ping(
                buf,
                frame::PING_RESPONSE,
                self.ping_received.unwrap_or_default(),
            );
            self.send_ping_reply = false;
        }
        if self.send_ping && room(buf) {
            self.ping_sent = self.ping_sent.saturating_add(1);
            frame::put_ping(buf, frame::PING, self.ping_sent);
            self.send_ping = false;
        }
    }

    /// Appends STREAM frames of the queued streams by priority until the record is full or nothing
    /// more may be sent. It reports whether another record has data to send.
    fn append_stream_data(&mut self, buf: &mut BytesMut, limit: usize) -> bool {
        let mut priority = self.queue.first_priority();
        while let Some(level) = priority {
            loop {
                let mut progressed = false;
                for _ in 0..self.queue.len_at(level) {
                    let Some(id) = self.queue.pop_front(level) else {
                        break;
                    };
                    match self.send_stream(id, buf, limit) {
                        Sent::NoRoom => {
                            self.queue.push_front(id, level);
                            return true;
                        }
                        Sent::More => {
                            self.queue.push_back(id, level);
                            progressed = true;
                        }
                        Sent::Blocked => self.queue.push_back(id, level),
                        Sent::Dequeued => {}
                    }
                }
                if !progressed {
                    break;
                }
            }
            priority = self.queue.next_priority(level);
        }
        false
    }

    /// Appends one STREAM frame of at most [`QUANTUM`] bytes of stream `id`, or its FIN.
    fn send_stream(&mut self, id: u64, buf: &mut BytesMut, limit: usize) -> Sent {
        let room = limit.saturating_sub(buf.len());
        if room < MIN_STREAM_FRAME {
            return Sent::NoRoom;
        }
        let Some(stream) = self.streams.get_mut(&id) else {
            return Sent::Dequeued;
        };
        if stream.reset_sent.is_some() {
            stream.queued = false;
            return Sent::Dequeued;
        }
        let pending = stream.send_buffered;
        let credit = stream
            .send_max
            .saturating_sub(stream.sent)
            .min(self.flow.send_max.saturating_sub(self.flow.sent));
        let mut n = pending
            .min(usize::try_from(credit).unwrap_or(usize::MAX))
            .min(QUANTUM);
        let header = frame::stream_header_len(id, stream.sent, n);
        n = n.min(room.saturating_sub(header));
        let fin = stream.fin_requested && n == pending;
        if n == 0 && !fin {
            if pending == 0 || stream.sent == stream.send_max {
                // Nothing to send, or blocked on the stream's own limit, which MAX_STREAM_DATA
                // lifts.
                stream.queued = false;
                return Sent::Dequeued;
            }
            if credit == 0 {
                return Sent::Blocked;
            }
            return Sent::NoRoom;
        }
        frame::put_stream_header(buf, id, stream.sent, n, fin);
        stream.take_send(n, buf);
        let sent = len_u64(n);
        stream.sent = stream.sent.saturating_add(sent);
        self.flow.sent = self.flow.sent.saturating_add(sent);
        stream.wake_send(&mut self.wakers);
        if fin {
            stream.fin_sent = true;
            stream.queued = false;
            self.check_complete(id);
            return Sent::Dequeued;
        }
        if stream.send_buffered > 0 || stream.fin_requested {
            return Sent::More;
        }
        stream.queued = false;
        Sent::Dequeued
    }
}

/// What [`State::send_stream`] did with a stream.
enum Sent {
    /// The record is full. The stream stays queued.
    NoRoom,
    /// The stream sent and has more to send. It stays queued.
    More,
    /// The stream is blocked on the connection's flow control limit. It stays queued.
    Blocked,
    /// The stream left the queue: it sent everything, was reset, or ran into its own limit.
    Dequeued,
}

// ---------------------------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------------------------

async fn read_loop<R: RecordRead>(shared: Arc<Shared>, mut reader: R) {
    loop {
        let record = tokio::select! {
            biased;
            () = shared.stop_reader.notified() => break,
            record = reader.read_record() => record,
        };
        match record {
            Ok(Some(record)) => {
                shared
                    .last_received
                    .store(shared.now_millis(), Ordering::Relaxed);
                let (record, zero_copy) = shared.pin_budget.pin(record);
                if let Err(error) =
                    shared.with_state(|state| state.handle_record(record, zero_copy))
                {
                    shared.fail(error);
                }
            }
            Ok(None) => {
                shared.close_with(Error::ConnectionLost(None), None, Mode::Abort);
                break;
            }
            Err(ReadError::TooLarge { size, max }) => shared.fail(TransportError::new(
                TransportErrorCode::FRAME_ENCODING_ERROR,
                0,
                format!("record of {size} bytes exceeds max_record_size {max}"),
            )),
            Err(ReadError::Malformed(what)) => {
                shared.fail(TransportError::new(
                    TransportErrorCode::PROTOCOL_VIOLATION,
                    0,
                    what,
                ));
            }
            Err(ReadError::Io(error)) => {
                shared.close_with(Error::connection_lost(error), None, Mode::Abort);
                break;
            }
        }
    }
    shared.with_state(|state| {
        state.reader_done = true;
        state.wake_events = true;
    });
}

async fn write_loop<W: RecordWrite>(shared: Arc<Shared>, mut writer: W) {
    // Gives up on a writer stuck on a peer that stopped reading, so that the connection is
    // released: at once once the session is aborted, and otherwise once a closing session has had
    // time to send what it can and say goodbye.
    let give_up = async {
        let (mode, close_timeout) = shared
            .wait_for(|state| {
                state
                    .close
                    .is_some()
                    .then_some((state.mode, state.close_timeout))
            })
            .await;
        if mode != Mode::Abort {
            tokio::time::sleep(close_timeout.saturating_add(DRAIN_TIMEOUT)).await;
        }
    };
    let run = async {
        if let Some(mode) = write_records(&shared, &mut writer).await {
            finish(&shared, &mut writer, mode).await;
        }
    };
    tokio::select! {
        () = give_up => {}
        () = run => {}
    }
    drop(writer);
    shared.stop_reader.notify_one();
}

/// Writes records until the session is done sending, returning how it ends, or `None` once the
/// connection failed.
async fn write_records<W: RecordWrite>(shared: &Shared, writer: &mut W) -> Option<Mode> {
    let mut record = BytesMut::new();
    loop {
        loop {
            record.clear();
            record.resize(HEADROOM, 0);
            let (full, mode) = shared.with_state(|state| {
                let result = state.build_record(&mut record);
                // Building the record may have queued frames, such as MAX_STREAMS, for the next.
                let again = std::mem::take(&mut state.wake_writer);
                (result.0 || again, result.1)
            });
            if record.len() > HEADROOM {
                if let Err(error) = writer.write_record(&mut record).await {
                    shared.close_with(Error::connection_lost(error), None, Mode::Abort);
                    return None;
                }
                shared
                    .last_sent
                    .store(shared.now_millis(), Ordering::Relaxed);
            }
            if mode != Mode::Open {
                return Some(mode);
            }
            if !full {
                break;
            }
        }
        if let Err(error) = writer.flush().await {
            shared.close_with(Error::connection_lost(error), None, Mode::Abort);
            return None;
        }
        shared.writer.notified().await;
    }
}

/// Ends the connection once the session has stopped sending.
async fn finish<W: RecordWrite>(shared: &Shared, writer: &mut W, mode: Mode) {
    if mode == Mode::Abort {
        return;
    }
    let close_timeout = shared.with_state(|state| state.close_timeout);
    let wait = async {
        if writer.close_write().await.is_ok() && mode == Mode::Close {
            shared
                .wait_for(|state| state.reader_done.then_some(()))
                .await;
        }
    };
    let _ = tokio::time::timeout(close_timeout, wait).await;
}

/// `duration` divided by `n`.
fn fraction(duration: Duration, n: u32) -> Duration {
    duration.checked_div(n).unwrap_or_default()
}

/// Enforces the idle timeout and sends keep-alives.
async fn timer_loop(shared: Arc<Shared>, keep_alive: Option<Duration>) {
    let Some(idle) = shared
        .wait_for(|state| {
            if state.close.is_some() {
                Some(None)
            } else if state.params_received {
                Some(Some(state.idle_timeout))
            } else {
                None
            }
        })
        .await
    else {
        return;
    };
    let keep_alive = match (idle, keep_alive) {
        // Keep-alives must reach the peer well within the negotiated timeout.
        (Some(idle), Some(keep_alive)) => Some(keep_alive.min(fraction(idle, 2))),
        (_, keep_alive) => keep_alive,
    };
    let tick = match (idle, keep_alive) {
        (None, None) => return,
        (Some(idle), None) => fraction(idle, 4),
        (None, Some(keep_alive)) => fraction(keep_alive, 2),
        (Some(idle), Some(keep_alive)) => fraction(idle, 4).min(fraction(keep_alive, 2)),
    }
    .max(MIN_TICK);
    let closed = shared.wait_for(|state| state.close.is_some().then_some(()));
    let mut closed = std::pin::pin!(closed);
    let start = Instant::now()
        .checked_add(tick)
        .unwrap_or_else(Instant::now);
    let mut interval = tokio::time::interval_at(start, tick);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = &mut closed => return,
            _ = interval.tick() => {}
        }
        let since_sent = shared.millis_since(&shared.last_sent);
        let since_activity = since_sent.min(shared.millis_since(&shared.last_received));
        if idle.is_some_and(|idle| since_activity >= idle) {
            shared.close_with(Error::IdleTimeout, None, Mode::Quiet);
            return;
        }
        if keep_alive.is_some_and(|keep_alive| since_sent >= keep_alive) {
            shared.with_state(|state| {
                state.send_ping = true;
                state.wake_writer = true;
            });
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Handles
// ---------------------------------------------------------------------------------------------

/// Keeps a session open while the application holds it or any of its streams. Dropping the last
/// one closes the session with application code 0.
pub(super) struct Handle {
    pub(super) shared: Arc<Shared>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        close(&self.shared, 0, b"");
    }
}

fn close(shared: &Shared, code: u64, reason: &[u8]) {
    let mut close_frame = BytesMut::new();
    frame::put_connection_close(&mut close_frame, None, code, reason);
    shared.close_with(
        Error::ApplicationClosed {
            code,
            reason: String::from_utf8_lossy(reason).into_owned(),
            remote: false,
        },
        Some(close_frame.freeze()),
        Mode::Close,
    );
}

/// A `QMux` session: QUIC's bidirectional streams and flow control over a record transport.
///
/// Clones share the session. It closes with application code 0 once every clone and stream is
/// dropped.
#[derive(Clone)]
pub struct Session {
    handle: Arc<Handle>,
}

/// Closes the session it guards unless the handshake completes.
struct HandshakeGuard<'a> {
    shared: &'a Shared,
    done: bool,
}

impl Drop for HandshakeGuard<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.shared
                .close_with(Error::HandshakeTimeout, None, Mode::Abort);
        }
    }
}

impl Session {
    /// Starts a session over a record transport and waits for the peer's transport parameters.
    /// It sends its own at once. Dropping the future before it completes abandons the connection.
    ///
    /// # Errors
    ///
    /// Fails when the connection fails or the peer's parameters do not arrive within
    /// [`Config::handshake_timeout`].
    pub async fn new<R: RecordRead, W: RecordWrite>(
        reader: R,
        writer: W,
        role: Role,
        config: Config,
    ) -> Result<Self, Error> {
        let shared = Arc::new(Shared {
            state: Mutex::new(State::new(role, &config)),
            writer: Notify::new(),
            events: Notify::new(),
            stop_reader: Notify::new(),
            start: Instant::now(),
            last_received: AtomicU64::new(0),
            last_sent: AtomicU64::new(0),
            pin_budget: Arc::new(PinBudget::new(config.parameters.initial_max_data)),
        });
        tokio::spawn(read_loop(Arc::clone(&shared), reader));
        tokio::spawn(write_loop(Arc::clone(&shared), writer));
        tokio::spawn(timer_loop(Arc::clone(&shared), config.keep_alive));

        let mut guard = HandshakeGuard {
            shared: &shared,
            done: false,
        };
        let handshake = shared.wait_for(|state| {
            if let Some(error) = &state.close {
                Some(Err(error.clone()))
            } else {
                state.params_received.then_some(Ok(()))
            }
        });
        let result = match config.handshake_timeout {
            Some(timeout) => tokio::time::timeout(timeout, handshake)
                .await
                .unwrap_or(Err(Error::HandshakeTimeout)),
            None => handshake.await,
        };
        result?;
        guard.done = true;
        drop(guard);
        Ok(Self {
            handle: Arc::new(Handle { shared }),
        })
    }

    fn shared(&self) -> &Shared {
        &self.handle.shared
    }

    /// Opens a bidirectional stream, waiting until the peer's stream limit allows it.
    ///
    /// # Errors
    ///
    /// Fails once the session has ended.
    pub async fn open_stream(&self) -> Result<(SendStream, RecvStream), Error> {
        let id = self
            .shared()
            .wait_for(|state| {
                if let Some(error) = &state.close {
                    return Some(Err(error.clone()));
                }
                state.open().map(Ok)
            })
            .await?;
        Ok(stream::halves(&self.handle, id))
    }

    /// Accepts the next bidirectional stream the peer opened.
    ///
    /// # Errors
    ///
    /// Fails once the session has ended.
    pub async fn accept_stream(&self) -> Result<(SendStream, RecvStream), Error> {
        let id = self
            .shared()
            .wait_for(|state| {
                if let Some(id) = state.accept.pop_front() {
                    return Some(Ok(id));
                }
                state.close.clone().map(Err)
            })
            .await?;
        Ok(stream::halves(&self.handle, id))
    }

    /// Closes the session with an application error `code` and `reason`, of which the peer
    /// receives the first 256 bytes. Data already written to streams is sent first when flow
    /// control allows.
    pub fn close(&self, code: u64, reason: &str) {
        close(self.shared(), code, reason.as_bytes());
    }

    /// Resolves with the reason once the session has ended.
    pub async fn closed(&self) -> Error {
        self.shared().wait_for(|state| state.close.clone()).await
    }

    /// The transport parameters the peer advertised.
    #[must_use]
    pub fn peer_parameters(&self) -> Parameters {
        self.shared().with_state(|state| state.peer.clone())
    }

    /// The negotiated idle timeout, if either endpoint set one.
    #[must_use]
    pub fn idle_timeout(&self) -> Option<Duration> {
        self.shared().with_state(|state| state.idle_timeout)
    }
}

#[cfg(test)]
mod pin_budget_tests {
    use super::*;

    #[test]
    fn a_record_is_charged_until_its_last_slice_is_dropped() {
        let budget = Arc::new(PinBudget::new(0));
        let (record, zero_copy) = budget.pin(Bytes::from(vec![7; 20_000]));
        assert!(zero_copy);
        assert_eq!(budget.pinned.load(Ordering::Acquire), 20_000);
        let slice = record.slice(10..20);
        drop(record);
        assert_eq!(budget.pinned.load(Ordering::Acquire), 20_000);
        assert_eq!(&slice[..], &[7; 10]);
        drop(slice);
        assert_eq!(budget.pinned.load(Ordering::Acquire), 0);
    }

    #[test]
    fn a_full_budget_falls_back_to_copying() {
        let budget = Arc::new(PinBudget::new(0));
        let size = PinBudget::MIN / 2;
        let first = budget.pin(Bytes::from(vec![0; size]));
        let second = budget.pin(Bytes::from(vec![0; size]));
        let (_, third) = budget.pin(Bytes::from(vec![0; size]));
        assert!(first.1 && second.1);
        assert!(!third, "past the budget");
        assert_eq!(budget.pinned.load(Ordering::Acquire), PinBudget::MIN);
        drop(first);
        let (_, fourth) = budget.pin(Bytes::from(vec![0; size]));
        assert!(fourth, "room again once a record is released");
    }
}
