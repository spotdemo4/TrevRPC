//! `QMux` streams: their state, which the session holds, and the halves the application uses.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::{Buf, Bytes, BytesMut};

use super::error::{Error, TransportError, TransportErrorCode};
use super::frame;
use super::session::{Handle, State};

/// The state of one stream, guarded by the session's lock.
#[derive(Debug)]
#[allow(clippy::struct_excessive_bools)] // Protocol state: each flag is a stream event.
pub(super) struct StreamState {
    /// Received data the application has not read, in stream order.
    pub recv: VecDeque<Bytes>,
    /// Bytes received.
    pub received: u64,
    /// Bytes read or discarded.
    pub read: u64,
    /// The flow control limit advertised to the peer.
    pub recv_max: u64,
    pub recv_window: u64,
    pub final_size: Option<u64>,
    pub fin_received: bool,
    /// The code of the peer's `RESET_STREAM`.
    pub reset_received: Option<u64>,
    /// The code the application stopped reading with.
    pub read_stopped: Option<u64>,
    pub recv_waker: Option<Waker>,

    /// Data the application wrote that has not been framed, in stream order.
    pub send: VecDeque<Bytes>,
    pub send_buffered: usize,
    /// Bytes framed.
    pub sent: u64,
    /// The flow control limit the peer granted.
    pub send_max: u64,
    pub fin_requested: bool,
    pub fin_sent: bool,
    /// The code of the `RESET_STREAM` sent.
    pub reset_sent: Option<u64>,
    /// The code of the peer's `STOP_SENDING`.
    pub stop_received: Option<u64>,
    pub send_waker: Option<Waker>,
    /// Whether the stream is in the send queue.
    pub queued: bool,
    pub priority: i32,

    /// How many of the stream's halves, or accept-queue slots, are alive.
    pub handles: u8,
    /// Set once both directions have ended.
    pub completed: bool,
}

impl StreamState {
    pub const fn new(send_max: u64, recv_window: u64) -> Self {
        Self {
            recv: VecDeque::new(),
            received: 0,
            read: 0,
            recv_max: recv_window,
            recv_window,
            final_size: None,
            fin_received: false,
            reset_received: None,
            read_stopped: None,
            recv_waker: None,
            send: VecDeque::new(),
            send_buffered: 0,
            sent: 0,
            send_max,
            fin_requested: false,
            fin_sent: false,
            reset_sent: None,
            stop_received: None,
            send_waker: None,
            queued: false,
            priority: 0,
            handles: 2,
            completed: false,
        }
    }

    pub const fn send_done(&self) -> bool {
        self.fin_sent || self.reset_sent.is_some()
    }

    pub fn recv_done(&self) -> bool {
        self.final_size == Some(self.read)
    }

    /// Hands the task waiting to receive to `wakers`, which wake once the session's lock is
    /// released.
    pub fn wake_recv(&mut self, wakers: &mut Vec<Waker>) {
        wakers.extend(self.recv_waker.take());
    }

    /// Hands the task waiting to send to `wakers`, as [`StreamState::wake_recv`] does.
    pub fn wake_send(&mut self, wakers: &mut Vec<Waker>) {
        wakers.extend(self.send_waker.take());
    }

    /// Takes `len` bytes of the data waiting to be sent, appending them to `out`.
    pub fn take_send(&mut self, mut len: usize, out: &mut BytesMut) {
        self.send_buffered = self.send_buffered.saturating_sub(len);
        while len > 0 {
            let Some(chunk) = self.send.front_mut() else {
                return;
            };
            let n = len.min(chunk.len());
            out.extend_from_slice(chunk.get(..n).unwrap_or_default());
            len = len.saturating_sub(n);
            if n == chunk.len() {
                self.send.pop_front();
            } else {
                chunk.advance(n);
            }
        }
    }
}

fn register(slot: &mut Option<Waker>, cx: &Context<'_>) {
    match slot {
        Some(waker) if waker.will_wake(cx.waker()) => {}
        _ => *slot = Some(cx.waker().clone()),
    }
}

/// The sending half of a stream. Dropping it before [`SendStream::finish`] resets the stream with
/// code 0.
pub struct SendStream {
    handle: Arc<Handle>,
    id: u64,
}

/// The receiving half of a stream. Dropping it before the end of the stream stops it with code 0.
pub struct RecvStream {
    handle: Arc<Handle>,
    id: u64,
}

pub(super) fn halves(handle: &Arc<Handle>, id: u64) -> (SendStream, RecvStream) {
    (
        SendStream {
            handle: Arc::clone(handle),
            id,
        },
        RecvStream {
            handle: Arc::clone(handle),
            id,
        },
    )
}

impl SendStream {
    /// The QUIC stream ID.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    /// Queues `chunks` for sending, in order, waiting while the stream's send buffer is full.
    /// Each chunk is emptied once it has been queued.
    ///
    /// # Errors
    ///
    /// Fails once the stream was finished, reset or stopped, or the session has ended.
    pub async fn write_chunks(&mut self, chunks: &mut [Bytes]) -> Result<(), Error> {
        let shared = &self.handle.shared;
        let id = self.id;
        let mut next = 0;
        poll_fn(|cx| {
            shared.with_state(|state| {
                let send_buffer = state.stream_send_buffer;
                let closed = state.close.clone();
                let Some(stream) = state.streams.get_mut(&id) else {
                    return Poll::Ready(Err(closed.unwrap_or(Error::WriteAfterFinish)));
                };
                if let Some(code) = stream.stop_received {
                    return Poll::Ready(Err(Error::StreamStopped { code, remote: true }));
                }
                if let Some(code) = stream.reset_sent {
                    return Poll::Ready(Err(Error::StreamReset {
                        code,
                        remote: false,
                    }));
                }
                if stream.fin_requested {
                    return Poll::Ready(Err(Error::WriteAfterFinish));
                }
                if let Some(error) = closed {
                    return Poll::Ready(Err(error));
                }
                let mut queued = false;
                while let Some(chunk) = chunks.get_mut(next) {
                    if chunk.is_empty() {
                        next = next.saturating_add(1);
                        continue;
                    }
                    let space = send_buffer.saturating_sub(stream.send_buffered);
                    if space == 0 {
                        break;
                    }
                    let piece = if chunk.len() <= space {
                        next = next.saturating_add(1);
                        std::mem::take(chunk)
                    } else {
                        chunk.split_to(space)
                    };
                    stream.send_buffered = stream.send_buffered.saturating_add(piece.len());
                    stream.send.push_back(piece);
                    queued = true;
                }
                let done = next >= chunks.len();
                if !done {
                    register(&mut stream.send_waker, cx);
                }
                if queued {
                    state.mark_ready(id);
                }
                if done {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
        })
        .await
    }

    /// Queues `data` for sending, as [`SendStream::write_chunks`] does.
    ///
    /// # Errors
    ///
    /// As [`SendStream::write_chunks`].
    pub async fn write_all(&mut self, data: &[u8]) -> Result<(), Error> {
        self.write_chunks(&mut [Bytes::copy_from_slice(data)]).await
    }

    /// Ends the stream with a FIN once the data queued before it is sent.
    ///
    /// # Errors
    ///
    /// Fails once the stream was reset or stopped.
    pub fn finish(&mut self) -> Result<(), Error> {
        let id = self.id;
        self.handle.shared.with_state(|state| {
            let Some(stream) = state.streams.get_mut(&id) else {
                return Ok(());
            };
            if let Some(code) = stream.stop_received {
                return Err(Error::StreamStopped { code, remote: true });
            }
            if let Some(code) = stream.reset_sent {
                return Err(Error::StreamReset {
                    code,
                    remote: false,
                });
            }
            if !stream.fin_requested {
                stream.fin_requested = true;
                state.mark_ready(id);
            }
            Ok(())
        })
    }

    /// Abandons the stream with `RESET_STREAM` and `code`, discarding the data not yet sent.
    pub fn reset(&mut self, code: u64) {
        let id = self.id;
        self.handle
            .shared
            .with_state(|state| state.reset_send(id, code));
    }

    /// Sets the stream's priority, sent highest first. It applies to the data not yet sent.
    pub fn set_priority(&mut self, priority: i32) {
        let id = self.id;
        self.handle
            .shared
            .with_state(|state| state.set_priority(id, priority));
    }

    /// Resolves with the code of the peer's `STOP_SENDING`. It never resolves once the stream has
    /// sent its FIN or been reset.
    ///
    /// # Errors
    ///
    /// Fails when the session ends first.
    pub async fn stopped(&mut self) -> Result<u64, Error> {
        let shared = &self.handle.shared;
        let id = self.id;
        poll_fn(|cx| {
            shared.with_state(|state| {
                let closed = state.close.clone();
                let Some(stream) = state.streams.get_mut(&id) else {
                    return Poll::Pending;
                };
                if let Some(code) = stream.stop_received {
                    return Poll::Ready(Ok(code));
                }
                if stream.send_done() {
                    return Poll::Pending;
                }
                if let Some(error) = closed {
                    return Poll::Ready(Err(error));
                }
                register(&mut stream.send_waker, cx);
                Poll::Pending
            })
        })
        .await
    }
}

impl Drop for SendStream {
    fn drop(&mut self) {
        let id = self.id;
        self.handle.shared.with_state(|state| {
            if state
                .streams
                .get(&id)
                .is_some_and(|stream| !stream.fin_requested && !stream.send_done())
            {
                state.reset_send(id, 0);
            }
            state.release(id);
        });
    }
}

impl RecvStream {
    /// The QUIC stream ID.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    fn poll_chunk(&self, cx: &Context<'_>, max: usize) -> Poll<Result<Option<Bytes>, Error>> {
        let id = self.id;
        self.handle.shared.with_state(|state| {
            let closed = state.close.clone();
            let Some(stream) = state.streams.get_mut(&id) else {
                return Poll::Ready(Ok(None));
            };
            if let Some(code) = stream.read_stopped {
                return Poll::Ready(Err(Error::StreamStopped {
                    code,
                    remote: false,
                }));
            }
            if let Some(code) = stream.reset_received {
                return Poll::Ready(Err(Error::StreamReset { code, remote: true }));
            }
            if let Some(chunk) = stream.recv.front_mut() {
                let chunk = if chunk.len() <= max {
                    stream.recv.pop_front().unwrap_or_default()
                } else {
                    chunk.split_to(max)
                };
                state.consumed(id, u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                return Poll::Ready(Ok(Some(chunk)));
            }
            if stream.recv_done() {
                return Poll::Ready(Ok(None));
            }
            if let Some(error) = closed {
                return Poll::Ready(Err(error));
            }
            register(&mut stream.recv_waker, cx);
            Poll::Pending
        })
    }

    /// The next chunk of received data, or `None` after the peer's FIN.
    ///
    /// # Errors
    ///
    /// Fails after the peer reset the stream, after [`RecvStream::stop`], or once the session has
    /// ended.
    pub async fn read_chunk(&mut self) -> Result<Option<Bytes>, Error> {
        poll_fn(|cx| self.poll_chunk(cx, usize::MAX)).await
    }

    /// Reads into `buf`, returning how many bytes were read, or `None` after the peer's FIN.
    ///
    /// # Errors
    ///
    /// As [`RecvStream::read_chunk`].
    pub async fn read(&mut self, buf: &mut [u8]) -> Result<Option<usize>, Error> {
        if buf.is_empty() {
            return Ok(Some(0));
        }
        let chunk = poll_fn(|cx| self.poll_chunk(cx, buf.len())).await?;
        Ok(chunk.map(|chunk| {
            let len = chunk.len();
            if let Some(head) = buf.get_mut(..len) {
                head.copy_from_slice(&chunk);
            }
            len
        }))
    }

    /// Reads the rest of the stream, up to `limit` bytes.
    ///
    /// # Errors
    ///
    /// As [`RecvStream::read_chunk`], and with an `INTERNAL_ERROR` [`Error::Transport`] past
    /// `limit`.
    pub async fn read_to_end(&mut self, limit: usize) -> Result<Bytes, Error> {
        let mut out = BytesMut::new();
        while let Some(chunk) = self.read_chunk().await? {
            if out.len().saturating_add(chunk.len()) > limit {
                return Err(Error::Transport {
                    error: TransportError::new(
                        TransportErrorCode::INTERNAL_ERROR,
                        0,
                        "stream longer than the read limit",
                    ),
                    remote: false,
                });
            }
            out.extend_from_slice(&chunk);
        }
        Ok(out.freeze())
    }

    /// Abandons the stream with `STOP_SENDING` and `code`. Data that still arrives is discarded.
    pub fn stop(&mut self, code: u64) {
        let id = self.id;
        self.handle
            .shared
            .with_state(|state| state.stop_recv(id, code));
    }

    /// Resolves once the stream has ended: `Ok` after the peer's FIN, and otherwise with the
    /// reason. It reads nothing, so data not yet read stays readable, and it is cancel-safe.
    ///
    /// # Errors
    ///
    /// Fails after the peer reset the stream, after [`RecvStream::stop`], or once the session has
    /// ended first.
    pub async fn closed(&mut self) -> Result<(), Error> {
        let shared = &self.handle.shared;
        let id = self.id;
        poll_fn(|cx| {
            shared.with_state(|state| {
                let closed = state.close.clone();
                let Some(stream) = state.streams.get_mut(&id) else {
                    return Poll::Ready(Ok(()));
                };
                if let Some(code) = stream.reset_received {
                    return Poll::Ready(Err(Error::StreamReset { code, remote: true }));
                }
                if let Some(code) = stream.read_stopped {
                    return Poll::Ready(Err(Error::StreamStopped {
                        code,
                        remote: false,
                    }));
                }
                if stream.fin_received {
                    return Poll::Ready(Ok(()));
                }
                if let Some(error) = closed {
                    return Poll::Ready(Err(error));
                }
                register(&mut stream.recv_waker, cx);
                Poll::Pending
            })
        })
        .await
    }
}

impl Drop for RecvStream {
    fn drop(&mut self) {
        let id = self.id;
        self.handle.shared.with_state(|state| {
            state.stop_recv(id, 0);
            state.release(id);
        });
    }
}

impl State {
    /// Queues stream `id` for the writer, which may have data, a FIN or new credit to act on.
    pub(super) fn mark_ready(&mut self, id: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.reset_sent.is_some() {
            return;
        }
        if !stream.queued {
            stream.queued = true;
            self.queue.push_back(id, stream.priority);
        }
        self.wake_writer = true;
    }

    pub(super) fn set_priority(&mut self, id: u64, priority: i32) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.priority == priority {
            return;
        }
        let old = std::mem::replace(&mut stream.priority, priority);
        if stream.queued {
            self.queue.remove(id, old);
            self.queue.push_back(id, priority);
            self.wake_writer = true;
        }
    }

    /// Discards the data of stream `id` not yet sent and queues `RESET_STREAM`.
    pub(super) fn reset_send(&mut self, id: u64, code: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.send_done() {
            return;
        }
        stream.send.clear();
        stream.send_buffered = 0;
        stream.reset_sent = Some(code);
        let sent = stream.sent;
        stream.wake_send(&mut self.wakers);
        if stream.queued {
            stream.queued = false;
            let priority = stream.priority;
            self.queue.remove(id, priority);
        }
        self.queue_control(|buf| frame::put_reset_stream(buf, id, code, sent));
        self.check_complete(id);
    }

    /// Abandons the receiving direction of stream `id` with `STOP_SENDING`, discarding its data.
    pub(super) fn stop_recv(&mut self, id: u64, code: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.read_stopped.is_some() || stream.reset_received.is_some() || stream.recv_done() {
            return;
        }
        stream.read_stopped = Some(code);
        let unread = stream.received.saturating_sub(stream.read);
        stream.read = stream.received;
        stream.recv.clear();
        let final_known = stream.final_size.is_some();
        stream.wake_recv(&mut self.wakers);
        self.connection_consumed(unread);
        if !final_known {
            self.queue_control(|buf| frame::put_stop_sending(buf, id, code));
        }
        self.check_complete(id);
    }

    /// Notes that the application read `n` bytes of stream `id`, returning credit to the peer.
    pub(super) fn consumed(&mut self, id: u64, n: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        stream.read = stream.read.saturating_add(n);
        let mut update = None;
        if stream.final_size.is_none()
            && stream.recv_max.saturating_sub(stream.read) <= stream.recv_window / 2
        {
            stream.recv_max = stream.read.saturating_add(stream.recv_window);
            update = Some(stream.recv_max);
        }
        if let Some(max) = update {
            self.queue_control(|buf| frame::put_max_stream_data(buf, id, max));
        }
        self.connection_consumed(n);
        self.check_complete(id);
    }

    /// Notes that one of stream `id`'s halves, or its accept-queue slot, is gone, and forgets the
    /// stream once none is left and both directions have ended.
    pub(super) fn release(&mut self, id: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        stream.handles = stream.handles.saturating_sub(1);
        if stream.handles == 0 && stream.completed {
            self.streams.remove(&id);
        }
    }
}
