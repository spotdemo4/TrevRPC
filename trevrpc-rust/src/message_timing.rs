//! When the messages of a streamed response arrived.
//!
//! A client that adapts what its server sends to how fast the network delivers, such as a video
//! receiver that picks the sender's bit rate, needs to know for each message when its bytes
//! arrived. A call opts in with [`CallOptions::with_message_timing`](crate::client::CallOptions::with_message_timing)
//! and takes the timing with each message from [`ResponseStream::recv_timed`] or
//! [`ResponseStream::timed`]. A call that does not opt in stamps nothing.
//!
//! [`ReadTimes`] is how the readers record it: they stamp each read of a stream that returns
//! bytes, and say where frames start and end, from which the times of a frame follow.
//!
//! [`ResponseStream::recv_timed`]: crate::client::ResponseStream::recv_timed
//! [`ResponseStream::timed`]: crate::client::ResponseStream::timed

use std::time::Instant;

/// When a received response message arrived, and how many bytes it took on the wire.
///
/// [`ResponseStream::recv_timed`](crate::client::ResponseStream::recv_timed) returns it with each
/// message of a call made with
/// [`CallOptions::with_message_timing`](crate::client::CallOptions::with_message_timing), and
/// `None` on other calls.
///
/// The times are taken when the runtime read the bytes from the transport, from tokio's clock
/// (the monotonic clock of the operating system, and the paused clock of a test that pauses
/// time), and only differences between them, and to other times of that clock, mean anything. A
/// message that arrived as a datagram arrived at once, so its two times are equal. A message on
/// the call's stream is read when the caller asks for the next one, unless the call reads its
/// response ahead (a client-streaming or bidirectional call does, a few messages ahead of the
/// caller): a caller that falls behind finds the bytes already buffered and reads them in quick
/// succession, which delays both times and squeezes them together, so a rate estimated from them
/// comes out too high. Messages on message streams
/// ([`Delivery::Droppable`](crate::Delivery::Droppable) responses, and
/// [`Delivery::Unreliable`](crate::Delivery::Unreliable) ones that do not fit a datagram) are
/// read as they arrive.
///
/// To estimate how fast the network delivers, divide [`later_bytes`](Self::later_bytes) by the
/// time from [`first_byte_at`](Self::first_byte_at) to [`last_byte_at`](Self::last_byte_at): the
/// bytes of the first read may have waited in a buffer, so they say nothing about how long they
/// took to arrive. A message that arrived in one read has no later bytes, and gives no estimate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MessageTiming {
    /// When the read that brought the first byte of the message's frame returned.
    pub first_byte_at: Instant,
    /// When the read that brought the last byte of the message's frame returned.
    pub last_byte_at: Instant,
    /// The size of the message's frame as it arrived, header included, and compressed if the
    /// message was. The prefix of a message stream and the flow ID of a datagram are not part of
    /// it.
    pub wire_size: usize,
    /// How many of the [`wire_size`](Self::wire_size) bytes arrived after the read that brought
    /// the first byte.
    pub later_bytes: usize,
}

impl MessageTiming {
    /// The timing of a message that arrived at once, in a datagram, as a frame of `wire_size`
    /// bytes at `at`.
    pub(crate) const fn at_once(at: Instant, wire_size: usize) -> Self {
        Self {
            first_byte_at: at,
            last_byte_at: at,
            wire_size,
            later_bytes: 0,
        }
    }
}

/// The time now, on the clock the times of a [`MessageTiming`] are taken from.
///
/// It is tokio's clock, which is the operating system's monotonic clock unless a test pauses
/// time, so that tests of timing need no real waits.
pub(crate) fn now() -> Instant {
    tokio::time::Instant::now().into_std()
}

/// A byte count as it is stored here, which does not wrap on any stream.
fn count(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

/// A byte count as it is reported.
fn size(len: u64) -> usize {
    usize::try_from(len).unwrap_or(usize::MAX)
}

/// Records when the reads of a stream return their bytes, for the reader that cuts the stream
/// into frames.
///
/// The reader tells it of every read that returns bytes ([`ReadTimes::read`]), where a frame
/// starts ([`ReadTimes::begin`]) and where it ended ([`ReadTimes::frame`]), by the number of bytes
/// it has taken from the reads and not used yet. Bytes reach the reader in stream order, and it
/// reads only once it has used up what it buffered, so the last byte a frame took always came
/// from the latest read, and the first byte of the next frame comes from the latest read if the
/// reader buffered any, and from the next read otherwise.
#[derive(Debug)]
pub(crate) struct ReadTimes {
    /// When the latest read that returned bytes returned.
    at: Instant,
    /// The bytes the reads returned so far.
    received: u64,
    /// The stream offset of the frame being read.
    frame_start: u64,
    /// When the read that brought the frame's first byte returned, and the stream offset after
    /// it. They are set when that read has happened; see `first_pending`.
    first_at: Instant,
    first_end: u64,
    /// The frame's first byte is yet to be read.
    first_pending: bool,
}

impl ReadTimes {
    pub(crate) fn new() -> Self {
        let at = now();
        Self {
            at,
            received: 0,
            frame_start: 0,
            first_at: at,
            first_end: 0,
            first_pending: true,
        }
    }

    /// A read returned `len` bytes.
    pub(crate) fn read(&mut self, len: usize) {
        if len == 0 {
            return;
        }
        self.at = now();
        self.received = self.received.saturating_add(count(len));
        if self.first_pending {
            self.first_pending = false;
            self.first_at = self.at;
            self.first_end = self.received;
        }
    }

    /// Starts timing a frame, whose first byte is the next one the reader takes. `buffered` is
    /// how many bytes the reader holds that it read ahead and has not used.
    pub(crate) fn begin(&mut self, buffered: usize) {
        self.frame_start = self.received.saturating_sub(count(buffered));
        if buffered > 0 {
            self.first_pending = false;
            self.first_at = self.at;
            self.first_end = self.received;
        } else {
            self.first_pending = true;
        }
    }

    /// The timing of the frame [`ReadTimes::begin`] started, which ended with the last byte the
    /// reader took. `buffered` is how many bytes it holds that it read ahead and has not used.
    pub(crate) fn frame(&self, buffered: usize) -> MessageTiming {
        let end = self.received.saturating_sub(count(buffered));
        MessageTiming {
            first_byte_at: self.first_at,
            last_byte_at: self.at,
            wire_size: size(end.saturating_sub(self.frame_start)),
            later_bytes: size(end.saturating_sub(self.first_end)),
        }
    }
}

/// A message that reached a call from a datagram or a message stream, with when it arrived if the
/// call records that.
#[derive(Debug)]
pub(crate) struct Arrived {
    pub(crate) body: bytes::Bytes,
    pub(crate) timing: Option<MessageTiming>,
}

impl Arrived {
    /// The message as a response frame.
    pub(crate) fn into_frame(self) -> crate::ResponseFrame {
        match self.timing {
            Some(timing) => crate::ResponseFrame::TimedMessage(self.body, timing),
            None => crate::ResponseFrame::Message(self.body),
        }
    }
}

/// Records when the reads of a stream that is read whole returned, to time the message frame in
/// it afterwards by where the frame lay in the stream. It records nothing unless it is `timed`.
#[derive(Debug)]
pub(crate) struct StreamReads {
    /// The stream offset after each read, and when it returned. Streams are read in few pieces,
    /// so a list is the cheapest thing to search.
    reads: Option<Vec<(u64, Instant)>>,
    received: u64,
}

impl StreamReads {
    pub(crate) const fn new(timed: bool) -> Self {
        Self {
            reads: if timed { Some(Vec::new()) } else { None },
            received: 0,
        }
    }

    /// A read returned `len` bytes.
    pub(crate) fn read(&mut self, len: usize) {
        if let Some(reads) = &mut self.reads
            && len > 0
        {
            self.received = self.received.saturating_add(count(len));
            reads.push((self.received, now()));
        }
    }

    /// The timing of the frame that took the stream from offset `start` to offset `end`, or
    /// `None` when the stream does not record its reads.
    pub(crate) fn frame(&self, start: u64, end: u64) -> Option<MessageTiming> {
        let reads = self.reads.as_ref()?;
        let (first_end, first_at) = *reads.iter().find(|(read_end, _)| *read_end > start)?;
        let (_, last_at) = *reads.iter().find(|(read_end, _)| *read_end >= end)?;
        Some(MessageTiming {
            first_byte_at: first_at,
            last_byte_at: last_at,
            wire_size: size(end.saturating_sub(start)),
            later_bytes: size(end.saturating_sub(first_end)),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::StreamReads;

    #[tokio::test(start_paused = true)]
    async fn a_frame_is_timed_by_the_reads_that_brought_its_first_and_last_bytes() {
        let mut reads = StreamReads::new(true);
        // A prefix of two bytes and the start of a frame, then the rest of it after a pause.
        reads.read(12);
        tokio::time::advance(Duration::from_millis(30)).await;
        reads.read(100);

        let timing = reads.frame(2, 112).expect("a timing");
        assert_eq!((timing.wire_size, timing.later_bytes), (110, 100));
        assert_eq!(
            timing.last_byte_at.duration_since(timing.first_byte_at),
            Duration::from_millis(30)
        );

        // A frame that starts in the second read came in that one read.
        let timing = reads.frame(12, 112).expect("a timing");
        assert_eq!((timing.wire_size, timing.later_bytes), (100, 0));
        assert_eq!(timing.first_byte_at, timing.last_byte_at);
    }

    #[test]
    fn a_stream_that_is_not_timed_records_nothing() {
        let mut reads = StreamReads::new(false);
        reads.read(12);
        assert!(reads.frame(2, 12).is_none());
    }
}
