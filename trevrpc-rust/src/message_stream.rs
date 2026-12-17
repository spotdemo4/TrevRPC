//! The wire format of a message stream: one message on a unidirectional stream of its own.
//!
//! A message stream is the stream type, the call's flow ID, and then `TrevRPC` frames to FIN, of
//! which exactly one is the message; see "Message Streams" in the protocol specification
//! (`Protocol-and-Wire-Format.md#message-streams`). This module only reads and writes the bytes;
//! [`crate::message_flow`] opens and accepts the streams.
//!
//! A sender writes [`encode`] (or [`put_prefix`] followed by the frame) and FIN. A receiver feeds
//! the bytes of a stream to a [`Reader`] as they arrive, which knows the stream's flow once the
//! prefix is in and fails a stream as soon as it breaks the format, or reads a complete stream
//! with [`decode`].

use std::fmt;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::framing::{frame_type, is_known_frame_type, validate_payload_len};
use crate::limits::SharedTally;
use crate::{Error, Result, Status, varint};

/// The stream type of a message stream. Other types are reserved.
pub(crate) const STREAM_TYPE: u64 = 0;

/// Appends what starts a message stream: the stream type and the call's `flow`, which must be
/// a valid flow ID. On `WebTransport` this follows the session's unidirectional stream header.
pub(crate) fn put_prefix(out: &mut impl BufMut, flow: u64) -> Result<()> {
    varint::push(out, STREAM_TYPE)?;
    varint::push(out, flow)
}

/// Encodes a whole message stream: the prefix of `flow` and `frame`, one encoded MESSAGE or
/// `ZSTD_MESSAGE` frame.
#[cfg(test)]
pub(crate) fn encode(flow: u64, frame: &[u8]) -> Result<Vec<u8>> {
    let mut stream = Vec::with_capacity(
        frame
            .len()
            .saturating_add(varint::MAX_LEN.saturating_mul(2)),
    );
    put_prefix(&mut stream, flow)?;
    stream.extend_from_slice(frame);
    Ok(stream)
}

/// The message of a message stream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Message {
    /// The flow ID of the call the message belongs to.
    pub flow: u64,
    /// The type of the frame that carried it: `MESSAGE` or `ZSTD_MESSAGE`.
    pub frame_type: u64,
    /// The payload of that frame, still compressed for `ZSTD_MESSAGE`.
    pub payload: Bytes,
}

/// Why a message stream is a protocol error, which fails the call it belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Invalid {
    /// The stream ended without a message frame.
    NoMessage,
    /// The stream holds a second message frame.
    SecondMessage,
    /// The stream holds a known frame other than the message, such as a `STATUS`, or a
    /// `ZSTD_STREAM_MESSAGE`, which needs the ordered delivery of a call's stream.
    KnownFrame(u64),
    /// The stream ended inside a frame.
    Truncated,
    /// The frames of the stream add up to more than the call may still receive, counting the
    /// payload of a `MESSAGE` and the whole of an unknown frame.
    OverBudget {
        /// The budget the reader was created with, in bytes.
        limit: u64,
    },
    /// The stream holds a message the call may not take: it is over the call's message limit.
    TooManyMessages {
        /// The call's message limit.
        max: usize,
    },
    /// A frame declares a payload larger than the maximum frame size.
    TooLarge {
        /// The declared payload length.
        len: usize,
        /// The maximum frame size.
        max: usize,
    },
}

impl Invalid {
    /// Returns the error that fails the call, with `status` building the protocol errors:
    /// [`Status::invalid_argument`] for a request message stream, [`Status::internal`] for a
    /// response one. An oversized frame and a stream over its budget are `ResourceExhausted`
    /// errors either way.
    pub(crate) fn into_error(self, status: fn(String) -> Status) -> Error {
        match self {
            Self::TooLarge { len, max } => Error::FrameTooLarge { len, max },
            Self::OverBudget { limit } => Error::from(Status::resource_exhausted(format!(
                "message stream exceeded the remaining body limit of {limit} bytes"
            ))),
            Self::TooManyMessages { max } => crate::limits::too_many_messages("message", max),
            other => Error::from(status(other.to_string())),
        }
    }
}

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoMessage => f.write_str("message stream ended without a message"),
            Self::SecondMessage => f.write_str("message stream contained a second message"),
            Self::KnownFrame(frame_type) => {
                write!(f, "message stream contained a frame of type {frame_type}")
            }
            Self::Truncated => f.write_str("message stream ended inside a frame"),
            Self::OverBudget { limit } => {
                write!(f, "message stream exceeded the body limit of {limit} bytes")
            }
            Self::TooManyMessages { max } => {
                write!(f, "message stream exceeded the limit of {max} messages")
            }
            Self::TooLarge { len, max } => {
                write!(f, "frame of {len} bytes exceeds the maximum of {max}")
            }
        }
    }
}

/// What a message stream turned out to be.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Outcome {
    /// A message of a call.
    Message(Message),
    /// A protocol error that fails the call of the stream's flow.
    Invalid {
        /// The call's flow ID.
        flow: u64,
        /// What is wrong with the stream.
        reason: Invalid,
    },
    /// A stream that belongs to no call and is ignored (QUIC `STOP_SENDING` with code `1` where
    /// it is still open): one of an unknown type, one that ends before its flow ID, or one of
    /// flow zero, which names no call.
    Ignored,
}

/// Reads a message stream incrementally, from the bytes as they arrive.
///
/// [`Reader::push`] returns the outcome as soon as it is known: a stream of unknown type is
/// ignored after its first bytes, and one that breaks the format is invalid at the offending
/// frame header, before its payload. Otherwise the outcome is known at FIN, with
/// [`Reader::finish`]. Payloads of unknown frames are skipped as they arrive; the one message is
/// held, up to the maximum frame size.
///
/// Every frame the reader reads is charged to a cumulative byte budget as soon as its header is
/// known, before its payload is buffered or skipped: a `MESSAGE` by the length of its payload,
/// like the messages of the call's stream, and an unknown frame by its header and payload. The
/// budget is what the call may still receive of its messages and skipped frames, so a stream of
/// many small unknown frames cannot get around it.
///
/// A `ZSTD_MESSAGE` is not charged: a compressed message counts at its decompressed size, which
/// the reader does not know, since it hands the frame on compressed. Whoever decompresses it
/// charges that size to the same call limit, as Go's `readCompressed` does. Its compressed
/// payload is still bounded by the maximum frame size.
#[derive(Debug)]
pub(crate) struct Reader {
    max_frame_size: usize,
    /// What the frames are charged to.
    budget: Budget,
    /// The bytes charged so far; see [`Reader::charged`].
    charged: u64,
    /// The bytes received that no stage has consumed yet.
    buf: BytesMut,
    /// The bytes pushed so far.
    pushed: u64,
    /// The stream offsets at which the message frame started and ended, once it has all arrived;
    /// see [`Reader::message_wire`].
    message_wire: Option<(u64, u64)>,
    /// The offset at which the message frame being read started.
    message_start: u64,
    stage: Stage,
}

/// What a reader charges the frames it reads to.
#[derive(Debug)]
enum Budget {
    /// A fixed number of bytes, or none: only this reader counts against it.
    Fixed(Option<u64>),
    /// The limits of a call whose message streams are read by many readers at once. Every frame is
    /// charged to them as its header is read, so the readers together never take more than the
    /// call may, and every message frame also counts as a message of the call.
    Shared(SharedTally),
}

#[derive(Debug)]
enum Stage {
    /// Waiting for the stream type and the flow ID.
    Prefix,
    /// Reading frames of the stream of `flow`.
    Frames {
        flow: u64,
        /// The message frame read so far: its type and payload.
        message: Option<(u64, Bytes)>,
        /// The payload bytes of the unknown frame being skipped that have not arrived yet.
        skip: usize,
        /// The type and payload length of the message frame whose header has been read and whose
        /// payload has not all arrived.
        pending: Option<(u64, usize)>,
    },
    /// The outcome is known.
    Done(Outcome),
}

impl Reader {
    /// Creates a reader of a message stream whose frames may hold payloads of at most
    /// `max_frame_size` bytes, and that all together, headers included, may take up to `budget`
    /// bytes: what the call may still receive, or `None` for no limit.
    pub(crate) fn new(max_frame_size: usize, budget: Option<u64>) -> Self {
        Self {
            max_frame_size,
            budget: Budget::Fixed(budget),
            charged: 0,
            buf: BytesMut::new(),
            pushed: 0,
            message_wire: None,
            message_start: 0,
            stage: Stage::Prefix,
        }
    }

    /// Creates a reader whose frames are charged to the `tally` of a call whose message streams
    /// are read together: bytes as for [`Reader::new`], and one message for every message frame.
    pub(crate) fn shared(max_frame_size: usize, tally: SharedTally) -> Self {
        Self {
            budget: Budget::Shared(tally),
            ..Self::new(max_frame_size, None)
        }
    }

    /// Returns the call's flow ID once the prefix of a message stream has been read.
    #[cfg(test)]
    pub(crate) const fn flow(&self) -> Option<u64> {
        match &self.stage {
            Stage::Frames { flow, .. } => Some(*flow),
            Stage::Prefix | Stage::Done(_) => None,
        }
    }

    /// Reads the next `chunk` of the stream. Returns its outcome if it is known now, which is the
    /// same on every later call.
    pub(crate) fn push(&mut self, chunk: &[u8]) -> Option<Outcome> {
        if let Stage::Done(outcome) = &self.stage {
            return Some(outcome.clone());
        }
        self.buf.extend_from_slice(chunk);
        self.pushed = self.pushed.saturating_add(to_u64(chunk.len()));
        loop {
            match self.stage {
                Stage::Done(_) => return None,
                Stage::Prefix => {
                    if let Some(outcome) = self.read_prefix() {
                        return Some(self.settle(outcome));
                    }
                    // Without the whole prefix there is nothing more to read yet.
                    if matches!(self.stage, Stage::Prefix) {
                        return None;
                    }
                }
                Stage::Frames { .. } => {
                    let outcome = self.read_frames()?;
                    return Some(self.settle(outcome));
                }
            }
        }
    }

    /// Returns the bytes this stream has been charged so far: the payload of its `MESSAGE` and
    /// the header and payload of every unknown frame whose header has been read, as the budget
    /// counts them. A frame that went over the budget is not included. It is the same however the
    /// stream is split into chunks.
    ///
    /// A `ZSTD_MESSAGE` adds nothing: whoever decompresses it charges its decompressed size to
    /// the call's limit, so it is not counted twice.
    ///
    /// A call that receives many message streams subtracts it, once the stream is over, from the
    /// call's remaining limit, which it then gives the next reader as its budget. It is
    /// counted with or without a budget, and still readable after [`Reader::finish`].
    #[cfg(test)]
    pub(crate) const fn charged(&self) -> u64 {
        self.charged
    }

    /// The stream offsets at which the message frame started (its header) and ended, counting
    /// from the first byte of the stream, once the whole frame has been pushed.
    pub(crate) const fn message_wire(&self) -> Option<(u64, u64)> {
        self.message_wire
    }

    /// Ends the stream, at its FIN, and returns what it turned out to be.
    pub(crate) fn finish(&self) -> Outcome {
        match &self.stage {
            Stage::Done(outcome) => outcome.clone(),
            Stage::Prefix => Outcome::Ignored,
            Stage::Frames {
                flow,
                message,
                skip,
                pending,
            } => {
                let invalid = |reason| Outcome::Invalid {
                    flow: *flow,
                    reason,
                };
                if *skip > 0 || pending.is_some() || !self.buf.is_empty() {
                    invalid(Invalid::Truncated)
                } else if let Some((frame_type, payload)) = message {
                    Outcome::Message(Message {
                        flow: *flow,
                        frame_type: *frame_type,
                        payload: payload.clone(),
                    })
                } else {
                    invalid(Invalid::NoMessage)
                }
            }
        }
    }

    /// Records the outcome as final and returns it.
    fn settle(&mut self, outcome: Outcome) -> Outcome {
        self.buf.clear();
        self.stage = Stage::Done(outcome.clone());
        outcome
    }

    /// Reads the stream type and the flow ID if they have arrived, moving on to the frames.
    /// Returns an outcome when the stream is ignored.
    fn read_prefix(&mut self) -> Option<Outcome> {
        match parse_prefix(&self.buf) {
            Prefix::Incomplete => None,
            Prefix::Ignored => Some(Outcome::Ignored),
            Prefix::Flow { flow, len } => {
                self.buf.advance(len);
                self.stage = Stage::Frames {
                    flow,
                    message: None,
                    skip: 0,
                    pending: None,
                };
                None
            }
        }
    }

    /// Reads the frames that have arrived. Returns an outcome when one is a protocol error.
    fn read_frames(&mut self) -> Option<Outcome> {
        let Stage::Frames {
            flow,
            message,
            skip,
            pending,
        } = &mut self.stage
        else {
            return None;
        };
        let flow = *flow;
        let invalid = |reason| Some(Outcome::Invalid { flow, reason });
        loop {
            if *skip > 0 {
                let skipped = (*skip).min(self.buf.len());
                self.buf.advance(skipped);
                *skip = skip.saturating_sub(skipped);
                if *skip > 0 {
                    return None;
                }
            }

            if let Some((frame_type, len)) = *pending {
                if self.buf.len() < len {
                    return None;
                }
                *message = Some((frame_type, self.buf.split_to(len).freeze()));
                *pending = None;
                let end = self.pushed.saturating_sub(to_u64(self.buf.len()));
                self.message_wire = Some((self.message_start, end));
                continue;
            }

            let (frame_type, type_len) = varint::decode(&self.buf)?;
            let (len, len_len) = varint::decode(self.buf.get(type_len..)?)?;
            let header_len = type_len.saturating_add(len_len);
            let len = usize::try_from(len).unwrap_or(usize::MAX);

            let is_message =
                frame_type == frame_type::MESSAGE || frame_type == frame_type::ZSTD_MESSAGE;
            if is_message && message.is_some() {
                return invalid(Invalid::SecondMessage);
            }
            if !is_message && is_known_frame_type(frame_type) {
                return invalid(Invalid::KnownFrame(frame_type));
            }
            // Unknown frames are limited to the frame size like messages.
            if validate_payload_len(len, self.max_frame_size).is_err() {
                return invalid(Invalid::TooLarge {
                    len,
                    max: self.max_frame_size,
                });
            }
            // Every frame is charged once, when its header is known: no payload is buffered or
            // skipped past the budget, however it is split into frames. A MESSAGE costs its
            // payload; a ZSTD_MESSAGE nothing here, since whoever decompresses it charges its
            // decompressed size; an unknown frame, which no message limit counts, its header
            // too.
            let size = match frame_type {
                frame_type::MESSAGE => len,
                frame_type::ZSTD_MESSAGE => 0,
                _ => header_len.saturating_add(len),
            };
            let size = u64::try_from(size).unwrap_or(u64::MAX);
            let charged = self.charged.saturating_add(size);
            match &self.budget {
                Budget::Fixed(Some(limit)) if charged > *limit => {
                    return invalid(Invalid::OverBudget { limit: *limit });
                }
                Budget::Fixed(_) => {}
                Budget::Shared(tally) => {
                    if is_message && let Err(max) = tally.charge_count() {
                        return invalid(Invalid::TooManyMessages { max });
                    }
                    if size > 0
                        && let Err(max) =
                            tally.charge_bytes(usize::try_from(size).unwrap_or(usize::MAX))
                    {
                        return invalid(Invalid::OverBudget {
                            limit: u64::try_from(max).unwrap_or(u64::MAX),
                        });
                    }
                }
            }
            self.charged = charged;

            if is_message {
                self.message_start = self.pushed.saturating_sub(to_u64(self.buf.len()));
            }
            self.buf.advance(header_len);
            if is_message {
                *pending = Some((frame_type, len));
            } else {
                *skip = len;
            }
        }
    }
}

/// A byte count as a stream offset.
fn to_u64(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

/// What the first bytes of a unidirectional stream say about it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Prefix {
    /// The stream type and the flow ID have not all arrived.
    Incomplete,
    /// A stream that belongs to no call: of an unknown type, or of flow zero.
    Ignored,
    /// A message stream of `flow`, whose frames start after `len` bytes.
    Flow {
        /// The call's flow ID.
        flow: u64,
        /// The bytes of the stream type and the flow ID.
        len: usize,
    },
}

/// Reads the stream type and the flow ID that start a unidirectional stream.
pub(crate) fn parse_prefix(buf: &[u8]) -> Prefix {
    let Some((stream_type, type_len)) = varint::decode(buf) else {
        return Prefix::Incomplete;
    };
    if stream_type != STREAM_TYPE {
        return Prefix::Ignored;
    }
    let Some((flow, flow_len)) = buf.get(type_len..).and_then(varint::decode) else {
        return Prefix::Incomplete;
    };
    if flow == 0 {
        return Prefix::Ignored;
    }
    Prefix::Flow {
        flow,
        len: type_len.saturating_add(flow_len),
    }
}

/// Decodes a complete message stream, from its stream type to FIN.
#[cfg(test)]
pub(crate) fn decode(stream: &[u8], max_frame_size: usize, budget: Option<u64>) -> Outcome {
    let mut reader = Reader::new(max_frame_size, budget);
    reader.push(stream).unwrap_or_else(|| reader.finish())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::framing::{DEFAULT_MAX_FRAME_SIZE, encode_frame, encode_message_frame};

    fn hex(hex: &str) -> Vec<u8> {
        assert_eq!(hex.len() % 2, 0, "invalid hex length for {hex:?}");
        hex.as_bytes()
            .chunks(2)
            .map(|pair| {
                u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16)
                    .unwrap_or_else(|_| panic!("invalid hex byte in {hex:?}"))
            })
            .collect()
    }

    fn message(flow: u64, payload: &[u8]) -> Outcome {
        Outcome::Message(Message {
            flow,
            frame_type: frame_type::MESSAGE,
            payload: Bytes::copy_from_slice(payload),
        })
    }

    fn invalid(flow: u64, reason: Invalid) -> Outcome {
        Outcome::Invalid { flow, reason }
    }

    /// Reads `stream` in chunks of `chunk` bytes, as a transport might hand it over.
    fn read_in_chunks(stream: &[u8], chunk: usize) -> Outcome {
        read_in_chunks_with(stream, chunk, None)
    }

    fn read_in_chunks_with(stream: &[u8], chunk: usize, budget: Option<u64>) -> Outcome {
        read_charged(stream, chunk, budget).0
    }

    /// Like [`read_in_chunks_with`], and returns the bytes the reader charged too.
    fn read_charged(stream: &[u8], chunk: usize, budget: Option<u64>) -> (Outcome, u64) {
        let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, budget);
        for part in stream.chunks(chunk) {
            if let Some(outcome) = reader.push(part) {
                return (outcome, reader.charged());
            }
        }
        (reader.finish(), reader.charged())
    }

    /// Checks what a golden entry says a stream costs: reading it with that much budget
    /// succeeds and charges exactly that, whole or in chunks, and with a byte less it is over
    /// budget and fails the call with `ResourceExhausted`.
    fn check_charge(name: &str, stream: &[u8], charge: u64, expected: &Outcome) {
        let read = |chunk: Option<usize>, budget| match chunk {
            None => {
                let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, budget);
                let outcome = reader.push(stream).unwrap_or_else(|| reader.finish());
                (outcome, reader.charged())
            }
            Some(chunk) => read_charged(stream, chunk, budget),
        };
        for chunk in [None, Some(1), Some(2), Some(3), Some(7)] {
            let context = format!("{name} in chunks of {chunk:?}");
            assert_eq!(
                read(chunk, Some(charge)),
                (expected.clone(), charge),
                "{context}"
            );
            // Without a budget the charge is counted all the same.
            assert_eq!(read(chunk, None), (expected.clone(), charge), "{context}");
            let Some(short) = charge.checked_sub(1) else {
                continue;
            };
            let (outcome, charged) = read(chunk, Some(short));
            let Outcome::Invalid {
                reason: reason @ Invalid::OverBudget { limit },
                ..
            } = outcome
            else {
                panic!("{context}: {outcome:?} is not over a budget of {short}");
            };
            assert_eq!(limit, short, "{context}");
            assert!(charged <= short, "{context}: {charged}");
            assert_eq!(
                reason.into_error(Status::internal).into_status().code(),
                crate::Code::ResourceExhausted,
                "{context}"
            );
        }
    }

    #[test]
    fn the_reader_says_where_the_message_frame_lay_in_the_stream() {
        let grease = encode_frame(0x21, &[7; 5], DEFAULT_MAX_FRAME_SIZE).unwrap();
        let frame = encode_message_frame(b"hello", DEFAULT_MAX_FRAME_SIZE).unwrap();
        let stream = encode(5, &[grease.clone(), frame.clone()].concat()).unwrap();
        // The prefix is two bytes; the frame starts after the unknown frame.
        let start = 2 + grease.len();
        let end = start + frame.len();
        assert_eq!(end, stream.len());
        for chunk in [1, 2, 3, 100] {
            let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, None);
            let mut seen = None;
            for part in stream.chunks(chunk) {
                reader.push(part);
                seen = seen.or_else(|| reader.message_wire());
                // It is known as soon as the frame has all arrived, and never changes.
                assert_eq!(seen, reader.message_wire(), "chunks of {chunk}");
            }
            let end = u64::try_from(end).unwrap();
            assert_eq!(
                reader.message_wire(),
                Some((u64::try_from(start).unwrap(), end)),
                "chunks of {chunk}"
            );
        }
    }

    #[test]
    fn a_message_stream_is_the_type_the_flow_and_the_frame() {
        let frame = encode_message_frame(b"hi", DEFAULT_MAX_FRAME_SIZE).unwrap();
        assert_eq!(
            encode(1, &frame).unwrap(),
            [0x00, 0x01, 0x00, 0x02, b'h', b'i']
        );
        // A flow that needs two bytes.
        assert_eq!(encode(300, &frame).unwrap()[..3], [0x00, 0x41, 0x2c]);
        assert!(encode(varint::MAX + 1, &frame).is_err());

        let mut prefix = Vec::new();
        put_prefix(&mut prefix, 64).unwrap();
        assert_eq!(prefix, [0x00, 0x40, 0x40]);
    }

    #[test]
    fn what_is_encoded_is_decoded_however_it_arrives() {
        for (frame_type, payload) in [
            (frame_type::MESSAGE, &b"hello"[..]),
            (frame_type::MESSAGE, b""),
            (frame_type::ZSTD_MESSAGE, b"\x28\xb5\x2f\xfd"),
        ] {
            let frame = encode_frame(frame_type, payload, DEFAULT_MAX_FRAME_SIZE).unwrap();
            let stream = encode(5, &frame).unwrap();
            let expected = Outcome::Message(Message {
                flow: 5,
                frame_type,
                payload: Bytes::copy_from_slice(payload),
            });
            assert_eq!(decode(&stream, DEFAULT_MAX_FRAME_SIZE, None), expected);
            for chunk in [1, 2, 3, 4096] {
                assert_eq!(
                    read_in_chunks(&stream, chunk),
                    expected,
                    "chunks of {chunk}"
                );
            }
        }
    }

    #[test]
    fn the_flow_is_known_once_the_prefix_is_in() {
        let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, None);
        assert_eq!(reader.push(&[0x00]), None);
        assert_eq!(reader.flow(), None);
        // The flow is a two-byte integer, of which one byte has arrived.
        assert_eq!(reader.push(&[0x41]), None);
        assert_eq!(reader.flow(), None);
        assert_eq!(reader.push(&[0x2c]), None);
        assert_eq!(reader.flow(), Some(300));
        assert_eq!(reader.push(&[0x00, 0x01]), None);
        assert_eq!(reader.push(b"x"), None);
        assert_eq!(reader.finish(), message(300, b"x"));
    }

    #[test]
    fn unknown_types_and_missing_flows_are_ignored() {
        // The unknown type is enough: the rest of the stream is never read.
        let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, None);
        assert_eq!(reader.push(&[0x21]), Some(Outcome::Ignored));
        assert_eq!(reader.push(&[0x01, 0x03]), Some(Outcome::Ignored));
        assert_eq!(reader.finish(), Outcome::Ignored);

        assert_eq!(decode(&[], DEFAULT_MAX_FRAME_SIZE, None), Outcome::Ignored);
        assert_eq!(
            decode(&[0x00], DEFAULT_MAX_FRAME_SIZE, None),
            Outcome::Ignored
        );
        // A flow cut inside its integer.
        assert_eq!(
            decode(&[0x00, 0x41], DEFAULT_MAX_FRAME_SIZE, None),
            Outcome::Ignored
        );
        // Flow zero is no call's flow.
        assert_eq!(
            decode(&[0x00, 0x00, 0x00, 0x00], DEFAULT_MAX_FRAME_SIZE, None),
            Outcome::Ignored
        );
    }

    #[test]
    fn streams_that_break_the_format_are_invalid() {
        let max = DEFAULT_MAX_FRAME_SIZE;
        // Without a message, with only unknown frames, and after the type and the flow.
        assert_eq!(
            decode(&[0x00, 0x01], max, None),
            invalid(1, Invalid::NoMessage)
        );
        assert_eq!(
            decode(&[0x00, 0x01, 0x21, 0x00], max, None),
            invalid(1, Invalid::NoMessage)
        );
        // Two messages, of either type.
        assert_eq!(
            decode(&[0x00, 0x01, 0x00, 0x00, 0x04, 0x00], max, None),
            invalid(1, Invalid::SecondMessage)
        );
        // Other known frames, each rejected before its payload; the field-compressed ones (10 and
        // 11) need a stream's order as ZSTD_STREAM_MESSAGE (5) does.
        for known in [1, 2, 3, 5, 6, 7, 8, 9, 10, 11] {
            assert_eq!(
                decode(&[0x00, 0x01, known, 0x00], max, None),
                invalid(1, Invalid::KnownFrame(u64::from(known))),
                "frame type {known}"
            );
        }
        // Cut inside a message and inside an unknown frame, and inside a frame header.
        assert_eq!(
            decode(&[0x00, 0x01, 0x00, 0x05, b'h', b'i'], max, None),
            invalid(1, Invalid::Truncated)
        );
        assert_eq!(
            decode(&[0x00, 0x01, 0x00, 0x01, b'm', 0x21, 0x05, 0x00], max, None),
            invalid(1, Invalid::Truncated)
        );
        assert_eq!(
            decode(&[0x00, 0x01, 0x00, 0x01, b'm', 0x40], max, None),
            invalid(1, Invalid::Truncated)
        );
    }

    #[test]
    fn an_invalid_stream_is_known_at_the_offending_header() {
        let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, None);
        assert_eq!(reader.push(&[0x00, 0x01, 0x00, 0x01, b'm']), None);
        // The STATUS frame fails the stream before its payload has arrived.
        let outcome = invalid(1, Invalid::KnownFrame(frame_type::STATUS));
        assert_eq!(reader.push(&[0x03, 0x3f]), Some(outcome.clone()));
        assert_eq!(reader.push(&[0x00; 8]), Some(outcome.clone()));
        assert_eq!(reader.finish(), outcome);
    }

    #[test]
    fn frames_are_limited_to_the_maximum_frame_size_before_their_payload_is_read() {
        // A message of three bytes, in a stream that allows two.
        let mut reader = Reader::new(2, None);
        assert_eq!(
            reader.push(&[0x00, 0x01, 0x00, 0x03]),
            Some(invalid(1, Invalid::TooLarge { len: 3, max: 2 }))
        );
        // Unknown frames count too.
        assert_eq!(
            Reader::new(2, None).push(&[0x00, 0x01, 0x21, 0x03]),
            Some(invalid(1, Invalid::TooLarge { len: 3, max: 2 }))
        );
        // The limit itself is fine.
        assert_eq!(
            decode(&[0x00, 0x01, 0x00, 0x02, b'h', b'i'], 2, None),
            message(1, b"hi")
        );

        let error = Invalid::TooLarge { len: 3, max: 2 }.into_error(Status::internal);
        assert!(matches!(error, Error::FrameTooLarge { len: 3, max: 2 }));
    }

    #[test]
    fn protocol_errors_are_internal_or_invalid_argument_by_direction() {
        let status = |error: Error| error.into_status().code();
        assert_eq!(
            status(Invalid::NoMessage.into_error(Status::invalid_argument)),
            crate::Code::InvalidArgument
        );
        assert_eq!(
            status(Invalid::SecondMessage.into_error(Status::internal)),
            crate::Code::Internal
        );
    }

    /// A message stream of flow 1 with `count` unknown frames of `payload` bytes each, then a
    /// message of `message` bytes.
    fn stream_of_unknown_frames(count: usize, payload: usize, message: usize) -> Vec<u8> {
        let mut stream = vec![0x00, 0x01];
        for _ in 0..count {
            stream
                .extend(encode_frame(0x21, &vec![0xaa; payload], DEFAULT_MAX_FRAME_SIZE).unwrap());
        }
        stream.extend(encode_message_frame(&vec![b'm'; message], DEFAULT_MAX_FRAME_SIZE).unwrap());
        stream
    }

    #[test]
    fn frames_are_charged_to_the_budget_messages_by_payload_unknown_frames_whole() {
        let max = DEFAULT_MAX_FRAME_SIZE;
        // Ten unknown frames of 2 + 4 bytes and a message of 3 bytes: 63 in all.
        let stream = stream_of_unknown_frames(10, 4, 3);
        assert_eq!(decode(&stream, max, Some(63)), message(1, b"mmm"));
        assert_eq!(decode(&stream, max, None), message(1, b"mmm"));
        let over = invalid(1, Invalid::OverBudget { limit: 62 });
        assert_eq!(decode(&stream, max, Some(62)), over);
        for chunk in [1, 5, 4096] {
            let mut reader = Reader::new(max, Some(62));
            let outcome = stream.chunks(chunk).find_map(|part| reader.push(part));
            assert_eq!(outcome, Some(over.clone()), "chunks of {chunk}");
        }
        // The same frames split across pushes are charged once, not once per push.
        assert_eq!(
            read_in_chunks_with(&stream, 1, Some(63)),
            message(1, b"mmm")
        );
    }

    #[test]
    fn many_small_unknown_frames_exhaust_the_budget() {
        // Each frame is within the frame size, but a thousand of them take 6000 bytes.
        let stream = stream_of_unknown_frames(1000, 4, 1);
        assert_eq!(
            decode(&stream, DEFAULT_MAX_FRAME_SIZE, Some(5000)),
            invalid(1, Invalid::OverBudget { limit: 5000 })
        );
        // Without them the stream is within it.
        assert_eq!(
            decode(
                &stream_of_unknown_frames(0, 0, 1),
                DEFAULT_MAX_FRAME_SIZE,
                Some(5)
            ),
            message(1, b"m")
        );
    }

    #[test]
    fn a_message_over_the_budget_fails_before_its_payload_arrives() {
        let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, Some(10));
        // A message of 100 bytes: only its header has arrived.
        assert_eq!(
            reader.push(&[0x00, 0x01, 0x00, 0x40, 100]),
            Some(invalid(1, Invalid::OverBudget { limit: 10 }))
        );
        // A message whose payload exactly fills the budget is fine, its header not counting.
        let frame = encode_message_frame(&[7; 8], DEFAULT_MAX_FRAME_SIZE).unwrap();
        let stream = encode(1, &frame).unwrap();
        assert_eq!(
            decode(&stream, DEFAULT_MAX_FRAME_SIZE, Some(8)),
            message(1, &[7; 8])
        );
        assert_eq!(
            decode(&stream, DEFAULT_MAX_FRAME_SIZE, Some(7)),
            invalid(1, Invalid::OverBudget { limit: 7 })
        );
        // A compressed message is not charged: its decompressed size is, by whoever inflates it.
        let frame =
            encode_frame(frame_type::ZSTD_MESSAGE, &[7; 8], DEFAULT_MAX_FRAME_SIZE).unwrap();
        let stream = encode(1, &frame).unwrap();
        for budget in [Some(0), None] {
            let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, budget);
            assert_eq!(reader.push(&stream), None);
            assert!(matches!(reader.finish(), Outcome::Message(_)));
            assert_eq!(reader.charged(), 0);
        }
        // Unknown frames around it are, and the message still fits.
        let mut stream = encode(1, &frame).unwrap();
        stream.extend([0x21, 0x01, 0xff]);
        let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, Some(3));
        assert_eq!(reader.push(&stream), None);
        assert!(matches!(reader.finish(), Outcome::Message(_)));
        assert_eq!(reader.charged(), 3);
    }

    #[test]
    fn going_over_the_budget_is_resource_exhausted_either_way() {
        for status in [Status::internal, Status::invalid_argument] {
            let error = Invalid::OverBudget { limit: 7 }.into_error(status);
            assert_eq!(error.into_status().code(), crate::Code::ResourceExhausted);
        }
    }

    #[test]
    fn the_prefix_and_a_message_header_are_not_charged() {
        assert_eq!(
            decode(&[0x00, 0x01, 0x00, 0x00], DEFAULT_MAX_FRAME_SIZE, Some(0)),
            message(1, b"")
        );
        // An unknown frame is, header included.
        assert_eq!(
            decode(
                &[0x00, 0x01, 0x21, 0x00, 0x00, 0x00],
                DEFAULT_MAX_FRAME_SIZE,
                Some(1)
            ),
            invalid(1, Invalid::OverBudget { limit: 1 })
        );
    }

    #[test]
    fn skipped_payloads_are_never_held() {
        let mut reader = Reader::new(DEFAULT_MAX_FRAME_SIZE, None);
        // An unknown frame of 100 000 bytes, arriving a byte at a time, leaves nothing buffered.
        let mut stream = vec![0x00, 0x01, 0x21];
        varint::push(&mut stream, 100_000).unwrap();
        assert_eq!(reader.push(&stream), None);
        for _ in 0..100_000 {
            assert_eq!(reader.push(&[0xaa]), None);
            assert!(reader.buf.is_empty());
        }
        assert_eq!(reader.push(&[0x00, 0x01, b'm']), None);
        assert_eq!(reader.finish(), message(1, b"m"));
    }

    #[test]
    fn the_golden_vectors_hold() {
        let mut entries: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
        for line in include_str!("../../testdata/wire-golden-vectors.txt").lines() {
            let line = line.trim();
            let Some((name, value)) = line.split_once('=') else {
                continue;
            };
            let Some(rest) = name.trim().strip_prefix("message_stream.") else {
                continue;
            };
            let (entry, field) = rest.rsplit_once('.').unwrap();
            entries
                .entry(entry.to_owned())
                .or_default()
                .insert(field.to_owned(), value.trim().to_owned());
        }
        assert!(entries.len() >= 10, "{entries:?}");

        let mut kinds = BTreeSet::new();
        let mut charges = Vec::new();
        for (name, fields) in &entries {
            // What the stream costs against the call's budget comes with the entries that have a
            // message.
            let keys: Vec<&str> = fields
                .keys()
                .map(String::as_str)
                .filter(|key| *key != "charge")
                .collect();
            let with = |key: &str| fields.get(key).map(|value| hex(value));
            let charge = with("charge").map(|charge| {
                charge
                    .iter()
                    .fold(0_u64, |charge, byte| charge << 8 | u64::from(*byte))
            });
            charges.extend(charge.map(|_| name.as_str()));
            let max = DEFAULT_MAX_FRAME_SIZE;
            match keys.as_slice() {
                // What a sender writes, and a receiver reads back, or only a receiver reads.
                ["flow", "message", written @ ("received" | "stream")] => {
                    kinds.insert(*written);
                    let flow = hex(&fields["flow"])
                        .iter()
                        .fold(0_u64, |flow, byte| flow << 8 | u64::from(*byte));
                    let payload = with("message").unwrap();
                    let stream = with(written).unwrap();
                    if *written == "stream" {
                        let frame = encode_message_frame(&payload, max).unwrap();
                        assert_eq!(encode(flow, &frame).unwrap(), stream, "{name}");
                    }
                    let expected = message(flow, &payload);
                    assert_eq!(decode(&stream, max, None), expected, "{name}");
                    for chunk in [1, 2, 3, 7] {
                        assert_eq!(
                            read_in_chunks(&stream, chunk),
                            expected,
                            "{name} in chunks of {chunk}"
                        );
                    }
                    if let Some(charge) = charge {
                        check_charge(name, &stream, charge, &expected);
                    }
                }
                // What fails the call.
                ["invalid"] => {
                    kinds.insert("invalid");
                    let stream = with("invalid").unwrap();
                    for outcome in [decode(&stream, max, None), read_in_chunks(&stream, 1)] {
                        assert!(
                            matches!(outcome, Outcome::Invalid { .. }),
                            "{name}: {outcome:?}"
                        );
                    }
                }
                // What belongs to no call.
                ["ignored"] => {
                    kinds.insert("ignored");
                    let stream = with("ignored").unwrap();
                    for outcome in [decode(&stream, max, None), read_in_chunks(&stream, 1)] {
                        assert_eq!(outcome, Outcome::Ignored, "{name}");
                    }
                }
                other => panic!("message_stream.{name} has unexpected keys {other:?}"),
            }
        }
        assert_eq!(
            kinds,
            BTreeSet::from(["ignored", "invalid", "received", "stream"]),
            "every kind of entry is checked"
        );
        // Only entries with a message have a charge, and the fixture has several.
        assert!(charges.len() >= 4, "{charges:?}");
        for name in &charges {
            let fields = &entries[*name];
            assert!(
                fields.contains_key("message"),
                "message_stream.{name} has a charge but no message"
            );
        }
    }
}
