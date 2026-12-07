//! `QMux` frames (draft-ietf-quic-qmux-02 section 5): the QUIC v1 frames `QMux` carries and its own
//! `QX_TRANSPORT_PARAMETERS` and `QX_PING`.

use bytes::{BufMut, Bytes, BytesMut};

use super::error::{TransportError, TransportErrorCode};
use crate::varint;

/// The `QX_TRANSPORT_PARAMETERS` frame type of draft-02.
pub const TRANSPORT_PARAMETERS: u64 = 0x3f51_5330_0d0a_0d0a;
/// The `QX_PING` request frame type of draft-02.
pub const PING: u64 = 0x348c_6752_9ef8_c7bd;
/// The `QX_PING` response frame type of draft-02.
pub const PING_RESPONSE: u64 = 0x348c_6752_9ef8_c7be;

pub const PADDING: u64 = 0x00;
pub const RESET_STREAM: u64 = 0x04;
pub const STOP_SENDING: u64 = 0x05;
/// The first STREAM frame type; the low three bits are the OFF, LEN and FIN flags.
pub const STREAM: u64 = 0x08;
const STREAM_LAST: u64 = 0x0f;
pub const MAX_DATA: u64 = 0x10;
pub const MAX_STREAM_DATA: u64 = 0x11;
pub const MAX_STREAMS_BIDI: u64 = 0x12;
pub const MAX_STREAMS_UNI: u64 = 0x13;
pub const DATA_BLOCKED: u64 = 0x14;
pub const STREAM_DATA_BLOCKED: u64 = 0x15;
pub const STREAMS_BLOCKED_BIDI: u64 = 0x16;
pub const STREAMS_BLOCKED_UNI: u64 = 0x17;
pub const CONNECTION_CLOSE: u64 = 0x1c;
pub const APPLICATION_CLOSE: u64 = 0x1d;
/// RFC 9221 DATAGRAM frames, without and with a Length field.
pub const DATAGRAM: u64 = 0x30;
pub const DATAGRAM_LEN: u64 = 0x31;

const FLAG_FIN: u64 = 0x01;
const FLAG_LEN: u64 = 0x02;
const FLAG_OFF: u64 = 0x04;

/// The largest stream count `MAX_STREAMS` and the transport parameters may carry (RFC 9000 section
/// 4.6).
pub const MAX_STREAMS_LIMIT: u64 = 1 << 60;

/// The longest reason phrase sent in a `CONNECTION_CLOSE` frame, so that it always fits in a record.
pub const MAX_REASON_LEN: usize = 256;

/// The largest encoding of a frame of a type and up to two varint fields; flow control frames and
/// pings fit in it.
pub const MAX_CONTROL_FRAME: usize = 3 * varint::MAX_LEN;

/// One decoded frame. Byte fields share the record they were decoded from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    Padding,
    Stream {
        id: u64,
        offset: u64,
        data: Bytes,
        fin: bool,
    },
    ResetStream {
        id: u64,
        code: u64,
        final_size: u64,
    },
    StopSending {
        id: u64,
        code: u64,
    },
    MaxData(u64),
    MaxStreamData {
        id: u64,
        max: u64,
    },
    MaxStreams {
        bidi: bool,
        max: u64,
    },
    DataBlocked(u64),
    StreamDataBlocked {
        id: u64,
        max: u64,
    },
    StreamsBlocked {
        bidi: bool,
        max: u64,
    },
    ConnectionClose {
        code: u64,
        frame_type: u64,
        reason: Bytes,
    },
    ApplicationClose {
        code: u64,
        reason: Bytes,
    },
    /// A DATAGRAM frame, of `size` bytes in all.
    Datagram {
        size: usize,
    },
    TransportParameters(Bytes),
    Ping(u64),
    PingResponse(u64),
}

/// Decodes the frames of one record.
pub struct Parser {
    record: Bytes,
    pos: usize,
}

fn truncated(frame_type: u64) -> TransportError {
    TransportError::new(
        TransportErrorCode::FRAME_ENCODING_ERROR,
        frame_type,
        "truncated frame",
    )
}

impl Parser {
    pub const fn new(record: Bytes) -> Self {
        Self { record, pos: 0 }
    }

    pub const fn has_more(&self) -> bool {
        self.pos < self.record.len()
    }

    fn rest(&self) -> &[u8] {
        self.record.get(self.pos..).unwrap_or_default()
    }

    fn varint(&mut self, frame_type: u64) -> Result<u64, TransportError> {
        let (value, len) = varint::decode(self.rest()).ok_or_else(|| truncated(frame_type))?;
        self.pos = self.pos.saturating_add(len);
        Ok(value)
    }

    fn bytes(&mut self, frame_type: u64, len: u64) -> Result<Bytes, TransportError> {
        let len = usize::try_from(len).map_err(|_| truncated(frame_type))?;
        let end = self
            .pos
            .checked_add(len)
            .filter(|end| *end <= self.record.len())
            .ok_or_else(|| truncated(frame_type))?;
        let bytes = self.record.slice(self.pos..end);
        self.pos = end;
        Ok(bytes)
    }

    fn remaining_len(&self) -> u64 {
        u64::try_from(self.record.len().saturating_sub(self.pos)).unwrap_or(u64::MAX)
    }

    /// Decodes the next frame with its type. Frames `QMux` forbids, and extensions it does not
    /// implement, are `FRAME_ENCODING_ERRORs`.
    pub fn next_frame(&mut self) -> Result<(u64, Frame), TransportError> {
        let start = self.pos;
        let frame_type = self.varint(0)?;
        let frame = match frame_type {
            PADDING => Frame::Padding,
            STREAM..=STREAM_LAST => self.stream(frame_type)?,
            RESET_STREAM => Frame::ResetStream {
                id: self.varint(frame_type)?,
                code: self.varint(frame_type)?,
                final_size: self.varint(frame_type)?,
            },
            STOP_SENDING => Frame::StopSending {
                id: self.varint(frame_type)?,
                code: self.varint(frame_type)?,
            },
            MAX_DATA => Frame::MaxData(self.varint(frame_type)?),
            DATA_BLOCKED => Frame::DataBlocked(self.varint(frame_type)?),
            MAX_STREAM_DATA => Frame::MaxStreamData {
                id: self.varint(frame_type)?,
                max: self.varint(frame_type)?,
            },
            STREAM_DATA_BLOCKED => Frame::StreamDataBlocked {
                id: self.varint(frame_type)?,
                max: self.varint(frame_type)?,
            },
            MAX_STREAMS_BIDI | MAX_STREAMS_UNI => Frame::MaxStreams {
                bidi: frame_type == MAX_STREAMS_BIDI,
                max: self.varint(frame_type)?,
            },
            STREAMS_BLOCKED_BIDI | STREAMS_BLOCKED_UNI => Frame::StreamsBlocked {
                bidi: frame_type == STREAMS_BLOCKED_BIDI,
                max: self.varint(frame_type)?,
            },
            CONNECTION_CLOSE => {
                let code = self.varint(frame_type)?;
                let triggering = self.varint(frame_type)?;
                let len = self.varint(frame_type)?;
                Frame::ConnectionClose {
                    code,
                    frame_type: triggering,
                    reason: self.bytes(frame_type, len)?,
                }
            }
            APPLICATION_CLOSE => {
                let code = self.varint(frame_type)?;
                let len = self.varint(frame_type)?;
                Frame::ApplicationClose {
                    code,
                    reason: self.bytes(frame_type, len)?,
                }
            }
            DATAGRAM | DATAGRAM_LEN => {
                let len = if frame_type == DATAGRAM_LEN {
                    self.varint(frame_type)?
                } else {
                    self.remaining_len()
                };
                self.bytes(frame_type, len)?;
                Frame::Datagram {
                    size: self.pos.saturating_sub(start),
                }
            }
            TRANSPORT_PARAMETERS => {
                let len = self.varint(frame_type)?;
                Frame::TransportParameters(self.bytes(frame_type, len)?)
            }
            PING => Frame::Ping(self.varint(frame_type)?),
            PING_RESPONSE => Frame::PingResponse(self.varint(frame_type)?),
            _ => {
                return Err(TransportError::new(
                    TransportErrorCode::FRAME_ENCODING_ERROR,
                    frame_type,
                    format!("frame type 0x{frame_type:x} is not allowed in QMux"),
                ));
            }
        };
        Ok((frame_type, frame))
    }

    fn stream(&mut self, frame_type: u64) -> Result<Frame, TransportError> {
        let id = self.varint(frame_type)?;
        let offset = if frame_type & FLAG_OFF == 0 {
            0
        } else {
            self.varint(frame_type)?
        };
        let len = if frame_type & FLAG_LEN == 0 {
            self.remaining_len()
        } else {
            self.varint(frame_type)?
        };
        let data = self.bytes(frame_type, len)?;
        let end = u64::try_from(data.len())
            .ok()
            .and_then(|len| offset.checked_add(len));
        if end.is_none_or(|end| end > varint::MAX) {
            return Err(TransportError::new(
                TransportErrorCode::FRAME_ENCODING_ERROR,
                frame_type,
                "stream data beyond the maximum offset",
            ));
        }
        Ok(Frame::Stream {
            id,
            offset,
            data,
            fin: frame_type & FLAG_FIN != 0,
        })
    }
}

/// Appends the minimal encoding of `value`, which must be at most [`varint::MAX`]; larger values
/// are written as it.
pub fn put_varint(buf: &mut BytesMut, value: u64) {
    // Cannot fail: the value is at most varint::MAX.
    let _ = varint::push(buf, value.min(varint::MAX));
}

fn len_u64(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

/// The size of the header of a STREAM frame that [`put_stream_header`] writes.
pub fn stream_header_len(id: u64, offset: u64, len: usize) -> usize {
    let offset_len = if offset > 0 {
        varint::encoded_len(offset)
    } else {
        0
    };
    1_usize
        .saturating_add(varint::encoded_len(id))
        .saturating_add(offset_len)
        .saturating_add(varint::encoded_len(len_u64(len)))
}

/// Appends the header of a STREAM frame carrying `len` bytes at `offset`, which the caller appends
/// next. It always carries a Length field, so that more frames may follow in the record.
pub fn put_stream_header(buf: &mut BytesMut, id: u64, offset: u64, len: usize, fin: bool) {
    let mut frame_type = STREAM | FLAG_LEN;
    if offset > 0 {
        frame_type |= FLAG_OFF;
    }
    if fin {
        frame_type |= FLAG_FIN;
    }
    put_varint(buf, frame_type);
    put_varint(buf, id);
    if offset > 0 {
        put_varint(buf, offset);
    }
    put_varint(buf, len_u64(len));
}

pub fn put_reset_stream(buf: &mut BytesMut, id: u64, code: u64, final_size: u64) {
    put_varint(buf, RESET_STREAM);
    put_varint(buf, id);
    put_varint(buf, code);
    put_varint(buf, final_size);
}

pub fn put_stop_sending(buf: &mut BytesMut, id: u64, code: u64) {
    put_varint(buf, STOP_SENDING);
    put_varint(buf, id);
    put_varint(buf, code);
}

pub fn put_max_data(buf: &mut BytesMut, max: u64) {
    put_varint(buf, MAX_DATA);
    put_varint(buf, max);
}

pub fn put_max_stream_data(buf: &mut BytesMut, id: u64, max: u64) {
    put_varint(buf, MAX_STREAM_DATA);
    put_varint(buf, id);
    put_varint(buf, max);
}

pub fn put_max_streams(buf: &mut BytesMut, bidi: bool, max: u64) {
    put_varint(
        buf,
        if bidi {
            MAX_STREAMS_BIDI
        } else {
            MAX_STREAMS_UNI
        },
    );
    put_varint(buf, max);
}

pub fn put_ping(buf: &mut BytesMut, frame_type: u64, sequence: u64) {
    put_varint(buf, frame_type);
    put_varint(buf, sequence);
}

/// Appends an application `CONNECTION_CLOSE`, or a transport one for `transport`, with the first
/// [`MAX_REASON_LEN`] bytes of `reason`.
pub fn put_connection_close(
    buf: &mut BytesMut,
    transport: Option<&TransportError>,
    code: u64,
    reason: &[u8],
) {
    let reason = reason.get(..MAX_REASON_LEN).unwrap_or(reason);
    if let Some(error) = transport {
        put_varint(buf, CONNECTION_CLOSE);
        put_varint(buf, error.code.0);
        put_varint(buf, error.frame_type);
    } else {
        put_varint(buf, APPLICATION_CLOSE);
        put_varint(buf, code);
    }
    put_varint(buf, len_u64(reason.len()));
    buf.put_slice(reason);
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// The entries of the shared golden vectors, as (name, bytes).
    pub(in crate::qmux) fn golden() -> Vec<(&'static str, Vec<u8>)> {
        include_str!("../../../testdata/qmux-golden-vectors.txt")
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(|line| {
                let (name, hex) = line.split_once('=').expect("name = hex");
                (name.trim(), decode_hex(hex.trim()))
            })
            .collect()
    }

    pub(in crate::qmux) fn vector(name: &str) -> Vec<u8> {
        golden()
            .into_iter()
            .find(|(entry, _)| *entry == name)
            .unwrap_or_else(|| panic!("no golden vector {name}"))
            .1
    }

    fn decode_hex(hex: &str) -> Vec<u8> {
        hex.as_bytes()
            .chunks(2)
            .map(|pair| {
                u8::from_str_radix(std::str::from_utf8(pair).expect("ASCII"), 16).expect("hex")
            })
            .collect()
    }

    fn parse_one(bytes: &[u8]) -> Result<Frame, TransportError> {
        let mut parser = Parser::new(Bytes::copy_from_slice(bytes));
        let result = parser.next_frame().map(|(_, frame)| frame);
        if result.is_ok() && parser.has_more() {
            return Err(TransportError::new(
                TransportErrorCode::INTERNAL_ERROR,
                0,
                "more than one frame",
            ));
        }
        result
    }

    fn encoded(f: impl FnOnce(&mut BytesMut)) -> Vec<u8> {
        let mut buf = BytesMut::new();
        f(&mut buf);
        buf.to_vec()
    }

    #[test]
    fn varints_match_the_golden_vectors() {
        for (name, value) in [
            ("varint.1byte", 37),
            ("varint.2byte", 15_293),
            ("varint.4byte", 494_878_333),
            ("varint.8byte", 151_288_809_941_952_652),
        ] {
            assert_eq!(
                encoded(|buf| put_varint(buf, value)),
                vector(name),
                "{name}"
            );
            assert_eq!(varint::decode(&vector(name)).map(|(v, _)| v), Some(value));
        }
    }

    #[test]
    fn frames_match_the_golden_vectors() {
        let stream = |id, offset, data: &'static [u8], fin| Frame::Stream {
            id,
            offset,
            data: Bytes::from_static(data),
            fin,
        };
        let cases: Vec<(&str, Frame, Vec<u8>)> = vec![
            (
                "frame.stream.fin",
                stream(0, 0, b"hi", true),
                encoded(|buf| {
                    put_stream_header(buf, 0, 0, 2, true);
                    buf.put_slice(b"hi");
                }),
            ),
            (
                "frame.stream.offset",
                stream(4, 16, b"hi", false),
                encoded(|buf| {
                    put_stream_header(buf, 4, 16, 2, false);
                    buf.put_slice(b"hi");
                }),
            ),
            (
                "frame.reset_stream",
                Frame::ResetStream {
                    id: 0,
                    code: 1,
                    final_size: 5,
                },
                encoded(|buf| put_reset_stream(buf, 0, 1, 5)),
            ),
            (
                "frame.stop_sending",
                Frame::StopSending { id: 0, code: 1 },
                encoded(|buf| put_stop_sending(buf, 0, 1)),
            ),
            (
                "frame.max_data",
                Frame::MaxData(65),
                encoded(|buf| put_max_data(buf, 65)),
            ),
            (
                "frame.max_stream_data",
                Frame::MaxStreamData { id: 4, max: 1028 },
                encoded(|buf| put_max_stream_data(buf, 4, 1028)),
            ),
            (
                "frame.max_streams_bidi",
                Frame::MaxStreams {
                    bidi: true,
                    max: 65,
                },
                encoded(|buf| put_max_streams(buf, true, 65)),
            ),
            (
                "frame.application_close",
                Frame::ApplicationClose {
                    code: 0,
                    reason: Bytes::from_static(b"bye"),
                },
                encoded(|buf| put_connection_close(buf, None, 0, b"bye")),
            ),
            (
                "frame.transport_close",
                Frame::ConnectionClose {
                    code: TransportErrorCode::PROTOCOL_VIOLATION.0,
                    frame_type: 0x08,
                    reason: Bytes::new(),
                },
                encoded(|buf| {
                    let error =
                        TransportError::new(TransportErrorCode::PROTOCOL_VIOLATION, 0x08, "");
                    put_connection_close(buf, Some(&error), 0, b"");
                }),
            ),
            (
                "frame.ping",
                Frame::Ping(1),
                encoded(|buf| put_ping(buf, PING, 1)),
            ),
            (
                "frame.ping_response",
                Frame::PingResponse(1),
                encoded(|buf| put_ping(buf, PING_RESPONSE, 1)),
            ),
        ];
        for (name, frame, bytes) in cases {
            assert_eq!(bytes, vector(name), "{name} encoding");
            assert_eq!(parse_one(&vector(name)), Ok(frame), "{name} decoding");
        }
    }

    #[test]
    fn invalid_frames_are_rejected_with_their_error() {
        for (name, bytes) in golden() {
            let Some(rest) = name.strip_prefix("invalid.") else {
                continue;
            };
            let expected = match rest.split('.').next() {
                Some("frame_encoding") => TransportErrorCode::FRAME_ENCODING_ERROR,
                // Rejected by the session, which knows what it advertised.
                Some("protocol_violation" | "transport_parameter") => continue,
                other => panic!("unknown error class {other:?}"),
            };
            let error = parse_one(&bytes).expect_err(name);
            assert_eq!(error.code, expected, "{name}");
        }
    }

    #[test]
    fn a_long_reason_is_cut() {
        let reason = vec![b'x'; MAX_REASON_LEN + 10];
        let bytes = encoded(|buf| put_connection_close(buf, None, 7, &reason));
        let Ok(Frame::ApplicationClose { code: 7, reason }) = parse_one(&bytes) else {
            panic!("an application close");
        };
        assert_eq!(reason.len(), MAX_REASON_LEN);
    }

    #[test]
    fn stream_frames_without_a_length_run_to_the_end_of_the_record() {
        let frame = parse_one(&[0x09, 0x04, b'a', b'b', b'c']).expect("STREAM");
        assert_eq!(
            frame,
            Frame::Stream {
                id: 4,
                offset: 0,
                data: Bytes::from_static(b"abc"),
                fin: true,
            }
        );
    }

    #[test]
    fn stream_data_past_the_largest_offset_is_rejected() {
        let mut buf = BytesMut::new();
        put_varint(&mut buf, STREAM | FLAG_OFF | FLAG_LEN);
        put_varint(&mut buf, 0);
        put_varint(&mut buf, varint::MAX);
        put_varint(&mut buf, 1);
        buf.put_u8(0);
        let error = parse_one(&buf).expect_err("past the maximum offset");
        assert_eq!(error.code, TransportErrorCode::FRAME_ENCODING_ERROR);
    }

    #[test]
    fn stream_header_len_matches_the_header() {
        for (id, offset, len) in [(0, 0, 0), (4, 16, 2), (1 << 20, 1 << 40, 70_000)] {
            let bytes = encoded(|buf| put_stream_header(buf, id, offset, len, false));
            assert_eq!(bytes.len(), stream_header_len(id, offset, len));
        }
    }
}
