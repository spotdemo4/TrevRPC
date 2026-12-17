//! Frame encoding and the logical frames of a call.
//!
//! Every frame is a QUIC variable-length integer type, a QUIC variable-length integer payload
//! length, and the payload. See the wire format documentation for the grammar.

use bytes::{BufMut, Bytes};
use prost::Message;

use crate::{Error, MessageTiming, Metadata, Priority, Result, RpcPriority, Status, varint};

/// The default maximum frame payload size, 4 MiB.
pub const DEFAULT_MAX_FRAME_SIZE: usize = 4 * 1024 * 1024;

/// The longest frame header: a type and a length, each an eight-byte variable-length integer.
pub const MAX_FRAME_HEADER_LEN: usize = 2 * varint::MAX_LEN;

/// Frame types defined by wire version 1. Every other type is skipped by receivers.
pub mod frame_type {
    /// A raw protobuf-encoded application message.
    pub const MESSAGE: u64 = 0;
    /// An `RpcRequest`.
    pub const REQUEST: u64 = 1;
    /// An `RpcHeaders`.
    pub const HEADERS: u64 = 2;
    /// An `RpcStatus`.
    pub const STATUS: u64 = 3;
    /// A message compressed with zstd and a dictionary; see [`crate::Compression`]. Readers
    /// hand it on as a message.
    pub const ZSTD_MESSAGE: u64 = 4;
    /// A message compressed with the zstd context of its direction of the call; see
    /// [`crate::CompressStream`]. Readers hand it on as a message.
    pub const ZSTD_STREAM_MESSAGE: u64 = 5;
    /// An `RpcAnswer`: the server's answer to the negotiation fields of the REQUEST.
    pub const ANSWER: u64 = 6;
    /// How many datagrams the sender sent in the direction, as one QUIC variable-length integer:
    /// right before the end of the direction, on calls whose sender sent any. See
    /// [`crate::Delivery::Unreliable`].
    pub const DATAGRAM_COUNT: u64 = 7;
    /// How many message streams the sender ended with FIN and did not abandon in the direction, as
    /// one QUIC variable-length integer: right before the end of the direction, after any
    /// `DATAGRAM_COUNT`, on calls whose sender ended any. See [`crate::Delivery::Droppable`].
    pub const STREAM_COUNT: u64 = 8;
    /// A new priority for the call, as an `RpcPriority`, which a client sends on its request
    /// stream while the call runs. See [`crate::Priority`].
    pub const PRIORITY_UPDATE: u64 = 9;
    /// A message encoded field by field against its direction's earlier messages; see
    /// [`crate::CompressStream`]. Readers hand it on as a message.
    pub const FIELD_MESSAGE: u64 = 10;
    /// A `FIELD_MESSAGE` payload compressed with the zstd context of its direction, as a
    /// `ZSTD_STREAM_MESSAGE` payload. Readers hand it on as a message.
    pub const ZSTD_FIELD_MESSAGE: u64 = 11;
}

/// Returns whether `frame_type` is defined by wire version 1.
#[must_use]
pub const fn is_known_frame_type(frame_type: u64) -> bool {
    frame_type <= frame_type::ZSTD_FIELD_MESSAGE
}

/// A frame of a response stream, the currency between the transports and the call layer.
///
/// A well-formed response is `[Headers] Message* Status`: see the wire format documentation. The
/// ANSWER that may precede it is the runtime's own, written and read below this level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResponseFrame {
    /// Response header metadata, sent at most once and before anything else.
    Headers(Metadata),
    /// One raw protobuf-encoded response message.
    Message(Bytes),
    /// One raw protobuf-encoded response message, with when it arrived. A transport yields it
    /// instead of [`ResponseFrame::Message`] for the messages of a call whose
    /// [`CallInfo::message_timing`](crate::client::CallInfo::message_timing) is set, and only
    /// then; the call layer hands the timing to the caller.
    TimedMessage(Bytes, MessageTiming),
    /// The terminal status and trailing metadata.
    Status(Status),
}

impl ResponseFrame {
    /// Creates a message frame.
    #[must_use]
    pub fn message(body: impl Into<Bytes>) -> Self {
        Self::Message(body.into())
    }

    /// Returns whether this is the terminal frame.
    #[must_use]
    pub const fn is_status(&self) -> bool {
        matches!(self, Self::Status(_))
    }
}

/// Appends a frame header for a payload of `payload_len` bytes.
///
/// Fails with [`Error::FrameTooLarge`] when the payload exceeds `max_frame_size`.
pub fn put_frame_header(
    out: &mut impl BufMut,
    frame_type: u64,
    payload_len: usize,
    max_frame_size: usize,
) -> Result<()> {
    validate_payload_len(payload_len, max_frame_size)?;
    varint::push(out, frame_type)?;
    varint::push(out, u64::try_from(payload_len).unwrap_or(u64::MAX))
}

/// Appends a complete frame whose payload is the protobuf encoding of `message`.
pub fn put_protobuf_frame<M>(
    out: &mut impl BufMut,
    frame_type: u64,
    message: &M,
    max_frame_size: usize,
) -> Result<()>
where
    M: Message,
{
    put_frame_header(out, frame_type, message.encoded_len(), max_frame_size)?;
    message.encode(out)?;
    Ok(())
}

/// Appends a `DATAGRAM_COUNT` frame announcing that the sender sent `count` datagrams in its
/// direction, with a minimal variable-length integer.
pub fn put_datagram_count_frame(out: &mut impl BufMut, count: u64) -> Result<()> {
    put_count_frame(out, frame_type::DATAGRAM_COUNT, count)
}

/// Appends a `STREAM_COUNT` frame announcing that the sender ended `count` message streams in its
/// direction, with a minimal variable-length integer.
pub fn put_stream_count_frame(out: &mut impl BufMut, count: u64) -> Result<()> {
    put_count_frame(out, frame_type::STREAM_COUNT, count)
}

/// Appends a `PRIORITY_UPDATE` frame that changes the call's priority to `priority`.
pub fn put_priority_update_frame(out: &mut impl BufMut, priority: Priority) -> Result<()> {
    put_protobuf_frame(
        out,
        frame_type::PRIORITY_UPDATE,
        &RpcPriority::from(priority),
        usize::MAX,
    )
}

/// Decodes the payload of a `PRIORITY_UPDATE` frame, with the rules of a received
/// [`RpcPriority`]. Fails as `INVALID_ARGUMENT` when the payload is not one.
pub fn decode_priority_update(payload: &[u8]) -> Result<Priority> {
    decode_payload::<RpcPriority>(payload).map(Priority::from)
}

/// Appends a frame whose payload is `count` as one minimal variable-length integer.
fn put_count_frame(out: &mut impl BufMut, frame_type: u64, count: u64) -> Result<()> {
    put_frame_header(out, frame_type, varint::encoded_len(count), varint::MAX_LEN)?;
    varint::push(out, count)
}

/// Decodes the payload of a `DATAGRAM_COUNT` frame: exactly one variable-length integer, in any
/// valid encoding. `None` when the payload is anything else.
#[must_use]
pub fn decode_datagram_count(payload: &[u8]) -> Option<u64> {
    decode_count(payload)
}

/// Decodes the payload of a `STREAM_COUNT` frame: exactly one variable-length integer, in any
/// valid encoding. `None` when the payload is anything else.
#[must_use]
pub fn decode_stream_count(payload: &[u8]) -> Option<u64> {
    decode_count(payload)
}

fn decode_count(payload: &[u8]) -> Option<u64> {
    let (count, len) = varint::decode(payload)?;
    (len == payload.len()).then_some(count)
}

/// Encodes a complete frame around `payload`.
pub fn encode_frame(frame_type: u64, payload: &[u8], max_frame_size: usize) -> Result<Vec<u8>> {
    let mut frame = Vec::with_capacity(MAX_FRAME_HEADER_LEN.saturating_add(payload.len()));
    put_frame_header(&mut frame, frame_type, payload.len(), max_frame_size)?;
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Encodes a complete MESSAGE frame around an already-encoded protobuf message.
pub fn encode_message_frame(body: &[u8], max_frame_size: usize) -> Result<Vec<u8>> {
    encode_frame(frame_type::MESSAGE, body, max_frame_size)
}

/// Encodes a complete frame whose payload is the protobuf encoding of `message`.
pub fn encode_protobuf_frame<M>(
    frame_type: u64,
    message: &M,
    max_frame_size: usize,
) -> Result<Vec<u8>>
where
    M: Message,
{
    let mut frame = Vec::with_capacity(MAX_FRAME_HEADER_LEN.saturating_add(message.encoded_len()));
    put_protobuf_frame(&mut frame, frame_type, message, max_frame_size)?;
    Ok(frame)
}

/// Decodes a protobuf frame payload.
///
/// prost rejects a known field that uses the wrong wire type, so a malformed control frame fails
/// here as `INVALID_ARGUMENT` rather than decoding with that field skipped.
pub fn decode_payload<M>(payload: &[u8]) -> Result<M>
where
    M: Message + Default,
{
    M::decode(payload).map_err(Error::from)
}

/// Checks a payload length against the maximum frame size.
pub const fn validate_payload_len(len: usize, max_frame_size: usize) -> Result<()> {
    if len > max_frame_size {
        return Err(Error::FrameTooLarge {
            len,
            max: max_frame_size,
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;

    use super::{
        DEFAULT_MAX_FRAME_SIZE, MAX_FRAME_HEADER_LEN, ResponseFrame, decode_datagram_count,
        decode_payload, decode_stream_count, encode_frame, encode_message_frame,
        encode_protobuf_frame, frame_type, is_known_frame_type, put_datagram_count_frame,
        put_frame_header, put_stream_count_frame, validate_payload_len,
    };
    use crate::{Code, Metadata, RpcAnswer, RpcHeaders, RpcKind, RpcRequest, RpcStatus, Status};

    #[test]
    fn frame_headers_use_minimal_varints() {
        let frame = encode_message_frame(b"hi", 1024).expect("frame should encode");
        assert_eq!(frame, [0x00, 0x02, b'h', b'i']);

        let payload = vec![0; 64];
        let frame = encode_frame(frame_type::MESSAGE, &payload, 1024).expect("frame should encode");
        assert_eq!(frame.get(..3), Some(&[0x00, 0x40, 0x40][..]));
        assert_eq!(frame.len(), 3 + 64);

        let frame = encode_frame(0x40, &[], 1024).expect("grease frame should encode");
        assert_eq!(frame, [0x40, 0x40, 0x00]);

        let mut header = BytesMut::new();
        put_frame_header(&mut header, 0x3fff_ffff, 0x4000, DEFAULT_MAX_FRAME_SIZE)
            .expect("wide header should encode");
        assert_eq!(header.len(), 4 + 4);
        assert!(header.len() <= MAX_FRAME_HEADER_LEN);
    }

    #[test]
    fn frame_size_limit_is_inclusive_and_checked_before_encoding() {
        assert!(encode_message_frame(&[0; 16], 16).is_ok());
        let error = encode_message_frame(&[0; 17], 16).expect_err("one over must fail");
        assert_eq!(error.into_status().code(), Code::ResourceExhausted);

        let mut header = BytesMut::new();
        assert!(put_frame_header(&mut header, frame_type::MESSAGE, 17, 16).is_err());
        assert!(header.is_empty(), "nothing is written for a rejected frame");

        assert!(validate_payload_len(0, 0).is_ok());
        assert!(validate_payload_len(1, 0).is_err());
    }

    #[test]
    fn protobuf_frames_wrap_the_encoded_message() {
        let status = RpcStatus::from(Status::unavailable("later"));
        let frame = encode_protobuf_frame(frame_type::STATUS, &status, 1024)
            .expect("status frame should encode");
        let payload = prost::Message::encode_to_vec(&status);
        assert_eq!(frame.first(), Some(&0x03));
        assert_eq!(
            frame.get(1),
            Some(&u8::try_from(payload.len()).expect("small payload"))
        );
        assert_eq!(frame.get(2..), Some(payload.as_slice()));
    }

    #[test]
    fn known_frame_types_are_exactly_the_defined_ones() {
        for known in 0..=11 {
            assert!(is_known_frame_type(known));
        }
        for unknown in [12, 0x21, 0x40, 0x5f, u64::MAX] {
            assert!(!is_known_frame_type(unknown));
        }
        // The grease types 0x1f * N + 0x21 are all unknown.
        for n in 0..1000_u64 {
            assert!(!is_known_frame_type(0x1f * n + 0x21));
        }
    }

    #[test]
    fn datagram_count_frames_use_minimal_varints() {
        for (count, frame) in [
            (0, &[0x07, 0x01, 0x00][..]),
            (1, &[0x07, 0x01, 0x01]),
            (63, &[0x07, 0x01, 0x3f]),
            (64, &[0x07, 0x02, 0x40, 0x40]),
            (300, &[0x07, 0x02, 0x41, 0x2c]),
            (16384, &[0x07, 0x04, 0x80, 0x00, 0x40, 0x00]),
        ] {
            let mut out = Vec::new();
            put_datagram_count_frame(&mut out, count).expect("frame should encode");
            assert_eq!(out, frame, "count {count}");
            assert_eq!(decode_datagram_count(&out[2..]), Some(count));
        }
        assert!(put_datagram_count_frame(&mut Vec::new(), crate::varint::MAX + 1).is_err());
    }

    #[test]
    fn stream_count_frames_use_minimal_varints() {
        for (count, frame) in [
            (0, &[0x08, 0x01, 0x00][..]),
            (1, &[0x08, 0x01, 0x01]),
            (63, &[0x08, 0x01, 0x3f]),
            (300, &[0x08, 0x02, 0x41, 0x2c]),
            (16384, &[0x08, 0x04, 0x80, 0x00, 0x40, 0x00]),
        ] {
            let mut out = Vec::new();
            put_stream_count_frame(&mut out, count).expect("frame should encode");
            assert_eq!(out, frame, "count {count}");
            assert_eq!(decode_stream_count(&out[2..]), Some(count));
        }
        assert!(put_stream_count_frame(&mut Vec::new(), crate::varint::MAX + 1).is_err());
        // Like the datagram count, the payload is exactly one integer in any encoding.
        assert_eq!(decode_stream_count(&[0x40, 0x03]), Some(3));
        for payload in [&[][..], &[0x40], &[0x01, 0x01]] {
            assert_eq!(decode_stream_count(payload), None, "{payload:?}");
        }
    }

    #[test]
    fn datagram_count_payloads_are_exactly_one_varint_in_any_encoding() {
        assert_eq!(decode_datagram_count(&[0x03]), Some(3));
        assert_eq!(decode_datagram_count(&[0x40, 0x03]), Some(3));
        assert_eq!(decode_datagram_count(&[0x80, 0x00, 0x00, 0x03]), Some(3));
        assert_eq!(
            decode_datagram_count(&[0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03]),
            Some(3)
        );
        // Empty, cut inside the integer, and bytes after it.
        for payload in [
            &[][..],
            &[0x40],
            &[0x80, 0x00],
            &[0x01, 0x01],
            &[0x41, 0x2c, 0x00],
        ] {
            assert_eq!(decode_datagram_count(payload), None, "{payload:?}");
        }
    }

    #[test]
    fn response_frames_expose_their_kind() {
        assert!(ResponseFrame::Status(Status::ok()).is_status());
        assert!(!ResponseFrame::Headers(Metadata::new()).is_status());
        assert!(!ResponseFrame::message(&b"m"[..]).is_status());
    }

    #[test]
    fn malformed_protobuf_payloads_are_invalid_argument() {
        for payload in [&[0xff][..], &[0xff, 0xff], &[0x0a, 0xff]] {
            let status = decode_payload::<RpcRequest>(payload)
                .expect_err("malformed protobuf should fail")
                .into_status();

            assert_eq!(status.code(), Code::InvalidArgument);
        }
    }

    #[test]
    fn known_fields_with_the_wrong_wire_type_are_rejected() {
        // Each known field with a wire type other than its own: a varint field as an empty
        // length-delimited value, and a length-delimited field as the varint 1.
        fn wrong(field: u8, wire_type: u8) -> Vec<u8> {
            let tag = field << 3;
            if wire_type == 0 {
                vec![tag | 2, 0x00]
            } else {
                vec![tag, 0x01]
            }
        }
        fn rejected<M: prost::Message + Default>(payload: &[u8]) -> bool {
            decode_payload::<M>(payload)
                .is_err_and(|error| error.into_status().code() == Code::InvalidArgument)
        }

        for (field, wire_type) in [(1, 2), (2, 2), (3, 0), (4, 0), (5, 0), (7, 2), (8, 0)] {
            assert!(
                rejected::<RpcRequest>(&wrong(field, wire_type)),
                "RpcRequest field {field}"
            );
        }
        assert!(rejected::<RpcHeaders>(&wrong(1, 2)), "RpcHeaders field 1");
        for (field, wire_type) in [(1, 2), (2, 0), (3, 0)] {
            assert!(
                rejected::<RpcAnswer>(&wrong(field, wire_type)),
                "RpcAnswer field {field}"
            );
        }
        for (field, wire_type) in [(1, 0), (2, 2), (3, 2)] {
            assert!(
                rejected::<RpcStatus>(&wrong(field, wire_type)),
                "RpcStatus field {field}"
            );
        }

        // Inside nested messages: a metadata entry's key and value, and a DictionaryInfo's ID
        // and fingerprint.
        for (field, wire_type) in [(1, 2), (2, 2)] {
            let entry = wrong(field, wire_type);
            let len = u8::try_from(entry.len()).expect("short entry");
            let mut request = vec![0x12, len];
            request.extend(&entry);
            assert!(
                rejected::<RpcRequest>(&request),
                "metadata entry field {field}"
            );
        }
        for (field, wire_type) in [(1, 0), (2, 2)] {
            let info = wrong(field, wire_type);
            let len = u8::try_from(info.len()).expect("short info");
            let mut request = vec![0x3a, len];
            request.extend(&info);
            assert!(
                rejected::<RpcRequest>(&request),
                "RpcRequest DictionaryInfo field {field}"
            );
            let mut answer = vec![0x0a, len];
            answer.extend(&info);
            assert!(
                rejected::<RpcAnswer>(&answer),
                "RpcAnswer DictionaryInfo field {field}"
            );
        }
    }

    #[test]
    fn unknown_fields_are_ignored() {
        // Fields 10 and 99 are skipped.
        let mut payload = vec![0x52, 0x02, b'x', b'y'];
        payload.extend([0x9a, 0x06, 0x01, 0x00]);
        payload.extend([0x0a, 0x04, b'/', b's', b'/', b'm']);
        let request = decode_payload::<RpcRequest>(&payload).expect("request should decode");
        assert_eq!(request.method, "/s/m");
        assert_eq!(request.rpc_kind(), RpcKind::Unary);
    }

    #[test]
    fn accepted_dictionaries_decode_packed_or_unpacked() {
        let packed = decode_payload::<RpcRequest>(&[0x32, 0x02, 0x01, 0xac])
            .expect_err("a truncated packed varint is malformed");
        assert_eq!(packed.into_status().code(), Code::InvalidArgument);

        let packed = decode_payload::<RpcRequest>(&[0x32, 0x03, 0x01, 0xac, 0x02])
            .expect("packed dictionaries should decode");
        assert_eq!(packed.accept_dictionaries, [1, 300]);
        let unpacked = decode_payload::<RpcRequest>(&[0x30, 0x01, 0x30, 0xac, 0x02])
            .expect("unpacked dictionaries should decode");
        assert_eq!(unpacked.accept_dictionaries, [1, 300]);
    }

    #[test]
    fn metadata_maps_are_structurally_validated() {
        // A metadata entry whose value uses the wrong wire type.
        let status = decode_payload::<RpcStatus>(&[0x1a, 0x04, 0x0a, 0x01, b'k', 0x10])
            .expect_err("malformed metadata entry should fail")
            .into_status();
        assert_eq!(status.code(), Code::InvalidArgument);
    }
}
