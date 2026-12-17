use std::collections::HashMap;

pub type Metadata = HashMap<String, Vec<u8>>;

pub const MAX_METADATA_ENTRIES: usize = 64;
pub const MAX_METADATA_KEY_LEN: usize = 128;
pub const MAX_METADATA_VALUE_LEN: usize = 8 * 1024;
pub const MAX_METADATA_TOTAL_SIZE: usize = 64 * 1024;
pub const RESERVED_METADATA_PREFIX: &str = "trevrpc-";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, prost::Enumeration)]
#[repr(i32)]
pub enum RpcKind {
    Unary = 0,
    ClientStreaming = 1,
    ServerStreaming = 2,
    BidirectionalStreaming = 3,
}

/// Normalizes a metadata key to lowercase ASCII.
#[must_use]
pub fn normalize_metadata_key(key: &str) -> String {
    key.to_ascii_lowercase()
}

/// Validates metadata key syntax, value sizes, and total metadata limits.
pub fn validate_metadata(metadata: &Metadata) -> std::result::Result<(), crate::Status> {
    if metadata.len() > MAX_METADATA_ENTRIES {
        return Err(crate::Status::invalid_argument(format!(
            "metadata has {} entries, maximum is {MAX_METADATA_ENTRIES}",
            metadata.len()
        )));
    }

    let mut total_size = 0_usize;

    for (key, value) in metadata {
        validate_metadata_key(key)?;

        if value.len() > MAX_METADATA_VALUE_LEN {
            return Err(crate::Status::invalid_argument(format!(
                "metadata value {key:?} is {} bytes, maximum is {MAX_METADATA_VALUE_LEN}",
                value.len()
            )));
        }

        total_size = total_size
            .saturating_add(key.len())
            .saturating_add(value.len());
    }

    if total_size > MAX_METADATA_TOTAL_SIZE {
        return Err(crate::Status::invalid_argument(format!(
            "metadata is {total_size} bytes, maximum is {MAX_METADATA_TOTAL_SIZE}"
        )));
    }

    Ok(())
}

fn validate_metadata_key(key: &str) -> std::result::Result<(), crate::Status> {
    if key.is_empty() {
        return Err(crate::Status::invalid_argument("metadata key is empty"));
    }

    if key.len() > MAX_METADATA_KEY_LEN {
        return Err(crate::Status::invalid_argument(format!(
            "metadata key {key:?} is {} bytes, maximum is {MAX_METADATA_KEY_LEN}",
            key.len()
        )));
    }

    if key.starts_with(RESERVED_METADATA_PREFIX) {
        return Err(crate::Status::invalid_argument(format!(
            "metadata key {key:?} uses reserved prefix {RESERVED_METADATA_PREFIX:?}"
        )));
    }

    if !key.bytes().all(is_metadata_key_byte) {
        return Err(crate::Status::invalid_argument(format!(
            "metadata key {key:?} must use lowercase ASCII letters, digits, '.', '_' or '-'"
        )));
    }

    Ok(())
}

const fn is_metadata_key_byte(byte: u8) -> bool {
    matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-')
}

/// Splits a method path `/<service>/<method>` into its service and method.
///
/// Returns `None` unless the path is a leading slash, a non-empty service, a slash, and a
/// non-empty method with no further slash.
#[must_use]
pub fn split_method_path(path: &str) -> Option<(&str, &str)> {
    let (service, method) = path.strip_prefix('/')?.split_once('/')?;
    (!service.is_empty() && !method.is_empty() && !method.contains('/'))
        .then_some((service, method))
}

/// Validates the syntax of a method path; see [`split_method_path`].
pub fn validate_method_path(path: &str) -> std::result::Result<(), crate::Status> {
    if split_method_path(path).is_some() {
        Ok(())
    } else {
        Err(crate::Status::invalid_argument(format!(
            "method {path:?} is not of the form /<service>/<method>"
        )))
    }
}

/// The REQUEST frame payload: everything about a call except its messages.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RpcRequest {
    /// The method path `/package.Service/Method`; see [`split_method_path`].
    #[prost(string, tag = "1")]
    pub method: String,
    #[prost(map = "string, bytes", tag = "2")]
    pub metadata: Metadata,
    #[prost(enumeration = "RpcKind", tag = "3")]
    pub kind: i32,
    #[prost(uint64, tag = "4")]
    pub timeout_nanos: u64,
    /// The call's flow ID, or zero when the call has none. A client sets it only on a connection
    /// that carries datagrams or unidirectional streams, for a method with an unreliable or
    /// droppable streaming direction; other connections ignore it. See [`crate::Delivery`].
    /// The flow ties the call's datagrams and message streams to the call.
    #[prost(uint64, tag = "5")]
    pub datagram_flow: u64,
    /// The dictionaries the client accepts on the call's response messages; see
    /// [`crate::Compression`].
    #[prost(uint32, repeated, tag = "6")]
    pub accept_dictionaries: Vec<u32>,
    /// The dictionaries the client asks the server about, on calls until the connection has an
    /// answer.
    #[prost(message, repeated, tag = "7")]
    pub dictionary_query: Vec<DictionaryInfo>,
    /// Set by a client that implements stream compression, on calls to methods that allow it; see
    /// [`StreamCompression`] and [`crate::CompressStream`].
    #[prost(enumeration = "StreamCompression", tag = "8")]
    pub stream_compression: i32,
    /// The call's connection metadata: an offer of the channel's set, or a reference to the set
    /// the server confirmed on the connection; see [`ConnectionMetadata`].
    #[prost(message, optional, tag = "9")]
    pub connection_metadata: Option<ConnectionMetadata>,
    /// How the client ranks the call against its other calls on the connection, or `None` for
    /// the default; see [`RpcRequest::priority`] and [`crate::Priority`].
    #[prost(message, optional, tag = "10")]
    pub priority: Option<RpcPriority>,
    /// The client takes part in message streams on the call's flow: it accepts the server's
    /// response message streams.
    #[prost(bool, tag = "11")]
    pub message_streams: bool,
    /// Set by a client that implements field compression, on calls to methods that allow stream
    /// compression: it decodes `FIELD_MESSAGE` frames on the response stream, and
    /// `ZSTD_FIELD_MESSAGE` frames when it also offers [`StreamCompression`], and would send them
    /// once answered.
    #[prost(bool, tag = "12")]
    pub field_compression: bool,
}

/// A request's priority as it travels, with the meaning of RFC 9218's urgency and incremental
/// parameters; [`crate::Priority`] is the normalized value runtimes work with.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct RpcPriority {
    /// From 0, most urgent, to 7, least urgent; `None` means 3, and values above 7 count as 7.
    #[prost(uint32, optional, tag = "1")]
    pub urgency: Option<u32>,
    #[prost(bool, tag = "2")]
    pub incremental: bool,
}

/// A request's connection metadata; see `ChannelConfig::with_connection_metadata`.
///
/// With `metadata`, it offers the connection's set `id`, carried whole; without, it refers to the
/// set `id` the server confirmed on the connection.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct ConnectionMetadata {
    #[prost(uint32, tag = "1")]
    pub id: u32,
    #[prost(map = "string, bytes", tag = "2")]
    pub metadata: Metadata,
}

/// A compression dictionary in the negotiation fields: its `Dictionary_ID` and its fingerprint,
/// the first 8 bytes of its SHA-256 digest.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct DictionaryInfo {
    #[prost(uint32, tag = "1")]
    pub id: u32,
    #[prost(bytes = "vec", tag = "2")]
    pub fingerprint: Vec<u8>,
}

/// Whether a client takes part in stream compression on a call, the `stream_compression` of its
/// REQUEST. Stream compression always uses a 64 KiB window.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, prost::Enumeration)]
#[repr(i32)]
pub enum StreamCompression {
    /// The client neither decodes nor sends stream-compressed messages.
    None = 0,
    /// The client decodes stream-compressed responses, and stream-compresses its requests once
    /// the server's ANSWER enables them.
    Enabled = 1,
    /// As `Enabled`, and the client stream-compresses its requests without waiting for the
    /// answer: the server accepts or refuses the call at dispatch.
    Optimistic = 2,
}

impl RpcRequest {
    /// Creates a unary RPC request for the method path `/package.Service/Method`.
    #[must_use]
    pub fn new(method: impl Into<String>) -> Self {
        Self {
            method: method.into(),
            metadata: Metadata::new(),
            kind: i32::from(RpcKind::Unary),
            timeout_nanos: 0,
            datagram_flow: 0,
            accept_dictionaries: Vec::new(),
            dictionary_query: Vec::new(),
            stream_compression: i32::from(StreamCompression::None),
            connection_metadata: None,
            priority: None,
            message_streams: false,
            field_compression: false,
        }
    }

    /// The priority the request carries, normalized, or `None` for a request without one.
    #[must_use]
    pub fn priority(&self) -> Option<crate::Priority> {
        self.priority.map(crate::Priority::from)
    }

    /// Validates the method path, the RPC kind and the stream compression value.
    pub fn validate_protocol(&self) -> std::result::Result<(), crate::Status> {
        validate_method_path(&self.method)?;

        if RpcKind::try_from(self.kind).is_err() {
            return Err(crate::Status::invalid_argument(format!(
                "unsupported TrevRPC RPC kind {}",
                self.kind
            )));
        }

        if StreamCompression::try_from(self.stream_compression).is_err() {
            return Err(crate::Status::invalid_argument(format!(
                "unsupported TrevRPC stream compression {}",
                self.stream_compression
            )));
        }

        Ok(())
    }

    /// Returns the decoded RPC kind, defaulting to unary for invalid values.
    #[must_use]
    pub fn rpc_kind(&self) -> RpcKind {
        RpcKind::try_from(self.kind).unwrap_or(RpcKind::Unary)
    }

    /// Sets the RPC kind encoded in the request.
    #[must_use]
    pub fn with_kind(mut self, kind: RpcKind) -> Self {
        self.kind = i32::from(kind);
        self
    }

    /// Sets the timeout advertised by the request in nanoseconds.
    #[must_use]
    pub const fn with_timeout_nanos(mut self, timeout_nanos: u64) -> Self {
        self.timeout_nanos = timeout_nanos;
        self
    }

    /// Sets the priority of the request, or `None` for the default; see [`crate::Priority`].
    #[must_use]
    pub fn with_priority(mut self, priority: Option<crate::Priority>) -> Self {
        self.priority = priority.map(RpcPriority::from);
        self
    }

    /// Sets the datagram flow ID of the request; zero means the call has no flow.
    #[must_use]
    pub const fn with_datagram_flow(mut self, datagram_flow: u64) -> Self {
        self.datagram_flow = datagram_flow;
        self
    }

    /// Sets whether the client takes part in message streams on the call's flow.
    #[must_use]
    pub const fn with_message_streams(mut self, message_streams: bool) -> Self {
        self.message_streams = message_streams;
        self
    }

    /// Replaces the request metadata.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }
}

impl RpcKind {
    /// Returns whether a request of this kind carries exactly one MESSAGE frame, so the server
    /// reads it before dispatching the handler.
    #[must_use]
    pub const fn has_single_request_message(self) -> bool {
        matches!(self, Self::Unary | Self::ServerStreaming)
    }

    /// Returns whether the client streams request messages: client-streaming and bidirectional
    /// calls.
    #[must_use]
    pub const fn streams_requests(self) -> bool {
        matches!(self, Self::ClientStreaming | Self::BidirectionalStreaming)
    }

    /// Returns whether the server streams response messages: server-streaming and bidirectional
    /// calls.
    #[must_use]
    pub const fn streams_responses(self) -> bool {
        matches!(self, Self::ServerStreaming | Self::BidirectionalStreaming)
    }
}

/// The HEADERS frame payload: response header metadata.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RpcHeaders {
    #[prost(map = "string, bytes", tag = "1")]
    pub metadata: Metadata,
}

/// The ANSWER frame payload: the server's answer to the negotiation fields of the REQUEST,
/// sent at most once, before anything else on the response stream. A field it leaves out means
/// no, or none.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RpcAnswer {
    /// The server's answer to the request's `dictionary_query`.
    #[prost(message, repeated, tag = "1")]
    pub dictionaries: Vec<DictionaryInfo>,
    /// The server decodes the call's stream-compressed requests.
    #[prost(bool, tag = "2")]
    pub stream_compression: bool,
    /// The connection metadata set the request offered and the server stored for the
    /// connection, or zero.
    #[prost(uint32, tag = "3")]
    pub connection_metadata: u32,
    /// The server takes part in message streams on the call's flow: the client may send request
    /// message streams. Sent by a server that implements them, when the method's requests stream.
    #[prost(bool, tag = "4")]
    pub message_streams: bool,
    /// The server decodes the call's field-compressed requests: `FIELD_MESSAGE` frames, and
    /// `ZSTD_FIELD_MESSAGE` frames when it also answers `stream_compression`.
    #[prost(bool, tag = "5")]
    pub field_compression: bool,
}

/// The STATUS frame payload: the terminal status and trailing metadata.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RpcStatus {
    #[prost(uint32, tag = "1")]
    pub code: u32,
    #[prost(string, tag = "2")]
    pub message: String,
    #[prost(map = "string, bytes", tag = "3")]
    pub metadata: Metadata,
    /// The server refused an optimistic call before any application code ran, so the client may
    /// replay it without stream compression. Meaningless on any other STATUS.
    #[prost(bool, tag = "4")]
    pub refused_stream_compression: bool,
    /// The status details.
    #[prost(message, repeated, tag = "5")]
    pub details: Vec<crate::status::Detail>,
}

/// Bounds the bytes of a STATUS payload other than its message when it has no metadata or
/// details: the code, the refusal flag, and the message's tag and length.
const STATUS_OVERHEAD: usize = 16;

impl RpcStatus {
    /// Returns the status as it is if its payload fits `max_frame_size`. A larger one, such as a
    /// status whose details list many violations, loses its details, and if it still does not
    /// fit, its trailing metadata and the end of its message, so a call always ends with its
    /// code.
    #[must_use]
    pub(crate) fn fit_frame(mut self, max_frame_size: usize) -> Self {
        if prost::Message::encoded_len(&self) <= max_frame_size {
            return self;
        }
        self.details.clear();
        if prost::Message::encoded_len(&self) <= max_frame_size {
            return self;
        }
        self.metadata.clear();
        let end = self
            .message
            .floor_char_boundary(max_frame_size.saturating_sub(STATUS_OVERHEAD));
        self.message.truncate(end);
        self
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};
    use std::fmt::Debug;

    use prost::Message;

    use bytes::Bytes;

    use crate::compression::Accept;
    use crate::datagram::Expected;
    use crate::framed::{
        Counts, RequestFrame, ResponseReading, next_known_header, read_payload, read_request,
        read_request_end, read_request_frame, read_response_frame,
    };
    use crate::framing::{
        DEFAULT_MAX_FRAME_SIZE, ResponseFrame, decode_datagram_count, decode_payload,
        decode_priority_update, decode_stream_count, encode_frame, encode_protobuf_frame,
        frame_type, put_datagram_count_frame, put_priority_update_frame, put_stream_count_frame,
    };
    use crate::test_io::Script;
    use crate::{Code, Detail, Metadata, Status};

    use super::{
        ConnectionMetadata, MAX_METADATA_ENTRIES, MAX_METADATA_TOTAL_SIZE, MAX_METADATA_VALUE_LEN,
        RpcAnswer, RpcHeaders, RpcKind, RpcPriority, RpcRequest, RpcStatus, normalize_metadata_key,
        split_method_path, validate_metadata,
    };

    #[test]
    fn validates_well_formed_metadata() {
        let mut metadata = Metadata::new();
        metadata.insert("authorization".to_owned(), b"Bearer token".to_vec());

        assert_eq!(validate_metadata(&metadata), Ok(()));
    }

    #[test]
    fn normalizes_metadata_keys_to_lowercase_ascii() {
        assert_eq!(normalize_metadata_key("Authorization"), "authorization");
    }

    #[test]
    fn rejects_invalid_metadata_keys() {
        for key in ["", "Authorization", "trevrpc-timeout", "bad key"] {
            let mut metadata = Metadata::new();
            metadata.insert(key.to_owned(), Vec::new());

            let status = validate_metadata(&metadata).expect_err("metadata should be invalid");

            assert_eq!(status.code(), Code::InvalidArgument);
        }
    }

    #[test]
    fn rejects_metadata_limit_violations() {
        let mut too_many_entries = Metadata::new();
        for index in 0..=MAX_METADATA_ENTRIES {
            too_many_entries.insert(format!("key-{index}"), Vec::new());
        }
        assert!(validate_metadata(&too_many_entries).is_err());

        let mut value_too_large = Metadata::new();
        value_too_large.insert("key".to_owned(), vec![0; MAX_METADATA_VALUE_LEN + 1]);
        assert!(validate_metadata(&value_too_large).is_err());

        let mut total_too_large = Metadata::new();
        total_too_large.insert("key".to_owned(), vec![0; MAX_METADATA_TOTAL_SIZE + 1]);
        assert!(validate_metadata(&total_too_large).is_err());
    }

    #[test]
    fn metadata_boundary_cases_are_stable() {
        let mut max_entries = Metadata::new();
        for index in 0..MAX_METADATA_ENTRIES {
            max_entries.insert(format!("key-{index}"), Vec::new());
        }
        assert_eq!(validate_metadata(&max_entries), Ok(()));

        let mut max_key = Metadata::new();
        max_key.insert("a".repeat(super::MAX_METADATA_KEY_LEN), Vec::new());
        assert_eq!(validate_metadata(&max_key), Ok(()));

        let mut max_value = Metadata::new();
        max_value.insert("key".to_owned(), vec![0; MAX_METADATA_VALUE_LEN]);
        assert_eq!(validate_metadata(&max_value), Ok(()));

        let mut exact_total = Metadata::new();
        for key in ["a", "b", "c", "d", "e", "f", "g", "h"] {
            exact_total.insert(key.to_owned(), vec![0; 8191]);
        }
        assert_eq!(validate_metadata(&exact_total), Ok(()));

        exact_total.insert("i".to_owned(), Vec::new());
        let status = validate_metadata(&exact_total).expect_err("total metadata size should fail");
        assert_eq!(status.code(), Code::InvalidArgument);
    }

    #[test]
    fn request_defaults_to_unary_kind() {
        let request = RpcRequest::new("/service/method");

        assert_eq!(request.rpc_kind(), RpcKind::Unary);
    }

    #[test]
    fn single_request_message_kinds_are_unary_and_server_streaming() {
        assert!(RpcKind::Unary.has_single_request_message());
        assert!(RpcKind::ServerStreaming.has_single_request_message());
        assert!(!RpcKind::ClientStreaming.has_single_request_message());
        assert!(!RpcKind::BidirectionalStreaming.has_single_request_message());
    }

    #[test]
    fn splits_well_formed_method_paths() {
        assert_eq!(split_method_path("/svc/m"), Some(("svc", "m")));
        assert_eq!(
            split_method_path("/example.greeter.Greeter/SayHello"),
            Some(("example.greeter.Greeter", "SayHello"))
        );
    }

    #[test]
    fn rejects_malformed_method_paths() {
        for path in [
            "", "/", "//", "svc/m", "/svc", "/svc/", "//m", "/svc/m/", "/svc/m/x", "svc.m",
            "/svc//m",
        ] {
            assert_eq!(split_method_path(path), None, "{path:?}");

            let status = RpcRequest::new(path)
                .validate_protocol()
                .expect_err("malformed method path should be rejected");
            assert_eq!(status.code(), Code::InvalidArgument, "{path:?}");
        }
    }

    #[test]
    fn rejects_unknown_rpc_kinds() {
        let mut request = RpcRequest::new("/service/method");
        request.kind = 99;

        let status = request
            .validate_protocol()
            .expect_err("unknown RPC kind should be rejected");

        assert_eq!(status.code(), Code::InvalidArgument);
    }

    #[test]
    fn rejects_unknown_stream_compression_values() {
        let mut request = RpcRequest::new("/service/method");
        request.stream_compression = 3;

        let status = request
            .validate_protocol()
            .expect_err("unknown stream compression should be rejected");

        assert_eq!(status.code(), Code::InvalidArgument);
    }

    #[test]
    fn a_status_too_large_for_a_frame_keeps_its_code() {
        let small = vec![b'x'; 64];
        let fits = RpcStatus::from(
            Status::invalid_argument("bad").with_details([Detail::new("x.Y", small.clone())]),
        );
        assert_eq!(fits.clone().fit_frame(1024), fits);

        let detailed = RpcStatus::from(
            Status::invalid_argument("bad")
                .with_metadata(metadata("x-t", &small))
                .with_details([Detail::new("x.Y", vec![1; 4096])]),
        )
        .fit_frame(1024);
        assert_eq!(
            (
                detailed.message.as_str(),
                detailed.details.len(),
                detailed.metadata.len()
            ),
            ("bad", 0, 1)
        );

        let long = RpcStatus::from(
            Status::invalid_argument("é".repeat(2048)).with_metadata(metadata("x-t", &small)),
        )
        .fit_frame(1024);
        assert!(long.metadata.is_empty());
        assert_eq!(
            long.message,
            "é".repeat((1024 - super::STATUS_OVERHEAD) / 2)
        );
        assert!(prost::Message::encoded_len(&long) <= 1024);
        assert_eq!(long.code, Code::InvalidArgument.as_u32());
    }

    #[test]
    fn rpc_status_round_trips_through_status() {
        let mut metadata = Metadata::new();
        metadata.insert("x-t".to_owned(), b"2".to_vec());
        let status = Status::new(Code::FailedPrecondition, "stop")
            .with_metadata(metadata)
            .with_details([Detail::new("x.Y", [0x08, 0x01])]);

        let wire = RpcStatus::from(status.clone());
        assert_eq!(wire.code, 9);
        assert_eq!(Status::from(wire), status);
        assert_eq!(
            status.find_detail("x.Y").map(Detail::value),
            Some([0x08, 0x01].as_slice())
        );
        assert_eq!(status.find_detail("x.Z"), None);
        assert_eq!(
            Status::from(RpcStatus {
                code: 9999,
                ..RpcStatus::default()
            })
            .code(),
            Code::Unknown
        );
    }

    /// The parsed fixture: hex values by name, and the `.frames` entries as written.
    struct Vectors {
        bytes: HashMap<String, Vec<u8>>,
        frames: HashMap<String, String>,
    }

    impl Vectors {
        fn load() -> Self {
            let mut vectors = Self {
                bytes: HashMap::new(),
                frames: HashMap::new(),
            };
            for (index, line) in include_str!("../../testdata/wire-golden-vectors.txt")
                .lines()
                .enumerate()
            {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }

                // An empty value has no trailing space, so split on the first `=` and trim.
                let (name, value) = line.split_once('=').unwrap_or_else(|| {
                    panic!(
                        "invalid wire golden vector line {}",
                        index.saturating_add(1)
                    )
                });
                let (name, value) = (name.trim(), value.trim());
                // The datagram entries are not frames, and neither are the message streams;
                // `datagram::tests` and `message_stream::tests` check them.
                if name.starts_with("datagram.") || name.starts_with("message_stream.") {
                    continue;
                }
                if name.ends_with(".frames") {
                    vectors.frames.insert(name.to_owned(), value.to_owned());
                } else {
                    vectors.bytes.insert(name.to_owned(), decode_hex(value));
                }
            }
            vectors
        }

        fn get(&self, name: &str) -> &[u8] {
            self.bytes.get(name).map_or_else(
                || panic!("missing wire golden vector {name:?}"),
                Vec::as_slice,
            )
        }

        /// Names that have a `.frame` entry.
        fn frame_names(&self) -> BTreeSet<String> {
            self.bytes
                .keys()
                .filter_map(|name| name.strip_suffix(".frame"))
                .map(str::to_owned)
                .collect()
        }

        /// Names that have a `.stream` entry.
        fn stream_names(&self) -> BTreeSet<String> {
            self.bytes
                .keys()
                .filter_map(|name| name.strip_suffix(".stream"))
                .map(str::to_owned)
                .collect()
        }
    }

    fn decode_hex(hex: &str) -> Vec<u8> {
        assert_eq!(hex.len() % 2, 0, "invalid hex length for {hex:?}");

        let (pairs, _) = hex.as_bytes().as_chunks::<2>();
        pairs
            .iter()
            .map(|pair| {
                std::str::from_utf8(pair)
                    .ok()
                    .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                    .unwrap_or_else(|| panic!("invalid hex byte in {hex:?}"))
            })
            .collect()
    }

    /// Reads every known frame of `wire` with the real frame reader, in reads of `read_size`.
    async fn read_known_frames(wire: &[u8], read_size: usize) -> Vec<(u64, Vec<u8>)> {
        let mut recv = Script::with_read_size(wire.to_vec(), read_size);
        let mut frames = Vec::new();
        while let Some(header) =
            next_known_header(&mut recv, DEFAULT_MAX_FRAME_SIZE, &mut |_| Ok(()))
                .await
                .expect("stream should parse")
        {
            let payload = read_payload(&mut recv, header.payload_len)
                .await
                .expect("payload should read");
            frames.push((header.frame_type, payload.to_vec()));
        }
        frames
    }

    /// Checks one protobuf frame: the documented logical value encodes to the fixture's payload
    /// and frame bytes, the payload decodes back to the value, and the real frame reader reads
    /// the frame back.
    async fn check_protobuf_frame<M>(
        vectors: &Vectors,
        checked: &mut BTreeSet<String>,
        name: &str,
        frame_type: u64,
        logical: &M,
    ) where
        M: Message + Default + PartialEq + Debug + 'static,
    {
        let payload = logical.encode_to_vec();
        let frame = encode_protobuf_frame(frame_type, logical, DEFAULT_MAX_FRAME_SIZE)
            .expect("frame should encode");

        assert_eq!(payload, vectors.get(&format!("{name}.payload")), "{name}");
        assert_eq!(frame, vectors.get(&format!("{name}.frame")), "{name}");
        assert_eq!(
            &decode_payload::<M>(&payload).expect("payload should decode"),
            logical,
            "{name}"
        );
        assert_eq!(
            read_known_frames(&frame, 2).await,
            [(frame_type, payload)],
            "{name}"
        );
        checked.insert(name.to_owned());
    }

    async fn check_raw_frame(
        vectors: &Vectors,
        checked: &mut BTreeSet<String>,
        name: &str,
        frame_type: u64,
        payload: &[u8],
    ) {
        let frame =
            encode_frame(frame_type, payload, DEFAULT_MAX_FRAME_SIZE).expect("frame should encode");

        assert_eq!(payload, vectors.get(&format!("{name}.payload")), "{name}");
        assert_eq!(frame, vectors.get(&format!("{name}.frame")), "{name}");
        // Grease frames are skipped, so only defined types come back from the reader.
        let expected: Vec<_> = if crate::framing::is_known_frame_type(frame_type) {
            vec![(frame_type, payload.to_vec())]
        } else {
            Vec::new()
        };
        assert_eq!(read_known_frames(&frame, 2).await, expected, "{name}");
        checked.insert(name.to_owned());
    }

    /// Checks one `DATAGRAM_COUNT` or `STREAM_COUNT` frame, with the functions that write and
    /// read its type: the count encodes to the fixture's payload and frame bytes, the payload
    /// decodes back, and the real frame reader reads the frame back.
    async fn check_count_frame(
        vectors: &Vectors,
        checked: &mut BTreeSet<String>,
        name: &str,
        frame_type: u64,
        count: u64,
        put: impl Fn(&mut Vec<u8>, u64) -> crate::Result<()>,
        decode: impl Fn(&[u8]) -> Option<u64>,
    ) {
        let mut payload = Vec::new();
        crate::varint::push(&mut payload, count).expect("count should encode");
        let mut frame = Vec::new();
        put(&mut frame, count).expect("frame should encode");

        assert_eq!(payload, vectors.get(&format!("{name}.payload")), "{name}");
        assert_eq!(frame, vectors.get(&format!("{name}.frame")), "{name}");
        assert_eq!(decode(&payload), Some(count), "{name}");
        assert_eq!(
            read_known_frames(&frame, 2).await,
            [(frame_type, payload)],
            "{name}"
        );
        checked.insert(name.to_owned());
    }

    fn metadata(key: &str, value: &[u8]) -> Metadata {
        Metadata::from([(key.to_owned(), value.to_vec())])
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn wire_golden_vectors_stay_stable() {
        let vectors = Vectors::load();
        let mut checked = BTreeSet::new();
        let request = || RpcRequest::new("/svc/m");

        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.unary",
            frame_type::REQUEST,
            &request(),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.bidi_timeout",
            frame_type::REQUEST,
            &request()
                .with_kind(RpcKind::BidirectionalStreaming)
                .with_timeout_nanos(123_456),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.metadata",
            frame_type::REQUEST,
            &request().with_metadata(metadata("authorization", b"ok")),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.datagram_flow",
            frame_type::REQUEST,
            &request()
                .with_kind(RpcKind::BidirectionalStreaming)
                .with_datagram_flow(1),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.message_streams",
            frame_type::REQUEST,
            &request()
                .with_kind(RpcKind::ServerStreaming)
                .with_datagram_flow(1)
                .with_message_streams(true),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.connection_metadata_offer",
            frame_type::REQUEST,
            &RpcRequest {
                connection_metadata: Some(ConnectionMetadata {
                    id: 1,
                    metadata: metadata("authorization", b"ok"),
                }),
                ..request()
            },
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.connection_metadata_reference",
            frame_type::REQUEST,
            &RpcRequest {
                connection_metadata: Some(ConnectionMetadata {
                    id: 1,
                    metadata: Metadata::new(),
                }),
                ..request().with_metadata(metadata("x-a", b"1"))
            },
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.priority",
            frame_type::REQUEST,
            &RpcRequest {
                priority: Some(crate::Priority::new(6, true).into()),
                ..request().with_kind(RpcKind::ServerStreaming)
            },
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "request.priority_urgent",
            frame_type::REQUEST,
            &RpcRequest {
                priority: Some(crate::Priority::new(0, false).into()),
                ..request()
            },
        )
        .await;

        check_raw_frame(
            &vectors,
            &mut checked,
            "message.hi",
            frame_type::MESSAGE,
            b"hi",
        )
        .await;
        check_raw_frame(
            &vectors,
            &mut checked,
            "message.empty",
            frame_type::MESSAGE,
            b"",
        )
        .await;

        check_protobuf_frame(
            &vectors,
            &mut checked,
            "headers.metadata",
            frame_type::HEADERS,
            &RpcHeaders {
                metadata: metadata("x-a", b"1"),
            },
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "headers.empty",
            frame_type::HEADERS,
            &RpcHeaders::default(),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "answer.connection_metadata",
            frame_type::ANSWER,
            &RpcAnswer {
                connection_metadata: 1,
                ..RpcAnswer::default()
            },
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "answer.empty",
            frame_type::ANSWER,
            &RpcAnswer::default(),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "answer.message_streams",
            frame_type::ANSWER,
            &RpcAnswer {
                message_streams: true,
                ..RpcAnswer::default()
            },
        )
        .await;

        check_protobuf_frame(
            &vectors,
            &mut checked,
            "status.ok",
            frame_type::STATUS,
            &RpcStatus::from(Status::ok()),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "status.unavailable",
            frame_type::STATUS,
            &RpcStatus::from(Status::unavailable("down")),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "status.metadata",
            frame_type::STATUS,
            &RpcStatus::from(
                Status::new(Code::FailedPrecondition, "stop").with_metadata(metadata("x-t", b"2")),
            ),
        )
        .await;
        check_protobuf_frame(
            &vectors,
            &mut checked,
            "status.details",
            frame_type::STATUS,
            &RpcStatus::from(
                Status::invalid_argument("bad").with_details([Detail::new("x.Y", [0x08, 0x01])]),
            ),
        )
        .await;

        for (name, count) in [("datagram_count.one", 1), ("datagram_count.large", 300)] {
            check_count_frame(
                &vectors,
                &mut checked,
                name,
                frame_type::DATAGRAM_COUNT,
                count,
                put_datagram_count_frame,
                decode_datagram_count,
            )
            .await;
        }
        for (name, count) in [("stream_count.one", 1), ("stream_count.large", 300)] {
            check_count_frame(
                &vectors,
                &mut checked,
                name,
                frame_type::STREAM_COUNT,
                count,
                put_stream_count_frame,
                decode_stream_count,
            )
            .await;
        }

        for (name, priority) in [
            ("priority_update.background", crate::Priority::new(6, true)),
            ("priority_update.urgent", crate::Priority::new(0, false)),
        ] {
            check_protobuf_frame(
                &vectors,
                &mut checked,
                name,
                frame_type::PRIORITY_UPDATE,
                &RpcPriority::from(priority),
            )
            .await;
            let mut frame = Vec::new();
            put_priority_update_frame(&mut frame, priority).expect("frame should encode");
            assert_eq!(frame, vectors.get(&format!("{name}.frame")), "{name}");
            assert_eq!(
                decode_priority_update(vectors.get(&format!("{name}.payload")))
                    .expect("payload should decode"),
                priority,
                "{name}"
            );
        }

        check_raw_frame(
            &vectors,
            &mut checked,
            "grease.two_byte_type",
            0x40,
            &[0, 1, 2],
        )
        .await;

        assert_eq!(
            checked,
            vectors.frame_names(),
            "every .frame vector needs a logical value check"
        );
    }

    #[tokio::test]
    async fn the_request_reader_accepts_the_golden_datagram_count_stream() {
        let vectors = Vectors::load();
        let wire = vectors.get("stream.datagram_count_request.stream");

        for read_size in [1, 3, 4096] {
            let mut recv = Script::with_read_size(wire.to_vec(), read_size);
            let request = read_request(&mut recv, DEFAULT_MAX_FRAME_SIZE, |_| Ok(()))
                .await
                .expect("REQUEST should read");
            assert_eq!(request.datagram_flow, 1);
            let mut next = async || {
                read_request_frame(
                    &mut recv,
                    DEFAULT_MAX_FRAME_SIZE,
                    &Accept::None,
                    None,
                    |_| Ok(()),
                    |_| {},
                )
                .await
                .expect("frame should read")
            };
            assert_eq!(
                next().await,
                RequestFrame::Message(Bytes::from_static(b"hi"))
            );
            // The count comes with the end of the stream.
            assert_eq!(
                next().await,
                RequestFrame::End(Counts {
                    datagrams: Some(2),
                    streams: None
                })
            );
        }

        // A reader that expects no more messages takes the same stream to its end.
        let mut recv = Script::new(wire.to_vec());
        read_request(&mut recv, DEFAULT_MAX_FRAME_SIZE, |_| Ok(()))
            .await
            .expect("REQUEST should read");
        read_request_frame(
            &mut recv,
            DEFAULT_MAX_FRAME_SIZE,
            &Accept::None,
            None,
            |_| Ok(()),
            |_| {},
        )
        .await
        .expect("message should read");
        read_request_end(
            &mut recv,
            DEFAULT_MAX_FRAME_SIZE,
            |_| Ok(()),
            |_| {},
            "unexpected",
        )
        .await
        .expect("the count and the end should read");
    }

    #[tokio::test]
    async fn the_response_reader_accepts_the_golden_datagram_count_stream() {
        let vectors = Vectors::load();
        let wire = vectors.get("stream.datagram_count_response.stream");

        for read_size in [1, 3, 4096] {
            let announced = Expected::default().announced();
            let mut reading = ResponseReading {
                datagrams: announced.clone(),
                ..ResponseReading::default()
            };
            let mut recv = Script::with_read_size(wire.to_vec(), read_size);
            let mut frames = Vec::new();
            while let Some(frame) =
                read_response_frame(&mut recv, DEFAULT_MAX_FRAME_SIZE, &mut reading)
                    .await
                    .expect("frame should read")
            {
                frames.push(frame);
            }
            // The count, a non-minimal 3, is recorded and not a frame of the response.
            assert_eq!(
                frames,
                [
                    ResponseFrame::Headers(Metadata::new()),
                    ResponseFrame::Status(Status::ok())
                ]
            );
            assert_eq!(announced.get(), Some(3));
        }
    }

    #[tokio::test]
    async fn the_request_reader_accepts_the_golden_stream_count_stream() {
        let vectors = Vectors::load();
        let wire = vectors.get("stream.stream_count_request.stream");

        for read_size in [1, 3, 4096] {
            let mut recv = Script::with_read_size(wire.to_vec(), read_size);
            let request = read_request(&mut recv, DEFAULT_MAX_FRAME_SIZE, |_| Ok(()))
                .await
                .expect("REQUEST should read");
            assert_eq!(request.datagram_flow, 1);
            assert!(request.message_streams);
            let mut next = async || {
                read_request_frame(
                    &mut recv,
                    DEFAULT_MAX_FRAME_SIZE,
                    &Accept::None,
                    None,
                    |_| Ok(()),
                    |_| {},
                )
                .await
                .expect("frame should read")
            };
            assert_eq!(
                next().await,
                RequestFrame::Message(Bytes::from_static(b"hi"))
            );
            // The counts come with the end of the stream.
            assert_eq!(
                next().await,
                RequestFrame::End(Counts {
                    datagrams: Some(2),
                    streams: Some(1)
                })
            );
        }

        // A reader that expects no more messages takes the same stream to its end.
        let mut recv = Script::new(wire.to_vec());
        read_request(&mut recv, DEFAULT_MAX_FRAME_SIZE, |_| Ok(()))
            .await
            .expect("REQUEST should read");
        read_request_frame(
            &mut recv,
            DEFAULT_MAX_FRAME_SIZE,
            &Accept::None,
            None,
            |_| Ok(()),
            |_| {},
        )
        .await
        .expect("message should read");
        read_request_end(
            &mut recv,
            DEFAULT_MAX_FRAME_SIZE,
            |_| Ok(()),
            |_| {},
            "unexpected",
        )
        .await
        .expect("the counts and the end should read");
    }

    #[tokio::test]
    async fn the_response_reader_accepts_the_golden_stream_count_stream() {
        let vectors = Vectors::load();
        let wire = vectors.get("stream.stream_count_response.stream");

        for read_size in [1, 3, 4096] {
            let expected = Expected::new(true);
            let announced = expected.announced();
            let mut reading = ResponseReading {
                datagrams: announced.clone(),
                streams: expected.announced_streams(),
                ..ResponseReading::default()
            };
            let mut recv = Script::with_read_size(wire.to_vec(), read_size);
            let mut frames = Vec::new();
            while let Some(frame) =
                read_response_frame(&mut recv, DEFAULT_MAX_FRAME_SIZE, &mut reading)
                    .await
                    .expect("frame should read")
            {
                frames.push(frame);
            }
            // The ANSWER and the count, a non-minimal 3, are no frames of the response, and the
            // response announced no datagrams but three message streams.
            assert_eq!(expected.announced_streams().get(), Some(3));
            assert_eq!(
                frames,
                [
                    ResponseFrame::Headers(Metadata::new()),
                    ResponseFrame::Status(Status::ok())
                ]
            );
            assert_eq!(announced.get(), None);
        }
    }

    /// The request reader of a server takes the `PRIORITY_UPDATE` frames of the golden request
    /// streams in, handing their priorities on, and yields only the messages.
    #[tokio::test]
    async fn the_request_reader_takes_the_golden_priority_updates_in() {
        let vectors = Vectors::load();
        let background = crate::Priority::new(6, true);
        let urgent = crate::Priority::new(0, false);
        for (name, expected) in [
            (
                "stream.priority_update_server_stream.stream",
                vec![Ok(Bytes::from_static(b"hi")), Err(background), Err(urgent)],
            ),
            (
                "stream.priority_update_bidi.stream",
                vec![
                    Err(urgent),
                    Ok(Bytes::from_static(b"hi")),
                    Err(background),
                    Ok(Bytes::new()),
                ],
            ),
        ] {
            for read_size in [1, 3, 4096] {
                let mut recv = Script::with_read_size(vectors.get(name).to_vec(), read_size);
                read_request(&mut recv, DEFAULT_MAX_FRAME_SIZE, |_| Ok(()))
                    .await
                    .expect("REQUEST should read");
                // Messages as Ok and priorities as Err, in the order they were read.
                let mut seen = Vec::new();
                loop {
                    let mut updates = Vec::new();
                    let frame = read_request_frame(
                        &mut recv,
                        DEFAULT_MAX_FRAME_SIZE,
                        &Accept::None,
                        None,
                        |_| Ok(()),
                        |priority| updates.push(priority),
                    )
                    .await
                    .expect("frame should read");
                    seen.extend(updates.into_iter().map(Err));
                    match frame {
                        RequestFrame::Message(body) => seen.push(Ok(body)),
                        RequestFrame::End(_) => break,
                    }
                }
                assert_eq!(seen, expected, "{name} with reads of {read_size}");
            }
        }

        // A reader that expects no more messages takes the updates on its way to the end.
        let mut recv = Script::new(
            vectors
                .get("stream.priority_update_server_stream.stream")
                .to_vec(),
        );
        read_request(&mut recv, DEFAULT_MAX_FRAME_SIZE, |_| Ok(()))
            .await
            .expect("REQUEST should read");
        read_request_frame(
            &mut recv,
            DEFAULT_MAX_FRAME_SIZE,
            &Accept::None,
            None,
            |_| Ok(()),
            |_| panic!("no update comes before the message"),
        )
        .await
        .expect("message should read");
        let mut updates = Vec::new();
        read_request_end(
            &mut recv,
            DEFAULT_MAX_FRAME_SIZE,
            |_| Ok(()),
            |priority| updates.push(priority),
            "unexpected",
        )
        .await
        .expect("the updates and the end should read");
        assert_eq!(updates, [background, urgent]);
    }

    #[tokio::test]
    async fn wire_golden_streams_parse_to_the_documented_frames() {
        let vectors = Vectors::load();
        let names = vectors.stream_names();
        assert!(!names.is_empty());
        let frame_entries: BTreeSet<_> = vectors
            .frames
            .keys()
            .filter_map(|name| name.strip_suffix(".frames"))
            .map(str::to_owned)
            .collect();
        assert_eq!(names, frame_entries, "every .stream needs a .frames");

        for name in names {
            let expected: Vec<(u64, Vec<u8>)> = vectors
                .frames
                .get(&format!("{name}.frames"))
                .map(|frames| {
                    frames
                        .split(',')
                        .filter(|frame| !frame.is_empty())
                        .map(|frame| {
                            let (frame_type, payload) = frame
                                .split_once(':')
                                .unwrap_or_else(|| panic!("invalid frames entry {frame:?}"));
                            (
                                frame_type.parse().expect("frame type should be decimal"),
                                decode_hex(payload),
                            )
                        })
                        .collect()
                })
                .expect("frames entry was checked");
            let wire = vectors.get(&format!("{name}.stream"));

            // The same frames come back however the transport slices the bytes.
            for read_size in [1, 2, 3, 7, 4096] {
                assert_eq!(
                    read_known_frames(wire, read_size).await,
                    expected,
                    "{name} with reads of {read_size}"
                );
            }
        }
    }

    #[tokio::test]
    async fn payloads_in_the_golden_streams_decode_as_their_frame_types() {
        let vectors = Vectors::load();
        let wire = vectors.get("stream.server_stream.stream");
        let frames = read_known_frames(wire, 4096).await;

        let types: Vec<u64> = frames.iter().map(|(frame_type, _)| *frame_type).collect();
        assert_eq!(
            types,
            [
                frame_type::HEADERS,
                frame_type::MESSAGE,
                frame_type::MESSAGE,
                frame_type::STATUS
            ]
        );
        let headers = decode_payload::<RpcHeaders>(&frames[0].1).expect("headers should decode");
        assert_eq!(headers.metadata, metadata("x-a", b"1"));
        assert_eq!(frames[1].1, b"hi");
        assert_eq!(frames[2].1, []);
        let status = Status::from(decode_payload::<RpcStatus>(&frames[3].1).expect("status"));
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), "stop");
        assert_eq!(status.metadata(), &metadata("x-t", b"2"));
    }
}
