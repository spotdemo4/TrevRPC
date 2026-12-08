//! What the service generators read from a schema beyond its plain descriptors: the
//! `(trevrpc.method)` option of each method, and which message types hold a field marked
//! `debug_redact`, which `prost-types` drops or doesn't know.

// Each generator that reads the marks uses its own part of them.
#![cfg_attr(
    not(all(
        feature = "erlang",
        feature = "go",
        feature = "kotlin",
        feature = "py",
        feature = "swift"
    )),
    allow(
        dead_code,
        reason = "a build without some of the generators leaves their part unused"
    )
)]

use std::collections::{HashMap, HashSet};

use prost::Message;

/// `trevrpc.Delivery` values; `DELIVERY_UNSPECIFIED` is 0.
const DELIVERY_DROPPABLE: i32 = 1;
const DELIVERY_UNRELIABLE: i32 = 2;

/// The urgency of a `trevrpc.Priority` without one.
const DEFAULT_URGENCY: u32 = 3;
/// The least urgent urgency.
pub const MAX_URGENCY: u32 = 7;

/// `trevrpc.Compression` values.
pub const COMPRESSION_UNSPECIFIED: i32 = 0;
pub const COMPRESSION_MESSAGE: i32 = 1;
pub const COMPRESSION_STREAM: i32 = 2;

/// The `trevrpc.Delivery` of one direction of a method. A value a generator doesn't know is
/// reliable, like `DELIVERY_UNSPECIFIED`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Delivery {
    #[default]
    Reliable,
    Droppable,
    Unreliable,
}

impl Delivery {
    const fn from_proto(value: i32) -> Self {
        match value {
            DELIVERY_DROPPABLE => Self::Droppable,
            DELIVERY_UNRELIABLE => Self::Unreliable,
            _ => Self::Reliable,
        }
    }
}

/// The `(trevrpc.method)` option of one method, the zero value when the method doesn't set it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MethodMarks {
    pub request_delivery: Delivery,
    pub response_delivery: Delivery,
    /// The `trevrpc.Compression` value, as the schema has it.
    pub compression: i32,
    /// The urgency and incremental of the method's priority, when it sets one; an absent urgency
    /// is 3.
    pub priority: Option<(u32, bool)>,
}

/// The marks of every method of a request, and the message types that hold a redacted field.
#[derive(Debug, Default)]
pub struct Marks {
    /// By the position of the file in the request, of the service in the file, and of the method
    /// in the service.
    methods: HashMap<(usize, usize, usize), MethodMarks>,
    /// Full names, without a leading dot, of the messages that hold a field marked
    /// `debug_redact`, directly or in a message they hold, however deep.
    redacted: HashSet<String>,
}

/// Why the marks of a request couldn't be read.
#[derive(Debug)]
pub enum MarksError {
    /// The request isn't a `CodeGeneratorRequest`.
    Request(prost::DecodeError),
    /// The options of one method or field are malformed: `what` they are, and `place`, the
    /// method's or field's full name.
    Options {
        place: String,
        what: &'static str,
        error: prost::DecodeError,
    },
}

impl std::fmt::Display for MarksError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Request(error) => write!(f, "{error}"),
            Self::Options { place, what, error } => write!(f, "{place}: malformed {what}: {error}"),
        }
    }
}

impl Marks {
    /// Reads the marks of an encoded `CodeGeneratorRequest`.
    ///
    /// # Errors
    ///
    /// A request that isn't a `CodeGeneratorRequest`, and a method's or field's options that are
    /// malformed, which `CodeGeneratorRequest` leaves undecoded or doesn't know: each method's and
    /// field's are decoded on their own, so that the error names the one.
    pub fn from_request(request: &[u8]) -> Result<Self, MarksError> {
        let request = mirror::Request::decode(request).map_err(MarksError::Request)?;
        let mut methods = HashMap::new();
        let mut messages = HashMap::new();
        for (file_index, file) in request.proto_file.iter().enumerate() {
            let package = file.package.as_deref().unwrap_or_default();
            index_messages(package, &file.message_type, &mut messages)?;
            for (service_index, service) in file.service.iter().enumerate() {
                for (method_index, method) in service.method.iter().enumerate() {
                    let Some(options) = method.options.as_deref() else {
                        continue;
                    };
                    let options = mirror::MethodOptions::decode(options).map_err(|error| {
                        MarksError::Options {
                            place: qualified(
                                &qualified(package, service.name.as_deref().unwrap_or_default()),
                                method.name.as_deref().unwrap_or_default(),
                            ),
                            what: "(trevrpc.method) option",
                            error,
                        }
                    })?;
                    let Some(options) = options.trevrpc else {
                        continue;
                    };
                    methods.insert(
                        (file_index, service_index, method_index),
                        MethodMarks {
                            request_delivery: Delivery::from_proto(options.request_delivery),
                            response_delivery: Delivery::from_proto(options.response_delivery),
                            compression: options.compression,
                            priority: options.priority.map(|priority| {
                                (
                                    priority.urgency.unwrap_or(DEFAULT_URGENCY),
                                    priority.incremental,
                                )
                            }),
                        },
                    );
                }
            }
        }
        Ok(Self {
            methods,
            redacted: holding_redacted(&messages),
        })
    }

    /// The marks of the method at `method` of the service at `service` of the file at `file`.
    pub fn method(&self, file: usize, service: usize, method: usize) -> MethodMarks {
        self.methods
            .get(&(file, service, method))
            .copied()
            .unwrap_or_default()
    }

    /// Whether the message `full_name` (with or without a leading dot) holds a field marked
    /// `debug_redact`, directly or in a message it holds.
    pub fn is_redacted(&self, full_name: &str) -> bool {
        self.redacted.contains(full_name.trim_start_matches('.'))
    }
}

/// One message type: whether one of its own fields is marked `debug_redact`, and the types of its
/// fields.
struct MessageFields {
    redacted: bool,
    field_types: Vec<String>,
}

/// Indexes `messages` of the scope `scope` (a package, or an enclosing message's full name) and
/// their nested messages, map entries included, by full name without a leading dot.
fn index_messages(
    scope: &str,
    messages: &[mirror::MessageType],
    index: &mut HashMap<String, MessageFields>,
) -> Result<(), MarksError> {
    for message in messages {
        let full_name = qualified(scope, message.name.as_deref().unwrap_or_default());
        index_messages(&full_name, &message.nested_type, index)?;
        let mut redacted = false;
        for field in &message.field {
            let Some(options) = field.options.as_deref() else {
                continue;
            };
            let options =
                mirror::FieldOptions::decode(options).map_err(|error| MarksError::Options {
                    place: qualified(&full_name, field.name.as_deref().unwrap_or_default()),
                    what: "field options",
                    error,
                })?;
            redacted |= options.debug_redact;
        }
        index.insert(
            full_name,
            MessageFields {
                redacted,
                field_types: message
                    .field
                    .iter()
                    .filter_map(|field| field.type_name.as_deref())
                    .map(|name| name.trim_start_matches('.').to_owned())
                    .collect(),
            },
        );
    }
    Ok(())
}

/// `name` in `scope`, a package or an enclosing declaration's full name.
fn qualified(scope: &str, name: &str) -> String {
    if scope.is_empty() {
        name.to_owned()
    } else {
        format!("{scope}.{name}")
    }
}

/// The messages with a redacted field, and those that reach one through message fields.
fn holding_redacted(messages: &HashMap<String, MessageFields>) -> HashSet<String> {
    let mut holding: HashSet<String> = messages
        .iter()
        .filter(|(_, fields)| fields.redacted)
        .map(|(name, _)| name.clone())
        .collect();
    loop {
        let more: Vec<&String> = messages
            .iter()
            .filter(|(name, fields)| {
                !holding.contains(*name)
                    && fields
                        .field_types
                        .iter()
                        .any(|field_type| holding.contains(field_type))
            })
            .map(|(name, _)| name)
            .collect();
        if more.is_empty() {
            return holding;
        }
        holding.extend(more.into_iter().cloned());
    }
}

/// A minimal mirror of `CodeGeneratorRequest` that keeps what `prost-types` drops: the path to the
/// `(trevrpc.method)` option, `CodeGeneratorRequest.proto_file` (15) -> `FileDescriptorProto`
/// (`service` 6) -> `ServiceDescriptorProto` (`method` 2) -> `MethodDescriptorProto` (`options`
/// 4) -> `MethodOptions` (extension 58247) -> `trevrpc.MethodOptions`, and the path to
/// `FieldOptions.debug_redact` (16), `FileDescriptorProto` (`package` 2, `message_type` 4) ->
/// `DescriptorProto` (`name` 1, `field` 2, `nested_type` 3) -> `FieldDescriptorProto`
/// (`name` 1, `type_name` 6, `options` 8), with the names of services (1) and methods (1) to name
/// one whose options are malformed.
mod mirror {
    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct Request {
        #[prost(message, repeated, tag = "15")]
        pub proto_file: Vec<File>,
    }

    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct File {
        #[prost(string, optional, tag = "2")]
        pub package: Option<String>,
        #[prost(message, repeated, tag = "4")]
        pub message_type: Vec<MessageType>,
        #[prost(message, repeated, tag = "6")]
        pub service: Vec<Service>,
    }

    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct MessageType {
        #[prost(string, optional, tag = "1")]
        pub name: Option<String>,
        #[prost(message, repeated, tag = "2")]
        pub field: Vec<Field>,
        #[prost(message, repeated, tag = "3")]
        pub nested_type: Vec<Self>,
    }

    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct Field {
        #[prost(string, optional, tag = "1")]
        pub name: Option<String>,
        #[prost(string, optional, tag = "6")]
        pub type_name: Option<String>,
        /// Encoded `FieldOptions`, which `Marks::from_request` decodes on their own.
        #[prost(bytes = "vec", optional, tag = "8")]
        pub options: Option<Vec<u8>>,
    }

    #[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
    pub struct FieldOptions {
        #[prost(bool, tag = "16")]
        pub debug_redact: bool,
    }

    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct Service {
        #[prost(string, optional, tag = "1")]
        pub name: Option<String>,
        #[prost(message, repeated, tag = "2")]
        pub method: Vec<Method>,
    }

    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct Method {
        #[prost(string, optional, tag = "1")]
        pub name: Option<String>,
        /// Encoded `MethodOptions`, which `Marks::from_request` decodes on their own.
        #[prost(bytes = "vec", optional, tag = "4")]
        pub options: Option<Vec<u8>>,
    }

    #[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
    pub struct MethodOptions {
        #[prost(message, optional, tag = "58247")]
        pub trevrpc: Option<TrevrpcOptions>,
    }

    #[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
    pub struct TrevrpcOptions {
        #[prost(int32, tag = "5")]
        pub compression: i32,
        #[prost(message, optional, tag = "6")]
        pub priority: Option<Priority>,
        #[prost(int32, tag = "7")]
        pub request_delivery: i32,
        #[prost(int32, tag = "8")]
        pub response_delivery: i32,
    }

    #[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
    pub struct Priority {
        #[prost(uint32, optional, tag = "1")]
        pub urgency: Option<u32>,
        #[prost(bool, tag = "2")]
        pub incremental: bool,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A field `field_number` of wire type length-delimited holding `content`.
    fn length_delimited(field_number: u32, content: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        prost::encoding::encode_key(
            field_number,
            prost::encoding::WireType::LengthDelimited,
            &mut out,
        );
        prost::encoding::encode_varint(u64::try_from(content.len()).unwrap_or(u64::MAX), &mut out);
        out.extend_from_slice(content);
        out
    }

    /// Encoded `MethodOptions` whose `(trevrpc.method)` option is `option`.
    pub(crate) fn method_options(option: &[u8]) -> Vec<u8> {
        length_delimited(58247, option)
    }

    /// An encoded `CodeGeneratorRequest` of one file of package `pkg`, with a message `M` of one
    /// field `f` with the options `field_options`, and a service `Svc` of one method `Call` with
    /// the options `method_options`.
    pub(crate) fn request(
        method_options: Option<Vec<u8>>,
        field_options: Option<Vec<u8>>,
    ) -> Vec<u8> {
        mirror::Request {
            proto_file: vec![mirror::File {
                package: Some("pkg".to_owned()),
                message_type: vec![mirror::MessageType {
                    name: Some("M".to_owned()),
                    field: vec![mirror::Field {
                        name: Some("f".to_owned()),
                        type_name: None,
                        options: field_options,
                    }],
                    nested_type: Vec::new(),
                }],
                service: vec![mirror::Service {
                    name: Some("Svc".to_owned()),
                    method: vec![mirror::Method {
                        name: Some("Call".to_owned()),
                        options: method_options,
                    }],
                }],
            }],
        }
        .encode_to_vec()
    }

    #[test]
    fn marks_are_read_from_each_method_and_field() {
        // compression (5) = COMPRESSION_MESSAGE; debug_redact (16) = true.
        let option = mirror::TrevrpcOptions {
            compression: COMPRESSION_MESSAGE,
            ..mirror::TrevrpcOptions::default()
        }
        .encode_to_vec();
        let redact = mirror::FieldOptions { debug_redact: true }.encode_to_vec();
        let marks = Marks::from_request(&request(Some(method_options(&option)), Some(redact)))
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(marks.method(0, 0, 0).compression, COMPRESSION_MESSAGE);
        assert!(marks.is_redacted("pkg.M"));
    }

    #[test]
    fn a_malformed_method_option_names_its_method() {
        // A varint key without its value.
        let error = Marks::from_request(&request(Some(method_options(&[0x08])), None)).unwrap_err();
        assert!(
            matches!(&error, MarksError::Options { place, what: "(trevrpc.method) option", .. } if place == "pkg.Svc.Call"),
            "{error:?}"
        );
        assert!(
            error
                .to_string()
                .starts_with("pkg.Svc.Call: malformed (trevrpc.method) option: "),
            "{error}"
        );
    }

    #[test]
    fn malformed_field_options_name_their_field() {
        // debug_redact (16), a bool, as length-delimited.
        let error =
            Marks::from_request(&request(None, Some(length_delimited(16, &[0])))).unwrap_err();
        assert!(
            matches!(&error, MarksError::Options { place, what: "field options", .. } if place == "pkg.M.f"),
            "{error:?}"
        );
    }

    #[test]
    fn a_request_that_does_not_decode_is_no_options_error() {
        assert!(matches!(
            Marks::from_request(&[0x7a, 0x05]),
            Err(MarksError::Request(_))
        ));
    }
}
