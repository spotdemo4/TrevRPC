//! What the Erlang family of generators reads of a `CodeGeneratorRequest`, as
//! `trevrpc_gen_descriptor` has it: the files to generate and the plugin parameter; per file, its
//! name, package, imports and services; per method, its types, whether each side streams, and its
//! `(trevrpc.method)` option; and the message types that hold a field marked `debug_redact`.
//!
//! The files also come back as they were encoded, without their source code info, for the
//! descriptor sets that generated code embeds (see [`Request::descriptor_set`]).

use prost::Message;

use crate::schema::{Marks, MethodMarks};

/// The file that declares the `buf.validate` rules.
const VALIDATE_PROTO: &str = "buf/validate/validate.proto";

/// `FileDescriptorProto.source_code_info`.
const SOURCE_CODE_INFO: u64 = 9;

/// A decoded request.
pub struct Request {
    pub files_to_generate: Vec<String>,
    pub parameter: String,
    /// Every file of the request, in its order, which lists a file after its imports.
    pub files: Vec<File>,
    /// The `(trevrpc.method)` options, and the message types with a redacted field.
    pub marks: Marks,
}

/// A proto file.
pub struct File {
    pub name: String,
    pub package: String,
    /// The names of the files it imports.
    pub dependencies: Vec<String>,
    /// Its encoded `FileDescriptorProto`, without its source code info.
    pub raw: Vec<u8>,
    pub services: Vec<Service>,
}

/// A service.
pub struct Service {
    pub name: String,
    pub methods: Vec<Method>,
}

/// A method. Its input and output are the full names of their message types, without the
/// leading dot.
pub struct Method {
    pub name: String,
    pub input: String,
    pub output: String,
    pub client_streaming: bool,
    pub server_streaming: bool,
    pub marks: MethodMarks,
}

impl Method {
    /// The method's `compression` option as the plugin reads it, an unsigned varint: a negative
    /// value is its two's complement, as protobuf encodes an `int32`.
    #[must_use]
    pub fn compression(&self) -> u64 {
        i64::from(self.marks.compression).cast_unsigned()
    }
}

impl Request {
    /// Decodes an encoded `CodeGeneratorRequest`.
    ///
    /// # Errors
    ///
    /// A request that can't be decoded, with the plugin's message.
    pub fn decode(request: &[u8]) -> Result<Self, String> {
        let malformed = |_| "malformed CodeGeneratorRequest".to_owned();
        let marks = Marks::from_request(request)
            .map_err(|_| "malformed CodeGeneratorRequest".to_owned())?;
        let decoded = mirror::Request::decode(request).map_err(malformed)?;
        let mut files = Vec::with_capacity(decoded.proto_file.len());
        for (file_index, raw) in decoded.proto_file.iter().enumerate() {
            let file = mirror::File::decode(raw.as_slice()).map_err(malformed)?;
            let services = file
                .service
                .into_iter()
                .enumerate()
                .map(|(service_index, service)| Service {
                    name: service.name.unwrap_or_default(),
                    methods: service
                        .method
                        .into_iter()
                        .enumerate()
                        .map(|(method_index, method)| Method {
                            name: method.name.unwrap_or_default(),
                            input: type_name(method.input_type),
                            output: type_name(method.output_type),
                            client_streaming: method.client_streaming.unwrap_or_default(),
                            server_streaming: method.server_streaming.unwrap_or_default(),
                            marks: marks.method(file_index, service_index, method_index),
                        })
                        .collect(),
                })
                .collect();
            files.push(File {
                name: file.name.unwrap_or_default(),
                package: file.package.unwrap_or_default(),
                dependencies: file.dependency,
                raw: without_field(SOURCE_CODE_INFO, raw)
                    .ok_or_else(|| "malformed CodeGeneratorRequest".to_owned())?,
                services,
            });
        }
        Ok(Self {
            files_to_generate: decoded.file_to_generate,
            parameter: decoded.parameter.unwrap_or_default(),
            files,
            marks,
        })
    }

    /// The files of the request to generate, in order.
    ///
    /// # Errors
    ///
    /// A file to generate that the request lacks, which protoc never sends.
    pub fn to_generate(&self) -> Result<Vec<&File>, String> {
        self.files_to_generate
            .iter()
            .map(|name| {
                self.file(name)
                    .ok_or_else(|| format!("the request lacks the file to generate {name}"))
            })
            .collect()
    }

    fn file(&self, name: &str) -> Option<&File> {
        // The last file of a name, as the plugin's map of them keeps.
        self.files.iter().rev().find(|file| file.name == name)
    }

    /// The encoded `FileDescriptorSet` of the file `name` and every file it imports, however
    /// indirectly, in the request's order, or `None` when none of them is
    /// `buf/validate/validate.proto`: the descriptors a protovalidate validator reads the
    /// `buf.validate` rules of the file's messages from. Source code info, which only
    /// documentation needs, is left out.
    #[must_use]
    pub fn descriptor_set(&self, name: &str) -> Option<Vec<u8>> {
        let mut closure: Vec<&str> = Vec::new();
        let mut pending = vec![name];
        while let Some(next) = pending.pop() {
            if closure.contains(&next) {
                continue;
            }
            closure.push(next);
            if let Some(file) = self.file(next) {
                pending.extend(file.dependencies.iter().rev().map(String::as_str));
            }
        }
        if !closure.contains(&VALIDATE_PROTO) {
            return None;
        }
        let mut set = Vec::new();
        for file in self
            .files
            .iter()
            .filter(|file| closure.contains(&file.name.as_str()))
        {
            bytes_field(1, &file.raw, &mut set);
        }
        Some(set)
    }
}

fn type_name(name: Option<String>) -> String {
    let name = name.unwrap_or_default();
    match name.strip_prefix('.') {
        Some(full) => full.to_owned(),
        None => name,
    }
}

/// An encoded message without the occurrences of field `number`, its other fields kept byte for
/// byte, or `None` when it is malformed.
fn without_field(number: u64, message: &[u8]) -> Option<Vec<u8>> {
    let mut kept = Vec::with_capacity(message.len());
    let mut rest = message;
    while !rest.is_empty() {
        let (field, next) = next_field(rest)?;
        let length = rest.len().checked_sub(next.len())?;
        if field != number {
            kept.extend_from_slice(rest.get(..length)?);
        }
        rest = next;
    }
    Some(kept)
}

/// The number of the first field of an encoded message, and the encoding after it. Groups are
/// malformed, as no descriptor field is one.
fn next_field(message: &[u8]) -> Option<(u64, &[u8])> {
    let (tag, rest) = varint(message)?;
    let number = tag >> 3;
    if number == 0 {
        return None;
    }
    let next = match tag & 7 {
        0 => varint(rest)?.1,
        1 => rest.get(8..)?,
        2 => {
            let (length, rest) = varint(rest)?;
            rest.get(usize::try_from(length).ok()?..)?
        }
        5 => rest.get(4..)?,
        _ => return None,
    };
    Some((number, next))
}

fn varint(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let mut value: u64 = 0;
    for (index, byte) in bytes.iter().enumerate().take(10) {
        let shift = index.checked_mul(7)?;
        value |= u64::from(byte & 0x7f).checked_shl(u32::try_from(shift).ok()?)?;
        if byte & 0x80 == 0 {
            return Some((value, bytes.get(index.checked_add(1)?..)?));
        }
    }
    None
}

/// Appends a length-delimited field.
pub fn bytes_field(number: u64, payload: &[u8], out: &mut Vec<u8>) {
    encode_varint((number << 3) | 2, out);
    encode_varint(u64::try_from(payload.len()).unwrap_or(u64::MAX), out);
    out.extend_from_slice(payload);
}

fn encode_varint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push(u8::try_from(value & 0x7f).unwrap_or_default() | 0x80);
        value >>= 7;
    }
    out.push(u8::try_from(value).unwrap_or_default());
}

/// The parts of a `CodeGeneratorRequest` the generators read: `file_to_generate` 1, `parameter`
/// 2 and `proto_file` 15, each file kept encoded; `FileDescriptorProto`: `name` 1, `package` 2,
/// `dependency` 3 and `service` 6; `ServiceDescriptorProto`: `name` 1 and `method` 2; and
/// `MethodDescriptorProto`: `name` 1, `input_type` 2, `output_type` 3, `client_streaming` 5 and
/// `server_streaming` 6.
mod mirror {
    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct Request {
        #[prost(string, repeated, tag = "1")]
        pub file_to_generate: Vec<String>,
        #[prost(string, optional, tag = "2")]
        pub parameter: Option<String>,
        #[prost(bytes = "vec", repeated, tag = "15")]
        pub proto_file: Vec<Vec<u8>>,
    }

    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct File {
        #[prost(string, optional, tag = "1")]
        pub name: Option<String>,
        #[prost(string, optional, tag = "2")]
        pub package: Option<String>,
        #[prost(string, repeated, tag = "3")]
        pub dependency: Vec<String>,
        #[prost(message, repeated, tag = "6")]
        pub service: Vec<Service>,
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
        #[prost(string, optional, tag = "2")]
        pub input_type: Option<String>,
        #[prost(string, optional, tag = "3")]
        pub output_type: Option<String>,
        #[prost(bool, optional, tag = "5")]
        pub client_streaming: Option<bool>,
        #[prost(bool, optional, tag = "6")]
        pub server_streaming: Option<bool>,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_are_dropped_and_the_others_kept_byte_for_byte() {
        // name "a" (1), source_code_info (9) {}, package "p" (2), a fixed32 (5), a fixed64 (6).
        let message = [
            0x0a, 1, b'a', 0x4a, 0, 0x12, 1, b'p', 0x2d, 1, 2, 3, 4, 0x31, 1, 2, 3, 4, 5, 6, 7, 8,
        ];
        assert_eq!(
            without_field(9, &message),
            Some(vec![
                0x0a, 1, b'a', 0x12, 1, b'p', 0x2d, 1, 2, 3, 4, 0x31, 1, 2, 3, 4, 5, 6, 7, 8
            ])
        );
        assert_eq!(without_field(9, &[0x0a, 5, b'a']), None);
        assert_eq!(without_field(9, &[0x0b]), None);
    }

    #[test]
    fn varints_round_trip() {
        for value in [0, 1, 127, 128, 300, u64::MAX] {
            let mut out = Vec::new();
            encode_varint(value, &mut out);
            assert_eq!(varint(&out), Some((value, &[][..])));
        }
    }
}
