//! The plugin's `TypeIndex`: the Kotlin type of every message of a request, and the tags its
//! fields may arrive with.

use std::collections::HashMap;

use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto};

use super::names::{
    dotted_parts, java_multiple_files, java_outer_class_name, java_package, kotlin_ident, quote,
};

/// Protobuf wire types.
const WIRETYPE_VARINT: i32 = 0;
const WIRETYPE_FIXED64: i32 = 1;
const WIRETYPE_LENGTH_DELIMITED: i32 = 2;
const WIRETYPE_START_GROUP: i32 = 3;
const WIRETYPE_FIXED32: i32 = 5;

/// A message type.
pub struct TypeRef<'a> {
    /// Its full name, with a leading dot.
    pub proto_name: String,
    /// Its class, as Kotlin source.
    pub kotlin_type: String,
    descriptor: &'a DescriptorProto,
}

impl TypeRef<'_> {
    /// `wireTags`: the tags its fields may arrive with, sorted as signed integers: each field's
    /// number with the wire type of its declared type, and also with the length-delimited wire
    /// type when the field is a repeated scalar, which may be packed. Extensions aren't listed.
    pub fn wire_tags(&self) -> Vec<i32> {
        let mut tags: Vec<i32> = self
            .descriptor
            .field
            .iter()
            .flat_map(|field| {
                let wire_type = wire_type(field);
                let packable = field.label() == Label::Repeated
                    && matches!(
                        wire_type,
                        WIRETYPE_VARINT | WIRETYPE_FIXED64 | WIRETYPE_FIXED32
                    );
                [
                    Some(protobuf_tag(field.number(), wire_type)),
                    packable.then(|| protobuf_tag(field.number(), WIRETYPE_LENGTH_DELIMITED)),
                ]
            })
            .flatten()
            .collect();
        tags.sort_unstable();
        tags.dedup();
        tags
    }
}

/// `protobufTag`: the tag protobuf encodes a field with, as a JVM `Int`, which field numbers from
/// 2^28 up wrap to negative.
fn protobuf_tag(field_number: i32, wire_type: i32) -> i32 {
    field_number.wrapping_shl(3) | wire_type
}

/// `wireType`: the wire type of `field`'s declared type. Only a field whose type says so is a
/// group, as the plugin doesn't accept editions files.
fn wire_type(field: &FieldDescriptorProto) -> i32 {
    match field.r#type() {
        Type::Int32
        | Type::Int64
        | Type::Uint32
        | Type::Uint64
        | Type::Sint32
        | Type::Sint64
        | Type::Bool
        | Type::Enum => WIRETYPE_VARINT,
        Type::Fixed64 | Type::Sfixed64 | Type::Double => WIRETYPE_FIXED64,
        Type::Fixed32 | Type::Sfixed32 | Type::Float => WIRETYPE_FIXED32,
        Type::String | Type::Bytes | Type::Message => WIRETYPE_LENGTH_DELIMITED,
        Type::Group => WIRETYPE_START_GROUP,
    }
}

/// The message types of a request, by full name with a leading dot.
pub struct TypeIndex<'a> {
    messages: HashMap<String, TypeRef<'a>>,
}

impl<'a> TypeIndex<'a> {
    /// Indexes the messages of `files`, nested ones included.
    ///
    /// # Errors
    ///
    /// A file without `java_multiple_files` whose outer class can't be named, which the plugin
    /// fails on, before it responds.
    pub fn new(files: &'a [FileDescriptorProto]) -> Result<Self, String> {
        let mut index = Self {
            messages: HashMap::new(),
        };
        for file in files {
            let mut java_prefix: Vec<&str> = dotted_parts(java_package(file)).collect();
            let outer_class;
            if !java_multiple_files(file) {
                outer_class = java_outer_class_name(file)?;
                java_prefix.push(&outer_class);
            }
            let package: Vec<&str> = Some(file.package())
                .filter(|package| !package.is_empty())
                .into_iter()
                .collect();
            for message in &file.message_type {
                index.index_message(&package, &java_prefix, message);
            }
        }
        Ok(index)
    }

    /// Indexes `message`, whose enclosing package and messages are `proto_parents`, and whose
    /// class is in `java_parents`, and the messages nested in it.
    fn index_message(
        &mut self,
        proto_parents: &[&str],
        java_parents: &[&str],
        message: &'a DescriptorProto,
    ) {
        let proto_parts: Vec<&str> = proto_parents
            .iter()
            .copied()
            .chain([message.name()])
            .collect();
        let java_parts: Vec<&str> = java_parents
            .iter()
            .copied()
            .chain([message.name()])
            .collect();
        let proto_name = format!(".{}", proto_parts.join("."));
        let kotlin_type = java_parts
            .iter()
            .map(|part| kotlin_ident(part))
            .collect::<Vec<_>>()
            .join(".");
        for nested in &message.nested_type {
            self.index_message(&proto_parts, &java_parts, nested);
        }
        self.messages.insert(
            proto_name.clone(),
            TypeRef {
                proto_name,
                kotlin_type,
                descriptor: message,
            },
        );
    }

    /// `resolve`: the message type `proto_name`, a full name with a leading dot, as protoc gives
    /// it, or else relative to the package of `package`.
    pub fn resolve(&self, package: &str, proto_name: &str) -> Result<&TypeRef<'a>, String> {
        let absolute = if proto_name.starts_with('.') {
            proto_name.to_owned()
        } else if package.is_empty() {
            format!(".{proto_name}")
        } else {
            format!(".{package}.{proto_name}")
        };
        self.messages
            .get(&absolute)
            .ok_or_else(|| format!("unknown protobuf message type {}", quote(&absolute)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_wrap_and_sort_as_signed_integers() {
        let field = |number: i32, r#type: Type, label: Label| FieldDescriptorProto {
            number: Some(number),
            r#type: Some(r#type.into()),
            label: Some(label.into()),
            ..FieldDescriptorProto::default()
        };
        let message = DescriptorProto {
            field: vec![
                field(2, Type::String, Label::Repeated),
                field(1, Type::Int32, Label::Repeated),
                field(1 << 28, Type::Fixed32, Label::Optional),
                field(3, Type::Group, Label::Optional),
            ],
            ..DescriptorProto::default()
        };
        let type_ref = TypeRef {
            proto_name: ".M".to_owned(),
            kotlin_type: "M".to_owned(),
            descriptor: &message,
        };
        assert_eq!(
            type_ref.wire_tags(),
            [i32::MIN | WIRETYPE_FIXED32, 8, 10, 18, 27]
        );
    }
}
