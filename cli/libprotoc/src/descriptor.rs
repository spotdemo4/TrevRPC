//! The parts of `google/protobuf/descriptor.proto` that the CLI reads from the compiled files: the
//! imports, the types each file defines and refers to, the edition, and the file options that
//! name the generated code's packages. Decoding only these keeps every file of every edition
//! readable, whatever else it holds.

use prost::Message;

/// `Edition.EDITION_PROTO2`.
pub const EDITION_PROTO2: i32 = 998;
/// `Edition.EDITION_PROTO3`.
pub const EDITION_PROTO3: i32 = 999;
/// `Edition.EDITION_2023`, the first edition.
pub const EDITION_2023: i32 = 1000;
/// `Edition.EDITION_2024`.
pub const EDITION_2024: i32 = 1001;

/// A `FileDescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct File {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub package: Option<String>,
    #[prost(string, repeated, tag = "3")]
    pub dependency: Vec<String>,
    #[prost(message, repeated, tag = "4")]
    pub message_type: Vec<MessageType>,
    #[prost(message, repeated, tag = "5")]
    pub enum_type: Vec<EnumType>,
    #[prost(message, repeated, tag = "6")]
    pub service: Vec<Service>,
    #[prost(message, repeated, tag = "7")]
    pub extension: Vec<Field>,
    #[prost(message, optional, tag = "8")]
    pub options: Option<FileOptions>,
    #[prost(string, optional, tag = "12")]
    pub syntax: Option<String>,
    #[prost(int32, optional, tag = "14")]
    pub edition: Option<i32>,
    /// The files imported with `import option`, only for their options.
    #[prost(string, repeated, tag = "15")]
    pub option_dependency: Vec<String>,
}

/// The `FileOptions` that name the packages of the generated code.
#[derive(Clone, PartialEq, Message)]
pub struct FileOptions {
    #[prost(string, optional, tag = "1")]
    pub java_package: Option<String>,
    #[prost(bool, optional, tag = "10")]
    pub java_multiple_files: Option<bool>,
    #[prost(string, optional, tag = "11")]
    pub go_package: Option<String>,
}

/// A `DescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct MessageType {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
    #[prost(message, repeated, tag = "2")]
    pub field: Vec<Field>,
    #[prost(message, repeated, tag = "3")]
    pub nested_type: Vec<MessageType>,
    #[prost(message, repeated, tag = "4")]
    pub enum_type: Vec<EnumType>,
    #[prost(message, repeated, tag = "6")]
    pub extension: Vec<Field>,
}

/// A `FieldDescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct Field {
    /// The message an extension extends, fully qualified, such as `.google.protobuf.MethodOptions`.
    #[prost(string, optional, tag = "2")]
    pub extendee: Option<String>,
    /// The message or enum type, fully qualified.
    #[prost(string, optional, tag = "6")]
    pub type_name: Option<String>,
    #[prost(bool, optional, tag = "17")]
    pub proto3_optional: Option<bool>,
}

/// An `EnumDescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct EnumType {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
}

/// A `ServiceDescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct Service {
    #[prost(message, repeated, tag = "2")]
    pub method: Vec<Method>,
}

/// A `MethodDescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct Method {
    #[prost(string, optional, tag = "2")]
    pub input_type: Option<String>,
    #[prost(string, optional, tag = "3")]
    pub output_type: Option<String>,
}

impl File {
    /// The edition, with `EDITION_PROTO2` and `EDITION_PROTO3` for the syntaxes before editions.
    #[must_use]
    pub fn effective_edition(&self) -> i32 {
        match self.syntax.as_deref() {
            Some("editions") => self.edition.unwrap_or(EDITION_2023),
            Some("proto3") => EDITION_PROTO3,
            _ => EDITION_PROTO2,
        }
    }

    /// The fully qualified names, such as `.example.v1.Request`, of the messages and enums the
    /// file defines, nested ones included.
    #[must_use]
    pub fn defined_types(&self) -> Vec<String> {
        let mut names = Vec::new();
        let prefix = match self.package.as_deref() {
            Some(package) if !package.is_empty() => format!(".{package}"),
            _ => String::new(),
        };
        for enumeration in &self.enum_type {
            names.push(format!("{prefix}.{}", enumeration.name()));
        }
        for message in &self.message_type {
            message.defined_types(&prefix, &mut names);
        }
        names
    }

    /// The fully qualified names of the messages and enums the file's definitions refer to: field
    /// types, extended messages, and method inputs and outputs.
    #[must_use]
    pub fn referenced_types(&self) -> Vec<&str> {
        let mut names = Vec::new();
        for message in &self.message_type {
            message.referenced_types(&mut names);
        }
        for extension in &self.extension {
            extension.referenced_types(&mut names);
        }
        for service in &self.service {
            for method in &service.method {
                names.extend(method.input_type.as_deref());
                names.extend(method.output_type.as_deref());
            }
        }
        names
    }

    /// Whether a message of the file has a proto3 `optional` field.
    pub fn has_proto3_optional(&self) -> bool {
        self.message_type
            .iter()
            .any(MessageType::has_proto3_optional)
    }
}

impl MessageType {
    fn defined_types(&self, prefix: &str, names: &mut Vec<String>) {
        let name = format!("{prefix}.{}", self.name());
        for enumeration in &self.enum_type {
            names.push(format!("{name}.{}", enumeration.name()));
        }
        for nested in &self.nested_type {
            nested.defined_types(&name, names);
        }
        names.push(name);
    }

    fn referenced_types<'a>(&'a self, names: &mut Vec<&'a str>) {
        for field in self.field.iter().chain(&self.extension) {
            field.referenced_types(names);
        }
        for nested in &self.nested_type {
            nested.referenced_types(names);
        }
    }

    fn has_proto3_optional(&self) -> bool {
        self.field.iter().any(Field::proto3_optional)
            || self.nested_type.iter().any(Self::has_proto3_optional)
    }
}

impl Field {
    fn referenced_types<'a>(&'a self, names: &mut Vec<&'a str>) {
        names.extend(self.type_name.as_deref());
        names.extend(self.extendee.as_deref());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_types_files_define_and_refer_to() {
        let file = File {
            package: Some("app".to_owned()),
            enum_type: vec![EnumType {
                name: Some("Kind".to_owned()),
            }],
            message_type: vec![MessageType {
                name: Some("Outer".to_owned()),
                field: vec![Field {
                    type_name: Some(".lib.Shared".to_owned()),
                    ..Field::default()
                }],
                nested_type: vec![MessageType {
                    name: Some("Inner".to_owned()),
                    field: vec![Field {
                        type_name: Some(".lib.Deeper".to_owned()),
                        proto3_optional: Some(true),
                        ..Field::default()
                    }],
                    ..MessageType::default()
                }],
                ..MessageType::default()
            }],
            extension: vec![Field {
                extendee: Some(".google.protobuf.MethodOptions".to_owned()),
                ..Field::default()
            }],
            syntax: Some("proto3".to_owned()),
            ..File::default()
        };
        assert_eq!(
            file.defined_types(),
            [".app.Kind", ".app.Outer.Inner", ".app.Outer"]
        );
        assert_eq!(
            file.referenced_types(),
            [
                ".lib.Shared",
                ".lib.Deeper",
                ".google.protobuf.MethodOptions"
            ]
        );
        assert!(file.has_proto3_optional());
        assert_eq!(file.effective_edition(), EDITION_PROTO3);
        let editions = File {
            syntax: Some("editions".to_owned()),
            edition: Some(1001),
            ..File::default()
        };
        assert_eq!(editions.effective_edition(), 1001);
        assert_eq!(File::default().effective_edition(), EDITION_PROTO2);
    }
}
