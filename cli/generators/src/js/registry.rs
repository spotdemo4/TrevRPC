//! The descriptors protobuf-es's `createFileRegistry` makes of a request's files, as far as the
//! generator reads them, with the names `@bufbuild/protoplugin` gives their generated symbols
//! (its `names.ts`).

use std::collections::{HashMap, HashSet};

use super::descriptor::{self, FeatureSet, SourceCodeInfo};
use super::text::json_string;

/// `Edition.EDITION_PROTO2`.
pub const EDITION_PROTO2: i32 = 998;
/// `Edition.EDITION_PROTO3`.
pub const EDITION_PROTO3: i32 = 999;
/// `Edition.EDITION_UNSTABLE`, which protobuf-es accepts whatever a plugin supports.
const EDITION_UNSTABLE: i32 = 9999;
/// The latest edition protobuf-es supports, `EDITION_2026`.
pub const MAXIMUM_EDITION: i32 = 1002;

/// `FieldDescriptorProto.Label.LABEL_REPEATED`.
const LABEL_REPEATED: i32 = 3;
/// `FieldDescriptorProto.Type` values that aren't scalars.
const TYPE_GROUP: i32 = 10;
const TYPE_MESSAGE: i32 = 11;
const TYPE_ENUM: i32 = 14;
/// `FieldOptions.JSType.JS_STRING`.
const JS_STRING: i32 = 1;

/// A protobuf-es `ScalarType`, whose values are those of `FieldDescriptorProto.Type`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scalar(pub i32);

impl Scalar {
    pub const DOUBLE: Self = Self(1);
    pub const FLOAT: Self = Self(2);
    pub const INT64: Self = Self(3);
    pub const UINT64: Self = Self(4);
    pub const INT32: Self = Self(5);
    pub const FIXED64: Self = Self(6);
    pub const FIXED32: Self = Self(7);
    pub const BOOL: Self = Self(8);
    pub const STRING: Self = Self(9);
    pub const BYTES: Self = Self(12);
    pub const UINT32: Self = Self(13);
    pub const SFIXED32: Self = Self(15);
    pub const SFIXED64: Self = Self(16);
    pub const SINT32: Self = Self(17);
    pub const SINT64: Self = Self(18);
}

/// What a singular field, a list's elements or a map's values hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Value {
    Scalar(Scalar),
    Enum(usize),
    Message(usize),
}

/// A field's `fieldKind`, with what each kind holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Singular(Value),
    List(Value),
    Map { key: Scalar, value: Value },
}

#[derive(Debug)]
pub struct Field {
    pub name: String,
    pub number: i32,
    /// protobuf-es's `localName`: the camel-cased name, escaped unless the field is in a oneof.
    pub local_name: String,
    /// The index in [`Message::oneofs`] of the oneof the field is in; proto3 optional fields'
    /// synthetic oneofs don't count.
    pub oneof: Option<usize>,
    pub proto3_optional: bool,
    pub kind: Kind,
    /// The `packed` option, when it is set.
    pub packed_option: Option<bool>,
    /// Whether 64-bit integers are strings, by `jstype = JS_STRING`: only singular and repeated
    /// scalar fields.
    pub long_as_string: bool,
}

impl Field {
    /// The message a field refers to: its type, its elements' or its values'.
    pub const fn message(&self) -> Option<usize> {
        match self.kind {
            Kind::Singular(Value::Message(message))
            | Kind::List(Value::Message(message))
            | Kind::Map {
                value: Value::Message(message),
                ..
            } => Some(message),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub struct Oneof {
    pub local_name: String,
}

/// A member of a message, in declaration order: a field, or a oneof where its first field is.
#[derive(Clone, Copy, Debug)]
pub enum Member {
    Field(usize),
    Oneof(usize),
}

#[derive(Debug)]
pub struct Message {
    pub file: usize,
    pub type_name: String,
    pub fields: Vec<Field>,
    pub oneofs: Vec<Oneof>,
    pub members: Vec<Member>,
    /// The nested messages, map entries left out, in declaration order.
    pub nested: Vec<usize>,
    pub nested_enums: Vec<usize>,
    /// The type names of the extensions declared in the message.
    pub nested_extensions: Vec<String>,
    /// The name protoc-gen-es gives the message's type (`importShape`).
    pub shape_name: String,
    /// The name protoc-gen-es gives the message's schema (`importSchema`).
    pub schema_name: String,
    proto: descriptor::MessageType,
}

#[derive(Debug)]
pub struct Enum {
    pub type_name: String,
    /// The number of each value, in declaration order.
    pub values: Vec<i32>,
}

#[derive(Debug)]
pub struct Method {
    pub input: usize,
    pub output: usize,
}

#[derive(Debug)]
pub struct Service {
    pub type_name: String,
    pub methods: Vec<Method>,
    /// The name protoc-gen-es gives the service's schema.
    pub schema_name: String,
}

#[derive(Debug)]
pub struct File {
    /// The path, `proto.name`.
    pub proto_name: String,
    /// The path without `.proto`, protobuf-es's `name`.
    pub name: String,
    pub package: String,
    /// The edition protobuf-es reads the file as.
    pub edition: i32,
    /// The edition the descriptor says, `proto.edition`.
    pub proto_edition: i32,
    pub messages: Vec<usize>,
    pub enums: Vec<usize>,
    pub services: Vec<Service>,
    /// The type names of the extensions declared at the top level.
    pub extensions: Vec<String>,
    pub features: Option<FeatureSet>,
    pub source_code_info: Option<SourceCodeInfo>,
}

/// A type that a type name refers to.
#[derive(Clone, Copy)]
enum Type {
    Message(usize),
    Enum(usize),
}

/// The descriptors of every file of a request.
#[derive(Debug, Default)]
pub struct Registry {
    pub files: Vec<File>,
    pub messages: Vec<Message>,
    pub enums: Vec<Enum>,
}

/// The registry's index of type names, while it is built.
#[derive(Default)]
struct Index {
    types: HashMap<String, Type>,
    map_entries: HashMap<String, usize>,
}

impl Registry {
    /// The registry of `files`, the copies the generator reads: `createFileRegistry`.
    pub fn new(files: Vec<descriptor::File>) -> Result<Self, String> {
        let mut registry = Self::default();
        let mut index = Index::default();
        let mut services = Vec::with_capacity(files.len());
        for proto in files {
            assert_valid_names(&proto)?;
            services.push(registry.add_file(proto, &mut index)?);
        }
        for message in 0..registry.messages.len() {
            registry.add_fields(message, &index)?;
        }
        for (file, services) in services.into_iter().enumerate() {
            let services = services
                .into_iter()
                .map(|proto| registry.service(file, &proto, &index))
                .collect::<Result<Vec<_>, String>>()?;
            if let Some(file) = registry.files.get_mut(file) {
                file.services = services;
            }
        }
        for file in 0..registry.files.len() {
            registry.assign_names(file);
        }
        Ok(registry)
    }

    pub fn message(&self, index: usize) -> &Message {
        self.messages
            .get(index)
            .unwrap_or_else(|| missing("message"))
    }

    pub fn enumeration(&self, index: usize) -> &Enum {
        self.enums.get(index).unwrap_or_else(|| missing("enum"))
    }

    pub fn file(&self, index: usize) -> &File {
        self.files.get(index).unwrap_or_else(|| missing("file"))
    }

    /// Adds a file's types, but not their fields, which may refer to types declared after them.
    /// Returns its services, which refer to messages too.
    fn add_file(
        &mut self,
        proto: descriptor::File,
        index: &mut Index,
    ) -> Result<Vec<descriptor::Service>, String> {
        let proto_name = proto.name().to_owned();
        let edition = file_edition(&proto)?;
        let file = self.files.len();
        let package = proto.package().to_owned();
        self.files.push(File {
            name: proto_name
                .strip_suffix(".proto")
                .unwrap_or(&proto_name)
                .to_owned(),
            proto_name,
            package: package.clone(),
            edition,
            proto_edition: proto.edition(),
            messages: Vec::new(),
            enums: Vec::new(),
            services: Vec::new(),
            extensions: Vec::new(),
            features: proto.options.and_then(|options| options.features),
            source_code_info: proto.source_code_info,
        });
        let enums = proto
            .enum_type
            .iter()
            .map(|proto| self.add_enum(proto, type_name(&package, proto.name()), index))
            .collect();
        let mut messages = Vec::new();
        for message in proto.message_type {
            let name = type_name(&package, message.name());
            if let Some(message) = self.add_message(file, message, &name, index) {
                messages.push(message);
            }
        }
        let extensions = proto
            .extension
            .iter()
            .map(|extension| type_name(&package, extension.name()))
            .collect();
        if let Some(file) = self.files.get_mut(file) {
            file.enums = enums;
            file.messages = messages;
            file.extensions = extensions;
        }
        Ok(proto.service)
    }

    fn add_enum(
        &mut self,
        proto: &descriptor::EnumType,
        type_name: String,
        index: &mut Index,
    ) -> usize {
        let enumeration = self.enums.len();
        index
            .types
            .insert(type_name.clone(), Type::Enum(enumeration));
        self.enums.push(Enum {
            type_name,
            values: proto
                .value
                .iter()
                .map(descriptor::EnumValue::number)
                .collect(),
        });
        enumeration
    }

    /// Adds a message and the types nested in it. Returns it, unless it is a map entry, which
    /// isn't nested in its parent as protobuf-es sees it.
    fn add_message(
        &mut self,
        file: usize,
        mut proto: descriptor::MessageType,
        type_name: &str,
        index: &mut Index,
    ) -> Option<usize> {
        let message = self.messages.len();
        let map_entry = proto
            .options
            .and_then(|options| options.map_entry)
            .unwrap_or_default();
        if map_entry {
            index.map_entries.insert(type_name.to_owned(), message);
        } else {
            index
                .types
                .insert(type_name.to_owned(), Type::Message(message));
        }
        self.messages.push(Message {
            file,
            type_name: type_name.to_owned(),
            fields: Vec::new(),
            oneofs: Vec::new(),
            members: Vec::new(),
            nested: Vec::new(),
            nested_enums: Vec::new(),
            nested_extensions: Vec::new(),
            shape_name: String::new(),
            schema_name: String::new(),
            proto: descriptor::MessageType::default(),
        });
        let nested_enums = proto
            .enum_type
            .iter()
            .map(|proto| self.add_enum(proto, format!("{type_name}.{}", proto.name()), index))
            .collect();
        let mut nested = Vec::new();
        for child in std::mem::take(&mut proto.nested_type) {
            let name = format!("{type_name}.{}", child.name());
            if let Some(child) = self.add_message(file, child, &name, index) {
                nested.push(child);
            }
        }
        let nested_extensions = proto
            .extension
            .iter()
            .map(|extension| format!("{type_name}.{}", extension.name()))
            .collect();
        if let Some(desc) = self.messages.get_mut(message) {
            desc.nested = nested;
            desc.nested_enums = nested_enums;
            desc.nested_extensions = nested_extensions;
            desc.proto = proto;
        }
        (!map_entry).then_some(message)
    }

    /// Adds the fields and oneofs of a message: `addFields`.
    fn add_fields(&mut self, message: usize, index: &Index) -> Result<(), String> {
        let Some(desc) = self.messages.get(message) else {
            return Ok(());
        };
        let proto = &desc.proto;
        let mut fields = Vec::with_capacity(proto.field.len());
        let mut members = Vec::new();
        let mut seen: Vec<usize> = Vec::new();
        for field in &proto.field {
            let oneof = find_oneof(field, proto)?;
            let kind = self.field_kind(field, index)?;
            let camel = proto_camel_case(field.name());
            match oneof {
                None => members.push(Member::Field(fields.len())),
                Some(oneof) => {
                    if !seen.contains(&oneof) {
                        seen.push(oneof);
                        members.push(Member::Oneof(oneof));
                    }
                }
            }
            let options = field.options.unwrap_or_default();
            let scalar = matches!(
                kind,
                Kind::Singular(Value::Scalar(_)) | Kind::List(Value::Scalar(_))
            );
            fields.push(Field {
                name: field.name().to_owned(),
                number: field.number(),
                local_name: if oneof.is_some() {
                    camel
                } else {
                    safe_object_property(&camel)
                },
                oneof,
                proto3_optional: field.proto3_optional(),
                kind,
                packed_option: options.packed,
                long_as_string: scalar && options.jstype == Some(JS_STRING),
            });
        }
        // Every oneof keeps its index, so that fields can refer to it; only those with fields are
        // members.
        let oneofs = proto
            .oneof_decl
            .iter()
            .map(|oneof| Oneof {
                local_name: safe_object_property(&proto_camel_case(oneof.name())),
            })
            .collect();
        if let Some(desc) = self.messages.get_mut(message) {
            desc.fields = fields;
            desc.oneofs = oneofs;
            desc.members = members;
        }
        Ok(())
    }

    /// The kind of a field and what it holds, as `newField` works them out.
    fn field_kind(&self, field: &descriptor::Field, index: &Index) -> Result<Kind, String> {
        if field.label() == LABEL_REPEATED {
            if field.r#type() == TYPE_MESSAGE
                && let Some(&entry) = index
                    .map_entries
                    .get(field.type_name().trim_start_matches('.'))
            {
                return self.map_kind(entry, index);
            }
            return Ok(Kind::List(value(field, index)?));
        }
        Ok(Kind::Singular(value(field, index)?))
    }

    /// The key and value of a map field, from the fields of its entry.
    fn map_kind(&self, entry: usize, index: &Index) -> Result<Kind, String> {
        let invalid = || "invalid map entry".to_owned();
        let proto = &self.messages.get(entry).ok_or_else(invalid)?.proto;
        let field = |number| {
            proto
                .field
                .iter()
                .find(|field| field.number() == number)
                .ok_or_else(invalid)
        };
        let (key, value_field) = (field(1)?, field(2)?);
        if key.label() == LABEL_REPEATED || value_field.label() == LABEL_REPEATED {
            return Err(invalid());
        }
        let key = match value(key, index)? {
            Value::Scalar(scalar)
                if !matches!(scalar, Scalar::BYTES | Scalar::FLOAT | Scalar::DOUBLE) =>
            {
                scalar
            }
            _ => return Err(invalid()),
        };
        Ok(Kind::Map {
            key,
            value: value(value_field, index)?,
        })
    }

    fn service(
        &self,
        file: usize,
        proto: &descriptor::Service,
        index: &Index,
    ) -> Result<Service, String> {
        let find = |name: &str| match index.types.get(name.trim_start_matches('.')) {
            Some(&Type::Message(message)) => Some(message),
            _ => None,
        };
        let methods = proto
            .method
            .iter()
            .map(|method| {
                let input = find(method.input_type()).ok_or_else(|| {
                    format!(
                        "invalid MethodDescriptorProto: input_type {} not found",
                        method.input_type()
                    )
                })?;
                // protobuf-es names the input type in this error too.
                let output = find(method.output_type()).ok_or_else(|| {
                    format!(
                        "invalid MethodDescriptorProto: output_type {} not found",
                        method.input_type()
                    )
                })?;
                Ok(Method { input, output })
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok(Service {
            type_name: type_name(&self.file(file).package, proto.name()),
            methods,
            schema_name: String::new(),
        })
    }

    /// Gives a file's messages and services their names: protoplugin's `allNames`, which names
    /// the types first, then the schemas, adding `$`, `$1` and so on to a name that is taken.
    fn assign_names(&mut self, file: usize) {
        let nested = self.nested_types(file);
        let package = self.file(file).package.clone();
        // The type name without the package, with `_` for dots.
        let identifier = |type_name: &str| {
            let offset = if package.is_empty() {
                0
            } else {
                package.len().saturating_add(1)
            };
            type_name
                .get(offset..)
                .unwrap_or_default()
                .replace('.', "_")
        };
        let mut taken = HashSet::new();
        let mut take = |base: &str, suffix: &str| {
            let mut i = 0_usize;
            loop {
                let salt = match i {
                    0 => String::new(),
                    1 => "$".to_owned(),
                    _ => format!("${}", i.saturating_sub(1)),
                };
                let name = safe_identifier(&format!("{base}{suffix}{salt}"));
                if taken.insert(name.clone()) {
                    return name;
                }
                i = i.saturating_add(1);
            }
        };

        // The types.
        for nested in &nested {
            match *nested {
                Nested::Message(message) => {
                    let name = take(&identifier(&self.message(message).type_name), "");
                    if let Some(message) = self.messages.get_mut(message) {
                        message.shape_name = name;
                    }
                }
                Nested::Enum(enumeration) => {
                    take(&identifier(&self.enumeration(enumeration).type_name), "");
                }
                Nested::Service(_) | Nested::Extension(_) => {}
            }
        }
        // The schemas, the file's first.
        let mut file_base = String::from("file_");
        let mut in_run = false;
        for c in self.file(file).name.chars() {
            if c.is_ascii_alphanumeric() || c == '_' {
                file_base.push(c);
                in_run = false;
            } else if !in_run {
                file_base.push('_');
                in_run = true;
            }
        }
        take(&file_base, "");
        for nested in &nested {
            match nested {
                Nested::Message(message) => {
                    let name = take(&identifier(&self.message(*message).type_name), "Schema");
                    if let Some(message) = self.messages.get_mut(*message) {
                        message.schema_name = name;
                    }
                }
                Nested::Enum(enumeration) => {
                    take(
                        &identifier(&self.enumeration(*enumeration).type_name),
                        "Schema",
                    );
                }
                Nested::Service(service) => {
                    let base = self
                        .file(file)
                        .services
                        .get(*service)
                        .map(|service| identifier(&service.type_name))
                        .unwrap_or_default();
                    let name = take(&base, "");
                    if let Some(service) = self
                        .files
                        .get_mut(file)
                        .and_then(|file| file.services.get_mut(*service))
                    {
                        service.schema_name = name;
                    }
                }
                Nested::Extension(type_name) => {
                    take(&identifier(type_name), "");
                }
            }
        }
    }

    /// The types of a file in the order protobuf-es's `nestedTypes` yields them.
    fn nested_types(&self, file: usize) -> Vec<Nested> {
        fn message_types(registry: &Registry, message: usize, out: &mut Vec<Nested>) {
            let desc = registry.message(message);
            for &child in &desc.nested {
                out.push(Nested::Message(child));
                message_types(registry, child, out);
            }
            out.extend(desc.nested_enums.iter().copied().map(Nested::Enum));
            out.extend(
                desc.nested_extensions
                    .iter()
                    .cloned()
                    .map(Nested::Extension),
            );
        }
        let desc = self.file(file);
        let mut out = Vec::new();
        for &message in &desc.messages {
            out.push(Nested::Message(message));
            message_types(self, message, &mut out);
        }
        out.extend(desc.enums.iter().copied().map(Nested::Enum));
        out.extend((0..desc.services.len()).map(Nested::Service));
        out.extend(desc.extensions.iter().cloned().map(Nested::Extension));
        out
    }

    /// The messages of a file, nested ones included, in declaration order: the plugin's
    /// `fileMessages`.
    pub fn file_messages(&self, file: usize) -> Vec<usize> {
        fn add(registry: &Registry, message: usize, out: &mut Vec<usize>) {
            out.push(message);
            for &child in &registry.message(message).nested {
                add(registry, child, out);
            }
        }
        let mut out = Vec::new();
        for &message in &self.file(file).messages {
            add(self, message, &mut out);
        }
        out
    }
}

/// A type of a file, as `nestedTypes` yields it.
enum Nested {
    Message(usize),
    Enum(usize),
    Service(usize),
    Extension(String),
}

#[expect(clippy::panic, reason = "the registry hands out only indexes it holds")]
fn missing(kind: &str) -> ! {
    panic!("no such {kind} in the registry")
}

/// What a field holds, whatever its label.
fn value(field: &descriptor::Field, index: &Index) -> Result<Value, String> {
    let not_found = || {
        format!(
            "invalid FieldDescriptorProto: type_name {} not found",
            field.type_name()
        )
    };
    let found = index.types.get(field.type_name().trim_start_matches('.'));
    match (field.r#type(), found) {
        (TYPE_MESSAGE | TYPE_GROUP, Some(&Type::Message(message))) => Ok(Value::Message(message)),
        (TYPE_ENUM, Some(&Type::Enum(enumeration))) => Ok(Value::Enum(enumeration)),
        (TYPE_MESSAGE | TYPE_GROUP | TYPE_ENUM, _) => Err(not_found()),
        (scalar, _) => Ok(Value::Scalar(Scalar(scalar))),
    }
}

/// The oneof a field was declared in, ignoring proto3 optional fields' synthetic ones.
fn find_oneof(
    field: &descriptor::Field,
    message: &descriptor::MessageType,
) -> Result<Option<usize>, String> {
    let Some(index) = field.oneof_index else {
        return Ok(None);
    };
    if field.proto3_optional() {
        return Ok(None);
    }
    usize::try_from(index)
        .ok()
        .filter(|&index| index < message.oneof_decl.len())
        .map(Some)
        .ok_or_else(|| {
            format!(
                "invalid FieldDescriptorProto: oneof #{index} for field #{} not found",
                field.number()
            )
        })
}

/// The full name of a top-level type, without a leading dot: `makeTypeName`.
fn type_name(package: &str, name: &str) -> String {
    if package.is_empty() {
        name.to_owned()
    } else {
        format!("{package}.{name}")
    }
}

/// The edition protobuf-es reads a file as: `getFileEdition`.
fn file_edition(file: &descriptor::File) -> Result<i32, String> {
    match file.syntax() {
        "" | "proto2" => Ok(EDITION_PROTO2),
        "proto3" => Ok(EDITION_PROTO3),
        "editions" => match file.edition() {
            EDITION_UNSTABLE => Ok(MAXIMUM_EDITION),
            edition if (EDITION_PROTO2..=MAXIMUM_EDITION).contains(&edition) => Ok(edition),
            _ => Err(format!("{}: unsupported edition", file.name())),
        },
        syntax => Err(format!("{}: unsupported syntax \"{syntax}\"", file.name())),
    }
}

/// The edition of a file to generate, which protoplugin checks against the plugin's range before
/// it reads the files.
pub fn declared_edition(file: &descriptor::File) -> i32 {
    match file.syntax() {
        "" | "proto2" => EDITION_PROTO2,
        "proto3" => EDITION_PROTO3,
        "editions" => file.edition(),
        // EDITION_UNKNOWN.
        _ => 0,
    }
}

/// Whether `edition` is `EDITION_UNSTABLE`, which protoplugin doesn't check.
pub const fn is_unstable(edition: i32) -> bool {
    edition == EDITION_UNSTABLE
}

/// Fails on a name that isn't a protobuf identifier, as protobuf-es's `assertValidNames` does.
pub fn assert_valid_names(file: &descriptor::File) -> Result<(), String> {
    fn check(file: &descriptor::File, kind: &str, name: &str) -> Result<(), String> {
        if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Ok(());
        }
        Err(format!(
            "{}: invalid {kind} name {}",
            file.name(),
            json_string(name)
        ))
    }
    fn check_enum(
        file: &descriptor::File,
        enumeration: &descriptor::EnumType,
    ) -> Result<(), String> {
        check(file, "enum", enumeration.name())?;
        for value in &enumeration.value {
            check(file, "enum value", value.name())?;
        }
        Ok(())
    }
    fn check_message(
        file: &descriptor::File,
        message: &descriptor::MessageType,
    ) -> Result<(), String> {
        check(file, "message", message.name())?;
        for field in &message.field {
            check(file, "field", field.name())?;
        }
        for oneof in &message.oneof_decl {
            check(file, "oneof", oneof.name())?;
        }
        for extension in &message.extension {
            check(file, "extension", extension.name())?;
        }
        for nested in &message.nested_type {
            check_message(file, nested)?;
        }
        for enumeration in &message.enum_type {
            check_enum(file, enumeration)?;
        }
        Ok(())
    }
    for message in &file.message_type {
        check_message(file, message)?;
    }
    for enumeration in &file.enum_type {
        check_enum(file, enumeration)?;
    }
    for extension in &file.extension {
        check(file, "extension", extension.name())?;
    }
    for service in &file.service {
        check(file, "service", service.name())?;
        for method in &service.method {
            check(file, "method", method.name())?;
        }
    }
    Ok(())
}

/// A field name in camel case, as protoc makes JSON names: `protoCamelCase`.
fn proto_camel_case(snake_case: &str) -> String {
    let mut cap_next = false;
    let mut out = String::with_capacity(snake_case.len());
    for c in snake_case.chars() {
        match c {
            '_' => cap_next = true,
            '0'..='9' => {
                out.push(c);
                cap_next = false;
            }
            _ if cap_next => {
                cap_next = false;
                out.extend(c.to_uppercase());
            }
            _ => out.push(c),
        }
    }
    out
}

/// Escapes a name that built-in object properties take: `safeObjectProperty`.
fn safe_object_property(name: &str) -> String {
    match name {
        "constructor" | "toString" | "toJSON" | "valueOf" => format!("{name}$"),
        _ => name.to_owned(),
    }
}

/// Escapes a name that identifiers can't take: protoplugin's `safeIdentifier`.
fn safe_identifier(name: &str) -> String {
    const RESERVED: [&str; 54] = [
        // ECMAScript 2015 keywords
        "break",
        "case",
        "catch",
        "class",
        "const",
        "continue",
        "debugger",
        "default",
        "delete",
        "do",
        "else",
        "export",
        "extends",
        "false",
        "finally",
        "for",
        "function",
        "if",
        "import",
        "in",
        "instanceof",
        "new",
        "null",
        "return",
        "super",
        "switch",
        "this",
        "throw",
        "true",
        "try",
        "typeof",
        "var",
        "void",
        "while",
        "with",
        "yield",
        // ECMAScript 2015 future reserved keywords
        "enum",
        "implements",
        "interface",
        "let",
        "package",
        "private",
        "protected",
        "public",
        "static",
        // A class name can't be Object in ES5 CommonJS
        "Object",
        // TypeScript keywords that types can't take
        "bigint",
        "number",
        "boolean",
        "string",
        "object",
        // The runtime's
        "globalThis",
        "Uint8Array",
        "Partial",
    ];
    if RESERVED.contains(&name) {
        format!("{name}$")
    } else {
        name.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_camel_cased_as_protoc_makes_json_names() {
        assert_eq!(proto_camel_case("foo_bar"), "fooBar");
        assert_eq!(proto_camel_case("foo__bar_1_x"), "fooBar1X");
        assert_eq!(proto_camel_case("_x"), "X");
        assert_eq!(proto_camel_case("a1_b"), "a1B");
    }

    #[test]
    fn reserved_names_take_a_dollar_sign() {
        assert_eq!(safe_identifier("Object"), "Object$");
        assert_eq!(safe_identifier("Partial"), "Partial$");
        assert_eq!(safe_identifier("Objects"), "Objects");
        assert_eq!(safe_object_property("constructor"), "constructor$");
        assert_eq!(safe_object_property("then"), "then");
    }
}
