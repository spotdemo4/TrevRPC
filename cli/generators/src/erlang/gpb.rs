//! gpb's definitions of a request's messages and enums, as `trevrpc_gen_messages:defs/1` gets
//! them from `gpb_parse_descr` (gpb 5, `use_packages`, `{proto_defs_version, 2}`): what a generator
//! that writes code over gpb's modules needs to know of their representation, without gpb's code
//! generator, which the plugins keep. Per message, its fields in the order of its record, each
//! with its presence (`occurrence`), oneofs as one field, map fields as maps, and the fields of
//! extensions its own file declares appended; per enum, its values; and per file, what it contains.
//!
//! gpb appends the fields of every extension, but protoc-gen-trevrpc-gleam, the one plugin whose
//! generator reads these, leaves out those another file declares (`without_foreign_extensions`):
//! `trevrpc/options.proto`'s `trevrpc.method` would make the Gleam module of `descriptor.proto`
//! import that of the file that imports it, and put two messages Gleam names `MethodOptions` in
//! gpb's module of `descriptor.proto`.
//!
//! gpb names messages and enums by their full names (`use_packages`), map entries are no messages
//! of their own, and a message that a group field takes is a group, not a message.

use std::collections::{BTreeMap, HashMap, HashSet};

use prost::Message as _;
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto};

use super::descriptor::Request;

/// A scalar type, as gpb names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scalar {
    Int32,
    Int64,
    Uint32,
    Uint64,
    Sint32,
    Sint64,
    Fixed32,
    Fixed64,
    Sfixed32,
    Sfixed64,
    Bool,
    Float,
    Double,
    String,
    Bytes,
}

/// A field's type. Messages, groups and enums are named by their full names, without the leading
/// dot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Type {
    Scalar(Scalar),
    Enum(String),
    Msg(String),
    Group(String),
    /// A map field, its key and value types.
    Map(Box<Type>, Box<Type>),
}

/// A field's presence, as gpb has it: `defaulty` for a proto3 field without `optional`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occurrence {
    Required,
    Optional,
    Repeated,
    Defaulty,
}

/// A field of gpb's record of a message: a field, or a oneof, whose fields share a place in the
/// record, the place of its first field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Field {
    Field {
        name: String,
        number: i32,
        ty: Type,
        occurrence: Occurrence,
    },
    Oneof {
        name: String,
        /// Its fields' names and types.
        fields: Vec<(String, Type)>,
    },
}

impl Field {
    /// The field's or the oneof's name.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Field { name, .. } | Self::Oneof { name, .. } => name,
        }
    }
}

/// An enum's value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Value {
    pub name: String,
    pub number: i32,
}

/// What gpb keeps of a proto file.
#[derive(Clone, Debug, Default)]
pub struct File {
    pub name: String,
    /// The key gpb gives the file, which names it in gpb's definitions (see [`keys`]).
    pub key: String,
    pub package: String,
    /// The messages and enums it defines, nested ones included, by full name: the messages in the
    /// order of gpb's definitions, then the enums. Map entries and groups are no messages.
    pub contains: Vec<String>,
    /// The messages its services take and return.
    pub rpc_types: Vec<String>,
}

/// gpb's definitions of every file of a request.
#[derive(Clone, Debug, Default)]
pub struct Defs {
    /// The files, in the request's order.
    pub files: Vec<File>,
    /// Every message, by full name: its record's fields, in order. Its record's first field, after
    /// the record's name, is in place 2.
    pub messages: BTreeMap<String, Vec<Field>>,
    /// The messages in the order of gpb's definitions, which its modules list them in.
    pub message_order: Vec<String>,
    /// Every enum, by full name: its values, in order.
    pub enums: BTreeMap<String, Vec<Value>>,
    /// The groups, in the order of gpb's definitions, with their fields.
    pub groups: Vec<(String, Vec<Field>)>,
}

impl Defs {
    /// The definitions of every file of a request.
    ///
    /// # Errors
    ///
    /// A file it can't decode, or an editions file, which gpb refuses.
    pub fn from_request(request: &Request) -> Result<Self, String> {
        let mut builder = Builder::default();
        for file in &request.files {
            let descriptor = FileDescriptorProto::decode(file.raw.as_slice())
                .map_err(|_| "malformed CodeGeneratorRequest".to_owned())?;
            builder.file(&descriptor)?;
        }
        let mut defs = builder.finish();
        let names: Vec<&str> = defs.files.iter().map(|file| file.name.as_str()).collect();
        let keys = keys(&names);
        for (file, key) in defs.files.iter_mut().zip(keys) {
            file.key = key;
        }
        Ok(defs)
    }

    /// The messages and enums `roots` refer to through their fields, all the way down, and `roots`
    /// themselves: the definitions gpb's module of a file keeps, given the file's own and its
    /// services' messages.
    #[must_use]
    pub fn needed<'a>(&'a self, roots: impl IntoIterator<Item = &'a str>) -> HashSet<&'a str> {
        let mut seen = HashSet::new();
        let mut pending: Vec<&str> = roots.into_iter().collect();
        while let Some(name) = pending.pop() {
            if !seen.insert(name) {
                continue;
            }
            let fields = self.messages.get(name).or_else(|| {
                self.groups
                    .iter()
                    .find_map(|(group, fields)| (group == name).then_some(fields))
            });
            if let Some(fields) = fields {
                for field in fields {
                    match field {
                        Field::Field { ty, .. } => refs(ty, &mut pending),
                        Field::Oneof { fields, .. } => {
                            for (_, ty) in fields {
                                refs(ty, &mut pending);
                            }
                        }
                    }
                }
            }
        }
        seen
    }
}

fn refs<'a>(ty: &'a Type, out: &mut Vec<&'a str>) {
    match ty {
        Type::Scalar(_) => {}
        Type::Enum(name) | Type::Msg(name) | Type::Group(name) => out.push(name),
        Type::Map(key, value) => {
            refs(key, out);
            refs(value, out);
        }
    }
}

/// The keys gpb gives the files of `paths`, as `trevrpc_gen_messages:defs/1` has gpb give them
/// (`gpb_defs:shorten_file_paths`): each file's base name without its extension, and as many of its
/// directories before it as tell it apart from the others, `a/thing` and `b/thing` for
/// `a/thing.proto` and `b/thing.proto`. The plugins give gpb every path after a `./`, whose `.`
/// only a path that ran out of directories reaches, `./options` beside `trevrpc/options`. Paths
/// that are the same without their extensions keep them, as gpb has it.
fn keys(paths: &[&str]) -> Vec<String> {
    let dotted: Vec<Vec<String>> = paths
        .iter()
        .map(|path| {
            std::iter::once(".")
                .chain(path.split('/').filter(|part| !part.is_empty()))
                .map(str::to_owned)
                .collect()
        })
        .collect();
    let without_extensions: Vec<Vec<String>> = dotted
        .iter()
        .map(|parts| {
            let mut parts = parts.clone();
            if let Some(last) = parts.last_mut() {
                *last = without_extension(last).to_owned();
            }
            parts
        })
        .collect();
    let distinct = without_extensions.iter().enumerate().all(|(index, parts)| {
        !without_extensions
            .iter()
            .take(index)
            .any(|other| other == parts)
    });
    unique_tails(if distinct { without_extensions } else { dotted })
}

/// A file name without its extension, as `filename:extension/1` has it: from its last dot, unless
/// that starts the name.
fn without_extension(name: &str) -> &str {
    match name.rfind('.') {
        Some(dot) if dot > 0 => name.get(..dot).unwrap_or(name),
        _ => name,
    }
}

/// Each path's last part, with as many of the parts before it as tell it apart from the others',
/// joined with `/`: `gpb_lib:basenameify_ish/1`.
fn unique_tails(paths: Vec<Vec<String>>) -> Vec<String> {
    let mut tails: Vec<(Vec<String>, Vec<String>)> = paths
        .into_iter()
        .map(|mut parts| {
            let last = parts.pop().unwrap_or_default();
            (vec![last], parts)
        })
        .collect();
    loop {
        let shared: Vec<Vec<String>> = tails
            .iter()
            .enumerate()
            .filter(|(index, (tail, _))| tails.iter().take(*index).any(|(other, _)| other == tail))
            .map(|(_, (tail, _))| tail.clone())
            .collect();
        let mut longer = false;
        for (tail, rest) in &mut tails {
            if shared.contains(tail)
                && let Some(part) = rest.pop()
            {
                tail.insert(0, part);
                longer = true;
            }
        }
        // Only two files of one path, which a request can't hold, run out of parts together.
        if !longer {
            break;
        }
    }
    tails.into_iter().map(|(tail, _)| tail.join("/")).collect()
}

/// A message as it is read, before map entries and groups are told apart.
struct Read {
    name: String,
    /// The file that defines it, by its index in the request.
    file: usize,
    fields: Vec<Field>,
    map_entry: bool,
}

#[derive(Default)]
struct Builder {
    files: Vec<File>,
    messages: Vec<Read>,
    /// The fields of extensions, by the message they extend and the file that declares them, in
    /// the order of gpb's definitions.
    extensions: Vec<(String, usize, Vec<Field>)>,
    enums: BTreeMap<String, Vec<Value>>,
    /// The messages group fields take.
    groups: HashSet<String>,
    /// The file of each enum, and the enums in order: the top-level ones of each file, then those
    /// nested in its messages.
    enum_files: Vec<(String, usize)>,
}

/// `FieldDescriptorProto.Label` and `.Type` values.
const LABEL_REQUIRED: i32 = 2;
const LABEL_REPEATED: i32 = 3;
const TYPE_GROUP: i32 = 10;
const TYPE_MESSAGE: i32 = 11;
const TYPE_ENUM: i32 = 14;

impl Builder {
    fn file(&mut self, descriptor: &FileDescriptorProto) -> Result<(), String> {
        let name = descriptor.name().to_owned();
        let proto3 = match descriptor.syntax.as_deref() {
            None | Some("proto2") => false,
            Some("proto3") => true,
            Some(other) => {
                return Err(format!("{name}: gpb cannot read the syntax \"{other}\""));
            }
        };
        let package = descriptor.package().to_owned();
        let index = self.files.len();
        let first_message = self.messages.len();
        for enum_type in &descriptor.enum_type {
            self.enum_type(&package, enum_type, index);
        }
        for message in &descriptor.message_type {
            self.message(&package, message, index, proto3);
        }
        self.extension_fields(&descriptor.extension, index, proto3);
        let rpc_types = descriptor
            .service
            .iter()
            .flat_map(|service| &service.method)
            .flat_map(|method| [method.input_type(), method.output_type()])
            .map(|name| name.strip_prefix('.').unwrap_or(name).to_owned())
            .collect();
        let mut contains: Vec<String> = self
            .messages
            .iter()
            .skip(first_message)
            .map(|message| message.name.clone())
            .collect();
        contains.extend(
            self.enum_files
                .iter()
                .filter(|(_, file)| *file == index)
                .map(|(name, _)| name.clone()),
        );
        self.files.push(File {
            name,
            key: String::new(),
            package,
            contains,
            rpc_types,
        });
        Ok(())
    }

    fn enum_type(
        &mut self,
        scope: &str,
        descriptor: &prost_types::EnumDescriptorProto,
        file: usize,
    ) {
        let name = scoped(scope, descriptor.name());
        let values = descriptor
            .value
            .iter()
            .map(|value| Value {
                name: value.name().to_owned(),
                number: value.number(),
            })
            .collect();
        self.enum_files.push((name.clone(), file));
        self.enums.insert(name, values);
    }

    /// Reads a message and those nested in it, in gpb's order: the message, the extensions declared
    /// in it, its nested messages, then its enums.
    fn message(&mut self, scope: &str, descriptor: &DescriptorProto, file: usize, proto3: bool) {
        let name = scoped(scope, descriptor.name());
        let fields = message_fields(descriptor, proto3, &mut self.groups);
        self.messages.push(Read {
            name: name.clone(),
            file,
            fields,
            map_entry: descriptor
                .options
                .as_ref()
                .and_then(|options| options.map_entry)
                .unwrap_or(false),
        });
        self.extension_fields(&descriptor.extension, file, proto3);
        for nested in &descriptor.nested_type {
            self.message(&name, nested, file, proto3);
        }
        for enum_type in &descriptor.enum_type {
            self.enum_type(&name, enum_type, file);
        }
    }

    /// The fields of extensions file `file` declares, grouped by consecutive runs of one extendee,
    /// as gpb groups them.
    fn extension_fields(&mut self, extensions: &[FieldDescriptorProto], file: usize, proto3: bool) {
        let mut runs: Vec<(String, usize, Vec<Field>)> = Vec::new();
        for extension in extensions {
            let extendee = extension.extendee();
            let extendee = extendee.strip_prefix('.').unwrap_or(extendee).to_owned();
            let field = plain_field(extension, proto3, &mut self.groups);
            match runs.last_mut() {
                Some((last, _, fields)) if *last == extendee => fields.push(field),
                _ => runs.push((extendee, file, vec![field])),
            }
        }
        self.extensions.extend(runs);
    }

    fn finish(self) -> Defs {
        let Self {
            mut files,
            messages,
            extensions,
            enums,
            groups,
            ..
        } = self;
        // Map entries become the types of the fields that take them.
        let maps: HashMap<String, Type> = messages
            .iter()
            .filter(|message| message.map_entry)
            .filter_map(|message| match message.fields.as_slice() {
                [Field::Field { ty: key, .. }, Field::Field { ty: value, .. }] => Some((
                    message.name.clone(),
                    Type::Map(Box::new(key.clone()), Box::new(value.clone())),
                )),
                _ => None,
            })
            .collect();
        let message_files: HashMap<&str, usize> = messages
            .iter()
            .map(|message| (message.name.as_str(), message.file))
            .collect();
        let mut by_name: BTreeMap<String, Vec<Field>> = BTreeMap::new();
        let mut order = Vec::new();
        let mut group_order = Vec::new();
        for message in &messages {
            if maps.contains_key(&message.name) {
                continue;
            }
            order.push(message.name.clone());
            by_name.insert(message.name.clone(), message.fields.clone());
        }
        // Extensions extend the messages of their own file, after the messages' own fields; those
        // of other files are left out, as protoc-gen-trevrpc-gleam leaves them out.
        for (extendee, file, fields) in extensions {
            if message_files.get(extendee.as_str()) != Some(&file) {
                continue;
            }
            if let Some(extended) = by_name.get_mut(&extendee) {
                extended.extend(fields);
            }
        }
        for fields in by_name.values_mut() {
            for field in fields.iter_mut() {
                match field {
                    Field::Field { ty, .. } => map_type(ty, &maps),
                    Field::Oneof { fields, .. } => {
                        for (_, ty) in fields {
                            map_type(ty, &maps);
                        }
                    }
                }
            }
        }
        order.retain(|name| {
            if groups.contains(name) {
                group_order.push(name.clone());
                false
            } else {
                true
            }
        });
        let group_order: Vec<(String, Vec<Field>)> = group_order
            .into_iter()
            .map(|name| {
                let fields = by_name.remove(&name).unwrap_or_default();
                (name, fields)
            })
            .collect();
        for file in &mut files {
            file.contains
                .retain(|name| !maps.contains_key(name) && !groups.contains(name));
        }
        Defs {
            files,
            messages: by_name,
            message_order: order,
            enums,
            groups: group_order,
        }
    }
}

fn map_type(ty: &mut Type, maps: &HashMap<String, Type>) {
    if let Type::Msg(name) = ty
        && let Some(map) = maps.get(name)
    {
        *ty = map.clone();
    }
}

fn scoped(scope: &str, name: &str) -> String {
    if scope.is_empty() {
        name.to_owned()
    } else {
        format!("{scope}.{name}")
    }
}

/// A message's fields, its oneofs collected in the place of their first fields. A proto3
/// `optional` field, alone in its synthetic oneof, is a field of its own.
fn message_fields(
    descriptor: &DescriptorProto,
    proto3: bool,
    groups: &mut HashSet<String>,
) -> Vec<Field> {
    let mut counts: HashMap<i32, usize> = HashMap::new();
    for field in &descriptor.field {
        if let Some(index) = field.oneof_index {
            let count = counts.entry(index).or_default();
            *count = count.saturating_add(1);
        }
    }
    let mut fields: Vec<Field> = Vec::new();
    for field in &descriptor.field {
        let plain = plain_field(field, proto3, groups);
        let Some(index) = field.oneof_index else {
            fields.push(plain);
            continue;
        };
        let Field::Field {
            name,
            ty,
            occurrence,
            ..
        } = plain
        else {
            continue;
        };
        if proto3 && occurrence == Occurrence::Optional && counts.get(&index) == Some(&1) {
            fields.push(Field::Field {
                name,
                number: field.number(),
                ty,
                occurrence,
            });
            continue;
        }
        let oneof = usize::try_from(index)
            .ok()
            .and_then(|index| descriptor.oneof_decl.get(index))
            .map(|oneof| oneof.name().to_owned())
            .unwrap_or_default();
        let existing = fields.iter_mut().find_map(|field| match field {
            Field::Oneof { name, fields } if *name == oneof => Some(fields),
            _ => None,
        });
        match existing {
            Some(members) => members.push((name, ty)),
            None => fields.push(Field::Oneof {
                name: oneof,
                fields: vec![(name, ty)],
            }),
        }
    }
    fields
}

/// A field as gpb reads it, before oneofs.
fn plain_field(field: &FieldDescriptorProto, proto3: bool, groups: &mut HashSet<String>) -> Field {
    let type_name = field.type_name();
    let type_name = type_name.strip_prefix('.').unwrap_or(type_name).to_owned();
    let ty = match field.r#type {
        Some(TYPE_ENUM) => Type::Enum(type_name),
        Some(TYPE_GROUP) => {
            groups.insert(type_name.clone());
            Type::Group(type_name)
        }
        Some(other) if other != TYPE_MESSAGE => Type::Scalar(scalar(other)),
        // A message, or a type protoc leaves out, which only a message can be.
        _ => Type::Msg(type_name),
    };
    let occurrence = match field.label {
        Some(LABEL_REQUIRED) => Occurrence::Required,
        Some(LABEL_REPEATED) => Occurrence::Repeated,
        _ if proto3 && !field.proto3_optional() => Occurrence::Defaulty,
        _ => Occurrence::Optional,
    };
    Field::Field {
        name: field.name().to_owned(),
        number: field.number(),
        ty,
        occurrence,
    }
}

const fn scalar(ty: i32) -> Scalar {
    match ty {
        1 => Scalar::Double,
        2 => Scalar::Float,
        3 => Scalar::Int64,
        4 => Scalar::Uint64,
        6 => Scalar::Fixed64,
        7 => Scalar::Fixed32,
        8 => Scalar::Bool,
        9 => Scalar::String,
        12 => Scalar::Bytes,
        13 => Scalar::Uint32,
        15 => Scalar::Sfixed32,
        16 => Scalar::Sfixed64,
        17 => Scalar::Sint32,
        18 => Scalar::Sint64,
        _ => Scalar::Int32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The keys `gpb_lib:basenameify_ish/1` gives the paths after `./`, as the plugins give them
    /// to gpb.
    #[test]
    fn keys_are_gpbs() {
        assert_eq!(
            keys(&[
                "greeter.proto",
                "google/protobuf/descriptor.proto",
                "trevrpc/options.proto"
            ]),
            ["greeter", "descriptor", "options"]
        );
        assert_eq!(
            keys(&["a/thing.proto", "b/thing.proto"]),
            ["a/thing", "b/thing"]
        );
        assert_eq!(
            keys(&["options.proto", "trevrpc/options.proto"]),
            ["./options", "trevrpc/options"]
        );
        assert_eq!(
            keys(&["y/options.proto", "x/y/options.proto", "options.proto"]),
            ["./y/options", "x/y/options", "./options"]
        );
        // The same but for the extension: the keys keep it, and directories tell those apart that
        // are the same with it too.
        assert_eq!(
            keys(&["x.proto", "x.protodevel"]),
            ["x.proto", "x.protodevel"]
        );
        assert_eq!(
            keys(&["a/x.proto", "b/x.proto", "a/x.protodevel"]),
            ["a/x.proto", "b/x.proto", "x.protodevel"]
        );
        assert_eq!(
            keys(&["x.proto", "x.protodevel", "sub/x.proto"]),
            ["./x.proto", "x.protodevel", "sub/x.proto"]
        );
        // A leading dot is no extension.
        assert_eq!(keys(&[".hidden"]), [".hidden"]);
    }
}
