//! The code of one file: `plugin.js`'s `FileGenerator`, whose structure this follows method for
//! method, so that a change to one is easy to make to the other.

use std::collections::HashSet;

use super::file::{GeneratedFile, Printable, Symbol, js_doc, printables};
use super::paths::generate_file_path;
use super::registry::{EDITION_PROTO3, Field, Kind, Member, Message, Registry, Scalar, Value};
use super::text::json_string;
use super::{Options, Target};

/// Where generated code imports the codec runtime from.
const RUNTIME: &str = "@trevrpc/trevrpc-js/codec";

const VARINT: u32 = 0;
const FIXED64: u32 = 1;
const LENGTH_DELIMITED: u32 = 2;
const FIXED32: u32 = 5;

/// The wrapper types, which protobuf-es unboxes.
const WRAPPERS: [&str; 9] = [
    "google.protobuf.DoubleValue",
    "google.protobuf.FloatValue",
    "google.protobuf.Int64Value",
    "google.protobuf.UInt64Value",
    "google.protobuf.Int32Value",
    "google.protobuf.UInt32Value",
    "google.protobuf.BoolValue",
    "google.protobuf.StringValue",
    "google.protobuf.BytesValue",
];

/// How a scalar type is read and written: the `Reader` and `Writer` method, the wire type, the
/// packed method (when it has a dedicated one), and the test that a value of an implicit-presence
/// field is set, which matches the one protobuf-es makes.
#[derive(Clone, Copy)]
struct ScalarInfo {
    method: &'static str,
    wire: u32,
    packed: Option<&'static str>,
    is_set: IsSet,
    long: bool,
}

/// The test that an implicit-presence scalar is set.
#[derive(Clone, Copy)]
enum IsSet {
    /// Numbers, bigints and numeric strings: loose inequality matches 0, 0n and "0", as
    /// protobuf-es.
    Loose,
    /// Floats: `Object.is` tells -0, which is written, from 0, which is not.
    Float,
    Bool,
    String,
    Bytes,
}

impl IsSet {
    fn test(self, v: &str) -> String {
        match self {
            Self::Loose => format!("{v} != 0"),
            Self::Float => format!("!Object.is({v}, 0)"),
            Self::Bool => format!("{v} !== false"),
            Self::String => format!("{v} !== \"\""),
            Self::Bytes => format!("(!({v} instanceof Uint8Array) || {v}.byteLength > 0)"),
        }
    }
}

/// The `Scalars` table.
fn scalar_info(scalar: Scalar) -> Result<ScalarInfo, String> {
    let (method, wire, packed, is_set) = match scalar {
        Scalar::DOUBLE => ("double", FIXED64, Some("packedDouble"), IsSet::Float),
        Scalar::FLOAT => ("float", FIXED32, Some("packedFloat"), IsSet::Float),
        Scalar::INT64 => ("int64", VARINT, None, IsSet::Loose),
        Scalar::UINT64 => ("uint64", VARINT, None, IsSet::Loose),
        Scalar::INT32 => ("int32", VARINT, Some("packedInt32"), IsSet::Loose),
        Scalar::FIXED64 => ("fixed64", FIXED64, None, IsSet::Loose),
        Scalar::FIXED32 => ("fixed32", FIXED32, Some("packedFixed32"), IsSet::Loose),
        Scalar::BOOL => ("bool", VARINT, Some("packedBool"), IsSet::Bool),
        Scalar::STRING => ("string", LENGTH_DELIMITED, None, IsSet::String),
        Scalar::BYTES => ("bytes", LENGTH_DELIMITED, None, IsSet::Bytes),
        Scalar::UINT32 => ("uint32", VARINT, Some("packedUint32"), IsSet::Loose),
        Scalar::SFIXED32 => ("sfixed32", FIXED32, Some("packedSfixed32"), IsSet::Loose),
        Scalar::SFIXED64 => ("sfixed64", FIXED64, None, IsSet::Loose),
        Scalar::SINT32 => ("sint32", VARINT, Some("packedSint32"), IsSet::Loose),
        Scalar::SINT64 => ("sint64", VARINT, None, IsSet::Loose),
        Scalar(other) => return Err(format!("unknown scalar type {other}")),
    };
    Ok(ScalarInfo {
        method,
        wire,
        packed,
        is_set,
        long: method.ends_with("64"),
    })
}

fn tag_value(field_no: i32, wire_type: u32) -> u32 {
    field_no.cast_unsigned().wrapping_shl(3) | wire_type
}

/// The statement that writes a tag.
fn write_tag(field_no: i32, wire_type: u32) -> String {
    let tag = tag_value(field_no, wire_type);
    if tag < 0x80 {
        format!("w.byte({tag});")
    } else {
        format!("w.varint({tag});")
    }
}

/// The lines of a clause, each of printables.
type Lines = Vec<Vec<Printable>>;

pub struct FileGenerator<'a> {
    pub f: GeneratedFile,
    pub registry: &'a Registry,
    pub file: usize,
    pub target: Target,
    /// The files generated in this run.
    pub generated: &'a HashSet<usize>,
    pub options: &'a Options,
}

impl FileGenerator<'_> {
    fn ts(&self) -> bool {
        self.target == Target::Ts
    }

    /// A TypeScript annotation, printed only for the ts target.
    fn type_(&self, annotation: Vec<Printable>) -> Vec<Printable> {
        if self.ts() { annotation } else { Vec::new() }
    }

    /// An export of the codec runtime.
    fn rt(name: &str) -> Symbol {
        Symbol::new(name, RUNTIME, false)
    }

    pub fn generate(&mut self, messages: &[usize]) -> Result<(), String> {
        for &message in messages {
            if self.target == Target::Dts {
                self.declare_codec(message);
            } else if self.is_native(message) {
                self.generate_constructor(message)?;
                self.generate_reader(message)?;
                self.generate_writer(message)?;
                self.generate_codec(message);
            } else {
                self.generate_fallback(message);
                self.generate_codec(message);
            }
        }
        for service in 0..self.registry.file(self.file).services.len() {
            self.generate_service_codecs(service);
        }
        Ok(())
    }

    /// Whether generated code reads and writes `message`. Only proto3 messages qualify: other
    /// editions have closed enums, groups, required fields and defaults on the prototype chain.
    /// Wrapper fields, which protobuf-es unboxes, and Struct fields, which it represents as JSON
    /// objects, are left to protobuf-es too.
    fn is_native(&self, message: usize) -> bool {
        let desc = self.registry.message(message);
        if self.registry.file(desc.file).edition != EDITION_PROTO3 {
            return false;
        }
        desc.fields.iter().all(|field| {
            let Some(r#type) = field.message() else {
                return true;
            };
            let r#type = self.registry.message(r#type);
            if matches!(field.kind, Kind::Singular(Value::Message(_)))
                && field.oneof.is_none()
                && is_wrapper(r#type)
            {
                return false;
            }
            r#type.type_name != "google.protobuf.Struct"
                || desc.type_name == "google.protobuf.Value"
        })
    }

    /// The base name of a message's generated symbols: protoc-gen-es's name for its type.
    fn name(&self, message: usize) -> &str {
        &self.registry.message(message).shape_name
    }

    fn codec_name(&self, message: usize) -> String {
        format!("{}Codec", self.name(message))
    }

    /// The schema of a message, imported from protoc-gen-es's file: `importSchema`.
    fn import_schema(&self, message: usize, type_only: bool) -> Symbol {
        let desc = self.registry.message(message);
        let file = self.registry.file(desc.file);
        // protoplugin looks for a file to generate of the same name.
        let generated = self
            .generated
            .iter()
            .any(|&generated| self.registry.file(generated).name == file.name);
        let from = generate_file_path(
            &file.proto_name,
            &file.name,
            self.options.bootstrap_wkt,
            generated,
            &self.options.map_imports,
        );
        Symbol::new(desc.schema_name.clone(), from, type_only)
    }

    /// The codec of a message of another generated file.
    fn import_codec(&self, message: usize) -> Symbol {
        let file = self.registry.message(message).file;
        Symbol::new(
            self.codec_name(message),
            format!("./{}_trevrpc.js", self.registry.file(file).name),
            false,
        )
    }

    /// Whether a message is in this file, or in another file generated in this run.
    fn file_of(&self, message: usize) -> usize {
        self.registry.message(message).file
    }

    /// How generated code reads (`read`) or writes (`write`) a message of `type`: its generated
    /// function in this file, the codec of another generated file, or protobuf-es. Returns the
    /// printables of a call, given the printables of the arguments.
    fn call(&self, kind: &str, r#type: usize, args: Vec<Printable>) -> Vec<Printable> {
        let mut out = Vec::new();
        if self.file_of(r#type) == self.file {
            out.push(Printable::from(format!("${kind}{}(", self.name(r#type))));
        } else if self.generated.contains(&self.file_of(r#type)) {
            out.push(Printable::from(self.import_codec(r#type)));
            out.push(Printable::from(format!(".{kind}(")));
        } else {
            let fallback = if kind == "read" {
                "readMessage"
            } else {
                "writeMessage"
            };
            out.extend(printables![
                Self::rt(fallback),
                "(",
                self.import_schema(r#type, false),
                ", "
            ]);
        }
        out.extend(args);
        out.push(Printable::from(")"));
        out
    }

    /// The zero value of a scalar field, as protobuf-es creates it.
    fn scalar_zero(r#type: Scalar, long_as_string: bool) -> Result<Vec<Printable>, String> {
        Ok(match r#type {
            Scalar::STRING => printables!["\"\""],
            Scalar::BOOL => printables!["false"],
            Scalar::BYTES => printables![Self::rt("EmptyBytes")],
            _ if scalar_info(r#type)?.long => {
                if long_as_string {
                    printables!["\"0\""]
                } else {
                    printables![Self::rt("Int64Zero")]
                }
            }
            _ => printables!["0"],
        })
    }

    /// The expression that reads a scalar value.
    fn read_scalar(r#type: Scalar, long_as_string: bool) -> Result<String, String> {
        let ScalarInfo { method, long, .. } = scalar_info(r#type)?;
        Ok(if long && long_as_string {
            format!("String(r.{method}())")
        } else {
            format!("r.{method}()")
        })
    }

    /// The number of an enum's first value, the zero value of its fields.
    fn enum_zero(&self, enumeration: usize) -> Result<i32, String> {
        let desc = self.registry.enumeration(enumeration);
        desc.values
            .first()
            .copied()
            .ok_or_else(|| format!("enum {} has no values", desc.type_name))
    }

    // ------------------------------------------------------------------------------------ decode

    /// A constructor that lays out properties exactly as `create()` does: members in declaration
    /// order, zero values for implicit scalars, lists and maps, and no property for message
    /// fields and scalars with explicit presence until they are set.
    fn generate_constructor(&mut self, message: usize) -> Result<(), String> {
        let desc = self.registry.message(message);
        let mut assignments: Lines = vec![printables![format!(
            "this.$typeName = {};",
            json_string(&desc.type_name)
        )]];
        for member in &desc.members {
            let field = match *member {
                Member::Oneof(oneof) => {
                    let name = desc
                        .oneofs
                        .get(oneof)
                        .map(|oneof| oneof.local_name.as_str())
                        .unwrap_or_default();
                    assignments.push(printables![format!("this.{name} = {{ case: undefined }};")]);
                    continue;
                }
                Member::Field(field) => desc.fields.get(field),
            };
            let Some(field) = field else { continue };
            let name = &field.local_name;
            match field.kind {
                Kind::List(_) => {
                    assignments.push(printables![format!("this.{name} = new Array();")]);
                }
                Kind::Map { .. } => assignments.push(printables![format!("this.{name} = {{}};")]),
                Kind::Singular(Value::Enum(enumeration)) if is_implicit(field) => {
                    let zero = self.enum_zero(enumeration)?;
                    assignments.push(printables![format!("this.{name} = {zero};")]);
                }
                Kind::Singular(Value::Scalar(scalar)) if is_implicit(field) => {
                    let mut assignment = printables![format!("this.{name} = ")];
                    assignment.extend(Self::scalar_zero(scalar, field.long_as_string)?);
                    assignment.push(Printable::from(";"));
                    assignments.push(assignment);
                }
                // Singular message fields are absent from a new message.
                Kind::Singular(_) => {}
            }
        }
        let ctor = format!("${}", self.name(message));
        let mut head = printables!["function ", &ctor, "("];
        head.extend(self.type_(printables!["this: any"]));
        head.push(Printable::from(") {"));
        self.f.print(head);
        for assignment in assignments {
            let mut line = printables!["  "];
            line.extend(assignment);
            self.f.print(line);
        }
        self.f.print(printables!["}"]);
        self.f.print(printables![
            &ctor,
            ".prototype = Object.prototype; // plain objects, as create() makes"
        ]);
        self.f.print(Vec::new());
        Ok(())
    }

    /// Opens the function that reads a message: `$read<name>(r, end, depth, into)`.
    fn print_read_head(&mut self, name: &str) {
        let mut line = printables!["function $read", name, "(r"];
        line.extend(self.type_(printables![": ", Self::rt("Reader")]));
        line.push(Printable::from(", end"));
        line.extend(self.type_(printables![": number"]));
        line.push(Printable::from(", depth"));
        line.extend(self.type_(printables![": number"]));
        line.push(Printable::from(", into"));
        line.extend(self.type_(printables!["?: any"]));
        line.push(Printable::from(")"));
        line.extend(self.type_(printables![": any"]));
        line.push(Printable::from(" {"));
        self.f.print(line);
    }

    /// Opens the function that writes a message: `$write<name>(w, m)`.
    fn print_write_head(&mut self, name: &str) {
        let mut line = printables!["function $write", name, "(w"];
        line.extend(self.type_(printables![": ", Self::rt("Writer")]));
        line.push(Printable::from(", m"));
        line.extend(self.type_(printables![": any"]));
        line.push(Printable::from(")"));
        line.extend(self.type_(printables![": void"]));
        line.push(Printable::from(" {"));
        self.f.print(line);
    }

    fn generate_reader(&mut self, message: usize) -> Result<(), String> {
        let registry = self.registry;
        let desc = registry.message(message);
        let name = self.name(message).to_owned();
        self.print_read_head(&name);
        self.f.print(printables![
            "  if (depth >= ",
            Self::rt("RecursionLimit"),
            ") ",
            Self::rt("depthError"),
            "(",
            json_string(&desc.type_name),
            ");"
        ]);
        let mut line = printables!["  const m"];
        line.extend(self.type_(printables![": any"]));
        line.push(Printable::from(" = into ?? new "));
        line.push(Printable::from(if self.ts() {
            format!("(${name} as any)")
        } else {
            format!("${name}")
        }));
        line.push(Printable::from("();"));
        self.f.print(line);
        self.f.print(printables!["  while (r.pos < end) {"]);
        self.f.print(printables!["    const tag = r.tag();"]);
        self.f.print(printables!["    switch (tag) {"]);
        for field in &desc.fields {
            for clause in self.decode_cases(desc, field)? {
                let mut line = printables!["      "];
                line.extend(clause);
                self.f.print(line);
            }
        }
        for text in [
            "      default:",
            "        r.unknown(m, tag, depth);",
            "    }",
            "  }",
            "  r.checkEnd(end);",
            "  return m;",
            "}",
        ] {
            self.f.print(printables![text]);
        }
        self.f.print(Vec::new());
        Ok(())
    }

    /// The `case` clauses that read one field, as lines of printables.
    fn decode_cases(&self, message: &Message, field: &Field) -> Result<Lines, String> {
        let no = field.number;
        let local = &field.local_name;
        let target = format!("m.{local}");
        let oneof = oneof_name(message, field);
        let assign = |value: Vec<Printable>| -> Vec<Printable> {
            let (head, tail) = if let Some(oneof) = oneof {
                (format!("m.{oneof} = {{ case: \"{local}\", value: "), " };")
            } else {
                (format!("{target} = "), ";")
            };
            let mut out = printables![head];
            out.extend(value);
            out.push(Printable::from(tail));
            out
        };
        let clause = |tag: u32, value: Vec<Printable>| -> Vec<Printable> {
            let mut out = printables![format!("case {tag}: ")];
            out.extend(assign(value));
            out.push(Printable::from(" break;"));
            out
        };

        Ok(match field.kind {
            Kind::Singular(Value::Enum(_)) => {
                vec![clause(tag_value(no, VARINT), printables!["r.int32()"])]
            }
            Kind::Singular(Value::Scalar(scalar)) => {
                let ScalarInfo { wire, .. } = scalar_info(scalar)?;
                let value = Self::read_scalar(scalar, field.long_as_string)?;
                vec![clause(tag_value(no, wire), printables![value])]
            }
            Kind::Singular(Value::Message(r#type)) => {
                // Another occurrence of a singular message field merges into it.
                let into = match oneof {
                    Some(oneof) => {
                        format!("m.{oneof}.case === \"{local}\" ? m.{oneof}.value : undefined")
                    }
                    None => target.clone(),
                };
                let read = self.call(
                    "read",
                    r#type,
                    printables![format!("r, r.lenEnd(), depth + 1, {into}")],
                );
                vec![clause(tag_value(no, LENGTH_DELIMITED), read)]
            }
            Kind::List(value) => self.decode_list_cases(field, value, &target)?,
            Kind::Map { key, value } => self.decode_map_case(field, key, value, &target)?,
        })
    }

    fn decode_list_cases(
        &self,
        field: &Field,
        value: Value,
        target: &str,
    ) -> Result<Lines, String> {
        let no = field.number;
        let r#type = match value {
            Value::Message(r#type) => {
                let read = self.call(
                    "read",
                    r#type,
                    printables!["r, r.lenEnd(), depth + 1, undefined"],
                );
                let mut line = printables![format!(
                    "case {}: {target}.push(",
                    tag_value(no, LENGTH_DELIMITED)
                )];
                line.extend(read);
                line.push(Printable::from("); break;"));
                return Ok(vec![line]);
            }
            Value::Enum(_) => Scalar::INT32,
            Value::Scalar(scalar) => scalar,
        };
        let long_as_string = matches!(value, Value::Scalar(_)) && field.long_as_string;
        let ScalarInfo {
            method,
            wire,
            packed,
            long,
            ..
        } = scalar_info(r#type)?;
        let one = printables![format!(
            "case {}: {target}.push({}); break;",
            tag_value(no, wire),
            Self::read_scalar(r#type, long_as_string)?
        )];
        if wire == LENGTH_DELIMITED {
            return Ok(vec![one]);
        }
        // Parsers accept both encodings of a repeated scalar, packed or not.
        let packed_read = if long {
            format!("r.packedLong({target}, r.{method}, {long_as_string});")
        } else {
            format!("r.{}({target});", packed.unwrap_or("undefined"))
        };
        Ok(vec![
            one,
            printables![format!(
                "case {}: {packed_read} break;",
                tag_value(no, LENGTH_DELIMITED)
            )],
        ])
    }

    fn decode_map_case(
        &self,
        field: &Field,
        key: Scalar,
        value: Value,
        target: &str,
    ) -> Result<Lines, String> {
        let no = field.number;
        let key_info = scalar_info(key)?;
        // Map keys and values are read as protobuf-es reads them: 64-bit integers never as
        // strings.
        let (read_value, zero_value, value_tag) = match value {
            Value::Message(r#type) => (
                // Another value in one entry merges into the first, as for any message field.
                self.call("read", r#type, printables!["r, r.lenEnd(), depth + 1, v"]),
                printables![
                    Self::rt("emptyMessage"),
                    "(",
                    self.import_schema(r#type, false),
                    ")"
                ],
                tag_value(2, LENGTH_DELIMITED),
            ),
            Value::Enum(enumeration) => (
                printables!["r.int32()"],
                printables![self.enum_zero(enumeration)?.to_string()],
                tag_value(2, VARINT),
            ),
            Value::Scalar(scalar) => (
                printables![Self::read_scalar(scalar, false)?],
                // Bytes values get an instance each, as in protobuf-es.
                if scalar == Scalar::BYTES {
                    printables!["new Uint8Array(0)"]
                } else {
                    Self::scalar_zero(scalar, false)?
                },
                tag_value(2, scalar_info(scalar)?.wire),
            ),
        };
        let mut set = if key == Scalar::STRING {
            printables![Self::rt("setMapEntry"), format!("({target}, k, v);")]
        } else {
            let mut set = printables![format!("{target}[k")];
            set.extend(self.type_(printables![" as any"]));
            set.push(Printable::from("] = v;"));
            set
        };
        let mut key_line = printables!["  let k"];
        key_line.extend(self.type_(printables![": any"]));
        key_line.push(Printable::from(" = "));
        key_line.extend(Self::scalar_zero(key, false)?);
        key_line.push(Printable::from(";"));
        let mut value_line = printables!["  let v"];
        value_line.extend(self.type_(printables![": any"]));
        value_line.push(Printable::from(" = undefined;"));
        let mut read_line = printables![format!("    else if (t === {value_tag}) v = ")];
        read_line.extend(read_value);
        read_line.push(Printable::from(";"));
        let mut zero_line = printables!["  if (v === undefined) v = "];
        zero_line.extend(zero_value);
        zero_line.push(Printable::from(";"));
        set.insert(0, Printable::from("  "));
        Ok(vec![
            printables![format!("case {}: {{", tag_value(no, LENGTH_DELIMITED))],
            printables!["  const e = r.lenEnd();"],
            key_line,
            value_line,
            printables!["  while (r.pos < e) {"],
            printables!["    const t = r.tag();"],
            printables![format!(
                "    if (t === {}) k = {};",
                tag_value(1, key_info.wire),
                Self::read_scalar(key, false)?
            )],
            read_line,
            printables!["    else r.skipTag(t, depth);"],
            printables!["  }"],
            printables!["  r.checkEnd(e);"],
            zero_line,
            set,
            printables!["  break;"],
            printables!["}"],
        ])
    }

    // ------------------------------------------------------------------------------------ encode

    fn generate_writer(&mut self, message: usize) -> Result<(), String> {
        let registry = self.registry;
        let desc = registry.message(message);
        let name = self.name(message).to_owned();
        self.print_write_head(&name);
        // As protobuf-es, which rejects a message of another type unless the type has no fields.
        if !desc.fields.is_empty() {
            let type_name = json_string(&desc.type_name);
            self.f.print(printables![
                format!("  if (m.$typeName !== {type_name}) "),
                Self::rt("foreignError"),
                format!("({type_name}, m);")
            ]);
        }
        // In field number order, as protobuf-es writes them.
        let mut fields: Vec<&Field> = desc.fields.iter().collect();
        fields.sort_by_key(|field| field.number);
        for field in fields {
            for statement in self.encode_field(desc, field)? {
                let mut line = printables!["  "];
                line.extend(statement);
                self.f.print(line);
            }
        }
        self.f.print(printables![
            "  if (m.$unknown !== undefined) w.unknown(m.$unknown);"
        ]);
        self.f.print(printables!["}"]);
        self.f.print(Vec::new());
        Ok(())
    }

    /// The statements that write one field, as lines of printables.
    fn encode_field(&self, message: &Message, field: &Field) -> Result<Lines, String> {
        let no = field.number;
        let local = &field.local_name;
        let oneof = oneof_name(message, field);
        // A oneof member is written when its case is selected, and its value is `.value`.
        let value = match oneof {
            Some(oneof) => format!("m.{oneof}.value"),
            None => format!("m.{local}"),
        };
        let guard = |condition: &str| match oneof {
            Some(oneof) => format!("if (m.{oneof}.case === \"{local}\")"),
            None => format!("if ({condition})"),
        };

        Ok(match field.kind {
            Kind::Singular(Value::Enum(enumeration)) => {
                let condition = if is_implicit(field) {
                    format!("{value} !== {}", self.enum_zero(enumeration)?)
                } else {
                    format!("{value} !== undefined")
                };
                vec![printables![format!(
                    "{} {{ {} w.int32({value}); }}",
                    guard(&condition),
                    write_tag(no, VARINT)
                )]]
            }
            Kind::Singular(Value::Scalar(scalar)) => {
                let ScalarInfo {
                    method,
                    wire,
                    is_set,
                    ..
                } = scalar_info(scalar)?;
                let condition = if is_implicit(field) {
                    is_set.test(&value)
                } else {
                    format!("{value} !== undefined")
                };
                vec![printables![format!(
                    "{} {{ {} w.{method}({value}); }}",
                    guard(&condition),
                    write_tag(no, wire)
                )]]
            }
            Kind::Singular(Value::Message(r#type)) => {
                let write = self.call("write", r#type, printables![format!("w, {value}")]);
                let mut line = printables![format!(
                    "{} {{ {} const s = w.fork(); ",
                    guard(&format!("{value} !== undefined")),
                    write_tag(no, LENGTH_DELIMITED)
                )];
                line.extend(write);
                line.push(Printable::from("; w.join(s); }"));
                vec![line]
            }
            Kind::List(element) => self.encode_list(field, element, &format!("m.{local}"))?,
            Kind::Map { key, value } => {
                self.encode_map(field, key, value, &format!("m.{local}"))?
            }
        })
    }

    fn encode_list(&self, field: &Field, element: Value, list: &str) -> Result<Lines, String> {
        let no = field.number;
        let r#type = match element {
            Value::Message(r#type) => {
                let write = self.call("write", r#type, printables!["w, a[i]"]);
                let mut line = printables![format!(
                    "for (let i = 0, a = {list}; i < a.length; i++) {{ {} const s = w.fork(); ",
                    write_tag(no, LENGTH_DELIMITED)
                )];
                line.extend(write);
                line.push(Printable::from("; w.join(s); }"));
                return Ok(vec![line]);
            }
            Value::Enum(_) => Scalar::INT32,
            Value::Scalar(scalar) => scalar,
        };
        let ScalarInfo {
            method,
            wire,
            packed,
            long,
            ..
        } = scalar_info(r#type)?;
        if !is_packed(field, element) {
            return Ok(vec![printables![format!(
                "for (let i = 0, a = {list}; i < a.length; i++) {{ {} w.{method}(a[i]); }}",
                write_tag(no, wire)
            )]]);
        }
        let write = if long {
            format!("w.packedLong({list}, w.{method});")
        } else {
            format!("w.{}({list});", packed.unwrap_or("undefined"))
        };
        Ok(vec![printables![format!(
            "if ({list}.length > 0) {{ {} {write} }}",
            write_tag(no, LENGTH_DELIMITED)
        )]])
    }

    fn encode_map(
        &self,
        field: &Field,
        key: Scalar,
        value: Value,
        record: &str,
    ) -> Result<Lines, String> {
        let no = field.number;
        let key_info = scalar_info(key)?;
        // Keys are strings in the record; converted back as protobuf-es converts them.
        let key_value = match key {
            Scalar::STRING => printables!["k"],
            Scalar::BOOL => printables![Self::rt("boolKey"), "(k)"],
            Scalar::UINT64 | Scalar::FIXED64 => printables![Self::rt("uint64Key"), "(k)"],
            Scalar::INT64 | Scalar::SFIXED64 | Scalar::SINT64 => {
                printables![Self::rt("int64Key"), "(k)"]
            }
            _ => printables![Self::rt("intKey"), "(k)"],
        };
        let write_value = match value {
            Value::Message(r#type) => {
                let mut out = printables![format!(
                    "{} const s2 = w.fork(); ",
                    write_tag(2, LENGTH_DELIMITED)
                )];
                out.extend(self.call("write", r#type, printables!["w, o[k]"]));
                out.push(Printable::from("; w.join(s2);"));
                out
            }
            Value::Enum(_) | Value::Scalar(_) => {
                let r#type = match value {
                    Value::Scalar(scalar) => scalar,
                    _ => Scalar::INT32,
                };
                let ScalarInfo { method, wire, .. } = scalar_info(r#type)?;
                printables![format!("{} w.{method}(o[k]);", write_tag(2, wire))]
            }
        };
        let mut record_line = printables!["  const o"];
        record_line.extend(self.type_(printables![": any"]));
        record_line.push(Printable::from(format!(
            " = {record}, ks = Object.keys(o);"
        )));
        let mut entry = printables![format!(
            "    {} const s = w.fork(); {} w.{}(",
            write_tag(no, LENGTH_DELIMITED),
            write_tag(1, key_info.wire),
            key_info.method
        )];
        entry.extend(key_value);
        entry.push(Printable::from("); "));
        entry.extend(write_value);
        entry.push(Printable::from(" w.join(s);"));
        Ok(vec![
            printables!["{"],
            record_line,
            printables!["  for (let i = 0; i < ks.length; i++) {"],
            printables!["    const k = ks[i];"],
            entry,
            printables!["  }"],
            printables!["}"],
        ])
    }

    // ------------------------------------------------------------------------------------ codecs

    /// Reads and writes a message the generator leaves to protobuf-es.
    fn generate_fallback(&mut self, message: usize) {
        let name = self.name(message).to_owned();
        let schema = self.import_schema(message, false);
        self.print_read_head(&name);
        self.f.print(printables![
            "  return ",
            Self::rt("readMessage"),
            "(",
            schema.clone(),
            ", r, end, depth, into);"
        ]);
        self.f.print(printables!["}"]);
        self.f.print(Vec::new());
        self.print_write_head(&name);
        self.f.print(printables![
            "  ",
            Self::rt("writeMessage"),
            "(",
            schema,
            ", w, m);"
        ]);
        self.f.print(printables!["}"]);
        self.f.print(Vec::new());
    }

    fn generate_codec(&mut self, message: usize) {
        let name = self.name(message).to_owned();
        let type_name = &self.registry.message(message).type_name;
        self.f
            .print(printables![js_doc(&format!("The codec of {type_name}."))]);
        let schema = self.import_schema(message, false);
        self.f.print(vec![
            Printable::Export {
                declaration: "const",
                name: self.codec_name(message),
            },
            Printable::from(" = /* @__PURE__ */ "),
            Printable::from(Self::rt("defineCodec")),
            Printable::from("("),
            Printable::from(schema),
            Printable::from(format!(", $read{name}, $write{name});")),
        ]);
        self.f.print(Vec::new());
    }

    fn declare_codec(&mut self, message: usize) {
        let type_name = &self.registry.message(message).type_name;
        self.f
            .print(printables![js_doc(&format!("The codec of {type_name}."))]);
        let schema = self.import_schema(message, true);
        self.f.print(vec![
            Printable::Export {
                declaration: "declare const",
                name: self.codec_name(message),
            },
            Printable::from(": "),
            Printable::from(Symbol::new("MessageCodec", RUNTIME, true)),
            Printable::from("<typeof "),
            Printable::from(schema),
            Printable::from(">;"),
        ]);
        self.f.print(Vec::new());
    }

    /// The codecs of the request and response types of a service, which `createClient()` takes
    /// as its `codecs` option. Types without a generated codec, such as the well-known types, are
    /// left out, and protobuf-es encodes and decodes them.
    fn generate_service_codecs(&mut self, service: usize) {
        let registry = self.registry;
        let Some(desc) = registry.file(self.file).services.get(service) else {
            return;
        };
        let mut types: Vec<usize> = Vec::new();
        for method in &desc.methods {
            for r#type in [method.input, method.output] {
                if self.generated.contains(&self.file_of(r#type)) && !types.contains(&r#type) {
                    types.push(r#type);
                }
            }
        }
        let name = format!("{}Codecs", desc.schema_name);
        self.f.print(printables![js_doc(&format!(
            "The codecs of the requests and responses of {}.",
            desc.type_name
        ))]);
        let codec_type = Symbol::new("MessageCodec", RUNTIME, true);
        if self.target == Target::Dts {
            self.f.print(vec![
                Printable::Export {
                    declaration: "declare const",
                    name,
                },
                Printable::from(": readonly "),
                Printable::from(codec_type),
                Printable::from("[];"),
            ]);
            self.f.print(Vec::new());
            return;
        }
        let mut codecs = Vec::new();
        for r#type in types {
            if !codecs.is_empty() {
                codecs.push(Printable::from(", "));
            }
            codecs.push(if self.file_of(r#type) == self.file {
                Printable::from(self.codec_name(r#type))
            } else {
                Printable::from(self.import_codec(r#type))
            });
        }
        let mut line = vec![Printable::Export {
            declaration: "const",
            name,
        }];
        line.extend(self.type_(printables![": readonly ", codec_type, "[]"]));
        line.push(Printable::from(" = ["));
        line.extend(codecs);
        line.push(Printable::from("];"));
        self.f.print(line);
        self.f.print(Vec::new());
    }
}

/// Whether `message` is one of the wrapper types, which protobuf-es unboxes: `isWrapperDesc`.
fn is_wrapper(message: &Message) -> bool {
    WRAPPERS.contains(&message.type_name.as_str())
        && message.fields.first().is_some_and(|field| {
            matches!(field.kind, Kind::Singular(Value::Scalar(_)))
                && field.name == "value"
                && field.number == 1
        })
}

/// Whether a singular field of a proto3 message has implicit presence, which is all the generator
/// reads presence for: fields in a oneof, proto3 optional fields and message fields have explicit
/// presence, as protobuf-es works it out.
const fn is_implicit(field: &Field) -> bool {
    field.oneof.is_none()
        && !field.proto3_optional
        && !matches!(field.kind, Kind::Singular(Value::Message(_)))
}

/// Whether a repeated field of a proto3 message is packed, which length-delimited types can't be:
/// the `packed` option, or else proto3's default, packed.
fn is_packed(field: &Field, element: Value) -> bool {
    match element {
        Value::Message(_) | Value::Scalar(Scalar::STRING | Scalar::BYTES) => false,
        Value::Enum(_) | Value::Scalar(_) => field.packed_option.unwrap_or(true),
    }
}

/// The `localName` of the oneof a field is in.
fn oneof_name<'a>(message: &'a Message, field: &Field) -> Option<&'a str> {
    field
        .oneof
        .and_then(|oneof| message.oneofs.get(oneof))
        .map(|oneof| oneof.local_name.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_are_written_as_bytes_while_they_fit_in_one() {
        assert_eq!(write_tag(15, LENGTH_DELIMITED), "w.byte(122);");
        assert_eq!(write_tag(16, VARINT), "w.varint(128);");
        assert_eq!(tag_value(536_870_911, FIXED32), 4_294_967_293);
    }
}
