//! The clients of Python code, for the messages protoc-gen-py generates. It was ported from
//! `protoc-gen-trevrpc-py` (`trevrpc-py/protoc-gen-trevrpc-py`), and from the parts of
//! protobuf-py's plugin framework that plugin uses, whose options, errors, file names and content
//! it keeps byte for byte: `tests/py/expected` in the code generator holds the plugin's output.
//!
//! For each requested file with services it writes `<file>_trevrpc.py`, next to protoc-gen-py's
//! `<file>_pb.py`: a `Method` descriptor per method, carrying its `(trevrpc.method)` options, and a
//! client class per service whose methods call them on a `trevrpc.Channel`.

mod file;
mod names;
mod options;
mod stdlib;

use std::collections::HashMap;

use prost::Message;
use prost_types::{DescriptorProto, FileDescriptorProto, ServiceDescriptorProto, SourceCodeInfo};

use crate::schema::{COMPRESSION_MESSAGE, COMPRESSION_STREAM, Delivery, MAX_URGENCY, Marks};
use crate::{
    EDITION_2026, EDITION_PROTO2, FEATURE_PROTO3_OPTIONAL, FEATURE_SUPPORTS_EDITIONS, Response,
};
use file::{File, Ident, MessageRef, Part};
use names::{
    escape_class_name, escape_proto_module_component, escape_public_identifier, is_keyword,
    python_rstrip, python_splitlines, snake_case,
};
use options::Options;

/// The features the generator's responses declare, as protobuf-py's framework's do: proto3
/// optional fields and editions.
pub const FEATURES: u64 = FEATURE_PROTO3_OPTIONAL | FEATURE_SUPPORTS_EDITIONS;
/// The oldest edition it supports, protobuf-py's `minimum_supported_edition`.
pub const MINIMUM_EDITION: i32 = EDITION_PROTO2;
/// The latest edition it supports, protobuf-py's `maximum_supported_edition`.
pub const MAXIMUM_EDITION: i32 = EDITION_2026;

/// `Edition.EDITION_PROTO3`.
const EDITION_PROTO3: i32 = 999;
/// `Edition.EDITION_UNSTABLE`, which protobuf-py reads as its latest edition.
const EDITION_UNSTABLE: i32 = 9999;

/// The plugin's name, which the files' preamble names.
const PLUGIN: &str = "protoc-gen-trevrpc-py";
/// The plugin's `pyproject.toml`, whose version the files' preamble names, so that the release
/// that bumps it bumps this generator's too.
const PYPROJECT: &str = include_str!("../../../../trevrpc-py/protoc-gen-trevrpc-py/pyproject.toml");

/// The runtime's module, and the `typing` names the files use.
const TREVRPC: &str = "trevrpc";
const TYPING: &str = "typing";

/// Generates the clients of the requested files: takes an encoded `CodeGeneratorRequest` and
/// returns an encoded `CodeGeneratorResponse`.
///
/// # Errors
///
/// A request that can't be decoded. Errors in the request, such as a bad option, go in the
/// response, as they do from the plugin, which reports the exception that stopped it: this
/// generator reports the traceback's last line, `ValueError: <message>`, and its line feed.
pub fn generate(request: &[u8]) -> Result<Vec<u8>, String> {
    let marks = Marks::from_request(request)
        .map_err(|error| format!("decode CodeGeneratorRequest: {error}"))?;
    let editions = mirror::Request::decode(request)
        .map_err(|error| format!("decode CodeGeneratorRequest: {error}"))?;
    let request = Request::decode(request)
        .map_err(|error| format!("decode CodeGeneratorRequest: {error}"))?;
    // As the framework does, only a response with files declares what the generator supports.
    let response = match respond(&request, &editions, &marks) {
        Ok(file) => Response {
            supported_features: Some(FEATURES),
            minimum_edition: Some(MINIMUM_EDITION),
            maximum_edition: Some(MAXIMUM_EDITION),
            file,
            ..Response::default()
        },
        Err(error) => Response {
            error: Some(format!("ValueError: {error}\n")),
            ..Response::default()
        },
    };
    Ok(response.encode_to_vec())
}

/// The plugin's version, from its `pyproject.toml`.
fn version() -> Result<&'static str, String> {
    PYPROJECT
        .lines()
        .find_map(|line| line.strip_prefix("version = \""))
        .and_then(|rest| rest.strip_suffix('"'))
        .ok_or_else(|| "protoc-gen-trevrpc-py's pyproject.toml has no version".to_owned())
}

/// What the generator reads of a `CodeGeneratorRequest`, `source_file_descriptors` included, which
/// `prost-types` lacks.
#[derive(Clone, PartialEq, Message)]
struct Request {
    #[prost(string, repeated, tag = "1")]
    file_to_generate: Vec<String>,
    #[prost(string, optional, tag = "2")]
    parameter: Option<String>,
    #[prost(message, repeated, tag = "15")]
    proto_file: Vec<FileDescriptorProto>,
    #[prost(message, repeated, tag = "17")]
    source_file_descriptors: Vec<FileDescriptorProto>,
}

/// The generated files, in the order the plugin generates them.
fn respond(
    request: &Request,
    editions: &mirror::Request,
    marks: &Marks,
) -> Result<Vec<prost_types::compiler::code_generator_response::File>, String> {
    let parameter = request.parameter.as_deref().unwrap_or_default();
    let options = Options::parse(parameter)?;
    check_editions(request, editions)?;

    // The descriptors protobuf-py builds its registry from: each file's source descriptor, with
    // its source-retention options, when the request has one.
    let files: Vec<&FileDescriptorProto> = request
        .proto_file
        .iter()
        .map(|file| {
            request
                .source_file_descriptors
                .iter()
                .find(|source| source.name == file.name)
                .unwrap_or(file)
        })
        .collect();
    let messages = index_messages(&files, options.escape_module_with_hash);
    let preamble_options = Preamble {
        version: version()?,
        parameter,
        no_fmt_off: options.no_fmt_off,
    };

    // Each path once, at its first place, with the content of the last file to take it.
    let mut generated: Vec<(String, String)> = Vec::new();
    for (index, file) in files.iter().enumerate() {
        let name = file.name();
        if !request
            .file_to_generate
            .iter()
            .any(|generate| generate == name)
        {
            continue;
        }
        for (service_index, service) in file.service.iter().enumerate() {
            validate_options(file, service, service_index, index, marks)?;
        }
        if file.service.is_empty() {
            continue;
        }
        let module = module_for_file(name, "_trevrpc", options.escape_module_with_hash);
        let path = format!("{}.py", output_path(&module));
        let mut out = File::new(path, module, &request.file_to_generate, &options);
        let generator = FileGenerator {
            file,
            index,
            messages: &messages,
            marks,
        };
        generator.generate(&mut out)?;
        let content = out.write(&preamble_options.text(name));
        let path = out.path().to_owned();
        match generated.iter_mut().find(|(other, _)| *other == path) {
            Some((_, existing)) => *existing = content,
            None => generated.push((path, content)),
        }
    }
    Ok(generated
        .into_iter()
        .map(
            |(name, content)| prost_types::compiler::code_generator_response::File {
                name: Some(name),
                content: Some(content),
                ..Default::default()
            },
        )
        .collect())
}

/// `_Schema`'s check that every requested file's edition is one protobuf-py supports.
fn check_editions(request: &Request, editions: &mirror::Request) -> Result<(), String> {
    for file in &editions.proto_file {
        let name = file.name.as_deref().unwrap_or_default();
        if !request
            .file_to_generate
            .iter()
            .any(|generate| generate == name)
        {
            continue;
        }
        let file = editions
            .source_file_descriptors
            .iter()
            .find(|source| source.name == file.name)
            .unwrap_or(file);
        let edition = match file.syntax.as_deref().unwrap_or_default() {
            "" | "proto2" => EDITION_PROTO2,
            "proto3" => EDITION_PROTO3,
            "editions" => match file.edition.unwrap_or_default() {
                EDITION_UNSTABLE => MAXIMUM_EDITION,
                edition if edition > MAXIMUM_EDITION => {
                    return Err(format!("{name}: unsupported edition: {edition}"));
                }
                edition => edition,
            },
            _ => return Err(format!("{name}: unsupported syntax")),
        };
        if !(MINIMUM_EDITION..=MAXIMUM_EDITION).contains(&edition) {
            return Err(format!(
                "{name} has edition {edition}, which is outside the supported range \
                 {MINIMUM_EDITION} to {MAXIMUM_EDITION}"
            ));
        }
    }
    Ok(())
}

/// A message type: the file that declares it, and its class's qualified name.
struct MessageInfo<'a> {
    file: &'a str,
    ident: Ident,
}

/// Every message type of `files`, nested ones included, by full name without a leading dot.
fn index_messages<'a>(
    files: &[&'a FileDescriptorProto],
    escape_with_hash: bool,
) -> HashMap<String, MessageInfo<'a>> {
    fn add<'a>(
        file: &'a str,
        module: &str,
        scope: &str,
        parent: Option<&str>,
        messages: &[DescriptorProto],
        index: &mut HashMap<String, MessageInfo<'a>>,
    ) {
        for message in messages {
            let full_name = if scope.is_empty() {
                message.name().to_owned()
            } else {
                format!("{scope}.{}", message.name())
            };
            let local = escape_class_name(message.name());
            let qualname = match parent {
                Some(parent) => format!("{parent}.{local}"),
                None => local,
            };
            add(
                file,
                module,
                &full_name,
                Some(&qualname),
                &message.nested_type,
                index,
            );
            index.insert(
                full_name,
                MessageInfo {
                    file,
                    ident: Ident::new(module, &qualname),
                },
            );
        }
    }
    let mut index = HashMap::new();
    for file in files {
        let module = module_for_file(file.name(), "_pb", escape_with_hash);
        add(
            file.name(),
            &module,
            file.package(),
            None,
            &file.message_type,
            &mut index,
        );
    }
    index
}

/// `Module.for_desc`: the module of a proto file, relative to the generation root, with `suffix`
/// on its last component, such as `.greeter.v1.greeter_pb`.
fn module_for_file(name: &str, suffix: &str, escape_with_hash: bool) -> String {
    let stem = name.strip_suffix(".proto").unwrap_or(name);
    let components: Vec<String> = stem
        .split('/')
        .map(|component| escape_proto_module_component(component, escape_with_hash))
        .collect();
    format!(".{}{suffix}", components.join("."))
}

/// `_output_path_from_module`: the path of a module's file, without `.py`.
fn output_path(module: &str) -> String {
    match module.strip_prefix('.').unwrap_or(module) {
        "" => "__init__".to_owned(),
        path => path.replace('.', "/"),
    }
}

/// The preamble of the files, which names the plugin and the request's parameter.
struct Preamble<'a> {
    version: &'a str,
    parameter: &'a str,
    no_fmt_off: bool,
}

impl Preamble<'_> {
    /// `_preamble` for the file generated from `proto`.
    fn text(&self, proto: &str) -> String {
        let mut lines = vec![
            format!("# Generated from {proto}. DO NOT EDIT."),
            format!(
                "# Generated by {PLUGIN} v{} with parameter \"{}\".",
                self.version, self.parameter
            ),
            "# ruff: noqa: PGH004".to_owned(),
            "# ruff: noqa".to_owned(),
            "# pyright: reportDeprecated=false".to_owned(),
            "# ty: ignore[unused-ignore-comment]".to_owned(),
            "# ty: ignore[deprecated, unused-ignore-comment]".to_owned(),
        ];
        if !self.no_fmt_off {
            lines.push("# fmt: off".to_owned());
        }
        lines.join("\n")
    }
}

/// The full name of a service of `file`, its `type_name`.
fn service_type_name(file: &FileDescriptorProto, service: &ServiceDescriptorProto) -> String {
    match file.package() {
        "" => service.name().to_owned(),
        package => format!("{package}.{}", service.name()),
    }
}

/// `_validate_options`: rejects a delivery other than reliable on a direction its method doesn't
/// stream.
fn validate_options(
    file: &FileDescriptorProto,
    service: &ServiceDescriptorProto,
    service_index: usize,
    file_index: usize,
    marks: &Marks,
) -> Result<(), String> {
    let type_name = service_type_name(file, service);
    for (method_index, method) in service.method.iter().enumerate() {
        let marks = marks.method(file_index, service_index, method_index);
        let name = format!("{type_name}.{}", method.name());
        if marks.request_delivery != Delivery::Reliable && !method.client_streaming() {
            return Err(format!(
                "{name}: request_delivery requires a client-streaming or bidirectional method"
            ));
        }
        if marks.response_delivery != Delivery::Reliable && !method.server_streaming() {
            return Err(format!(
                "{name}: response_delivery requires a server-streaming or bidirectional method"
            ));
        }
    }
    Ok(())
}

/// A method's kind, `DescMethod.method_kind`.
#[derive(Clone, Copy)]
enum Kind {
    Unary,
    ServerStreaming,
    ClientStreaming,
    BidiStreaming,
}

impl Kind {
    fn of(method: &prost_types::MethodDescriptorProto) -> Self {
        match (method.client_streaming(), method.server_streaming()) {
            (true, true) => Self::BidiStreaming,
            (true, false) => Self::ClientStreaming,
            (false, true) => Self::ServerStreaming,
            (false, false) => Self::Unary,
        }
    }

    /// Its `trevrpc.MethodKind` member.
    const fn member(self) -> &'static str {
        match self {
            Self::Unary => "UNARY",
            Self::ClientStreaming => "CLIENT_STREAMING",
            Self::ServerStreaming => "SERVER_STREAMING",
            Self::BidiStreaming => "BIDI_STREAMING",
        }
    }
}

/// A runtime name that runs.
const fn runtime(name: &'static str) -> Part<'static> {
    Part::Runtime {
        module: TREVRPC,
        name,
        type_only: false,
    }
}

/// A runtime name that only type annotations use.
const fn runtime_type(name: &'static str) -> Part<'static> {
    Part::Runtime {
        module: TREVRPC,
        name,
        type_only: true,
    }
}

const fn typing(name: &'static str) -> Part<'static> {
    Part::Runtime {
        module: TYPING,
        name,
        type_only: false,
    }
}

/// Generates the file of one proto file.
struct FileGenerator<'a> {
    file: &'a FileDescriptorProto,
    /// Its position in the request.
    index: usize,
    messages: &'a HashMap<String, MessageInfo<'a>>,
    marks: &'a Marks,
}

/// One method of the file, and its message types.
struct Method<'a> {
    proto: &'a prost_types::MethodDescriptorProto,
    index: usize,
    kind: Kind,
    input: MessageRef<'a>,
    output: MessageRef<'a>,
}

impl FileGenerator<'_> {
    fn generate(&self, out: &mut File<'_>) -> Result<(), String> {
        for (service_index, service) in self.file.service.iter().enumerate() {
            let methods = service
                .method
                .iter()
                .enumerate()
                .map(|(index, proto)| {
                    Ok(Method {
                        proto,
                        index,
                        kind: Kind::of(proto),
                        input: self.message(proto, proto.input_type())?,
                        output: self.message(proto, proto.output_type())?,
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            out.line("");
            self.descriptors(out, service, service_index, &methods)?;
            out.line("");
            self.client(out, service, service_index, &methods);
        }
        Ok(())
    }

    fn message(
        &self,
        method: &prost_types::MethodDescriptorProto,
        type_name: &str,
    ) -> Result<MessageRef<'_>, String> {
        let message = self
            .messages
            .get(type_name.trim_start_matches('.'))
            .ok_or_else(|| {
                format!(
                    "could not find input/output types for method {}",
                    method.name()
                )
            })?;
        Ok(MessageRef {
            ident: message.ident.clone(),
            file: message.file,
        })
    }

    /// `_generate_descriptors`: the `Method` of each method of `service`.
    fn descriptors(
        &self,
        out: &mut File<'_>,
        service: &ServiceDescriptorProto,
        service_index: usize,
        methods: &[Method<'_>],
    ) -> Result<(), String> {
        let type_name = service_type_name(self.file, service);
        for method in methods {
            let descriptor = descriptor_name(service, method.proto);
            out.print(&[
                Part::Text(&descriptor),
                Part::Text(": "),
                typing("Final"),
                Part::Text(" = "),
                runtime("Method"),
                Part::Text("("),
            ]);
            out.line(&format!("    \"/{type_name}/{}\",", method.proto.name()));
            out.print(&[
                Part::Text("    "),
                runtime("MethodKind"),
                Part::Text("."),
                Part::Text(method.kind.member()),
                Part::Text(","),
            ]);
            out.print(&[
                Part::Text("    "),
                Part::Message(&method.input),
                Part::Text(","),
            ]);
            out.print(&[
                Part::Text("    "),
                Part::Message(&method.output),
                Part::Text(","),
            ]);
            let marks = self.marks.method(self.index, service_index, method.index);
            // A delivery this plugin doesn't know is reliable, as is a missing one.
            for (keyword, delivery) in [
                ("    request_delivery=", marks.request_delivery),
                ("    response_delivery=", marks.response_delivery),
            ] {
                let member = match delivery {
                    Delivery::Reliable => continue,
                    Delivery::Droppable => "DROPPABLE",
                    Delivery::Unreliable => "UNRELIABLE",
                };
                out.print(&[
                    Part::Text(keyword),
                    runtime("Delivery"),
                    Part::Text("."),
                    Part::Text(member),
                    Part::Text(","),
                ]);
            }
            // A compression this plugin doesn't know is none, on any method.
            let compression = match marks.compression {
                COMPRESSION_MESSAGE => Some("MESSAGE"),
                COMPRESSION_STREAM => Some("STREAM"),
                _ => None,
            };
            if let Some(compression) = compression {
                out.print(&[
                    Part::Text("    compression="),
                    runtime("MethodCompression"),
                    Part::Text("."),
                    Part::Text(compression),
                    Part::Text(","),
                ]);
            }
            if let Some((urgency, incremental)) = marks.priority {
                if urgency > MAX_URGENCY {
                    return Err(format!(
                        "{type_name}.{}: priority urgency {urgency} is above {MAX_URGENCY}",
                        method.proto.name()
                    ));
                }
                let incremental = if incremental { "True" } else { "False" };
                out.print(&[
                    Part::Text("    priority="),
                    runtime("Priority"),
                    Part::Text(&format!("(urgency={urgency}, incremental={incremental}),")),
                ]);
            }
            out.line(")");
            out.doc(|out| out.line(&format!("The {type_name}.{} method.", method.proto.name())));
        }
        Ok(())
    }

    /// `_generate_client`: the client class of `service`.
    fn client(
        &self,
        out: &mut File<'_>,
        service: &ServiceDescriptorProto,
        service_index: usize,
        methods: &[Method<'_>],
    ) {
        let name = escape_public_identifier(&format!("{}Client", service.name()), is_keyword);
        let fallback = format!("A client of {}.", service_type_name(self.file, service));
        let service_path = [6, i32::try_from(service_index).unwrap_or(i32::MAX)];
        out.scope(
            &[Part::Text("class "), Part::Text(&name), Part::Text(":")],
            |out| {
                self.docstring(out, &service_path, Some(&fallback));
                out.line("");
                out.line("__slots__ = (\"channel\",)");
                out.line("");
                out.scope(
                    &[
                        Part::Text("def __init__(self, channel: "),
                        runtime_type("Channel"),
                        Part::Text(") -> None:"),
                    ],
                    |out| out.line("self.channel = channel"),
                );
                for method in methods {
                    out.line("");
                    self.method(out, service, &service_path, method);
                }
            },
        );
    }

    /// `_generate_method`: the client's method that calls `method`.
    fn method(
        &self,
        out: &mut File<'_>,
        service: &ServiceDescriptorProto,
        service_path: &[i32],
        method: &Method<'_>,
    ) {
        let descriptor = descriptor_name(service, method.proto);
        let local = escape_public_identifier(&snake_case(method.proto.name()), |name| {
            is_keyword(name) || name == "channel"
        });
        let mut path = service_path.to_vec();
        path.extend([2, i32::try_from(method.index).unwrap_or(i32::MAX)]);
        let request = Part::Message(&method.input);
        let response = Part::Message(&method.output);
        let options = [
            Part::Text("**options: "),
            typing("Unpack"),
            Part::Text("["),
            runtime_type("CallOptions"),
            Part::Text("]"),
        ];
        let (header, body): (Vec<Part<'_>>, String) = match method.kind {
            Kind::Unary => (
                [Part::Text("async def "), Part::Text(&local)]
                    .into_iter()
                    .chain([Part::Text("(self, request: "), request, Part::Text(", /, ")])
                    .chain(options)
                    .chain([Part::Text(") -> "), response, Part::Text(":")])
                    .collect(),
                format!("return await self.channel.unary({descriptor}, request, **options)"),
            ),
            Kind::ServerStreaming => (
                [Part::Text("def "), Part::Text(&local)]
                    .into_iter()
                    .chain([Part::Text("(self, request: "), request, Part::Text(", /, ")])
                    .chain(options)
                    .chain([
                        Part::Text(") -> "),
                        runtime_type("ResponseStream"),
                        Part::Text("["),
                        response,
                        Part::Text("]:"),
                    ])
                    .collect(),
                format!("return self.channel.server_stream({descriptor}, request, **options)"),
            ),
            Kind::ClientStreaming | Kind::BidiStreaming => {
                let (call, function) = match method.kind {
                    Kind::ClientStreaming => ("ClientStreamingCall", "client_stream"),
                    _ => ("BidiStreamingCall", "bidi_stream"),
                };
                (
                    [
                        Part::Text("def "),
                        Part::Text(&local),
                        Part::Text("(self, /, "),
                    ]
                    .into_iter()
                    .chain(options)
                    .chain([
                        Part::Text(") -> "),
                        runtime_type(call),
                        Part::Text("["),
                        request,
                        Part::Text(", "),
                        response,
                        Part::Text("]:"),
                    ])
                    .collect(),
                    format!("return self.channel.{function}({descriptor}, **options)"),
                )
            }
        };
        out.scope(&header, |out| {
            self.docstring(out, &path, None);
            out.line(&body);
        });
    }

    /// `_print_docstring`: the comments of the element at `path` of the file, or `fallback`, as a
    /// docstring.
    fn docstring(&self, out: &mut File<'_>, path: &[i32], fallback: Option<&str>) {
        let mut lines = comment_lines(self.file.source_code_info.as_ref(), path);
        if lines.is_empty() {
            let Some(fallback) = fallback else {
                return;
            };
            lines = vec![fallback.to_owned()];
        }
        out.doc(|out| {
            for line in &lines {
                out.line(line);
            }
        });
    }
}

/// `_descriptor_name`: the name of a method's `Method`, such as `GREETER_SAY_HELLO`.
fn descriptor_name(
    service: &ServiceDescriptorProto,
    method: &prost_types::MethodDescriptorProto,
) -> String {
    format!(
        "{}_{}",
        snake_case(service.name()),
        snake_case(method.name())
    )
    .to_uppercase()
}

/// `get_comments(...).lines()`: the leading comment of the element at `path`, then, after an empty
/// line, its trailing one, each without the space after `//` that most lines start with.
fn comment_lines(info: Option<&SourceCodeInfo>, path: &[i32]) -> Vec<String> {
    let Some(location) =
        info.and_then(|info| info.location.iter().find(|location| location.path == path))
    else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    let comment_lines = |comment: &str| -> Vec<String> {
        python_splitlines(python_rstrip(comment))
            .into_iter()
            .map(|line| line.strip_prefix(' ').unwrap_or(line).to_owned())
            .collect()
    };
    if let Some(leading) = location
        .leading_comments
        .as_deref()
        .filter(|c| !c.is_empty())
    {
        lines.extend(comment_lines(leading));
    }
    if let Some(trailing) = location
        .trailing_comments
        .as_deref()
        .filter(|c| !c.is_empty())
    {
        if !lines.is_empty() {
            lines.push(String::new());
        }
        lines.extend(comment_lines(trailing));
    }
    lines
}

/// What `prost-types` drops of the files' editions: `FileDescriptorProto.syntax` (12) and
/// `edition` (14), of `proto_file` (15) and `source_file_descriptors` (17).
mod mirror {
    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct Request {
        #[prost(message, repeated, tag = "15")]
        pub proto_file: Vec<File>,
        #[prost(message, repeated, tag = "17")]
        pub source_file_descriptors: Vec<File>,
    }

    #[derive(Clone, PartialEq, Eq, prost::Message)]
    pub struct File {
        #[prost(string, optional, tag = "1")]
        pub name: Option<String>,
        #[prost(string, optional, tag = "12")]
        pub syntax: Option<String>,
        #[prost(int32, optional, tag = "14")]
        pub edition: Option<i32>,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_version_is_the_plugins() {
        assert!(version().is_ok_and(|version| version.split('.').count() == 3));
    }

    #[test]
    fn modules_and_paths_follow_the_proto_files() {
        assert_eq!(
            module_for_file("greeter/v1/greeter.proto", "_trevrpc", false),
            ".greeter.v1.greeter_trevrpc"
        );
        assert_eq!(
            module_for_file("my-dir/class/a.b.proto", "_pb", false),
            ".my_dir.class_.a_b_pb"
        );
        assert_eq!(
            output_path(".greeter.v1.greeter_trevrpc"),
            "greeter/v1/greeter_trevrpc"
        );
    }
}
