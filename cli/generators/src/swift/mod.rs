//! The clients of Swift code, ported from `protoc-gen-trevrpc-swift`
//! (`trevrpc-swift/Sources/protoc-gen-trevrpc-swift`), which runs on swift-protobuf's
//! `SwiftProtobufPluginLibrary`. It keeps that plugin's options, errors, file names and content
//! byte for byte, the library's naming and parameter parsing included: `tests/swift/expected` in
//! the code generator holds the plugin's output, and the `trevrpc-cli-test` check compares the
//! two.

mod mappings;
mod names;
mod textformat;

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use prost::Message;
use prost_types::compiler::{CodeGeneratorRequest, code_generator_response};
use prost_types::{
    DescriptorProto, FileDescriptorProto, MethodDescriptorProto, ServiceDescriptorProto,
};

use crate::Response;
use crate::schema::{COMPRESSION_MESSAGE, COMPRESSION_STREAM, Delivery, MAX_URGENCY, Marks};
use crate::{EDITION_2023, EDITION_PROTO2, FEATURE_PROTO3_OPTIONAL, FEATURE_SUPPORTS_EDITIONS};
use mappings::Mappings;
use names::{
    escape_member, is_newline, is_whitespace, is_whitespace_or_newline, lower_camel_case,
    sanitize_message_name, strip_proto, type_prefix,
};

/// The features the plugin's responses declare: proto3 optional fields and editions.
pub const FEATURES: u64 = FEATURE_PROTO3_OPTIONAL | FEATURE_SUPPORTS_EDITIONS;
/// The oldest edition the plugin supports.
pub const MINIMUM_EDITION: i32 = EDITION_PROTO2;
/// The latest edition the plugin supports.
pub const MAXIMUM_EDITION: i32 = EDITION_2023;

/// `FileDescriptorProto.service`, `ServiceDescriptorProto.method`: the paths of source locations.
const SERVICE_FIELD: i32 = 6;
const METHOD_FIELD: i32 = 2;

/// Generates the clients of the requested files: takes an encoded `CodeGeneratorRequest` and
/// returns an encoded `CodeGeneratorResponse`. `read` reads the file a `ProtoPathModuleMappings`
/// option names, relative to the current directory as the plugin's process would, or returns
/// `None` when it can't be opened.
///
/// # Errors
///
/// A request that can't be decoded. Errors in the request, such as a bad option, go in the
/// response, as they do from the plugin.
pub fn generate(request: &[u8], read: &dyn Fn(&str) -> Option<Vec<u8>>) -> Result<Vec<u8>, String> {
    let marks = Marks::from_request(request)
        .map_err(|error| format!("decode CodeGeneratorRequest: {error}"))?;
    let request = CodeGeneratorRequest::decode(request)
        .map_err(|error| format!("decode CodeGeneratorRequest: {error}"))?;
    // The library declares what the generator supports whether it fails or not.
    let mut response = Response {
        supported_features: Some(FEATURES),
        minimum_edition: Some(MINIMUM_EDITION),
        maximum_edition: Some(MAXIMUM_EDITION),
        ..Response::default()
    };
    match respond(&request, &marks, read) {
        Ok(file) => response.file = file,
        Err(error) => response.error = Some(error),
    }
    Ok(response.encode_to_vec())
}

/// The descriptors of a request, as the library's `DescriptorSet` finds them.
struct Schema<'a> {
    /// The files, by name, with their positions in the request.
    files: HashMap<&'a str, (usize, &'a FileDescriptorProto)>,
    /// The messages, by full name without a leading dot.
    messages: HashMap<String, MessageInfo<'a>>,
}

/// Where a message is declared.
struct MessageInfo<'a> {
    file: &'a FileDescriptorProto,
    /// The full name of the message that holds it, if one does.
    parent: Option<String>,
    name: &'a str,
}

impl<'a> Schema<'a> {
    fn new(request: &'a CodeGeneratorRequest) -> Self {
        let mut files = HashMap::new();
        let mut messages = HashMap::new();
        for (index, file) in request.proto_file.iter().enumerate() {
            files.insert(file.name(), (index, file));
            index_messages(
                file,
                None,
                file.package(),
                &file.message_type,
                &mut messages,
            );
        }
        Self { files, messages }
    }

    fn file(&self, name: &str) -> Option<&'a FileDescriptorProto> {
        self.files.get(name).map(|(_, file)| *file)
    }

    /// `FileDescriptor.publicImportClosure()`: `file` and the files its `import public`s expose,
    /// however deep.
    fn public_closure(&self, file: &str) -> Vec<String> {
        let mut closure = Vec::new();
        let mut visited = HashSet::new();
        let mut pending = vec![file.to_owned()];
        while let Some(name) = pending.pop() {
            if !visited.insert(name.clone()) {
                continue;
            }
            if let Some(proto) = self.file(&name) {
                for index in &proto.public_dependency {
                    if let Some(dependency) = usize::try_from(*index)
                        .ok()
                        .and_then(|index| proto.dependency.get(index))
                    {
                        pending.push(dependency.clone());
                    }
                }
            }
            closure.push(name);
        }
        closure
    }
}

fn index_messages<'a>(
    file: &'a FileDescriptorProto,
    parent: Option<&str>,
    scope: &str,
    messages: &'a [DescriptorProto],
    index: &mut HashMap<String, MessageInfo<'a>>,
) {
    for message in messages {
        let full_name = if scope.is_empty() {
            message.name().to_owned()
        } else {
            format!("{scope}.{}", message.name())
        };
        index_messages(
            file,
            Some(&full_name),
            &full_name,
            &message.nested_type,
            index,
        );
        index.insert(
            full_name,
            MessageInfo {
                file,
                parent: parent.map(str::to_owned),
                name: message.name(),
            },
        );
    }
}

/// The plugin's options.
struct Options {
    /// `internal`, `public` or `package`.
    visibility: &'static str,
    mappings: Mappings,
}

/// `CodeGeneratorParameter.parsedPairs`: the comma-separated parameters, each split at its first
/// `=`, both sides trimmed of whitespace and newlines.
fn parsed_pairs(parameter: &str) -> Vec<(&str, &str)> {
    if parameter.is_empty() {
        return Vec::new();
    }
    parameter
        .split(',')
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            (
                key.trim_matches(is_whitespace_or_newline),
                value.trim_matches(is_whitespace_or_newline),
            )
        })
        .collect()
}

fn parse_options(
    parameter: &str,
    read: &dyn Fn(&str) -> Option<Vec<u8>>,
) -> Result<Options, String> {
    let mut options = Options {
        visibility: "internal",
        mappings: Mappings::default(),
    };
    for (key, value) in parsed_pairs(parameter) {
        match key {
            "Visibility" => {
                options.visibility = match value.to_lowercase().as_str() {
                    "internal" => "internal",
                    "public" => "public",
                    "package" => "package",
                    _ => return Err(format!("unknown Visibility {value}")),
                };
            }
            "ProtoPathModuleMappings" => options.mappings = Mappings::load(value, read)?,
            _ => return Err(format!("unknown parameter {key}")),
        }
    }
    Ok(options)
}

/// The files generated for the requested files.
fn respond(
    request: &CodeGeneratorRequest,
    marks: &Marks,
    read: &dyn Fn(&str) -> Option<Vec<u8>>,
) -> Result<Vec<code_generator_response::File>, String> {
    let schema = Schema::new(request);
    let mut files = Vec::new();
    for name in &request.file_to_generate {
        let file = schema.files.get(name.as_str()).ok_or_else(|| {
            format!(
                "protoc asked plugin to generate a file but did not provide a descriptor for the \
                 file: {name}"
            )
        })?;
        files.push(*file);
    }
    let parameter = request.parameter();
    let options = parse_options(parameter, read)?;

    let mut generated = Vec::new();
    let mut names = HashSet::new();
    for (file_index, file) in files {
        if file.service.is_empty() {
            continue;
        }
        for (service_index, service) in file.service.iter().enumerate() {
            validate_deliveries(file, file_index, service_index, service, marks)?;
        }
        let content = FileGenerator {
            schema: &schema,
            file,
            file_index,
            marks,
            options: &options,
            target_module: options.mappings.module(file.name()).unwrap_or_default(),
            out: Printer::default(),
        }
        .generate(parameter)?;
        let name = format!("{}.trevrpc.swift", strip_proto(file.name()));
        if !names.insert(name.clone()) {
            return Err(format!(
                "Generator tried to generate two files named {name}."
            ));
        }
        generated.push(code_generator_response::File {
            name: Some(name),
            content: Some(content),
            ..code_generator_response::File::default()
        });
    }
    Ok(generated)
}

/// The full name of a service of `file`.
fn service_full_name(file: &FileDescriptorProto, service: &ServiceDescriptorProto) -> String {
    match file.package() {
        "" => service.name().to_owned(),
        package => format!("{package}.{}", service.name()),
    }
}

/// `validateOptions`: rejects a delivery other than reliable on a direction its method doesn't
/// stream.
fn validate_deliveries(
    file: &FileDescriptorProto,
    file_index: usize,
    service_index: usize,
    service: &ServiceDescriptorProto,
    marks: &Marks,
) -> Result<(), String> {
    for (method_index, method) in service.method.iter().enumerate() {
        let method_marks = marks.method(file_index, service_index, method_index);
        let name = format!("{}.{}", service_full_name(file, service), method.name());
        if method_marks.request_delivery != Delivery::Reliable && !method.client_streaming() {
            return Err(format!(
                "{name}: request_delivery requires a client-streaming or bidirectional method"
            ));
        }
        if method_marks.response_delivery != Delivery::Reliable && !method.server_streaming() {
            return Err(format!(
                "{name}: response_delivery requires a server-streaming or bidirectional method"
            ));
        }
    }
    Ok(())
}

/// The `Delivery` case of a delivery; `None` for reliable.
const fn delivery_case(delivery: Delivery) -> Option<&'static str> {
    match delivery {
        Delivery::Reliable => None,
        Delivery::Droppable => Some("droppable"),
        Delivery::Unreliable => Some("unreliable"),
    }
}

/// The `MethodCompression` case of a compression; `None` for unspecified and unknown values.
const fn compression_case(compression: i32) -> Option<&'static str> {
    match compression {
        COMPRESSION_MESSAGE => Some("message"),
        COMPRESSION_STREAM => Some("stream"),
        _ => None,
    }
}

/// The library's `CodePrinter`, indenting by four spaces, with a newline after each print.
#[derive(Default)]
struct Printer {
    content: String,
    indent: usize,
}

impl Printer {
    /// `print(_:)`: `text` and a newline, each non-empty line of it indented.
    fn print(&mut self, text: &str) {
        self.print_raw(text);
        self.content.push('\n');
    }

    /// `print(_:newlines: false)`.
    fn print_raw(&mut self, text: &str) {
        let mut at_line_start = self.content.is_empty() || self.content.ends_with('\n');
        for c in text.chars() {
            if at_line_start && c != '\n' {
                for _ in 0..self.indent {
                    self.content.push_str("    ");
                }
            }
            self.content.push(c);
            at_line_start = c == '\n';
        }
    }

    fn indent(&mut self) {
        self.indent = self.indent.saturating_add(1);
    }

    fn outdent(&mut self) {
        self.indent = self.indent.saturating_sub(1);
    }

    /// `printIndented(_:)`.
    fn print_indented(&mut self, text: &str) {
        self.indent();
        self.print(text);
        self.outdent();
    }
}

/// The methods' shape.
fn kind(method: &MethodDescriptorProto) -> &'static str {
    match (method.client_streaming(), method.server_streaming()) {
        (false, false) => "unary",
        (true, false) => "clientStreaming",
        (false, true) => "serverStreaming",
        (true, true) => "bidiStreaming",
    }
}

/// Generates one file.
struct FileGenerator<'a> {
    schema: &'a Schema<'a>,
    file: &'a FileDescriptorProto,
    file_index: usize,
    marks: &'a Marks,
    options: &'a Options,
    /// The module of the file, whose types need no module prefix.
    target_module: &'a str,
    out: Printer,
}

impl FileGenerator<'_> {
    fn generate(mut self, parameter: &str) -> Result<String, String> {
        self.out.print(&format!(
            "// DO NOT EDIT.\n// swift-format-ignore-file\n//\n// Generated by \
             protoc-gen-trevrpc-swift with parameter \"{parameter}\".\n// Source: {}\n",
            self.file.name()
        ));
        let visibility = self.options.visibility;
        let access = if visibility == "internal" {
            String::new()
        } else {
            format!("{visibility} ")
        };
        let mut imports = vec!["SwiftProtobuf".to_owned(), "TrevRPC".to_owned()];
        imports.extend(self.options.mappings.needed_modules(
            self.file.name(),
            &self.file.dependency,
            |dependency| self.schema.public_closure(dependency),
        ));
        for module in imports {
            self.out.print(&format!("{access}import {module}"));
        }
        for (service_index, service) in self.file.service.iter().enumerate() {
            self.out.print("");
            self.descriptors(service_index, service)?;
            self.out.print("");
            self.client(service_index, service)?;
        }
        Ok(self.out.content)
    }

    /// `SwiftProtobufNamer.typePrefix(forFile:)`.
    fn type_prefix(file: &FileDescriptorProto) -> String {
        type_prefix(
            file.package(),
            file.options
                .as_ref()
                .and_then(|options| options.swift_prefix.as_deref()),
        )
    }

    fn service_name(&self, service: &ServiceDescriptorProto) -> String {
        format!("{}{}", Self::type_prefix(self.file), service.name())
    }

    fn method_name(method: &MethodDescriptorProto) -> String {
        escape_member(&lower_camel_case(method.name()))
    }

    /// `SwiftProtobufNamer.fullName(message:)` of the message named `type_name`.
    fn message_type(&self, type_name: &str) -> Result<String, String> {
        let full_name = type_name.trim_start_matches('.');
        let message = self
            .schema
            .messages
            .get(full_name)
            .ok_or_else(|| format!("unknown message type {type_name}"))?;
        if let Some(parent) = &message.parent {
            return Ok(format!(
                "{}.{}",
                self.message_type(parent)?,
                sanitize_message_name(message.name)
            ));
        }
        let module = self
            .options
            .mappings
            .module(message.file.name())
            .filter(|module| *module != self.target_module)
            .map(|module| format!("{module}."))
            .unwrap_or_default();
        Ok(format!(
            "{module}{}",
            sanitize_message_name(&format!(
                "{}{}",
                Self::type_prefix(message.file),
                message.name
            ))
        ))
    }

    fn descriptors(
        &mut self,
        service_index: usize,
        service: &ServiceDescriptorProto,
    ) -> Result<(), String> {
        let visibility = self.options.visibility;
        let full_name = service_full_name(self.file, service);
        self.out.print(&format!("/// The methods of {full_name}."));
        self.out.print(&format!(
            "{visibility} enum {} {{",
            self.service_name(service)
        ));
        self.out.indent();
        for (method_index, method) in service.method.iter().enumerate() {
            let request = self.message_type(method.input_type())?;
            let response = self.message_type(method.output_type())?;
            let mut arguments = vec![
                format!("path: \"/{full_name}/{}\"", method.name()),
                format!("kind: .{}", kind(method)),
            ];
            let marks = self
                .marks
                .method(self.file_index, service_index, method_index);
            if let Some(delivery) = delivery_case(marks.request_delivery) {
                arguments.push(format!("requestDelivery: .{delivery}"));
            }
            if let Some(delivery) = delivery_case(marks.response_delivery) {
                arguments.push(format!("responseDelivery: .{delivery}"));
            }
            if let Some(compression) = compression_case(marks.compression) {
                arguments.push(format!("compression: .{compression}"));
            }
            if let Some((urgency, incremental)) = marks.priority {
                arguments.push(format!(
                    "priority: TrevRPC.Priority(urgency: {urgency}, incremental: {incremental})"
                ));
            }
            // SwiftProtobuf keeps no field options at run time, so the runtime learns here which
            // message types hold a field marked debug_redact.
            if self.marks.is_redacted(method.input_type()) {
                arguments.push("requestRedacted: true".to_owned());
            }
            if self.marks.is_redacted(method.output_type()) {
                arguments.push("responseRedacted: true".to_owned());
            }
            self.out
                .print(&format!("/// The {full_name}.{} method.", method.name()));
            self.out.print(&format!(
                "{visibility} static let {} = TrevRPC.MethodDescriptor<{request}, {response}>(",
                Self::method_name(method)
            ));
            self.out.indent();
            let last = arguments.len().saturating_sub(1);
            for (index, argument) in arguments.iter().enumerate() {
                let separator = if index == last { "" } else { "," };
                self.out.print(&format!("{argument}{separator}"));
            }
            self.out.outdent();
            self.out.print(")");
        }
        self.out.outdent();
        self.out.print("}");
        // After the enum, as the plugin checks it.
        for (method_index, method) in service.method.iter().enumerate() {
            let marks = self
                .marks
                .method(self.file_index, service_index, method_index);
            if let Some((urgency, _)) = marks.priority
                && urgency > MAX_URGENCY
            {
                return Err(format!(
                    "{full_name}.{}: priority urgency {urgency} is above {MAX_URGENCY}",
                    method.name()
                ));
            }
        }
        Ok(())
    }

    fn client(
        &mut self,
        service_index: usize,
        service: &ServiceDescriptorProto,
    ) -> Result<(), String> {
        let visibility = self.options.visibility;
        let comments = self.comments(&[SERVICE_FIELD, location_index(service_index)]);
        if comments.is_empty() {
            self.out.print(&format!(
                "/// A client of {}.",
                service_full_name(self.file, service)
            ));
        } else {
            self.out.print_raw(&comments);
        }
        let descriptors = self.service_name(service);
        self.out.print(&format!(
            "{visibility} struct {descriptors}Client: Sendable {{"
        ));
        self.out.indent();
        self.out
            .print(&format!("{visibility} let channel: TrevRPC.Channel"));
        self.out.print("");
        self.out
            .print(&format!("{visibility} init(_ channel: TrevRPC.Channel) {{"));
        self.out.print_indented("self.channel = channel");
        self.out.print("}");
        for (method_index, method) in service.method.iter().enumerate() {
            let request = self.message_type(method.input_type())?;
            let response = self.message_type(method.output_type())?;
            let name = Self::method_name(method);
            let descriptor = format!("{descriptors}.{name}");
            let options = "options: TrevRPC.CallOptions = TrevRPC.CallOptions()";
            self.out.print("");
            let comments = self.comments(&[
                SERVICE_FIELD,
                location_index(service_index),
                METHOD_FIELD,
                location_index(method_index),
            ]);
            if !comments.is_empty() {
                self.out.print_raw(&comments);
            }
            let (signature, body) = match (method.client_streaming(), method.server_streaming()) {
                (false, false) => (
                    format!(
                        "{visibility} func {name}(_ request: {request}, {options}) async \
                         throws(TrevRPC.RPCError) -> {response} {{"
                    ),
                    format!("try await channel.unary({descriptor}, request, options: options)"),
                ),
                (false, true) => (
                    format!(
                        "{visibility} func {name}(_ request: {request}, {options}) -> \
                         TrevRPC.ServerStreamingCall<{response}> {{"
                    ),
                    format!("channel.serverStream({descriptor}, request, options: options)"),
                ),
                (true, false) => (
                    format!(
                        "{visibility} func {name}({options}) -> \
                         TrevRPC.ClientStreamingCall<{request}, {response}> {{"
                    ),
                    format!("channel.clientStream({descriptor}, options: options)"),
                ),
                (true, true) => (
                    format!(
                        "{visibility} func {name}({options}) -> \
                         TrevRPC.BidiStreamingCall<{request}, {response}> {{"
                    ),
                    format!("channel.bidiStream({descriptor}, options: options)"),
                ),
            };
            self.out.print(&signature);
            self.out.print_indented(&body);
            self.out.print("}");
        }
        self.out.outdent();
        self.out.print("}");
        Ok(())
    }

    /// `protoSourceComments()` of the declaration at `path`: its leading comments, or else its
    /// trailing ones, each line after `///`, without the blank lines at the end.
    fn comments(&self, path: &[i32]) -> String {
        let Some(location) = self.file.source_code_info.as_ref().and_then(|info| {
            // The last location of a path wins, as in the library's map of them.
            info.location
                .iter()
                .rev()
                .find(|location| location.path == path)
        }) else {
            return String::new();
        };
        let text = location
            .leading_comments
            .as_deref()
            .or(location.trailing_comments.as_deref())
            .unwrap_or_default()
            .replace("\r\n", "\n");
        let mut lines: Vec<&str> = text.split(is_newline).collect();
        while lines
            .last()
            .is_some_and(|line| line.trim_matches(is_whitespace).is_empty())
        {
            lines.pop();
        }
        let mut result = String::new();
        for line in lines {
            let _ = writeln!(result, "///{line}");
        }
        result
    }
}

/// An index in a source location path.
fn location_index(index: usize) -> i32 {
    i32::try_from(index).unwrap_or(i32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameters_split_and_trim_as_the_library_does() {
        assert_eq!(
            parsed_pairs(" Visibility = Public ,x,a=b=c"),
            vec![("Visibility", "Public"), ("x", ""), ("a", "b=c")]
        );
        assert_eq!(parsed_pairs(""), Vec::new());
        assert_eq!(parsed_pairs(","), vec![("", ""), ("", "")]);
    }

    #[test]
    fn visibility_is_case_insensitive() {
        let read = |_: &str| None;
        assert_eq!(
            parse_options("Visibility=PAC\u{212a}AGE", &read)
                .map(|options| options.visibility)
                .ok(),
            Some("package")
        );
        assert_eq!(
            parse_options("Visibility=open", &read).err(),
            Some("unknown Visibility open".to_owned())
        );
    }
}
