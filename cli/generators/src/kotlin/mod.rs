//! The clients of Kotlin code. Ported from `protoc-gen-trevrpc-kotlin`'s Kotlin implementation on
//! protobuf-java: its options, errors, file names and content are that implementation's, byte for
//! byte, which `tests/kotlin/expected` in the code generator holds. The plugin
//! (`trevrpc-kotlin/protoc-gen-trevrpc-kotlin`) now runs this generator as WebAssembly (see
//! `wasm/`), compiled to JVM classes with Chicory, and the `trevrpc-cli-test` check compares the
//! two.

mod declarations;
mod names;
mod types;

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use prost::Message;
use prost_types::compiler::{CodeGeneratorRequest, code_generator_response};
use prost_types::{FileDescriptorProto, MethodDescriptorProto, ServiceDescriptorProto};

use crate::schema::{
    COMPRESSION_MESSAGE, COMPRESSION_STREAM, COMPRESSION_UNSPECIFIED, Delivery, MAX_URGENCY, Marks,
    MarksError, MethodMarks,
};
use crate::{FEATURE_PROTO3_OPTIONAL, Response};
use names::{
    camel_case, dotted_parts, file_facade_name, java_package, kotlin_dotted, kotlin_ident, quote,
    screaming_snake,
};
use types::{TypeIndex, TypeRef};

/// The features the plugin's responses declare: proto3 optional fields, but no editions, which
/// protoc then refuses to give it.
pub const FEATURES: u64 = FEATURE_PROTO3_OPTIONAL;

/// Generates the clients of the requested files: takes an encoded `CodeGeneratorRequest` and
/// returns an encoded `CodeGeneratorResponse`.
///
/// # Errors
///
/// A request that can't be decoded, and a file without `java_multiple_files` whose outer class
/// can't be named, on which the plugin fails rather than responds. Other errors in the request,
/// such as a bad or malformed option, go in the response, as they do from the plugin.
pub fn generate(request: &[u8]) -> Result<Vec<u8>, String> {
    let marks = Marks::from_request(request);
    let request = CodeGeneratorRequest::decode(request)
        .map_err(|error| format!("decode CodeGeneratorRequest: {error}"))?;
    // The plugin declares its features on errors too.
    let response = |result: Result<Vec<code_generator_response::File>, String>| {
        let (error, file) = match result {
            Ok(file) => (None, file),
            Err(error) => (Some(error), Vec::new()),
        };
        Response {
            error,
            supported_features: Some(FEATURES),
            file,
            ..Response::default()
        }
        .encode_to_vec()
    };
    // The plugin reported a malformed option in the response, naming its method.
    let marks = match marks {
        Ok(marks) => marks,
        Err(error @ MarksError::Options { .. }) => return Ok(response(Err(error.to_string()))),
        Err(MarksError::Request(error)) => {
            return Err(format!("decode CodeGeneratorRequest: {error}"));
        }
    };
    let options = match Options::parse(request.parameter()) {
        Ok(options) => options,
        Err(error) => return Ok(response(Err(error))),
    };
    let types = TypeIndex::new(&request.proto_file)?;
    Ok(response(respond(&request, &marks, &types, &options)))
}

/// Where each output file goes, named like protoc-gen-go's `paths` option.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Paths {
    /// Under the directory of the file's Kotlin package, where protoc's Java plugin writes its
    /// messages.
    Import,
    /// Beside the proto file's path, whatever its package.
    SourceRelative,
}

impl Paths {
    const ALL: [(Self, &str); 2] = [
        (Self::Import, "import"),
        (Self::SourceRelative, "source_relative"),
    ];
}

/// The plugin's options, `runtime_package`, `file_suffix` and `paths`.
struct Options {
    runtime_package: String,
    file_suffix: String,
    paths: Paths,
}

impl Options {
    /// Parses the comma-separated `key=value` options of `parameter`; a later value of a key
    /// replaces an earlier one.
    fn parse(parameter: &str) -> Result<Self, String> {
        let mut options = Self {
            runtime_package: "zip.trev.trevrpc".to_owned(),
            file_suffix: ".trevrpc.kt".to_owned(),
            paths: Paths::Import,
        };
        for entry in parameter.split(',').filter(|entry| !entry.is_empty()) {
            let Some((key, value)) = entry.split_once('=') else {
                return Err(format!(
                    "invalid trevrpc-kotlin option {}; expected key=value",
                    quote(entry)
                ));
            };
            match key {
                "runtime_package" => {
                    if value.is_empty() {
                        return Err("runtime_package must not be empty".to_owned());
                    }
                    value.clone_into(&mut options.runtime_package);
                }
                "file_suffix" => value.clone_into(&mut options.file_suffix),
                "paths" => {
                    options.paths = Paths::ALL
                        .iter()
                        .find(|(_, option)| *option == value)
                        .map(|(paths, _)| *paths)
                        .ok_or_else(|| {
                            format!(
                                "invalid trevrpc-kotlin paths {}; expected {}",
                                quote(value),
                                Paths::ALL
                                    .iter()
                                    .map(|(_, option)| quote(option))
                                    .collect::<Vec<_>>()
                                    .join(" or ")
                            )
                        })?;
                }
                _ => return Err(format!("unknown trevrpc-kotlin option {}", quote(key))),
            }
        }
        Ok(options)
    }
}

/// The files generated for the requested files.
fn respond(
    request: &CodeGeneratorRequest,
    marks: &Marks,
    types: &TypeIndex<'_>,
    options: &Options,
) -> Result<Vec<code_generator_response::File>, String> {
    let generated: HashSet<&str> = request
        .file_to_generate
        .iter()
        .map(String::as_str)
        .collect();
    declarations::validate(request, &generated, types, marks, options)?;
    let mut files = Vec::new();
    for (index, file) in request.proto_file.iter().enumerate() {
        if !generated.contains(file.name()) || file.service.is_empty() {
            continue;
        }
        files.push(code_generator_response::File {
            name: Some(output_file_name(file, options)),
            content: Some(generate_file(index, file, types, marks, options)?),
            ..code_generator_response::File::default()
        });
    }
    Ok(files)
}

/// `outputFileName`: the proto file's name without its extension, then the file suffix, under its
/// Kotlin package's directory or, with `paths=source_relative`, the proto file's own.
fn output_file_name(file: &FileDescriptorProto, options: &Options) -> String {
    let input = file.name();
    let slash = input.rfind('/');
    let stem = match input.rfind('.') {
        Some(dot) if slash.is_none_or(|slash| dot > slash) => input.get(..dot).unwrap_or(input),
        _ => input,
    };
    let source_relative = format!("{stem}{}", options.file_suffix);
    match options.paths {
        Paths::SourceRelative => source_relative,
        Paths::Import => {
            let base = slash
                .and_then(|slash| source_relative.get(slash.saturating_add(1)..))
                .unwrap_or(&source_relative);
            dotted_parts(java_package(file))
                .chain([base])
                .collect::<Vec<_>>()
                .join("/")
        }
    }
}

/// One service of a file being generated.
struct Service<'t> {
    client_name: String,
    /// The start of the names of its methods' path constants.
    constant_prefix: String,
    /// Its full protobuf name, without a leading dot.
    full_proto_name: String,
    methods: Vec<Method<'t>>,
}

/// Which directions of a method something applies to.
#[derive(Clone, Copy)]
struct Directions {
    requests: bool,
    responses: bool,
}

impl Directions {
    /// The `CompressStream` or `CompressMessages` constant of the directions, or `None` for none.
    const fn constant(self) -> Option<&'static str> {
        match (self.requests, self.responses) {
            (true, true) => Some("BOTH"),
            (true, false) => Some("REQUESTS"),
            (false, true) => Some("RESPONSES"),
            (false, false) => None,
        }
    }
}

/// One method of a service, and what its client method needs.
struct Method<'t> {
    /// Its name in lower camel case, as Kotlin calls it, before escaping.
    name: String,
    constant_name: String,
    proto_name: &'t str,
    input: &'t TypeRef<'t>,
    output: &'t TypeRef<'t>,
    client_streaming: bool,
    server_streaming: bool,
    marks: MethodMarks,
    /// The streamed directions that use stream compression.
    compress_stream: Directions,
    /// The directions whose messages may be compressed without a dictionary.
    compress_plain: Directions,
}

impl Method<'_> {
    /// The wire method path, `/package.Service/Method`.
    fn path(&self, service: &Service<'_>) -> String {
        format!("/{}/{}", service.full_proto_name, self.proto_name)
    }

    /// The name of the constant that holds its path.
    fn path_constant(&self, service: &Service<'_>) -> String {
        format!("{}_{}_PATH", service.constant_prefix, self.constant_name)
    }
}

/// `describeService`: the service at `service_index` of the file at `file_index`.
fn describe_service<'t>(
    file_index: usize,
    file: &'t FileDescriptorProto,
    service_index: usize,
    descriptor: &'t ServiceDescriptorProto,
    types: &'t TypeIndex<'_>,
    marks: &Marks,
) -> Result<Service<'t>, String> {
    let full_proto_name = match file.package() {
        "" => descriptor.name().to_owned(),
        package => format!("{package}.{}", descriptor.name()),
    };
    let methods = descriptor
        .method
        .iter()
        .enumerate()
        .map(|(method_index, method)| {
            describe_method(
                file,
                &full_proto_name,
                method,
                marks.method(file_index, service_index, method_index),
                types,
                marks,
            )
        })
        .collect::<Result<_, _>>()?;
    Ok(Service {
        client_name: format!("{}Client", camel_case(descriptor.name(), true)),
        constant_prefix: screaming_snake(descriptor.name()),
        full_proto_name,
        methods,
    })
}

/// `describeMethod`: a method of the service `service_name`, which it checks the options of first.
fn describe_method<'t>(
    file: &FileDescriptorProto,
    service_name: &str,
    descriptor: &'t MethodDescriptorProto,
    method_marks: MethodMarks,
    types: &'t TypeIndex<'_>,
    marks: &Marks,
) -> Result<Method<'t>, String> {
    let full_name = format!("{service_name}.{}", descriptor.name());
    let client_streaming = descriptor.client_streaming();
    let server_streaming = descriptor.server_streaming();
    if method_marks.request_delivery != Delivery::Reliable && !client_streaming {
        return Err(format!(
            "{full_name}: request_delivery requires a client-streaming or bidirectional method"
        ));
    }
    if method_marks.response_delivery != Delivery::Reliable && !server_streaming {
        return Err(format!(
            "{full_name}: response_delivery requires a server-streaming or bidirectional method"
        ));
    }
    // COMPRESSION_STREAM includes COMPRESSION_MESSAGE, for the messages outside the stream.
    let (compress_stream, compress_plain) = match method_marks.compression {
        COMPRESSION_UNSPECIFIED => (false, false),
        COMPRESSION_MESSAGE => (false, true),
        COMPRESSION_STREAM => (true, true),
        other => return Err(format!("{full_name}: unknown compression {other}")),
    };
    if compress_stream && !client_streaming && !server_streaming {
        return Err(format!(
            "{full_name}: COMPRESSION_STREAM requires a streaming method"
        ));
    }
    if let Some((urgency, _)) = method_marks.priority
        && urgency > MAX_URGENCY
    {
        return Err(format!(
            "{full_name}: priority urgency {urgency} is above {MAX_URGENCY}"
        ));
    }
    let input = types.resolve(file.package(), descriptor.input_type())?;
    let output = types.resolve(file.package(), descriptor.output_type())?;
    let input_redacted = marks.is_redacted(&input.proto_name);
    let output_redacted = marks.is_redacted(&output.proto_name);
    // Stream compression leaves out directions that are droppable or unreliable (their messages
    // are meant for message streams and datagrams, which never use the context) and types with
    // redacted fields. Compression without a dictionary leaves out only types with redacted
    // fields.
    Ok(Method {
        name: camel_case(descriptor.name(), false),
        constant_name: screaming_snake(descriptor.name()),
        proto_name: descriptor.name(),
        input,
        output,
        client_streaming,
        server_streaming,
        marks: method_marks,
        compress_stream: Directions {
            requests: compress_stream
                && client_streaming
                && method_marks.request_delivery == Delivery::Reliable
                && !input_redacted,
            responses: compress_stream
                && server_streaming
                && method_marks.response_delivery == Delivery::Reliable
                && !output_redacted,
        },
        compress_plain: Directions {
            requests: compress_plain && !input_redacted,
            responses: compress_plain && !output_redacted,
        },
    })
}

/// `generateFile`: the Kotlin file of the proto file at `index`: a codec for each message type its
/// methods take or return, then each service's path constants and client.
fn generate_file(
    index: usize,
    file: &FileDescriptorProto,
    types: &TypeIndex<'_>,
    marks: &Marks,
    options: &Options,
) -> Result<String, String> {
    let runtime = kotlin_dotted(&options.runtime_package);
    let services = file
        .service
        .iter()
        .enumerate()
        .map(|(service_index, service)| {
            describe_service(index, file, service_index, service, types, marks)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut codecs: Vec<&TypeRef<'_>> = Vec::new();
    for method in services.iter().flat_map(|service| &service.methods) {
        for type_ref in [method.input, method.output] {
            if !codecs
                .iter()
                .any(|codec| codec.proto_name == type_ref.proto_name)
            {
                codecs.push(type_ref);
            }
        }
    }
    let codec_names: HashMap<&str, String> = codecs
        .iter()
        .enumerate()
        .map(|(index, codec)| (codec.proto_name.as_str(), format!("trevrpcCodec{index}")))
        .collect();

    let mut out = String::new();
    out.push_str("// Code generated by protoc-gen-trevrpc-kotlin. DO NOT EDIT.\n");
    let _ = writeln!(
        out,
        "@file:JvmName({})",
        quote(&file_facade_name(file.name()))
    );
    let package = java_package(file);
    if !package.is_empty() {
        let _ = writeln!(out, "\npackage {}", kotlin_dotted(package));
    }
    out.push('\n');
    // Only streaming methods take or return a Flow.
    if services
        .iter()
        .flat_map(|service| &service.methods)
        .any(|method| method.client_streaming || method.server_streaming)
    {
        out.push_str("import kotlinx.coroutines.flow.Flow\n\n");
    }
    for codec in &codecs {
        generate_codec(
            &mut out,
            &runtime,
            codec,
            codec_names.get(codec.proto_name.as_str()),
        );
    }
    for (index, service) in services.iter().enumerate() {
        if index > 0 {
            out.push('\n');
        }
        generate_service(&mut out, &runtime, service, &codec_names);
    }
    Ok(out)
}

/// `generateCodec`: the codec of one message type, which takes the field tags the generator
/// computed instead of the message's descriptor, which protobuf-javalite messages lack, so that
/// the same code serves both runtimes.
fn generate_codec(out: &mut String, runtime: &str, type_ref: &TypeRef<'_>, name: Option<&String>) {
    let name = name.map_or("", String::as_str);
    let kotlin_type = &type_ref.kotlin_type;
    let tags = type_ref
        .wire_tags()
        .iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let _ = writeln!(
        out,
        "private val {name}: {runtime}.MessageCodec<{kotlin_type}> ="
    );
    let _ = writeln!(out, "    {runtime}.protobufCodec(");
    // The full protobuf name picks the type's compression dictionary.
    let _ = writeln!(
        out,
        "        messageType = {},",
        quote(
            type_ref
                .proto_name
                .strip_prefix('.')
                .unwrap_or(&type_ref.proto_name)
        )
    );
    let _ = writeln!(
        out,
        "        wireTypes = {runtime}.ProtobufWireTypes({tags}),"
    );
    let _ = writeln!(out, "        parse = {kotlin_type}::parseFrom,");
    out.push_str("    )\n\n");
}

/// `generateService`: a service's path constants and client.
fn generate_service(
    out: &mut String,
    runtime: &str,
    service: &Service<'_>,
    codec_names: &HashMap<&str, String>,
) {
    for method in &service.methods {
        let _ = writeln!(
            out,
            "public const val {}: String = {}",
            method.path_constant(service),
            quote(&method.path(service))
        );
    }
    out.push('\n');
    let _ = writeln!(out, "public class {}(", kotlin_ident(&service.client_name));
    let _ = writeln!(out, "    transport: {runtime}.RpcTransport,");
    let _ = writeln!(
        out,
        "    public val defaultCallOptions: {runtime}.CallOptions = {runtime}.CallOptions(),"
    );
    out.push_str(") {\n");
    let _ = writeln!(
        out,
        "    private val client: {runtime}.Client = {runtime}.Client(transport)"
    );
    out.push('\n');
    for method in &service.methods {
        generate_client_method(out, runtime, service, method, codec_names);
    }
    out.push_str("}\n");
}

/// `generateClientMethod`: the client method of `method`.
fn generate_client_method(
    out: &mut String,
    runtime: &str,
    service: &Service<'_>,
    method: &Method<'_>,
    codec_names: &HashMap<&str, String>,
) {
    let path_constant = method.path_constant(service);
    let codec = |type_ref: &TypeRef<'_>| {
        codec_names
            .get(type_ref.proto_name.as_str())
            .cloned()
            .unwrap_or_default()
    };
    let (input_codec, output_codec) = (codec(method.input), codec(method.output));
    let input = &method.input.kotlin_type;
    let output = &method.output.kotlin_type;
    let name = kotlin_ident(&method.name);
    // The schema's priority applies under the client's defaults and the call's options.
    let defaults = method.marks.priority.map_or_else(
        || "defaultCallOptions".to_owned(),
        |(urgency, incremental)| {
            format!(
                "defaultCallOptions.withDefaultPriority({runtime}.Priority(urgency = {urgency}, \
                 incremental = {incremental}))"
            )
        },
    );
    let arguments = format!("{input_codec}, {output_codec}, {defaults}.options())");
    let (signature, call) = match (method.client_streaming, method.server_streaming) {
        (true, true) => (
            format!("public fun {name}(\n        requests: Flow<{input}>,"),
            format!(
                "): Flow<{output}> =\n        client.bidirectionalStreaming({path_constant}, \
                 requests, {arguments}"
            ),
        ),
        (true, false) => (
            format!("public suspend fun {name}(\n        requests: Flow<{input}>,"),
            format!(
                "): {output} =\n        client.clientStreaming({path_constant}, requests, \
                 {arguments}"
            ),
        ),
        (false, true) => (
            format!("public fun {name}(\n        request: {input},"),
            format!(
                "): Flow<{output}> =\n        client.serverStreaming({path_constant}, request, \
                 {arguments}"
            ),
        ),
        (false, false) => (
            format!("public suspend fun {name}(\n        request: {input},"),
            format!("): {output} =\n        client.unary({path_constant}, request, {arguments}"),
        ),
    };
    // The method's compression goes after the options, as the runtime's last arguments.
    let compression: Vec<String> = [
        method
            .compress_stream
            .constant()
            .map(|directions| format!("{runtime}.CompressStream.{directions}")),
        method.compress_plain.constant().map(|directions| {
            format!("compressMessages = {runtime}.CompressMessages.{directions}")
        }),
    ]
    .into_iter()
    .flatten()
    .collect();

    let mut generated = String::new();
    let _ = writeln!(generated, "    {signature}");
    let _ = writeln!(
        generated,
        "        options: {runtime}.CallOptions.() -> {runtime}.CallOptions = {{ this }},"
    );
    if compression.is_empty() {
        let _ = writeln!(generated, "    {call}");
    } else {
        let call = call.strip_suffix(')').unwrap_or(&call);
        let _ = writeln!(generated, "    {call}, {})", compression.join(", "));
    }
    let delivery = (
        method.marks.request_delivery,
        method.marks.response_delivery,
    );
    if delivery == (Delivery::Reliable, Delivery::Reliable) {
        out.push_str(&generated);
    } else {
        document_delivery(out, &generated, delivery);
    }
    out.push('\n');
}

/// `documentDelivery`: `generated`, with a `KDoc` block before each public function. The schema marks
/// the method's messages droppable or unreliable, but Cronet exposes no datagrams and no
/// unidirectional streams, so every message travels reliably and in order on the call's stream.
///
/// The plugin splits the code into lines as Kotlin's `lineSequence` does, at `\r\n`, `\n` and
/// `\r`, and joins them with `\n`.
fn document_delivery(
    out: &mut String,
    generated: &str,
    (requests, responses): (Delivery, Delivery),
) {
    let marking = if requests != Delivery::Reliable && requests == responses {
        format!("requests and responses {}", delivery_name(requests))
    } else {
        [("requests", requests), ("responses", responses)]
            .into_iter()
            .filter(|(_, delivery)| *delivery != Delivery::Reliable)
            .map(|(direction, delivery)| format!("{direction} {}", delivery_name(delivery)))
            .collect::<Vec<_>>()
            .join(" and ")
    };
    let normalized = generated.replace("\r\n", "\n").replace('\r', "\n");
    let mut lines = Vec::new();
    for line in normalized.split('\n') {
        if line.starts_with("    public suspend fun ") || line.starts_with("    public fun ") {
            lines.push("    /**".to_owned());
            lines.push(format!(
                "     * The schema marks this method's {marking}. Cronet has no datagrams and no"
            ));
            lines.push(
                "     * unidirectional streams, so this client delivers every message reliably and \
                 in order on the call's stream."
                    .to_owned(),
            );
            lines.push("     */".to_owned());
        }
        lines.push(line.to_owned());
    }
    out.push_str(&lines.join("\n"));
}

/// The name of a `trevrpc.Delivery` in the plugin's documentation.
const fn delivery_name(delivery: Delivery) -> &'static str {
    match delivery {
        Delivery::Reliable => "reliable",
        Delivery::Droppable => "droppable",
        Delivery::Unreliable => "unreliable",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::tests::{method_options, request};

    #[test]
    fn a_malformed_method_option_is_reported_in_the_response() {
        let response = generate(&request(Some(method_options(&[0x08])), None))
            .unwrap_or_else(|error| panic!("{error}"));
        let response =
            Response::decode(response.as_slice()).unwrap_or_else(|error| panic!("{error}"));
        let error = response.error.unwrap_or_default();
        assert!(
            error.starts_with("pkg.Svc.Call: malformed (trevrpc.method) option: "),
            "{error}"
        );
        assert_eq!(response.file.len(), 0);
    }

    #[test]
    fn options_are_parsed_as_the_plugin_parses_them() {
        let options = Options::parse(",runtime_package=a.b,,file_suffix=,paths=source_relative,")
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(options.runtime_package, "a.b");
        assert_eq!(options.file_suffix, "");
        assert!(options.paths == Paths::SourceRelative);
        let error = |parameter| Options::parse(parameter).err().unwrap_or_default();
        assert_eq!(
            error("lite"),
            "invalid trevrpc-kotlin option \"lite\"; expected key=value"
        );
        assert_eq!(
            error("runtime_package="),
            "runtime_package must not be empty"
        );
        assert_eq!(
            error("paths=x$"),
            "invalid trevrpc-kotlin paths \"x\\$\"; expected \"import\" or \"source_relative\""
        );
        assert_eq!(error("=x"), "unknown trevrpc-kotlin option \"\"");
    }

    /// The plugin indexes the messages of every file before it validates anything, and fails, rather
    /// than responds, when a file without `java_multiple_files` has no outer class it can name.
    #[test]
    fn an_outer_class_that_cant_be_named_fails_the_generator() {
        let message = |name: &str| prost_types::DescriptorProto {
            name: Some(name.to_owned()),
            ..prost_types::DescriptorProto::default()
        };
        let request = CodeGeneratorRequest {
            file_to_generate: vec!["widget.proto".to_owned()],
            proto_file: vec![FileDescriptorProto {
                name: Some("widget.proto".to_owned()),
                package: Some("a".to_owned()),
                message_type: vec![message("Widget"), message("WidgetOuterClass")],
                ..FileDescriptorProto::default()
            }],
            ..CodeGeneratorRequest::default()
        };
        assert_eq!(
            generate(&request.encode_to_vec()),
            Err(
                "protobuf file \"widget.proto\" requires an explicit java_outer_classname \
                 because protoc-derived outer class \"WidgetOuterClass\" conflicts with a \
                 top-level declaration"
                    .to_owned()
            )
        );
    }

    #[test]
    fn output_files_are_named_for_their_protos() {
        let file = |name: &str, java_package: Option<&str>| FileDescriptorProto {
            name: Some(name.to_owned()),
            package: Some("p.q".to_owned()),
            options: java_package.map(|package| prost_types::FileOptions {
                java_package: Some(package.to_owned()),
                ..prost_types::FileOptions::default()
            }),
            ..FileDescriptorProto::default()
        };
        let options = |paths| Options {
            runtime_package: String::new(),
            file_suffix: ".kt".to_owned(),
            paths,
        };
        let import = options(Paths::Import);
        assert_eq!(
            output_file_name(&file("a/b.proto", None), &import),
            "p/q/b.kt"
        );
        assert_eq!(
            output_file_name(&file("a.b/c", Some(".x..y")), &import),
            "x/y/c.kt"
        );
        assert_eq!(
            output_file_name(&file("c.proto", Some("")), &import),
            "c.kt"
        );
        assert_eq!(
            output_file_name(&file("a/b.proto", None), &options(Paths::SourceRelative)),
            "a/b.kt"
        );
    }
}
