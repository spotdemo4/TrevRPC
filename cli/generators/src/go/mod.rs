//! The services of Go code. `protoc-gen-trevrpc-go` (`trevrpc-go/cmd/protoc-gen-trevrpc-go`) runs
//! this generator as WebAssembly. It was ported from that plugin's Go implementation, whose
//! options, errors, file names and content it keeps byte for byte: `tests/go/expected` in the
//! code generator holds that implementation's output.

mod names;
mod protogen;
mod source;

use std::collections::HashMap;

use prost::Message;
use prost_types::compiler::{CodeGeneratorRequest, code_generator_response};
use prost_types::{MethodDescriptorProto, ServiceDescriptorProto};

use crate::schema::{
    COMPRESSION_MESSAGE, COMPRESSION_STREAM, COMPRESSION_UNSPECIFIED, Delivery, MAX_URGENCY, Marks,
    MethodMarks,
};
use names::{go_camel_case, is_identifier, quoted};
use protogen::{File, GoIdent, Plugin};
use source::Source;

use crate::{
    EDITION_2024, EDITION_PROTO2, FEATURE_PROTO3_OPTIONAL, FEATURE_SUPPORTS_EDITIONS, Response,
};

/// The features the generator's responses declare, as protoc-gen-go's do: proto3 optional fields
/// and editions, whose features the code doesn't depend on, since it only names message types and
/// reads the `trevrpc.method` option.
pub const FEATURES: u64 = FEATURE_PROTO3_OPTIONAL | FEATURE_SUPPORTS_EDITIONS;
/// The oldest edition it supports, as protoc-gen-go does.
pub const MINIMUM_EDITION: i32 = EDITION_PROTO2;
/// The latest edition it supports, as protoc-gen-go does.
pub const MAXIMUM_EDITION: i32 = EDITION_2024;

/// The import path of `context`.
const CONTEXT: &str = "context";

/// Generates the services of the requested files: takes an encoded `CodeGeneratorRequest` and
/// returns an encoded `CodeGeneratorResponse`.
///
/// # Errors
///
/// A request that can't be decoded. Errors in the request, such as a bad option, go in the
/// response, as they do from the plugin.
pub fn generate(request: &[u8]) -> Result<Vec<u8>, String> {
    let marks = Marks::from_request(request)
        .map_err(|error| format!("decode CodeGeneratorRequest: {error}"))?;
    let request = CodeGeneratorRequest::decode(request)
        .map_err(|error| format!("decode CodeGeneratorRequest: {error}"))?;
    // As protogen does, only a response with files declares what the generator supports.
    let response = match respond(&request, &marks) {
        Ok(file) => Response {
            supported_features: Some(FEATURES),
            minimum_edition: Some(MINIMUM_EDITION),
            maximum_edition: Some(MAXIMUM_EDITION),
            file,
            ..Response::default()
        },
        Err(error) => Response {
            error: Some(error),
            ..Response::default()
        },
    };
    Ok(response.encode_to_vec())
}

/// The plugin's options, `runtime_import`, `file_suffix` and `service_prefix`.
struct Options {
    runtime_import: String,
    file_suffix: String,
    service_prefix: String,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            runtime_import: "trev.zip/llc/trevrpc/trevrpc-go".to_owned(),
            file_suffix: ".trevrpc.go".to_owned(),
            service_prefix: String::new(),
        }
    }
}

impl Options {
    fn set(&mut self, name: &str, value: &str) -> Result<(), String> {
        match name {
            "runtime_import" => value.clone_into(&mut self.runtime_import),
            "file_suffix" => value.clone_into(&mut self.file_suffix),
            "service_prefix" => value.clone_into(&mut self.service_prefix),
            _ => return Err(format!("unknown trevrpc-go option {}", quoted(name))),
        }
        Ok(())
    }

    fn validate(&self) -> Result<(), String> {
        if !self.runtime_import.contains('.') && !self.runtime_import.contains('/') {
            // The Go plugin formats the protogen.GoImportPath with %q, which quotes the quoted
            // path its String method returns.
            return Err(format!(
                "invalid runtime_import {}: expected a usable Go import path",
                quoted(&quoted(&self.runtime_import))
            ));
        }
        if self.file_suffix.is_empty() {
            return Err("file_suffix must not be empty".to_owned());
        }
        if !self.service_prefix.is_empty()
            && !is_identifier(&format!("{}Service", self.service_prefix))
        {
            return Err(format!(
                "invalid service_prefix {}: expected a Go identifier prefix",
                quoted(&self.service_prefix)
            ));
        }
        Ok(())
    }
}

/// `withDefaultSourceRelative`: puts generated files beside their protos unless the parameter
/// says where they go.
fn with_default_source_relative(parameter: &str) -> String {
    let placed = parameter.split(',').any(|parameter| {
        let name = parameter
            .split_once('=')
            .map_or(parameter, |(name, _)| name);
        matches!(name, "paths" | "module")
    });
    match (placed, parameter.is_empty()) {
        (true, _) => parameter.to_owned(),
        (false, true) => "paths=source_relative".to_owned(),
        (false, false) => format!("{parameter},paths=source_relative"),
    }
}

/// The files generated for the requested files.
fn respond(
    request: &CodeGeneratorRequest,
    marks: &Marks,
) -> Result<Vec<code_generator_response::File>, String> {
    let parameter = with_default_source_relative(request.parameter());
    let mut options = Options::default();
    let plugin = Plugin::new(request, &parameter, |name, value| options.set(name, value))?;
    options.validate()?;
    validate_generated_names(&plugin, marks, &options)?;

    let mut files = Vec::new();
    for file in plugin
        .files
        .iter()
        .filter(|file| file.generate && !file.proto.service.is_empty())
    {
        let name = format!("{}{}", file.prefix, options.file_suffix);
        let content = FileGenerator {
            plugin: &plugin,
            file,
            marks,
            options: &options,
            source: Source::new(&file.import_path),
        }
        .generate(is_go_file(&name))?;
        let trimmed = match &plugin.module {
            Some(module) => name
                .strip_prefix(&format!("{module}/"))
                .ok_or_else(|| {
                    format!(
                        "{name}: generated file does not match prefix {}",
                        quoted(module)
                    )
                })?
                .to_owned(),
            None => name.clone(),
        };
        // trevrpc-go annotates nothing, so the annotations are empty.
        let meta = (plugin.annotate_code && is_go_file(&name)).then(|| format!("{trimmed}.meta"));
        files.push(code_generator_response::File {
            name: Some(trimmed),
            content: Some(content),
            ..code_generator_response::File::default()
        });
        if let Some(meta) = meta {
            files.push(code_generator_response::File {
                name: Some(meta),
                content: Some(String::new()),
                ..code_generator_response::File::default()
            });
        }
    }
    Ok(files)
}

/// Whether protogen formats `name`, and annotates it when asked to: whether it ends in `.go`.
#[expect(
    clippy::case_sensitive_file_extension_comparisons,
    reason = "protogen compares case-sensitively"
)]
fn is_go_file(name: &str) -> bool {
    name.ends_with(".go")
}

/// The full name of a service of `file`.
fn service_full_name(file: &File<'_>, service: &ServiceDescriptorProto) -> String {
    match file.proto.package() {
        "" => service.name().to_owned(),
        package => format!("{package}.{}", service.name()),
    }
}

/// `validateGeneratedNames`: rejects services whose methods need the same Go method, methods whose
/// options don't fit them, and services of a Go package that need the same declaration.
fn validate_generated_names(
    plugin: &Plugin<'_>,
    marks: &Marks,
    options: &Options,
) -> Result<(), String> {
    // The service that declares each name, by Go package.
    let mut package_owners: HashMap<&str, HashMap<String, (usize, usize)>> = HashMap::new();
    for file in plugin
        .files
        .iter()
        .filter(|file| file.generate && !file.proto.service.is_empty())
    {
        let owners = package_owners.entry(&file.import_path).or_default();
        for (service_index, service) in file.proto.service.iter().enumerate() {
            let full_name = service_full_name(file, service);
            validate_method_names(&full_name, service)?;
            for (method_index, method) in service.method.iter().enumerate() {
                validate_method_options(
                    &full_name,
                    method,
                    marks.method(file.index, service_index, method_index),
                )?;
            }
            let owner = (file.index, service_index);
            for name in generated_service_names(service, options) {
                if let Some(&(other_file, other_service)) = owners.get(&name)
                    && (other_file, other_service) != owner
                {
                    let other = plugin
                        .files
                        .iter()
                        .find(|file| file.index == other_file)
                        .and_then(|file| {
                            file.proto
                                .service
                                .get(other_service)
                                .map(|service| service_full_name(file, service))
                        })
                        .unwrap_or_default();
                    return Err(format!(
                        "go package {} services {other} and {full_name} both require generated \
                         declaration {name}",
                        quoted(&file.import_path)
                    ));
                }
                owners.insert(name, owner);
            }
        }
    }
    Ok(())
}

/// The package-level declarations and methods the code of `service` declares.
fn generated_service_names(service: &ServiceDescriptorProto, options: &Options) -> Vec<String> {
    let service_name = format!(
        "{}{}",
        options.service_prefix,
        go_camel_case(service.name())
    );
    let server_name = format!("{service_name}Server");
    let client_name = format!("{service_name}Client");
    let mut names = vec![
        server_name.clone(),
        client_name.clone(),
        format!("New{client_name}"),
        format!("Register{server_name}"),
        format!("(*{client_name}).mergedCallOptions"),
    ];
    for method in &service.method {
        let go_name = go_camel_case(method.name());
        names.push(format!("(*{client_name}).{go_name}"));
        names.push(full_method_const_name(&service_name, &go_name));
    }
    names
}

/// `validateGeneratedMethodNames`: rejects methods of a service that need the same Go method.
fn validate_method_names(full_name: &str, service: &ServiceDescriptorProto) -> Result<(), String> {
    let mut owners: HashMap<String, &MethodDescriptorProto> = HashMap::new();
    for method in &service.method {
        let go_name = go_camel_case(method.name());
        if let Some(owner) = owners.get(&go_name) {
            return Err(format!(
                "service {full_name} RPC methods {go_name} and {go_name} ({full_name}.{} and \
                 {full_name}.{}) both require generated Go method {go_name}",
                owner.name(),
                method.name()
            ));
        }
        owners.insert(go_name, method);
    }
    Ok(())
}

/// `validateMethodOptions`: rejects a delivery other than reliable for a direction the method
/// doesn't stream, stream compression on a unary method, a compression the generator doesn't
/// know, and an urgency past the least urgent.
fn validate_method_options(
    service: &str,
    method: &MethodDescriptorProto,
    marks: MethodMarks,
) -> Result<(), String> {
    let full_name = format!("{service}.{}", method.name());
    match marks.compression {
        COMPRESSION_UNSPECIFIED | COMPRESSION_MESSAGE => {}
        COMPRESSION_STREAM => {
            if !method.client_streaming() && !method.server_streaming() {
                return Err(format!(
                    "{full_name}: COMPRESSION_STREAM requires a streaming method"
                ));
            }
        }
        other => return Err(format!("{full_name}: unknown compression {other}")),
    }
    if marks.request_delivery != Delivery::Reliable && !method.client_streaming() {
        return Err(format!(
            "{full_name}: request_delivery requires a client-streaming or bidirectional method"
        ));
    }
    if marks.response_delivery != Delivery::Reliable && !method.server_streaming() {
        return Err(format!(
            "{full_name}: response_delivery requires a server-streaming or bidirectional method"
        ));
    }
    if let Some((urgency, _)) = marks.priority
        && urgency > MAX_URGENCY
    {
        return Err(format!(
            "{full_name}: priority urgency {urgency} is above {MAX_URGENCY}"
        ));
    }
    Ok(())
}

/// The name of the constant that holds a method's full path, such as
/// `Greeter_SayHello_FullMethodName`.
fn full_method_const_name(service_name: &str, method_go_name: &str) -> String {
    format!("{service_name}_{method_go_name}_FullMethodName")
}

/// One method of the file being generated, and what the generator needs of it.
struct Method<'a> {
    proto: &'a MethodDescriptorProto,
    go_name: String,
    input: &'a GoIdent,
    output: &'a GoIdent,
    /// The full names of the input and output types, without a leading dot.
    input_name: &'a str,
    output_name: &'a str,
    marks: MethodMarks,
}

impl Method<'_> {
    fn client_streaming(&self) -> bool {
        self.proto.client_streaming()
    }

    fn server_streaming(&self) -> bool {
        self.proto.server_streaming()
    }
}

/// Generates one file, calling on the source to qualify identifiers in the order the Go plugin
/// does, so that imports take the same names.
struct FileGenerator<'a> {
    plugin: &'a Plugin<'a>,
    file: &'a File<'a>,
    marks: &'a Marks,
    options: &'a Options,
    source: Source,
}

impl FileGenerator<'_> {
    fn generate(mut self, go: bool) -> Result<String, String> {
        for (service_index, service) in self.file.proto.service.iter().enumerate() {
            let methods = service
                .method
                .iter()
                .enumerate()
                .map(|(method_index, proto)| {
                    Ok(Method {
                        proto,
                        go_name: go_camel_case(proto.name()),
                        input: self.plugin.message(proto.input_type())?,
                        output: self.plugin.message(proto.output_type())?,
                        input_name: proto.input_type().trim_start_matches('.'),
                        output_name: proto.output_type().trim_start_matches('.'),
                        marks: self
                            .marks
                            .method(self.file.index, service_index, method_index),
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            self.service(service, &methods);
        }
        let package = format!("package {}", self.file.package_name);
        Ok(self.source.content(
            &[
                "// Code generated by protoc-gen-trevrpc-go. DO NOT EDIT.",
                "",
                &package,
            ],
            go,
        ))
    }

    fn context(&mut self) -> String {
        self.source.qualified(&GoIdent {
            name: "Context".to_owned(),
            import_path: CONTEXT.to_owned(),
        })
    }

    fn runtime(&mut self, name: &str) -> String {
        self.source.qualified(&GoIdent {
            name: name.to_owned(),
            import_path: self.options.runtime_import.clone(),
        })
    }

    fn message_type(&mut self, ident: &GoIdent) -> String {
        format!("*{}", self.source.qualified(ident))
    }

    fn message_factory(&mut self, ident: &GoIdent) -> String {
        let type_name = self.source.qualified(ident);
        format!("func() *{type_name} {{ return &{type_name}{{}} }}")
    }

    fn service(&mut self, service: &ServiceDescriptorProto, methods: &[Method<'_>]) {
        let go_name = go_camel_case(service.name());
        let service_name = format!("{}{go_name}", self.options.service_prefix);
        let server_name = format!("{service_name}Server");
        let client_name = format!("{service_name}Client");
        let full_name = service_full_name(self.file, service);
        let context = self.context();

        self.source.line(
            0,
            format!("// Full method paths (\"/package.Service/Method\") of the {go_name} service."),
        );
        self.source.line(0, "const (");
        for method in methods {
            self.source.constant(
                1,
                full_method_const_name(&service_name, &method.go_name),
                quoted(&format!("/{full_name}/{}", method.proto.name())),
            );
        }
        self.source.line(0, ")");
        self.source.blank();

        self.source.line(
            0,
            format!("// {server_name} handles the {go_name} service."),
        );
        self.source
            .line(0, format!("type {server_name} interface {{"));
        for method in methods {
            self.source.line(
                1,
                format!(
                    "// {} handles the {} RPC.",
                    method.go_name,
                    method.proto.name()
                ),
            );
            let request = self.server_request_type(method);
            let response = self.server_response_type(method);
            self.source.line(
                1,
                format!(
                    "{}({context}, {request}) ({response}, error)",
                    method.go_name
                ),
            );
        }
        self.source.line(0, "}");
        self.source.blank();

        self.client(&go_name, &client_name);
        for method in methods {
            self.client_method(&client_name, &service_name, method);
        }

        let server = self.runtime("Server");
        self.source.line(
            0,
            format!("// Register{server_name} registers handlers for the {go_name} service."),
        );
        self.source.line(
            0,
            format!(
                "func Register{server_name}(server *{server}, implementation {server_name}) {{"
            ),
        );
        if !methods.is_empty() {
            // Looked up once per registration, not per call.
            let descriptor = self.source.qualified(&self.file.descriptor_ident);
            self.source.line(
                1,
                format!(
                    "methods := {descriptor}.Services().ByName({}).Methods()",
                    quoted(service.name())
                ),
            );
        }
        for method in methods {
            self.registration(&service_name, method);
        }
        self.source.line(0, "}");
        self.source.blank();
    }

    /// The client type, its constructor and `mergedCallOptions`.
    fn client(&mut self, service_go_name: &str, client_name: &str) {
        self.source.line(
            0,
            format!("// {client_name} calls the {service_go_name} service."),
        );
        self.source.line(0, format!("type {client_name} struct {{"));
        let transport = self.runtime("Transport");
        self.source.field(1, "transport", transport);
        let call_option = self.runtime("CallOption");
        self.source.field(1, "options", format!("[]{call_option}"));
        self.source.line(0, "}");
        self.source.blank();
        self.source.line(
            0,
            format!("// New{client_name} creates a client for the {service_go_name} service."),
        );
        let transport = self.runtime("Transport");
        let call_option = self.runtime("CallOption");
        self.source.line(
            0,
            format!(
                "func New{client_name}(transport {transport}, options ...{call_option}) \
                 *{client_name} {{"
            ),
        );
        self.source.line(
            1,
            format!("return &{client_name}{{transport: transport, options: options}}"),
        );
        self.source.line(0, "}");
        self.source.blank();

        let call_option = self.runtime("CallOption");
        self.source.line(
            0,
            "// mergedCallOptions puts the options of the schema first, then those of the client, \
             then the call's own.",
        );
        self.source.line(
            0,
            format!(
                "func (c *{client_name}) mergedCallOptions(overrides []{call_option}, schema \
                 ...{call_option}) []{call_option} {{"
            ),
        );
        for (indent, text) in [
            (1, "if len(schema) == 0 {"),
            (2, "if len(c.options) == 0 {"),
            (3, "return overrides"),
            (2, "}"),
            (2, "if len(overrides) == 0 {"),
            (3, "return c.options"),
            (2, "}"),
            (1, "}"),
        ] {
            self.source.line(indent, text);
        }
        self.source.line(
            1,
            format!(
                "merged := make([]{call_option}, 0, len(schema)+len(c.options)+len(overrides))"
            ),
        );
        for text in [
            "merged = append(merged, schema...)",
            "merged = append(merged, c.options...)",
            "merged = append(merged, overrides...)",
            "return merged",
        ] {
            self.source.line(1, text);
        }
        self.source.line(0, "}");
        self.source.blank();
    }

    fn client_method(&mut self, client_name: &str, service_name: &str, method: &Method<'_>) {
        let context = self.context();
        let input = self.message_type(method.input);
        let output = self.message_type(method.output);
        let factory = self.message_factory(method.output);
        let options = format!("options ...{}", self.runtime("CallOption"));
        let schema = self.schema_options(method, Kind::Call);
        let merged = if schema.is_empty() {
            "c.mergedCallOptions(options)...".to_owned()
        } else {
            format!("c.mergedCallOptions(options, {})...", schema.join(", "))
        };
        let go_name = &method.go_name;
        let call_prefix = format!(
            "(ctx, c.transport, {}, ",
            full_method_const_name(service_name, go_name)
        );

        self.source.line(
            0,
            format!("// {go_name} calls the {} RPC.", method.proto.name()),
        );
        let (signature, body) = match (method.client_streaming(), method.server_streaming()) {
            (true, true) => {
                let call = self.runtime("BidirectionalStreamingCall");
                let helper = self.runtime("BidirectionalStreaming");
                (
                    format!(
                        "func (c *{client_name}) {go_name}(ctx {context}, {options}) \
                         ({call}[{input}, {output}], error) {{"
                    ),
                    format!("return {helper}[{input}, {output}]{call_prefix}{factory}, {merged})"),
                )
            }
            (true, false) => {
                let call = self.runtime("ClientStreamingCall");
                let helper = self.runtime("ClientStreaming");
                (
                    format!(
                        "func (c *{client_name}) {go_name}(ctx {context}, {options}) \
                         ({call}[{input}, {output}], error) {{"
                    ),
                    format!("return {helper}[{input}, {output}]{call_prefix}{factory}, {merged})"),
                )
            }
            (false, true) => {
                let call = self.runtime("ServerStreamingCall");
                let helper = self.runtime("ServerStreaming");
                (
                    format!(
                        "func (c *{client_name}) {go_name}(ctx {context}, request {input}, \
                         {options}) ({call}[{output}], error) {{"
                    ),
                    format!(
                        "return {helper}[{input}, {output}]{call_prefix}request, {factory}, \
                         {merged})"
                    ),
                )
            }
            (false, false) => {
                let helper = self.runtime("Unary");
                (
                    format!(
                        "func (c *{client_name}) {go_name}(ctx {context}, request {input}, \
                         {options}) ({output}, error) {{"
                    ),
                    format!(
                        "return {helper}[{input}, {output}]{call_prefix}request, {factory}, \
                         {merged})"
                    ),
                )
            }
        };
        self.source.line(0, signature);
        self.source.line(1, body);
        self.source.line(0, "}");
        self.source.blank();
    }

    fn registration(&mut self, service_name: &str, method: &Method<'_>) {
        let input = self.message_type(method.input);
        let output = self.message_type(method.output);
        let factory = self.message_factory(method.input);
        let helper = self.runtime(
            match (method.client_streaming(), method.server_streaming()) {
                (true, true) => "RegisterBidirectionalStreaming",
                (true, false) => "RegisterClientStreaming",
                (false, true) => "RegisterServerStreaming",
                (false, false) => "RegisterUnary",
            },
        );
        let mut route = self.schema_options(method, Kind::Route);
        let descriptor = self.runtime("RouteMethodDescriptor");
        route.push(format!(
            "{descriptor}(methods.ByName({}))",
            quoted(method.proto.name())
        ));
        self.source.line(
            1,
            format!(
                "{helper}[{input}, {output}](server, {}, {factory}, implementation.{}, {})",
                full_method_const_name(service_name, &method.go_name),
                method.go_name,
                route.join(", ")
            ),
        );
    }

    fn server_request_type(&mut self, method: &Method<'_>) -> String {
        if method.client_streaming() {
            let stream = self.runtime("MessageStream");
            let input = self.message_type(method.input);
            return format!("{stream}[{input}]");
        }
        self.message_type(method.input)
    }

    fn server_response_type(&mut self, method: &Method<'_>) -> String {
        let output = self.message_type(method.output);
        if method.server_streaming() {
            let stream = self.runtime("MessageStream");
            return format!("{stream}[{output}]");
        }
        output
    }

    /// The call options (`schemaCallOptions`) or route options (`schemaRouteOptions`, less the
    /// method descriptor) the schema sets on `method`, as Go expressions.
    fn schema_options(&mut self, method: &Method<'_>, kind: Kind) -> Vec<String> {
        let mut options = Vec::new();
        if let Some(delivery) = self.delivery_literal(method) {
            let wrapper = self.runtime(&format!("{}Delivery", kind.prefix()));
            options.push(format!("{wrapper}({delivery})"));
        }
        let (requests, responses) = self.stream_compression(method);
        if requests || responses {
            let literal = self.runtime("StreamCompression");
            let wrapper = self.runtime(&format!("{}StreamCompression", kind.prefix()));
            options.push(format!(
                "{wrapper}({literal}{{Requests: {requests}, Responses: {responses}}})"
            ));
        }
        let (requests, responses) = self.plain_compression(method);
        if requests || responses {
            let literal = self.runtime("PlainCompression");
            let wrapper = self.runtime(&format!("{}PlainCompression", kind.prefix()));
            options.push(format!(
                "{wrapper}({literal}{{Requests: {requests}, Responses: {responses}}})"
            ));
        }
        if let Some((urgency, incremental)) = method.marks.priority {
            let wrapper = self.runtime(&format!("{}Priority", kind.prefix()));
            options.push(format!("{wrapper}({urgency}, {incremental})"));
        }
        options
    }

    /// The `MethodDelivery` of `method`, or `None` when both directions are reliable.
    fn delivery_literal(&mut self, method: &Method<'_>) -> Option<String> {
        let (requests, responses) = (
            method.marks.request_delivery,
            method.marks.response_delivery,
        );
        if requests == Delivery::Reliable && responses == Delivery::Reliable {
            return None;
        }
        let literal = self.runtime("MethodDelivery");
        let requests = self.delivery_constant(requests);
        let responses = self.delivery_constant(responses);
        Some(format!(
            "{literal}{{Requests: {requests}, Responses: {responses}}}"
        ))
    }

    fn delivery_constant(&mut self, delivery: Delivery) -> String {
        self.runtime(match delivery {
            Delivery::Reliable => "DeliveryReliable",
            Delivery::Droppable => "DeliveryDroppable",
            Delivery::Unreliable => "DeliveryUnreliable",
        })
    }

    /// The directions of `method` that `COMPRESSION_STREAM` lets be stream-compressed: those that
    /// stream and whose message type has no redacted field.
    fn stream_compression(&self, method: &Method<'_>) -> (bool, bool) {
        if method.marks.compression != COMPRESSION_STREAM {
            return (false, false);
        }
        (
            method.client_streaming() && !self.marks.is_redacted(method.input_name),
            method.server_streaming() && !self.marks.is_redacted(method.output_name),
        )
    }

    /// The directions of `method` that `COMPRESSION_MESSAGE`, or `COMPRESSION_STREAM`, which
    /// includes it, lets be compressed without a dictionary: those whose message type has no
    /// redacted field.
    fn plain_compression(&self, method: &Method<'_>) -> (bool, bool) {
        if method.marks.compression == COMPRESSION_UNSPECIFIED {
            return (false, false);
        }
        (
            !self.marks.is_redacted(method.input_name),
            !self.marks.is_redacted(method.output_name),
        )
    }
}

/// Whether schema options are for a client's calls or for a server's routes.
#[derive(Clone, Copy)]
enum Kind {
    Call,
    Route,
}

impl Kind {
    /// The prefix of the runtime's functions that set an option: `With` or `Route`.
    const fn prefix(self) -> &'static str {
        match self {
            Self::Call => "With",
            Self::Route => "Route",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_go_beside_their_protos_unless_the_parameter_places_them() {
        assert_eq!(with_default_source_relative(""), "paths=source_relative");
        assert_eq!(
            with_default_source_relative("service_prefix=Api"),
            "service_prefix=Api,paths=source_relative"
        );
        assert_eq!(with_default_source_relative("paths=import"), "paths=import");
        assert_eq!(
            with_default_source_relative("module=example.com/m"),
            "module=example.com/m"
        );
    }

    #[test]
    fn options_are_validated_as_the_go_plugin_validates_them() {
        let mut options = Options::default();
        assert!(options.validate().is_ok());
        options.set("service_prefix", "1").unwrap_or_default();
        assert!(options.validate().is_err());
        assert_eq!(
            options.set("import_path", "x"),
            Err("unknown trevrpc-go option \"import_path\"".to_owned())
        );
    }
}
