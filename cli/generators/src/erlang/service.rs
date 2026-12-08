//! The module of a service, as `trevrpc_gen_service` writes it: a behaviour, one callback per
//! method; `routes/1`, the service's routes for `trevrpc_server`; per method, a function that
//! calls it on a `trevrpc_channel`, with and without call options; and `descriptor_set/0` when its
//! proto file imports `buf/validate/validate.proto`, however indirectly.
//!
//! Messages are those of gpb's module of the service's proto file: gpb names them by their full
//! names (`use_packages`), its records too, and the codecs call its `encode_msg/2` and
//! `decode_msg/2`.

use std::fmt::Write as _;

use super::descriptor::{File, Method, Service};
use super::names::{atom, qualified, snake};
use crate::schema::{COMPRESSION_STREAM, COMPRESSION_UNSPECIFIED, Delivery, MAX_URGENCY, Marks};

/// The functions of a service module that its methods' can't be named after.
const RESERVED: [&str; 4] = ["routes", "descriptor_set", "module_info", "behaviour_info"];

/// How messages are represented: gpb's maps, or its records, whose definitions are in the
/// messages module's `.hrl`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Format {
    #[default]
    Maps,
    Records,
}

/// What a service module is generated from.
pub struct Context<'a> {
    pub file: &'a File,
    pub service: &'a Service,
    /// The service's module.
    pub module: &'a str,
    /// The module of its file's messages.
    pub messages_module: &'a str,
    pub format: Format,
    /// The message types with a redacted field.
    pub marks: &'a Marks,
    /// The descriptor set of the file, if it has `buf.validate` rules to read.
    pub descriptor_set: Option<&'a [u8]>,
}

/// How a direction's messages may be compressed without a dictionary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    None,
    Message,
    Stream,
}

impl Mode {
    #[must_use]
    pub const fn atom(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Message => "message",
            Self::Stream => "stream",
        }
    }
}

/// The `compression` of a method's routes and calls, as `trevrpc_zstd:directions()`: one mode for
/// both directions, or a mode per direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    Both(Mode),
    Directions { requests: Mode, responses: Mode },
}

/// A direction of a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Requests,
    Responses,
}

impl Direction {
    #[must_use]
    pub const fn atom(self) -> &'static str {
        match self {
            Self::Requests => "requests",
            Self::Responses => "responses",
        }
    }
}

/// Checks the services of `files` (see [`check`]).
///
/// # Errors
///
/// The first error.
pub fn check_files(files: &[&File]) -> Result<(), String> {
    for file in files {
        for service in &file.services {
            check(&file.package, service)?;
        }
    }
    Ok(())
}

/// Checks that a service's methods have distinct function names, none of them taken, and options
/// that apply to them.
///
/// # Errors
///
/// The first of: two methods with the same function, a method whose function is taken, and an
/// option a method can't have.
pub fn check(package: &str, service: &Service) -> Result<(), String> {
    let full = qualified(package, &service.name);
    let named: Vec<(String, &str)> = service
        .methods
        .iter()
        .map(|method| (snake(&method.name), method.name.as_str()))
        .collect();
    for (snake, first) in &named {
        for (other, second) in &named {
            if other == snake && first < second {
                return Err(format!(
                    "service {full} RPC methods {first} and {second} both require generated \
                     function {snake}"
                ));
            }
        }
    }
    if let Some((snake, name)) = named
        .iter()
        .find(|(snake, _)| RESERVED.contains(&snake.as_str()))
    {
        return Err(format!(
            "service {full} RPC method {name} requires generated function {snake}, which is taken"
        ));
    }
    for method in &service.methods {
        check_method(&full, method)?;
    }
    Ok(())
}

fn check_method(service: &str, method: &Method) -> Result<(), String> {
    let full = format!("{service}.{}", method.name);
    let compression = method.compression();
    let streams = method.client_streaming || method.server_streaming;
    if compression == COMPRESSION_STREAM.cast_unsigned().into() && !streams {
        return Err(format!(
            "{full}: COMPRESSION_STREAM requires a streaming method"
        ));
    }
    if compression > COMPRESSION_STREAM.cast_unsigned().into() {
        return Err(format!("{full}: unknown compression {compression}"));
    }
    if let Some(name) = delivery_name(method.marks.request_delivery)
        && !method.client_streaming
    {
        return Err(format!(
            "{full}: request_delivery {name} requires a client-streaming or bidirectional method"
        ));
    }
    if let Some(name) = delivery_name(method.marks.response_delivery)
        && !method.server_streaming
    {
        return Err(format!(
            "{full}: response_delivery {name} requires a server-streaming or bidirectional method"
        ));
    }
    if let Some((urgency, _)) = method.marks.priority
        && urgency > MAX_URGENCY
    {
        return Err(format!("{full}: priority urgency {urgency} is above 7"));
    }
    Ok(())
}

const fn delivery_name(delivery: Delivery) -> Option<&'static str> {
    match delivery {
        Delivery::Reliable => None,
        Delivery::Droppable => Some("DELIVERY_DROPPABLE"),
        Delivery::Unreliable => Some("DELIVERY_UNRELIABLE"),
    }
}

/// The source of a service module, generated from the proto file `source`.
#[must_use]
pub fn generate(source: &str, context: &Context<'_>) -> String {
    let service = context.service;
    let methods = &service.methods;
    let full = qualified(&context.file.package, &service.name);
    let mut out = String::new();
    out.push_str("%% @generated by protoc-gen-trevrpc-erlang. DO NOT EDIT.\n%% Source: ");
    out.push_str(source);
    out.push_str("\n\n-module(");
    out.push_str(&atom(context.module));
    out.push_str(").\n-moduledoc \"\"\"\nThe `");
    out.push_str(&full);
    out.push_str(
        "` service: the behaviour of a module that\nhandles it, its routes for \
         `m:trevrpc_server`, and a function per method\nthat calls it on a \
         `m:trevrpc_channel`.\n\"\"\".\n",
    );
    if context.format == Format::Records {
        out.push_str("-include(\"");
        out.push_str(context.messages_module);
        out.push_str(".hrl\").\n");
    }
    out.push_str("\n-export([routes/1]).\n");
    if context.descriptor_set.is_some() {
        out.push_str("-export([descriptor_set/0]).\n");
    }
    exports(methods, &mut out);
    out.push_str("\n-export_type([handlers/0]).\n");
    for method in methods {
        callback(context, method, &mut out);
    }
    handlers_type(context, methods, &mut out);
    routes(context, &full, methods, &mut out);
    for method in methods {
        client(context, &full, method, &mut out);
    }
    if let Some(set) = context.descriptor_set {
        out.push('\n');
        out.push_str(&descriptor_set_function(set, "the service's proto file"));
    }
    out
}

/// The source of `descriptor_set/0`, with its doc and spec, which returns `set`, the descriptor
/// set of `of`.
#[must_use]
pub fn descriptor_set_function(set: &[u8], of: &str) -> String {
    format!(
        "-doc \"\"\"\nThe encoded `google.protobuf.FileDescriptorSet` of\n{of} and every file it \
         imports, with their\n`buf.validate` rules, for `trevrpc_protovalidate:new/1`.\n\"\"\".\n\
         -spec descriptor_set() -> binary().\ndescriptor_set() ->\n    <<{}>>.\n",
        binary_lines(set).join("\n      ")
    )
}

/// A binary as adjacent string literals, which make one binary in `<<>>`, of at most 80
/// characters each: printable ASCII as itself, other bytes as three-digit octal escapes.
fn binary_lines(bytes: &[u8]) -> Vec<String> {
    literal_lines(bytes, 80, |byte| match byte {
        b'"' => "\\\"".to_owned(),
        b'\\' => "\\\\".to_owned(),
        b' '..=b'~' => char::from(byte).to_string(),
        _ => format!("\\{byte:03o}"),
    })
}

/// A binary as string literals in double quotes, each byte as `escape` writes it, each literal
/// of at most `width` characters between its quotes, or of one escape: a literal ends before the
/// escape that would make it longer. An empty binary is one empty literal.
#[must_use]
pub fn literal_lines(bytes: &[u8], width: usize, escape: impl Fn(u8) -> String) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();
    for &byte in bytes {
        let escaped = escape(byte);
        if line.len().saturating_add(escaped.len()) > width && !line.is_empty() {
            lines.push(format!("\"{line}\""));
            line.clear();
        }
        line.push_str(&escaped);
    }
    lines.push(format!("\"{line}\""));
    lines
}

fn exports(methods: &[Method], out: &mut String) {
    if methods.is_empty() {
        return;
    }
    let functions: Vec<String> = methods
        .iter()
        .flat_map(|method| {
            let arities: [u8; 2] = if method.client_streaming {
                [1, 2]
            } else {
                [2, 3]
            };
            arities.map(|arity| format!("    {}/{arity}", function(method)))
        })
        .collect();
    out.push_str("-export([\n");
    out.push_str(&functions.join(",\n"));
    out.push_str("\n]).\n");
}

/// The function of a method: its name in snake case.
#[must_use]
pub fn function(method: &Method) -> String {
    atom(&snake(&method.name))
}

fn callback(context: &Context<'_>, method: &Method, out: &mut String) {
    let _ = write!(
        out,
        "\n-callback {}({}) ->\n    {}.\n",
        function(method),
        handler_args(context, method).join(", "),
        handler_result(context, method)
    );
}

fn handler_args(context: &Context<'_>, method: &Method) -> Vec<String> {
    if method.client_streaming {
        vec!["trevrpc_call:call()".to_owned()]
    } else {
        vec![
            message_type(context, &method.input),
            "trevrpc_call:call()".to_owned(),
        ]
    }
}

fn handler_result(context: &Context<'_>, method: &Method) -> String {
    if method.server_streaming {
        "ok | {error, trevrpc_status:status()}".to_owned()
    } else {
        format!(
            "{{ok, {}}} | {{error, trevrpc_status:status()}}",
            message_type(context, &method.output)
        )
    }
}

/// The type of the message `name`: gpb's type of it as a map, or its record.
fn message_type(context: &Context<'_>, name: &str) -> String {
    match context.format {
        Format::Maps => format!("{}:{}()", atom(context.messages_module), atom(name)),
        Format::Records => format!("#{}{{}}", atom(name)),
    }
}

fn handlers_type(context: &Context<'_>, methods: &[Method], out: &mut String) {
    if methods.is_empty() {
        out.push_str(
            "\n%% A module that implements the behaviour.\n-type handlers() :: module() | #{}.\n",
        );
        return;
    }
    out.push_str(
        "\n%% A module that implements the behaviour, or handler funs by method name.\n\
         -type handlers() ::\n    module()\n    | #{\n",
    );
    let entries: Vec<String> = methods
        .iter()
        .map(|method| {
            format!(
                "        {} => fun(\n            ({}) ->\n                {}\n        )",
                function(method),
                handler_args(context, method).join(", "),
                handler_result(context, method)
            )
        })
        .collect();
    out.push_str(&entries.join(",\n"));
    out.push_str("\n    }.\n");
}

fn routes(context: &Context<'_>, service: &str, methods: &[Method], out: &mut String) {
    if methods.is_empty() {
        out.push_str(
            "\n-doc \"\"\"\n\
             The service's routes, for `m:trevrpc_server`: none, as it has no\n\
             methods. A handler in the map fails with `{unknown_method, Name, []}`.\n\
             \"\"\".\n\
             -spec routes(handlers()) -> trevrpc_server:routes().\n\
             routes(Module) when is_atom(Module) ->\n    #{};\n\
             routes(Handlers) when is_map(Handlers) ->\n    \
             maps:foreach(fun(Name, _) -> erlang:error({unknown_method, Name, []}) end, \
             Handlers),\n    #{}.\n",
        );
        return;
    }
    out.push_str(
        "\n-doc \"\"\"\n\
         The service's routes, for the `routes` of `m:trevrpc_server`.\n\
         `Handlers` is a module that implements the behaviour, or a map of\n\
         handler funs by method name; a method missing from the map is not\n\
         routed, and calls to it fail as `unimplemented`. A name that is no\n\
         method fails with `{unknown_method, Name, Methods}`.\n\
         \"\"\".\n\
         -spec routes(handlers()) -> trevrpc_server:routes().\n\
         routes(Module) when is_atom(Module) ->\n    routes(#{\n",
    );
    let handlers: Vec<String> = methods
        .iter()
        .map(|method| {
            let function = function(method);
            let arity = if method.client_streaming { 1 } else { 2 };
            format!("        {function} => fun Module:{function}/{arity}")
        })
        .collect();
    out.push_str(&handlers.join(",\n"));
    out.push_str("\n    });\nroutes(Handlers) when is_map(Handlers) ->\n    Routes = #{\n");
    let routes: Vec<String> = methods
        .iter()
        .map(|method| route(context, service, method))
        .collect();
    out.push_str(&routes.join(",\n"));
    out.push_str(
        "\n    },\n    maps:from_list([\n        case Routes of\n            \
         #{Name := {Path, Route}} ->\n                {Path, Route#{handler => Handler}};\n            \
         #{} ->\n                erlang:error({unknown_method, Name, \
         lists:sort(maps:keys(Routes))})\n        end\n     || Name := Handler <- Handlers\n    \
         ]).\n",
    );
}

/// Which of its message types a codec encodes, and which it decodes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Op {
    Decode,
    Encode,
}

fn route(context: &Context<'_>, service: &str, method: &Method) -> String {
    let fields: Vec<String> = [format!("kind => {}", kind(method))]
        .into_iter()
        .chain(schema_options(context, method, Op::Decode))
        .map(|field| format!("                {field}"))
        .collect();
    format!(
        "        {} =>\n            {{{}, #{{\n{}\n            }}}}",
        function(method),
        path(service, method),
        fields.join(",\n")
    )
}

fn client(context: &Context<'_>, service: &str, method: &Method, out: &mut String) {
    let path = path(service, method);
    let fields: Vec<String> = schema_options(context, method, Op::Encode)
        .into_iter()
        .map(|field| format!("        {field}"))
        .collect();
    let schema = format!("    Schema = #{{\n{}\n    }},\n", fields.join(",\n"));
    let name = &method.name;
    let f = function(method);
    if method.client_streaming {
        let call = if method.server_streaming {
            "bidi"
        } else {
            "client_stream"
        };
        let result = "{ok, trevrpc_client:call()} | {error, trevrpc_status:status()}";
        let _ = write!(
            out,
            "\n-doc \"Starts a call to {name} with no call options.\".\n\
             -spec {f}(pid()) -> {result}.\n\
             {f}(Channel) ->\n    {f}(Channel, #{{}}).\n\
             \n-doc \"Starts a call to {name}; see `trevrpc_client:{call}/3` for `Options`.\".\n\
             -spec {f}(pid(), trevrpc_client:options()) ->\n    {result}.\n\
             {f}(Channel, Options) ->\n{schema}    \
             trevrpc_client:{call}(Channel, {path}, maps:merge(Schema, Options)).\n"
        );
    } else {
        let call = if method.server_streaming {
            "server_stream"
        } else {
            "unary"
        };
        let result = client_result(context, method);
        let input = message_type(context, &method.input);
        let _ = write!(
            out,
            "\n-doc \"Calls {name} with no call options.\".\n\
             -spec {f}(pid(), {input}) ->\n    {result}.\n\
             {f}(Channel, Request) ->\n    {f}(Channel, Request, #{{}}).\n\
             \n-doc \"Calls {name}; see `trevrpc_client:{call}/4` for `Options`.\".\n\
             -spec {f}(pid(), {input}, trevrpc_client:options()) ->\n    {result}.\n\
             {f}(Channel, Request, Options) ->\n{schema}    \
             trevrpc_client:{call}(Channel, {path}, Request, maps:merge(Schema, Options)).\n"
        );
    }
}

fn client_result(context: &Context<'_>, method: &Method) -> String {
    if method.server_streaming {
        "{ok, trevrpc_client:call()} | {error, trevrpc_status:status()}".to_owned()
    } else {
        format!(
            "{{ok, {}, #{{\n        headers := trevrpc_metadata:metadata(), trailers := \
             trevrpc_metadata:metadata()\n    }}}}\n    | {{error, trevrpc_status:status()}}",
            message_type(context, &method.output)
        )
    }
}

/// The options a method's schema gives its routes and calls: its message types, how its messages
/// may be compressed and travel as datagrams, its priority, and its codec, which encodes one
/// side's messages and decodes the other's. `input_op` is what the codec does with requests: a
/// route decodes them, and a call encodes them.
fn schema_options(context: &Context<'_>, method: &Method, input_op: Op) -> Vec<String> {
    let module = atom(context.messages_module);
    let codec = |op: Op, message: &str| match op {
        Op::Encode => format!(
            "encode => fun(Message) -> {module}:encode_msg(Message, {}) end",
            atom(message)
        ),
        Op::Decode => format!(
            "decode => fun(Bin) -> {module}:decode_msg(Bin, {}) end",
            atom(message)
        ),
    };
    // The plugin sorts the codec's functions, decode before encode, and indents them as deep as
    // the schema.
    let (ops, indent) = match input_op {
        Op::Decode => (
            [(Op::Decode, &method.input), (Op::Encode, &method.output)],
            "                ",
        ),
        Op::Encode => (
            [(Op::Decode, &method.output), (Op::Encode, &method.input)],
            "        ",
        ),
    };
    let mut fields = vec![
        format!("request_type => <<\"{}\">>", method.input),
        format!("response_type => <<\"{}\">>", method.output),
    ];
    match compression(context.marks, method) {
        Compression::Both(Mode::None) => {}
        Compression::Both(mode) => fields.push(format!("compression => {}", mode.atom())),
        Compression::Directions {
            requests,
            responses,
        } => fields.push(format!(
            "compression => #{{requests => {}, responses => {}}}",
            requests.atom(),
            responses.atom()
        )),
    }
    let delivery = delivery(method);
    if !delivery.is_empty() {
        let directions: Vec<String> = delivery
            .iter()
            .map(|(direction, mode)| format!("{} => {}", direction.atom(), delivery_atom(*mode)))
            .collect();
        fields.push(format!("delivery => #{{{}}}", directions.join(", ")));
    }
    if let Some((urgency, incremental)) = method.marks.priority {
        fields.push(format!(
            "priority => #{{urgency => {urgency}, incremental => {incremental}}}"
        ));
    }
    let functions: Vec<String> = ops
        .iter()
        .map(|(op, message)| format!("{indent}    {}", codec(*op, message)))
        .collect();
    fields.push(format!(
        "codec => #{{\n{}\n{indent}}}",
        functions.join(",\n")
    ));
    fields
}

/// The atom of a direction's delivery, as `trevrpc_datagram:directions()` has it.
#[must_use]
pub const fn delivery_atom(delivery: Delivery) -> &'static str {
    match delivery {
        Delivery::Reliable => "reliable",
        Delivery::Droppable => "droppable",
        Delivery::Unreliable => "unreliable",
    }
}

/// The `compression` of a method's routes and calls (see [`modes`]): `none` when neither direction
/// may be compressed, the mode of both directions when they agree, and a mode per direction when
/// they don't.
#[must_use]
pub fn compression(marks: &Marks, method: &Method) -> Compression {
    match modes(marks, method) {
        (requests, responses) if requests == responses => Compression::Both(requests),
        (requests, responses) => Compression::Directions {
            requests,
            responses,
        },
    }
}

/// The directions whose messages don't travel in order on the call's stream, as the entries of
/// `trevrpc_datagram:directions()`: the method's `request_delivery` and `response_delivery` where
/// they aren't reliable, which only streaming directions may have (see [`check`]).
#[must_use]
pub fn delivery(method: &Method) -> Vec<(Direction, Delivery)> {
    [
        (Direction::Requests, method.marks.request_delivery),
        (Direction::Responses, method.marks.response_delivery),
    ]
    .into_iter()
    .filter(|(_, delivery)| *delivery != Delivery::Reliable)
    .collect()
}

/// How a method's messages may be compressed without a dictionary, as `(requests, responses)`:
/// not at all without `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM`, never for a side whose message
/// type has a field marked `debug_redact`, and with a context per call only for a side that
/// streams.
#[must_use]
pub fn modes(marks: &Marks, method: &Method) -> (Mode, Mode) {
    let compression = method.compression();
    let mode = |message: &str, streams: bool| {
        if marks.is_redacted(message) {
            Mode::None
        } else if compression == COMPRESSION_STREAM.cast_unsigned().into() && streams {
            Mode::Stream
        } else if compression != COMPRESSION_UNSPECIFIED.cast_unsigned().into() {
            Mode::Message
        } else {
            Mode::None
        }
    };
    (
        mode(&method.input, method.client_streaming),
        mode(&method.output, method.server_streaming),
    )
}

/// The `kind` of a method's route.
#[must_use]
pub const fn kind(method: &Method) -> &'static str {
    match (method.client_streaming, method.server_streaming) {
        (false, false) => "unary",
        (true, false) => "client_streaming",
        (false, true) => "server_streaming",
        (true, true) => "bidirectional_streaming",
    }
}

/// The method path, `/package.Service/Method`, as a binary literal.
fn path(service: &str, method: &Method) -> String {
    format!("<<\"/{service}/{}\">>", method.name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binaries_break_into_lines_of_80_characters() {
        let lines = binary_lines(&[b'a'; 81]);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines.first().map(String::len), Some(82));
        assert_eq!(binary_lines(b"\"\\\x00"), ["\"\\\"\\\\\\000\""]);
        assert_eq!(binary_lines(b""), ["\"\""]);
    }
}
