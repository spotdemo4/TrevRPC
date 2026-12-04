//! The `(trevrpc.method)` option: how the generator reads it from descriptors, emits it, and
//! rejects it on methods whose direction does not stream; and how the encoded options of every
//! method reach its route.

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(clippy::expect_used)]

use std::path::Path;

use prost::Message;
use prost_types::compiler::CodeGeneratorResponse;
use protox::Compiler;
use protox::file::{
    ChainFileResolver, File, FileResolver, GoogleFileResolver, IncludeFileResolver,
};

/// Serves one in-memory proto file, `test.proto`.
struct Source(String);

impl FileResolver for Source {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        if name == "test.proto" {
            File::from_source(name, &self.0)
        } else {
            Err(protox::Error::file_not_found(name))
        }
    }
}

/// Compiles `source` with `trevrpc/options.proto` and the well-known types importable, and runs
/// the plugin on the result, as `protoc` would hand it over.
fn generate(source: &str) -> CodeGeneratorResponse {
    let proto_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../proto");
    let mut resolver = ChainFileResolver::new();
    resolver.add(Source(source.to_owned()));
    resolver.add(IncludeFileResolver::new(proto_dir));
    resolver.add(GoogleFileResolver::new());
    let mut compiler = Compiler::with_file_resolver(resolver);
    compiler.include_imports(true);
    compiler
        .open_file("test.proto")
        .expect("proto should compile");

    let request = protoc_gen_trevrpc_rust::code_generator_request(
        &compiler.encode_file_descriptor_set(),
        &["test.proto"],
        "runtime_path=::trevrpc",
    )
    .expect("descriptor set should decode");
    let mut output = Vec::new();
    protoc_gen_trevrpc_rust::run_plugin(request.as_slice(), &mut output)
        .expect("plugin should run");
    CodeGeneratorResponse::decode(output.as_slice()).expect("response should decode")
}

fn generated(source: &str) -> String {
    let response = generate(source);
    assert_eq!(response.error, None);
    response
        .file
        .into_iter()
        .next()
        .and_then(|file| file.content)
        .expect("plugin should generate content")
}

fn service(methods: &str) -> String {
    format!(
        r#"syntax = "proto3";
package demo.v1;
import "trevrpc/options.proto";
message Position {{ int32 x = 1; }}
service Telemetry {{
{methods}
}}
"#
    )
}

#[test]
fn the_option_is_read_from_descriptors_and_emitted_for_clients_and_servers() {
    let content = generated(&service(
        r"
        rpc Track(stream Position) returns (stream Position) {
            option (trevrpc.method) = { unreliable_requests: true unreliable_responses: true };
        }
        rpc Upload(stream Position) returns (Position) {
            option (trevrpc.method).unreliable_requests = true;
        }
        rpc Watch(Position) returns (stream Position) {
            option (trevrpc.method) = { unreliable_responses: true };
        }
        rpc Reliable(stream Position) returns (stream Position);
        ",
    ));

    // Clients make the schema's marks the call's default, which options can override.
    assert!(content.contains(
        "bidirectional_streaming(&self.transport, telemetry_paths::TRACK, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Position\").default_unreliable(::trevrpc::Unreliable::BOTH)"
    ), "{content}");
    assert!(content.contains(
        "client_streaming(&self.transport, telemetry_paths::UPLOAD, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Position\").default_unreliable(::trevrpc::Unreliable::REQUESTS)"
    ));
    assert!(content.contains(
        "server_streaming(&self.transport, telemetry_paths::WATCH, request, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Position\").default_unreliable(::trevrpc::Unreliable::RESPONSES)"
    ));
    assert!(content.contains(
        "bidirectional_streaming(&self.transport, telemetry_paths::RELIABLE, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Position\")\n"
    ));

    // Servers register every route with route options carrying its message types, and the
    // marked routes with their marks.
    assert!(content.contains(
        "server.route_streaming_with_options(telemetry_paths::TRACK, ::trevrpc::RpcKind::BidirectionalStreaming, ::trevrpc::server::RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_unreliable(::trevrpc::Unreliable::BOTH).with_method_options(b\"\\xba\\xb8\\x1c"
    ));
    assert!(content.contains(
        "server.route_streaming_with_options(telemetry_paths::UPLOAD, ::trevrpc::RpcKind::ClientStreaming, ::trevrpc::server::RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_unreliable(::trevrpc::Unreliable::REQUESTS).with_method_options(b\"\\xba\\xb8\\x1c"
    ));
    assert!(content.contains(
        "server.route_streaming_with_options(telemetry_paths::RELIABLE, ::trevrpc::RpcKind::BidirectionalStreaming, ::trevrpc::server::RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_method_options(b\"\"), move |context,"
    ));
}

#[test]
fn methods_without_the_option_carry_no_unreliable_marks() {
    let marked = generated(&service(
        "rpc Track(stream Position) returns (stream Position) { option (trevrpc.method) = { unreliable_requests: true }; }",
    ));
    let plain = generated(&service(
        "rpc Track(stream Position) returns (stream Position);",
    ));

    assert!(marked.contains("with_unreliable"));
    assert!(!plain.contains("with_unreliable"));
    assert!(!plain.contains("Unreliable"));
    assert!(plain.contains("RouteOptions::new().with_message_types("));
}

#[test]
fn requests_cannot_be_unreliable_on_methods_that_do_not_stream_them() {
    for method in [
        "rpc Call(Position) returns (Position) { option (trevrpc.method) = { unreliable_requests: true }; }",
        "rpc Watch(Position) returns (stream Position) { option (trevrpc.method) = { unreliable_requests: true }; }",
    ] {
        let response = generate(&service(method));
        let name = method.split(['(', ' ']).nth(1).expect("method has a name");
        assert_eq!(
            response.error.as_deref(),
            Some(
                format!(
                    "demo.v1.Telemetry.{name}: unreliable_requests requires a client-streaming or bidirectional method"
                )
                .as_str()
            )
        );
        assert_eq!(response.file, []);
    }
}

#[test]
fn responses_cannot_be_unreliable_on_methods_that_do_not_stream_them() {
    for method in [
        "rpc Call(Position) returns (Position) { option (trevrpc.method) = { unreliable_responses: true }; }",
        "rpc Upload(stream Position) returns (Position) { option (trevrpc.method) = { unreliable_responses: true }; }",
    ] {
        let response = generate(&service(method));
        let name = method.split(['(', ' ']).nth(1).expect("method has a name");
        assert_eq!(
            response.error.as_deref(),
            Some(
                format!(
                    "demo.v1.Telemetry.{name}: unreliable_responses requires a server-streaming or bidirectional method"
                )
                .as_str()
            )
        );
    }
}

#[test]
fn false_flags_are_not_marks() {
    let content = generated(&service(
        "rpc Call(Position) returns (Position) { option (trevrpc.method) = { unreliable_requests: false }; }",
    ));
    assert!(!content.contains("Unreliable"));
}

#[test]
fn stream_compression_is_emitted_for_the_directions_that_stream_without_redacted_fields() {
    let content = generated(
        r#"syntax = "proto3";
package demo.v1;
import "trevrpc/options.proto";
message Position { int32 x = 1; }
message Secret { string token = 1 [debug_redact = true]; }
message Holder { repeated Secret secrets = 1; }
service Telemetry {
    rpc Track(stream Position) returns (stream Position) { option (trevrpc.method) = { compression: COMPRESSION_STREAM }; }
    rpc Upload(stream Position) returns (Position) { option (trevrpc.method) = { compression: COMPRESSION_STREAM }; }
    rpc Leak(stream Position) returns (stream Holder) { option (trevrpc.method) = { compression: COMPRESSION_STREAM }; }
    rpc Hidden(Secret) returns (stream Secret) { option (trevrpc.method) = { compression: COMPRESSION_STREAM }; }
}
"#,
    );

    assert!(content.contains(
        "bidirectional_streaming(&self.transport, telemetry_paths::TRACK, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Position\").compress_stream(::trevrpc::CompressStream::BOTH)"
    ), "{content}");
    assert!(content.contains(
        "client_streaming(&self.transport, telemetry_paths::UPLOAD, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Position\").compress_stream(::trevrpc::CompressStream::REQUESTS)"
    ));
    // A message type that holds a redacted field, even in a nested message, is never compressed
    // this way, so its direction is left out.
    assert!(content.contains(
        "bidirectional_streaming(&self.transport, telemetry_paths::LEAK, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Holder\").compress_stream(::trevrpc::CompressStream::REQUESTS)"
    ));
    assert!(content.contains(
        "server_streaming(&self.transport, telemetry_paths::HIDDEN, request, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Secret\", \"demo.v1.Secret\")\n"
    ));
    assert!(content.contains(
        "RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_compress_stream(::trevrpc::CompressStream::BOTH).with_compress(::trevrpc::CompressMessages::BOTH).with_method_options(b\"\\xba\\xb8\\x1c"
    ));
    assert!(content.contains(
        "RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Holder\").with_compress_stream(::trevrpc::CompressStream::REQUESTS).with_compress(::trevrpc::CompressMessages::REQUESTS).with_method_options(b\"\\xba\\xb8\\x1c"
    ));
}

#[test]
fn message_compression_is_emitted_for_every_direction_without_redacted_fields() {
    let content = generated(
        r#"syntax = "proto3";
package demo.v1;
import "trevrpc/options.proto";
message Position { int32 x = 1; }
message Secret { string token = 1 [debug_redact = true]; }
service Telemetry {
    rpc Get(Position) returns (Position) { option (trevrpc.method) = { compression: COMPRESSION_MESSAGE }; }
    rpc Login(Position) returns (Secret) { option (trevrpc.method) = { compression: COMPRESSION_MESSAGE }; }
    rpc Upload(stream Position) returns (Position) { option (trevrpc.method) = { compression: COMPRESSION_STREAM }; }
    rpc Plain(Position) returns (Position);
}
"#,
    );

    assert!(content.contains(
        "unary(&self.transport, telemetry_paths::GET, request, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Position\").compress(::trevrpc::CompressMessages::BOTH)\n"
    ), "{content}");
    // A redacted type's direction is left out.
    assert!(content.contains(
        ".message_types(\"demo.v1.Position\", \"demo.v1.Secret\").compress(::trevrpc::CompressMessages::REQUESTS)\n"
    ));
    // COMPRESSION_STREAM includes it, for the unary response direction too.
    assert!(content.contains(
        ".compress_stream(::trevrpc::CompressStream::REQUESTS).compress(::trevrpc::CompressMessages::BOTH)\n"
    ));
    assert!(content.contains(
        "unary(&self.transport, telemetry_paths::PLAIN, request, self.default_options.clone(), ::trevrpc::codec::Prost).message_types(\"demo.v1.Position\", \"demo.v1.Position\")\n"
    ));
    assert!(content.contains(
        "RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_compress(::trevrpc::CompressMessages::BOTH).with_method_options(b\"\\xba\\xb8\\x1c"
    ));
}

#[test]
fn stream_compression_needs_a_streaming_method() {
    let response = generate(&service(
        "rpc Call(Position) returns (Position) { option (trevrpc.method) = { compression: COMPRESSION_STREAM }; }",
    ));
    assert_eq!(
        response.error.as_deref(),
        Some("demo.v1.Telemetry.Call: COMPRESSION_STREAM requires a streaming method")
    );
}

#[test]
fn an_unknown_compression_is_an_error() {
    let response = generate(&service(
        "rpc Call(stream Position) returns (Position) { option (trevrpc.method) = { compression: 7 }; }",
    ));
    assert_eq!(
        response.error.as_deref(),
        Some("demo.v1.Telemetry.Call: unknown compression 7")
    );
}

#[test]
fn the_priority_is_the_default_of_clients_and_servers() {
    let content = generated(&service(
        r"
        rpc Upload(stream Position) returns (Position) {
            option (trevrpc.method) = { priority: { urgency: 6 } };
        }
        rpc Urgent(Position) returns (Position) {
            option (trevrpc.method).priority = { urgency: 0 incremental: true };
        }
        rpc Feed(Position) returns (stream Position) {
            option (trevrpc.method).priority.incremental = true;
        }
        rpc Plain(Position) returns (Position);
        ",
    ));

    assert!(content.contains(
        ".message_types(\"demo.v1.Position\", \"demo.v1.Position\").default_priority(::trevrpc::Priority::new(6, false))\n"
    ), "{content}");
    assert!(content.contains(".default_priority(::trevrpc::Priority::new(0, true))\n"));
    // An absent urgency is 3.
    assert!(content.contains(".default_priority(::trevrpc::Priority::new(3, true))\n"));
    assert_eq!(content.matches(".default_priority(").count(), 3);
    assert!(content.contains(
        "RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_priority(::trevrpc::Priority::new(6, false)).with_method_options(b\"\\xba\\xb8\\x1c"
    ));
    assert_eq!(content.matches(".with_priority(").count(), 3);
}

#[test]
fn an_urgency_above_seven_is_an_error() {
    let response = generate(&service(
        "rpc Call(Position) returns (Position) { option (trevrpc.method).priority.urgency = 8; }",
    ));
    assert_eq!(
        response.error.as_deref(),
        Some("demo.v1.Telemetry.Call: priority urgency 8 is above 7")
    );
}

/// An option the application defines on its methods travels, encoded as the descriptor has it,
/// to the route of its method, next to the generator's own marks.
#[test]
fn the_encoded_options_of_every_method_reach_its_route() {
    let content = generated(
        r#"syntax = "proto3";
package demo.v1;
import "google/protobuf/descriptor.proto";
import "trevrpc/options.proto";
extend google.protobuf.MethodOptions { bool public = 50001; }
message Position { int32 x = 1; }
service Telemetry {
    rpc Open(Position) returns (Position) { option (public) = true; }
    rpc Track(stream Position) returns (stream Position) {
        option (public) = true;
        option (trevrpc.method).unreliable_requests = true;
    }
    rpc Closed(Position) returns (Position);
}
"#,
    );

    // `public` is field 50001: the tag is the varint 0x88 0xb5 0x18, and the value 1.
    assert!(content.contains(
        "server.route_with_options(telemetry_paths::OPEN, ::trevrpc::server::RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_method_options(b\"\\x88\\xb5\\x18\\x01\"), move |context,"
    ), "{content}");
    // The option comes with the one the generator reads, which stays in the bytes.
    assert!(content.contains(
        "::trevrpc::RpcKind::BidirectionalStreaming, ::trevrpc::server::RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_unreliable(::trevrpc::Unreliable::REQUESTS).with_method_options(b\"\\x88\\xb5\\x18\\x01"
    ), "{content}");
    // A method without options has empty ones, which still say the route has a descriptor.
    assert!(content.contains(
        "server.route_with_options(telemetry_paths::CLOSED, ::trevrpc::server::RouteOptions::new().with_message_types(\"demo.v1.Position\", \"demo.v1.Position\").with_method_options(b\"\"), move |context,"
    ), "{content}");
}
