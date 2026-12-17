//! `protoc-gen-trevrpc-erlang`, as `trevrpc` runs it, on every proto of `tests/erlang` with each
//! set of options, against the files and errors of `tests/erlang/expected`: a change to the
//! plugin's output must change them too.
//!
//! `TREVRPC_ERLANG_PLUGIN` names the plugin's executable; the Nix checks build it from
//! `trevrpc-erlang`, and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-erlang.protocGen)/bin/protoc-gen-trevrpc-erlang
//! TREVRPC_ERLANG_PLUGIN=$plugin cargo test -p trevrpc-cli --test erlang_generator -- --ignored
//! ```
//!
//! `TREVRPC_BLESS=1` with those writes the expected files again.

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Generator};

const ERLANG: Generator = Generator {
    name: "trevrpc-erlang",
    corpus: "erlang",
    variable: "TREVRPC_ERLANG_PLUGIN",
    cases: CASES,
};

const CASES: &[Case] = &[
    Case::ok("shapes", "shapes", &[]),
    Case::ok("shapes-records", "shapes", &["msg_format=records"]),
    Case::ok(
        "shapes-modules",
        "shapes",
        &[
            "module_prefix=my_",
            "pb_suffix=_proto",
            "service_suffix=_svc",
        ],
    ),
    // Empty values, and the last of an option wins.
    Case::ok(
        "shapes-empty-parts",
        "shapes",
        &[
            "msg_format=records",
            "msg_format=maps",
            "module_prefix=",
            "pb_suffix=_x",
            "pb_suffix=_pb_2",
            "service_suffix=",
        ],
    ),
    Case::ok("options", "options", &[]),
    Case::ok("options-records", "options", &["msg_format=records"]),
    // Services whose file imports buf/validate/validate.proto, directly or through another file,
    // get descriptor_set/0; one that imports neither doesn't.
    // A file with the base name of trevrpc/options.proto, which it imports: gpb's keys tell them
    // apart.
    Case::ok("options-file", "options_file", &[]),
    Case::ok("validated", "validated", &[]),
    Case::ok("empty-module", "errors/empty_module", &[]),
    // Options.
    Case::fails(
        "error-unknown-option",
        "shapes",
        &["paths=source_relative"],
        "unknown trevrpc-erlang option \"paths\"",
    ),
    // The plugin knows an option only with a value.
    Case::fails(
        "error-option-without-value",
        "shapes",
        &["msg_format"],
        "unknown trevrpc-erlang option \"msg_format\"",
    ),
    Case::fails(
        "error-msg-format",
        "shapes",
        &["msg_format=tuples"],
        "invalid msg_format \"tuples\": expected maps or records",
    ),
    Case::fails(
        "error-msg-format-empty",
        "shapes",
        &["msg_format="],
        "invalid msg_format \"\": expected maps or records",
    ),
    Case::fails(
        "error-module-prefix",
        "shapes",
        &["module_prefix=My-"],
        "invalid module_prefix \"My-\": expected lower-case letters, digits and underscores",
    ),
    Case::fails(
        "error-pb-suffix",
        "shapes",
        &["pb_suffix=.pb"],
        "invalid pb_suffix \".pb\": expected lower-case letters, digits and underscores",
    ),
    Case::fails(
        "error-service-suffix",
        "shapes",
        &["service_suffix=_Svc"],
        "invalid service_suffix \"_Svc\": expected lower-case letters, digits and underscores",
    ),
    // The value is everything after the first =.
    Case::fails(
        "error-service-suffix-equals",
        "shapes",
        &["service_suffix=a=b"],
        "invalid service_suffix \"a=b\": expected lower-case letters, digits and underscores",
    ),
    // Options are read in order, before any proto is looked at: the first bad one fails.
    Case::fails(
        "error-option-order",
        "errors/method_names",
        &["msg_format=records", "pb_suffix=X", "msg_format=tuples"],
        "invalid pb_suffix \"X\"",
    ),
    // Methods.
    Case::fails(
        "error-method-names",
        "errors/method_names",
        &[],
        "service example.errors.Collision RPC methods GetFoo and Get_Foo both require \
             generated function get_foo",
    ),
    Case::fails(
        "error-reserved-routes",
        "errors/reserved_routes",
        &[],
        "service example.errors.Reserved RPC method Routes requires generated function \
             routes, which is taken",
    ),
    Case::fails(
        "error-reserved-descriptor-set",
        "errors/reserved_descriptor_set",
        &[],
        "RPC method DescriptorSet requires generated function descriptor_set",
    ),
    Case::fails(
        "error-reserved-module-info",
        "errors/reserved_module_info",
        &[],
        "RPC method ModuleInfo requires generated function module_info",
    ),
    Case::fails(
        "error-reserved-behaviour-info",
        "errors/reserved_behaviour_info",
        &[],
        "RPC method behaviour_info requires generated function behaviour_info",
    ),
    Case::fails(
        "error-compression",
        "errors/compression",
        &[],
        "example.errors.StreamUnary.Unary: COMPRESSION_STREAM requires a streaming method",
    ),
    Case::fails(
        "error-unknown-compression",
        "errors/unknown_compression",
        &[],
        "example.errors.Unknown.Stream: unknown compression 5",
    ),
    // The plugin reads the option as an unsigned varint, as protobuf encodes a negative int32.
    Case::fails(
        "error-negative-compression",
        "errors/negative_compression",
        &[],
        "example.errors.Negative.Stream: unknown compression 18446744073709551615",
    ),
    Case::fails(
        "error-request-delivery",
        "errors/request_delivery",
        &[],
        "example.errors.DeliveryRequests.ServerStream: request_delivery DELIVERY_DROPPABLE \
             requires a client-streaming or bidirectional method",
    ),
    Case::fails(
        "error-response-delivery",
        "errors/response_delivery",
        &[],
        "example.errors.DeliveryResponses.ClientStream: response_delivery \
             DELIVERY_UNRELIABLE requires a server-streaming or bidirectional method",
    ),
    Case::fails(
        "error-urgency",
        "errors/urgency",
        &[],
        "example.errors.PriorityUrgency.Unary: priority urgency 8 is above 7",
    ),
    Case::fails(
        "error-early-data",
        "errors/early_data",
        &[],
        "example.errors.EarlyData.Upload: early_data requires a unary or server-streaming method",
    ),
    // Two methods' function before a method's taken one, and both before any option.
    Case::fails(
        "error-order",
        "errors/order",
        &[],
        "service example.errors.A RPC methods Y_Z and y_z both require generated function y_z",
    ),
    // The first file's errors, and a method's in the order of the checks.
    Case::fails(
        "error-files",
        "errors/files",
        &[],
        "example.files.b.B.Unary: request_delivery DELIVERY_UNRELIABLE",
    ),
    // Modules: those of services, and of messages, which gpb writes.
    Case::fails(
        "error-service-modules",
        "errors/service_modules",
        &[],
        "service a.b.C and service a_b.C both require module a_b_c",
    ),
    Case::fails(
        "error-message-modules",
        "errors/message_modules",
        &[],
        "the messages of a/x.proto and the messages of b/x.proto both require module x_pb",
    ),
    Case::fails(
        "error-empty-module",
        "errors/empty_module",
        &["pb_suffix="],
        "service Empty and the messages of empty.proto both require module empty",
    ),
];

#[test]
#[ignore = "needs TREVRPC_ERLANG_PLUGIN, the protoc-gen-trevrpc-erlang to test"]
fn protoc_gen_trevrpc_erlang_writes_the_expected_files_and_errors() {
    ERLANG.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_ERLANG_PLUGIN, the protoc-gen-trevrpc-erlang to test"]
fn trevrpc_refuses_editions_for_protoc_gen_trevrpc_erlang() {
    ERLANG.check_refuses_editions();
}
