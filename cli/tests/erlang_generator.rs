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
    Case {
        name: "shapes",
        dir: "shapes",
        options: &[],
        error: None,
    },
    Case {
        name: "shapes-records",
        dir: "shapes",
        options: &["msg_format=records"],
        error: None,
    },
    Case {
        name: "shapes-modules",
        dir: "shapes",
        options: &[
            "module_prefix=my_",
            "pb_suffix=_proto",
            "service_suffix=_svc",
        ],
        error: None,
    },
    // Empty values, and the last of an option wins.
    Case {
        name: "shapes-empty-parts",
        dir: "shapes",
        options: &[
            "msg_format=records",
            "msg_format=maps",
            "module_prefix=",
            "pb_suffix=_x",
            "pb_suffix=_pb_2",
            "service_suffix=",
        ],
        error: None,
    },
    Case {
        name: "options",
        dir: "options",
        options: &[],
        error: None,
    },
    Case {
        name: "options-records",
        dir: "options",
        options: &["msg_format=records"],
        error: None,
    },
    // Services whose file imports buf/validate/validate.proto, directly or through another file,
    // get descriptor_set/0; one that imports neither doesn't.
    // A file with the base name of trevrpc/options.proto, which it imports: gpb's keys tell them
    // apart.
    Case {
        name: "options-file",
        dir: "options_file",
        options: &[],
        error: None,
    },
    Case {
        name: "validated",
        dir: "validated",
        options: &[],
        error: None,
    },
    Case {
        name: "empty-module",
        dir: "errors/empty_module",
        options: &[],
        error: None,
    },
    // Options.
    Case {
        name: "error-unknown-option",
        dir: "shapes",
        options: &["paths=source_relative"],
        error: Some("unknown trevrpc-erlang option \"paths\""),
    },
    // The plugin knows an option only with a value.
    Case {
        name: "error-option-without-value",
        dir: "shapes",
        options: &["msg_format"],
        error: Some("unknown trevrpc-erlang option \"msg_format\""),
    },
    Case {
        name: "error-msg-format",
        dir: "shapes",
        options: &["msg_format=tuples"],
        error: Some("invalid msg_format \"tuples\": expected maps or records"),
    },
    Case {
        name: "error-msg-format-empty",
        dir: "shapes",
        options: &["msg_format="],
        error: Some("invalid msg_format \"\": expected maps or records"),
    },
    Case {
        name: "error-module-prefix",
        dir: "shapes",
        options: &["module_prefix=My-"],
        error: Some(
            "invalid module_prefix \"My-\": expected lower-case letters, digits and underscores",
        ),
    },
    Case {
        name: "error-pb-suffix",
        dir: "shapes",
        options: &["pb_suffix=.pb"],
        error: Some(
            "invalid pb_suffix \".pb\": expected lower-case letters, digits and underscores",
        ),
    },
    Case {
        name: "error-service-suffix",
        dir: "shapes",
        options: &["service_suffix=_Svc"],
        error: Some(
            "invalid service_suffix \"_Svc\": expected lower-case letters, digits and underscores",
        ),
    },
    // The value is everything after the first =.
    Case {
        name: "error-service-suffix-equals",
        dir: "shapes",
        options: &["service_suffix=a=b"],
        error: Some(
            "invalid service_suffix \"a=b\": expected lower-case letters, digits and underscores",
        ),
    },
    // Options are read in order, before any proto is looked at: the first bad one fails.
    Case {
        name: "error-option-order",
        dir: "errors/method_names",
        options: &["msg_format=records", "pb_suffix=X", "msg_format=tuples"],
        error: Some("invalid pb_suffix \"X\""),
    },
    // Methods.
    Case {
        name: "error-method-names",
        dir: "errors/method_names",
        options: &[],
        error: Some(
            "service example.errors.Collision RPC methods GetFoo and Get_Foo both require \
             generated function get_foo",
        ),
    },
    Case {
        name: "error-reserved-routes",
        dir: "errors/reserved_routes",
        options: &[],
        error: Some(
            "service example.errors.Reserved RPC method Routes requires generated function \
             routes, which is taken",
        ),
    },
    Case {
        name: "error-reserved-descriptor-set",
        dir: "errors/reserved_descriptor_set",
        options: &[],
        error: Some("RPC method DescriptorSet requires generated function descriptor_set"),
    },
    Case {
        name: "error-reserved-module-info",
        dir: "errors/reserved_module_info",
        options: &[],
        error: Some("RPC method ModuleInfo requires generated function module_info"),
    },
    Case {
        name: "error-reserved-behaviour-info",
        dir: "errors/reserved_behaviour_info",
        options: &[],
        error: Some("RPC method behaviour_info requires generated function behaviour_info"),
    },
    Case {
        name: "error-compression",
        dir: "errors/compression",
        options: &[],
        error: Some(
            "example.errors.StreamUnary.Unary: COMPRESSION_STREAM requires a streaming method",
        ),
    },
    Case {
        name: "error-unknown-compression",
        dir: "errors/unknown_compression",
        options: &[],
        error: Some("example.errors.Unknown.Stream: unknown compression 5"),
    },
    // The plugin reads the option as an unsigned varint, as protobuf encodes a negative int32.
    Case {
        name: "error-negative-compression",
        dir: "errors/negative_compression",
        options: &[],
        error: Some("example.errors.Negative.Stream: unknown compression 18446744073709551615"),
    },
    Case {
        name: "error-request-delivery",
        dir: "errors/request_delivery",
        options: &[],
        error: Some(
            "example.errors.DeliveryRequests.ServerStream: request_delivery DELIVERY_DROPPABLE \
             requires a client-streaming or bidirectional method",
        ),
    },
    Case {
        name: "error-response-delivery",
        dir: "errors/response_delivery",
        options: &[],
        error: Some(
            "example.errors.DeliveryResponses.ClientStream: response_delivery \
             DELIVERY_UNRELIABLE requires a server-streaming or bidirectional method",
        ),
    },
    Case {
        name: "error-urgency",
        dir: "errors/urgency",
        options: &[],
        error: Some("example.errors.PriorityUrgency.Unary: priority urgency 8 is above 7"),
    },
    // Two methods' function before a method's taken one, and both before any option.
    Case {
        name: "error-order",
        dir: "errors/order",
        options: &[],
        error: Some(
            "service example.errors.A RPC methods Y_Z and y_z both require generated function y_z",
        ),
    },
    // The first file's errors, and a method's in the order of the checks.
    Case {
        name: "error-files",
        dir: "errors/files",
        options: &[],
        error: Some("example.files.b.B.Unary: request_delivery DELIVERY_UNRELIABLE"),
    },
    // Modules: those of services, and of messages, which gpb writes.
    Case {
        name: "error-service-modules",
        dir: "errors/service_modules",
        options: &[],
        error: Some("service a.b.C and service a_b.C both require module a_b_c"),
    },
    Case {
        name: "error-message-modules",
        dir: "errors/message_modules",
        options: &[],
        error: Some(
            "the messages of a/x.proto and the messages of b/x.proto both require module x_pb",
        ),
    },
    Case {
        name: "error-empty-module",
        dir: "errors/empty_module",
        options: &["pb_suffix="],
        error: Some("service Empty and the messages of empty.proto both require module empty"),
    },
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
