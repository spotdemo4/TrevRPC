//! `protoc-gen-trevrpc-elixir`, as `trevrpc` runs it, on every proto of `tests/elixir` with each
//! set of options, against the files and errors of `tests/elixir/expected`: a change to the
//! plugin's output must change them too.
//!
//! `TREVRPC_ELIXIR_PLUGIN` names the plugin's executable; the Nix checks build it from
//! `trevrpc-erlang`, and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-erlang.protocGenElixir)/bin/protoc-gen-trevrpc-elixir
//! TREVRPC_ELIXIR_PLUGIN=$plugin cargo test -p trevrpc-cli --test elixir_generator -- --ignored
//! ```
//!
//! `TREVRPC_BLESS=1` with those writes the expected files again.

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Generator};

const ELIXIR: Generator = Generator {
    name: "trevrpc-elixir",
    corpus: "elixir",
    variable: "TREVRPC_ELIXIR_PLUGIN",
    cases: CASES,
};

const CASES: &[Case] = &[
    Case::ok("shapes", "shapes", &[]),
    // A file with the base name of trevrpc/options.proto, which it imports: gpb's keys tell them
    // apart.
    Case::ok("options-file", "options_file", &[]),
    Case::ok(
        "shapes-modules",
        "shapes",
        &[
            "module_prefix=MyApp.Rpc",
            "pb_prefix=my_",
            "pb_suffix=_proto",
        ],
    ),
    // Empty values, and the last of an option wins.
    Case::ok(
        "shapes-empty-parts",
        "shapes",
        &[
            "module_prefix=MyApp",
            "module_prefix=",
            "pb_prefix=x_",
            "pb_prefix=",
            "pb_suffix=_x",
            "pb_suffix=",
        ],
    ),
    Case::ok("options", "options", &[]),
    // Services whose file imports buf/validate/validate.proto, directly or through another file,
    // get descriptor_set/0; one that imports neither doesn't.
    Case::ok("validated", "validated", &[]),
    Case::ok("empty", "empty", &[]),
    // The Erlang plugin's modules don't collide here: the service's module is an Elixir alias.
    Case::ok("empty-no-suffix", "empty", &["pb_suffix="]),
    Case::ok("erlang-modules", "erlang_modules", &[]),
    // Options.
    Case::fails(
        "error-unknown-option",
        "shapes",
        &["paths=source_relative"],
        "unknown trevrpc-elixir option \"paths\"",
    ),
    // The Erlang plugin's options are no Elixir plugin's.
    Case::fails(
        "error-msg-format",
        "shapes",
        &["msg_format=maps"],
        "unknown trevrpc-elixir option \"msg_format\"",
    ),
    Case::fails(
        "error-service-suffix",
        "shapes",
        &["service_suffix=_svc"],
        "unknown trevrpc-elixir option \"service_suffix\"",
    ),
    // The plugin knows an option only with a value.
    Case::fails(
        "error-option-without-value",
        "shapes",
        &["module_prefix"],
        "unknown trevrpc-elixir option \"module_prefix\"",
    ),
    Case::fails(
        "error-module-prefix",
        "shapes",
        &["module_prefix=my_app"],
        "invalid module_prefix \"my_app\": expected an Elixir alias, such as MyApp.Rpc",
    ),
    Case::fails(
        "error-module-prefix-dot",
        "shapes",
        &["module_prefix=MyApp."],
        "invalid module_prefix \"MyApp.\"",
    ),
    Case::fails(
        "error-module-prefix-dash",
        "shapes",
        &["module_prefix=My-App"],
        "invalid module_prefix \"My-App\"",
    ),
    Case::fails(
        "error-module-prefix-digit",
        "shapes",
        &["module_prefix=MyApp.2fa"],
        "invalid module_prefix \"MyApp.2fa\"",
    ),
    Case::fails(
        "error-pb-prefix",
        "shapes",
        &["pb_prefix=My"],
        "invalid pb_prefix \"My\": expected lower-case letters, digits and underscores",
    ),
    Case::fails(
        "error-pb-suffix",
        "shapes",
        &["pb_suffix=.pb"],
        "invalid pb_suffix \".pb\": expected lower-case letters, digits and underscores",
    ),
    // The value is everything after the first =.
    Case::fails(
        "error-pb-suffix-equals",
        "shapes",
        &["pb_suffix=a=b"],
        "invalid pb_suffix \"a=b\"",
    ),
    // Options are read in order, before any proto is looked at: the first bad one fails.
    Case::fails(
        "error-option-order",
        "errors/when",
        &["pb_prefix=my_", "module_prefix=x", "pb_suffix=X"],
        "invalid module_prefix \"x\"",
    ),
    // Methods, as the Erlang plugin checks them.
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
    // Elixir's functions.
    Case::fails(
        "error-when",
        "errors/when",
        &[],
        "service example.errors.Guards RPC method When requires Elixir function when, which \
             Elixir does not allow",
    ),
    Case::fails(
        "error-info",
        "errors/info",
        &[],
        "RPC method __Info__ requires Elixir function __info__",
    ),
    Case::fails(
        "error-block",
        "errors/block",
        &[],
        "RPC method __block__ requires Elixir function __block__",
    ),
    // Every file's methods, as the Erlang plugin checks them, before any Elixir function.
    Case::fails(
        "error-checks-before-functions",
        "errors/checks_before_functions",
        &[],
        "example.b.S.Unary: COMPRESSION_STREAM requires a streaming method",
    ),
    // Elixir's modules.
    Case::fails(
        "error-digit",
        "errors/digit",
        &[],
        "service example.v1._2fa.Codes needs Elixir module Example.V1.2fa.Codes, which is no \
             alias: each part must start with a letter",
    ),
    Case::fails(
        "error-empty-part",
        "errors/empty_part",
        &[],
        "service example.__.v1.Svc needs Elixir module Example..V1.Svc",
    ),
    // The prefix's parts aren't checked again.
    Case::fails(
        "error-digit-with-prefix",
        "errors/digit",
        &["module_prefix=MyApp"],
        "needs Elixir module Example.V1.2fa.Codes",
    ),
    // Every file's functions before any module.
    Case::fails(
        "error-function-before-alias",
        "errors/function_before_alias",
        &[],
        "service example.b.S RPC method When requires Elixir function when",
    ),
    // Every service's module before any two of them collide.
    Case::fails(
        "error-alias-before-modules",
        "errors/alias_before_modules",
        &[],
        "service example._1b.S needs Elixir module Example.1b.S",
    ),
    Case::fails(
        "error-same-module",
        "errors/same_module",
        &[],
        "service example.fooBar.Svc and service example.foo_bar.Svc both require module \
             Example.FooBar.Svc",
    ),
    Case::fails(
        "error-same-path",
        "errors/same_path",
        &[],
        "service example.HTTPServer and service example.HttpServer both require file \
             example/http_server.ex",
    ),
    // Modules: those of messages, which gpb writes, first.
    Case::fails(
        "error-message-modules",
        "errors/message_modules",
        &[],
        "the messages of a/x.proto and the messages of b/x.proto both require module x_pb",
    ),
    Case::fails(
        "error-modules-order",
        "errors/modules_order",
        &[],
        "the messages of a/x.proto and the messages of b/x.proto both require module x_pb",
    ),
    Case::fails(
        "error-message-modules-prefix",
        "errors/message_modules",
        &["pb_prefix=my_", "pb_suffix="],
        "both require module my_x",
    ),
];

#[test]
#[ignore = "needs TREVRPC_ELIXIR_PLUGIN, the protoc-gen-trevrpc-elixir to test"]
fn protoc_gen_trevrpc_elixir_writes_the_expected_files_and_errors() {
    ELIXIR.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_ELIXIR_PLUGIN, the protoc-gen-trevrpc-elixir to test"]
fn trevrpc_refuses_editions_for_protoc_gen_trevrpc_elixir() {
    ELIXIR.check_refuses_editions();
}
