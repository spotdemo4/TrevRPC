//! The built-in Elixir service generator on every proto of `tests/elixir`, with each set of
//! options.
//!
//! Its output is checked against the files of `tests/elixir/expected`, which come from
//! `protoc-gen-trevrpc-elixir`, the plugin it was ported from, but for gpb's message modules,
//! which the generator leaves to the plugin: a change to the output must change them too.
//! `TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test elixir_generator` writes them again.
//!
//! The plugin is checked through `--elixir`, as the language runs: the built-in generator with the
//! plugin beside it as `trevrpc-elixir-messages`, which writes gpb's message modules alone, against
//! the whole plugin in the built-in generator's place. `TREVRPC_ELIXIR_PLUGIN` names its
//! executable; the Nix checks build it from `trevrpc-erlang`, and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-erlang)/bin/protoc-gen-trevrpc-elixir
//! TREVRPC_ELIXIR_PLUGIN=$plugin cargo test -p trevrpc-cli --test elixir_generator -- --ignored
//! ```

#![expect(clippy::unwrap_used, reason = "tests")]

#[path = "support/generators.rs"]
mod generators;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use generators::{Case, Failure, Generator, Language};

const ELIXIR: Generator = Generator {
    name: "trevrpc-elixir",
    corpus: "elixir",
    failure: Failure::Response,
    cases: CASES,
    language: Some(Language {
        flag: "elixir",
        half: "trevrpc-elixir-messages",
        cases: LANGUAGE_CASES,
    }),
};

const CASES: &[Case] = &[
    Case {
        name: "shapes",
        dir: "shapes",
        options: &[],
        error: None,
    },
    // A file with the base name of trevrpc/options.proto, which it imports: gpb's keys tell them
    // apart.
    Case {
        name: "options-file",
        dir: "options_file",
        options: &[],
        error: None,
    },
    Case {
        name: "shapes-modules",
        dir: "shapes",
        options: &[
            "module_prefix=MyApp.Rpc",
            "pb_prefix=my_",
            "pb_suffix=_proto",
        ],
        error: None,
    },
    // Empty values, and the last of an option wins.
    Case {
        name: "shapes-empty-parts",
        dir: "shapes",
        options: &[
            "module_prefix=MyApp",
            "module_prefix=",
            "pb_prefix=x_",
            "pb_prefix=",
            "pb_suffix=_x",
            "pb_suffix=",
        ],
        error: None,
    },
    // messages_only=false writes the services as without it.
    Case {
        name: "shapes-not-messages-only",
        dir: "shapes",
        options: &["messages_only", "messages_only=false"],
        error: None,
    },
    Case {
        name: "options",
        dir: "options",
        options: &[],
        error: None,
    },
    // Services whose file imports buf/validate/validate.proto, directly or through another file,
    // get descriptor_set/0; one that imports neither doesn't.
    Case {
        name: "validated",
        dir: "validated",
        options: &[],
        error: None,
    },
    Case {
        name: "empty",
        dir: "empty",
        options: &[],
        error: None,
    },
    // The Erlang plugin's modules don't collide here: the service's module is an Elixir alias.
    Case {
        name: "empty-no-suffix",
        dir: "empty",
        options: &["pb_suffix="],
        error: None,
    },
    Case {
        name: "erlang-modules",
        dir: "erlang_modules",
        options: &[],
        error: None,
    },
    // Options.
    Case {
        name: "error-unknown-option",
        dir: "shapes",
        options: &["paths=source_relative"],
        error: Some("unknown trevrpc-elixir option \"paths\""),
    },
    // The Erlang plugin's options are no Elixir plugin's.
    Case {
        name: "error-msg-format",
        dir: "shapes",
        options: &["msg_format=maps"],
        error: Some("unknown trevrpc-elixir option \"msg_format\""),
    },
    Case {
        name: "error-service-suffix",
        dir: "shapes",
        options: &["service_suffix=_svc"],
        error: Some("unknown trevrpc-elixir option \"service_suffix\""),
    },
    // The plugin knows an option only with a value.
    Case {
        name: "error-option-without-value",
        dir: "shapes",
        options: &["module_prefix"],
        error: Some("unknown trevrpc-elixir option \"module_prefix\""),
    },
    Case {
        name: "error-module-prefix",
        dir: "shapes",
        options: &["module_prefix=my_app"],
        error: Some(
            "invalid module_prefix \"my_app\": expected an Elixir alias, such as MyApp.Rpc",
        ),
    },
    Case {
        name: "error-module-prefix-dot",
        dir: "shapes",
        options: &["module_prefix=MyApp."],
        error: Some("invalid module_prefix \"MyApp.\""),
    },
    Case {
        name: "error-module-prefix-dash",
        dir: "shapes",
        options: &["module_prefix=My-App"],
        error: Some("invalid module_prefix \"My-App\""),
    },
    Case {
        name: "error-module-prefix-digit",
        dir: "shapes",
        options: &["module_prefix=MyApp.2fa"],
        error: Some("invalid module_prefix \"MyApp.2fa\""),
    },
    Case {
        name: "error-pb-prefix",
        dir: "shapes",
        options: &["pb_prefix=My"],
        error: Some(
            "invalid pb_prefix \"My\": expected lower-case letters, digits and underscores",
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
    // The value is everything after the first =.
    Case {
        name: "error-pb-suffix-equals",
        dir: "shapes",
        options: &["pb_suffix=a=b"],
        error: Some("invalid pb_suffix \"a=b\""),
    },
    Case {
        name: "error-messages-only",
        dir: "shapes",
        options: &["messages_only=yes"],
        error: Some("invalid messages_only \"yes\": expected true or false"),
    },
    // Options are read in order, before any proto is looked at: the first bad one fails.
    Case {
        name: "error-option-order",
        dir: "errors/when",
        options: &["pb_prefix=my_", "module_prefix=x", "pb_suffix=X"],
        error: Some("invalid module_prefix \"x\""),
    },
    // Methods, as the Erlang plugin checks them.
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
    // Elixir's functions.
    Case {
        name: "error-when",
        dir: "errors/when",
        options: &[],
        error: Some(
            "service example.errors.Guards RPC method When requires Elixir function when, which \
             Elixir does not allow",
        ),
    },
    Case {
        name: "error-info",
        dir: "errors/info",
        options: &[],
        error: Some("RPC method __Info__ requires Elixir function __info__"),
    },
    Case {
        name: "error-block",
        dir: "errors/block",
        options: &[],
        error: Some("RPC method __block__ requires Elixir function __block__"),
    },
    // Every file's methods, as the Erlang plugin checks them, before any Elixir function.
    Case {
        name: "error-checks-before-functions",
        dir: "errors/checks_before_functions",
        options: &[],
        error: Some("example.b.S.Unary: COMPRESSION_STREAM requires a streaming method"),
    },
    // Elixir's modules.
    Case {
        name: "error-digit",
        dir: "errors/digit",
        options: &[],
        error: Some(
            "service example.v1._2fa.Codes needs Elixir module Example.V1.2fa.Codes, which is no \
             alias: each part must start with a letter",
        ),
    },
    Case {
        name: "error-empty-part",
        dir: "errors/empty_part",
        options: &[],
        error: Some("service example.__.v1.Svc needs Elixir module Example..V1.Svc"),
    },
    // The prefix's parts aren't checked again.
    Case {
        name: "error-digit-with-prefix",
        dir: "errors/digit",
        options: &["module_prefix=MyApp"],
        error: Some("needs Elixir module Example.V1.2fa.Codes"),
    },
    // Every file's functions before any module.
    Case {
        name: "error-function-before-alias",
        dir: "errors/function_before_alias",
        options: &[],
        error: Some("service example.b.S RPC method When requires Elixir function when"),
    },
    // Every service's module before any two of them collide.
    Case {
        name: "error-alias-before-modules",
        dir: "errors/alias_before_modules",
        options: &[],
        error: Some("service example._1b.S needs Elixir module Example.1b.S"),
    },
    Case {
        name: "error-same-module",
        dir: "errors/same_module",
        options: &[],
        error: Some(
            "service example.fooBar.Svc and service example.foo_bar.Svc both require module \
             Example.FooBar.Svc",
        ),
    },
    Case {
        name: "error-same-path",
        dir: "errors/same_path",
        options: &[],
        error: Some(
            "service example.HTTPServer and service example.HttpServer both require file \
             example/http_server.ex",
        ),
    },
    // Modules: those of messages, which gpb writes, first.
    Case {
        name: "error-message-modules",
        dir: "errors/message_modules",
        options: &[],
        error: Some(
            "the messages of a/x.proto and the messages of b/x.proto both require module x_pb",
        ),
    },
    Case {
        name: "error-modules-order",
        dir: "errors/modules_order",
        options: &[],
        error: Some(
            "the messages of a/x.proto and the messages of b/x.proto both require module x_pb",
        ),
    },
    Case {
        name: "error-message-modules-prefix",
        dir: "errors/message_modules",
        options: &["pb_prefix=my_", "pb_suffix="],
        error: Some("both require module my_x"),
    },
    // The checks of the messages' half come with messages_only too.
    Case {
        name: "error-messages-only-checks",
        dir: "errors/same_path",
        options: &["messages_only"],
        error: Some("both require file example/http_server.ex"),
    },
];

/// The cases checked against the plugin alone: those whose files only the plugin's half writes,
/// which the built-in generator alone doesn't tell apart, and those whose files' names
/// `tests/elixir/expected` can't hold.
const LANGUAGE_CASES: &[Case] = &[
    // The plugin checks module_prefix with a pattern whose `$` matches before a final line feed
    // too, which the module's alias, and so its path, then ends in.
    Case {
        name: "module-prefix-line-feed",
        dir: "empty",
        options: &["module_prefix=MyApp\n"],
        error: None,
    },
    // As do pb_prefix and pb_suffix, which gpb's modules then carry, and their atoms: unquoted
    // where the line feed is last, as the plugin's pattern for plain atoms matches before it too.
    Case {
        name: "pb-suffix-line-feed",
        dir: "shapes",
        options: &["pb_suffix=_pb\n"],
        error: None,
    },
    Case {
        name: "pb-prefix-line-feed",
        dir: "shapes",
        options: &["pb_prefix=my_\n"],
        error: None,
    },
    // gpb's message modules alone.
    Case {
        name: "messages-only",
        dir: "shapes",
        options: &["messages_only"],
        error: None,
    },
    Case {
        name: "messages-only-modules",
        dir: "shapes",
        options: &["pb_prefix=my_", "messages_only=true", "pb_suffix=_proto"],
        error: None,
    },
];

#[test]
fn the_elixir_generator_writes_the_expected_files_and_errors() {
    ELIXIR.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_ELIXIR_PLUGIN, the protoc-gen-trevrpc-elixir to compare with"]
fn protoc_gen_trevrpc_elixir_matches_the_built_in_generator_and_its_messages() {
    ELIXIR.check_plugin("TREVRPC_ELIXIR_PLUGIN");
}

/// Generates `tests/elixir/<dir>` through `--elixir`, without protoc-gen-trevrpc-elixir on `PATH`.
fn generate_without_plugin(dir: &str) -> Output {
    let temp = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_trevrpc"))
        .current_dir(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/elixir")
                .join(dir),
        )
        .env("PATH", temp.path())
        .arg("generate")
        .arg("--elixir")
        .arg(temp.path().join("out"))
        .arg(".")
        .output()
        .unwrap()
}

/// The messages' half is the plugin, which `--plugin-path` names by the half's name.
#[test]
fn elixir_needs_the_plugin_for_its_messages() {
    let output = generate_without_plugin("shapes");
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: protoc-gen-trevrpc-elixir was not found; `nix build \
         git+https://trev.zip/llc/TrevRPC.git#trevrpc-erlang` builds it into result/bin, or \
         `rebar3 escriptize` in its directory of trevrpc-erlang, or name it with --plugin-path \
         trevrpc-elixir-messages=PATH\nnothing was written\n"
    );
}

/// A built-in generator's error and its half's are both reported when they differ, as when the
/// plugin is missing.
#[test]
fn elixir_reports_the_built_in_generators_error_and_a_missing_plugin() {
    let output = generate_without_plugin("errors/when");
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: trevrpc-elixir: service example.errors.Guards RPC method When requires Elixir \
         function when, which Elixir does not allow\ntrevrpc: protoc-gen-trevrpc-elixir was not \
         found; `nix build git+https://trev.zip/llc/TrevRPC.git#trevrpc-erlang` builds it into \
         result/bin, or `rebar3 escriptize` in its directory of trevrpc-erlang, or name it with \
         --plugin-path trevrpc-elixir-messages=PATH\nnothing was written\n"
    );
}

/// Generates `tests/elixir/editions`, an editions file, with the arguments `args` gives for the
/// output directory. Its error is the code generator's, from the features the generators'
/// responses declare, so it is no [`Case`], whose errors are the generator's own.
fn generate_editions(args: impl FnOnce(&Path) -> Vec<String>) -> Output {
    let temp = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_trevrpc"))
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/elixir/editions"))
        .arg("generate")
        .args(args(&temp.path().join("out")))
        .arg(".")
        .output()
        .unwrap()
}

const EDITIONS_ERROR: &str = "trevrpc: service.proto: is an editions file, but code generator \
                              trevrpc-elixir hasn't been updated to support editions yet. Please \
                              ask the owner of this code generator to add support or switch back \
                              to proto2/proto3.\nnothing was written\n";

#[test]
fn the_elixir_generator_refuses_editions() {
    let output = generate_editions(|out| {
        vec![
            "--plugin".to_owned(),
            format!("trevrpc-elixir={}", out.display()),
        ]
    });
    assert!(!output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stderr), EDITIONS_ERROR);
}

#[test]
#[ignore = "needs TREVRPC_ELIXIR_PLUGIN, the protoc-gen-trevrpc-elixir to compare with"]
fn protoc_gen_trevrpc_elixir_refuses_editions_too() {
    let plugin = PathBuf::from(std::env::var_os("TREVRPC_ELIXIR_PLUGIN").unwrap());
    let generate = |generator: &str| {
        generate_editions(|out| {
            vec![
                "--plugin-path".to_owned(),
                format!("{generator}={}", plugin.display()),
                "--elixir".to_owned(),
                out.display().to_string(),
            ]
        })
    };
    // As the messages' half, which isn't run on a file the built-in generator refuses.
    let split = generate("trevrpc-elixir-messages");
    assert!(!split.status.success());
    assert_eq!(String::from_utf8_lossy(&split.stderr), EDITIONS_ERROR);
    // Whole, the plugin fails before trevrpc can refuse the file, as gpb can't read it.
    let whole = generate("trevrpc-elixir");
    assert!(!whole.status.success());
    assert!(
        String::from_utf8_lossy(&whole.stderr).contains("{unexpected_syntax,\"editions\""),
        "{}",
        String::from_utf8_lossy(&whole.stderr)
    );
}
