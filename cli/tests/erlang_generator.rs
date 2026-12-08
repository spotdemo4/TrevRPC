//! The built-in Erlang service generator on every proto of `tests/erlang`, with each set of
//! options.
//!
//! Its output is checked against the files of `tests/erlang/expected`, which come from
//! `protoc-gen-trevrpc-erlang`, the plugin it was ported from, but for gpb's message modules, which
//! the generator leaves to the plugin: a change to the output must change them too.
//! `TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test erlang_generator` writes them again.
//!
//! The plugin is checked through `--erlang`, as the language runs: the built-in generator with the
//! plugin beside it as `trevrpc-erlang-messages`, which writes gpb's message modules alone, against
//! the whole plugin in the built-in generator's place. `TREVRPC_ERLANG_PLUGIN` names its
//! executable; the Nix checks build it from `trevrpc-erlang`, and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-erlang)/bin/protoc-gen-trevrpc-erlang
//! TREVRPC_ERLANG_PLUGIN=$plugin cargo test -p trevrpc-cli --test erlang_generator -- --ignored
//! ```

#![expect(clippy::unwrap_used, reason = "tests")]

#[path = "support/generators.rs"]
mod generators;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use generators::{Case, Failure, Generator, Language};

const ERLANG: Generator = Generator {
    name: "trevrpc-erlang",
    corpus: "erlang",
    failure: Failure::Response,
    cases: CASES,
    language: Some(Language {
        flag: "erlang",
        half: "trevrpc-erlang-messages",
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
    Case {
        name: "error-messages-only",
        dir: "shapes",
        options: &["messages_only=yes"],
        error: Some("invalid messages_only \"yes\": expected true or false"),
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
    // The checks of the messages' half come with messages_only too.
    Case {
        name: "error-messages-only-checks",
        dir: "errors/files",
        options: &["messages_only"],
        error: Some("example.files.b.B.Unary: request_delivery DELIVERY_UNRELIABLE"),
    },
];

/// The cases checked against the plugin alone: those whose files only the plugin's half writes,
/// which the built-in generator alone doesn't tell apart, and those whose files' names
/// `tests/erlang/expected` can't hold.
const LANGUAGE_CASES: &[Case] = &[
    // The plugin checks parts of module names with `^[a-z0-9_]*$`, whose `$` matches before a final
    // line feed too, which the module's name then ends in.
    Case {
        name: "service-suffix-line-feed",
        dir: "errors/empty_module",
        options: &["service_suffix=_svc\n"],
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
        name: "messages-only-records",
        dir: "shapes",
        options: &["msg_format=records", "messages_only=true"],
        error: None,
    },
];

#[test]
fn the_erlang_generator_writes_the_expected_files_and_errors() {
    ERLANG.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_ERLANG_PLUGIN, the protoc-gen-trevrpc-erlang to compare with"]
fn protoc_gen_trevrpc_erlang_matches_the_built_in_generator_and_its_messages() {
    ERLANG.check_plugin("TREVRPC_ERLANG_PLUGIN");
}

/// Generates `tests/erlang/<dir>` through `--erlang`, without protoc-gen-trevrpc-erlang on `PATH`.
fn generate_without_plugin(dir: &str) -> Output {
    let temp = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_trevrpc"))
        .current_dir(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/erlang")
                .join(dir),
        )
        .env("PATH", temp.path())
        .arg("generate")
        .arg("--erlang")
        .arg(temp.path().join("out"))
        .arg(".")
        .output()
        .unwrap()
}

/// The messages' half is the plugin, which `--plugin-path` names by the half's name.
#[test]
fn erlang_needs_the_plugin_for_its_messages() {
    let output = generate_without_plugin("shapes");
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: protoc-gen-trevrpc-erlang was not found; `nix build \
         git+https://trev.zip/llc/TrevRPC.git#trevrpc-erlang` builds it into result/bin, or \
         `rebar3 escriptize` in its directory of trevrpc-erlang, or name it with --plugin-path \
         trevrpc-erlang-messages=PATH\nnothing was written\n"
    );
}

/// A built-in generator's error and its half's are both reported when they differ, as when the
/// plugin is missing.
#[test]
fn erlang_reports_the_built_in_generators_error_and_a_missing_plugin() {
    let output = generate_without_plugin("errors/compression");
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: trevrpc-erlang: example.errors.StreamUnary.Unary: COMPRESSION_STREAM requires a \
         streaming method\ntrevrpc: protoc-gen-trevrpc-erlang was not found; `nix build \
         git+https://trev.zip/llc/TrevRPC.git#trevrpc-erlang` builds it into result/bin, or \
         `rebar3 escriptize` in its directory of trevrpc-erlang, or name it with --plugin-path \
         trevrpc-erlang-messages=PATH\nnothing was written\n"
    );
}

/// The half runs the same checks as the built-in generator: when it fails with the same error,
/// that error is reported once, as the generator's.
#[cfg(unix)]
#[test]
fn erlang_reports_an_error_both_halves_give_once() {
    use std::os::unix::fs::PermissionsExt;

    let error = "example.errors.StreamUnary.Unary: COMPRESSION_STREAM requires a streaming method";
    let temp = tempfile::tempdir().unwrap();
    // A plugin whose response is that error: CodeGeneratorResponse.error (1).
    let response = temp.path().join("response");
    let mut encoded = vec![0x0a, u8::try_from(error.len()).unwrap()];
    encoded.extend_from_slice(error.as_bytes());
    std::fs::write(&response, encoded).unwrap();
    let plugin = temp.path().join("plugin");
    std::fs::write(
        &plugin,
        format!("#!/bin/sh\ncat > /dev/null\ncat '{}'\n", response.display()),
    )
    .unwrap();
    std::fs::set_permissions(&plugin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_trevrpc"))
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/erlang/errors/compression"))
        .arg("generate")
        .arg("--erlang")
        .arg(temp.path().join("out"))
        .arg("--plugin-path")
        .arg(format!("trevrpc-erlang-messages={}", plugin.display()))
        .arg(".")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!("trevrpc: trevrpc-erlang: {error}\nnothing was written\n")
    );
}

/// Generates `tests/erlang/editions`, an editions file, with the arguments `args` gives for the
/// output directory. Its error is the code generator's, from the features the generators'
/// responses declare, so it is no [`Case`], whose errors are the generator's own.
fn generate_editions(args: impl FnOnce(&Path) -> Vec<String>) -> Output {
    let temp = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_trevrpc"))
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/erlang/editions"))
        .arg("generate")
        .args(args(&temp.path().join("out")))
        .arg(".")
        .output()
        .unwrap()
}

const EDITIONS_ERROR: &str = "trevrpc: service.proto: is an editions file, but code generator \
                              trevrpc-erlang hasn't been updated to support editions yet. Please \
                              ask the owner of this code generator to add support or switch back \
                              to proto2/proto3.\nnothing was written\n";

#[test]
fn the_erlang_generator_refuses_editions() {
    let output = generate_editions(|out| {
        vec![
            "--plugin".to_owned(),
            format!("trevrpc-erlang={}", out.display()),
        ]
    });
    assert!(!output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stderr), EDITIONS_ERROR);
}

#[test]
#[ignore = "needs TREVRPC_ERLANG_PLUGIN, the protoc-gen-trevrpc-erlang to compare with"]
fn protoc_gen_trevrpc_erlang_refuses_editions_too() {
    let plugin = PathBuf::from(std::env::var_os("TREVRPC_ERLANG_PLUGIN").unwrap());
    let generate = |generator: &str| {
        generate_editions(|out| {
            vec![
                "--plugin-path".to_owned(),
                format!("{generator}={}", plugin.display()),
                "--erlang".to_owned(),
                out.display().to_string(),
            ]
        })
    };
    // As the messages' half, which isn't run on a file the built-in generator refuses.
    let split = generate("trevrpc-erlang-messages");
    assert!(!split.status.success());
    assert_eq!(String::from_utf8_lossy(&split.stderr), EDITIONS_ERROR);
    // Whole, the plugin fails before trevrpc can refuse the file, as gpb can't read it.
    let whole = generate("trevrpc-erlang");
    assert!(!whole.status.success());
    assert!(
        String::from_utf8_lossy(&whole.stderr).contains("{unexpected_syntax,\"editions\""),
        "{}",
        String::from_utf8_lossy(&whole.stderr)
    );
}
