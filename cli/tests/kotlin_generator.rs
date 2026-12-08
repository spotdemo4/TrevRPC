//! The built-in Kotlin client generator on every proto of `tests/kotlin`, with each set of
//! options.

// Tests fail by panicking.
#![expect(clippy::unwrap_used, reason = "tests")]
//!
//! Its output is checked against the files of `tests/kotlin/expected`, which come from
//! `protoc-gen-trevrpc-kotlin`, the plugin it was ported from: a change to the output must change
//! them too. `TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test kotlin_generator` writes them
//! again.
//!
//! The plugin is checked against the built-in generator: the same files and errors.
//! `TREVRPC_KOTLIN_PLUGIN` names its executable; the Nix checks build it from `trevrpc-kotlin`,
//! and locally:
//!
//! ```sh
//! TREVRPC_KOTLIN_PLUGIN=$(nix build --no-link --print-out-paths .#trevrpc-kotlin)/bin/protoc-gen-trevrpc-kotlin \
//!   cargo test -p trevrpc-cli --test kotlin_generator -- --ignored
//! ```

#[path = "support/generators.rs"]
mod generators;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use generators::{Case, Failure, Generator};

const KOTLIN: Generator = Generator {
    name: "trevrpc-kotlin",
    corpus: "kotlin",
    failure: Failure::Response,
    cases: CASES,
    language: None,
};

const CASES: &[Case] = &[
    Case {
        name: "shapes",
        dir: "shapes",
        options: &[],
        error: None,
    },
    Case {
        name: "shapes-paths-import",
        dir: "shapes",
        options: &["paths=import"],
        error: None,
    },
    Case {
        name: "shapes-source-relative",
        dir: "shapes",
        options: &["paths=source_relative"],
        error: None,
    },
    // Keyword parts of the runtime's package take backticks.
    Case {
        name: "shapes-runtime-package",
        dir: "shapes",
        options: &["runtime_package=com.example.in.rpc"],
        error: None,
    },
    Case {
        name: "shapes-file-suffix",
        dir: "shapes",
        options: &["file_suffix=Rpc.kt"],
        error: None,
    },
    // An empty suffix leaves the file names without an extension.
    Case {
        name: "shapes-file-suffix-empty",
        dir: "shapes",
        options: &["file_suffix="],
        error: None,
    },
    // Empty options are skipped, and a later value of an option replaces an earlier one.
    Case {
        name: "shapes-repeated-options",
        dir: "shapes",
        options: &[
            ",paths=source_relative,,runtime_package=a.b",
            "runtime_package=c.d,paths=import,file_suffix=.x=y.kt,",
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
        name: "wire-types",
        dir: "wire_types",
        options: &[],
        error: None,
    },
    // Files of one Java package and file name in different directories share an output file under
    // the package's directory, but not beside their protos.
    Case {
        name: "same-name-source-relative",
        dir: "same_name",
        options: &["paths=source_relative"],
        error: None,
    },
    Case {
        name: "error-same-name",
        dir: "same_name",
        options: &[],
        error: Some("rename one of the files or pass paths=source_relative"),
    },
    Case {
        name: "error-unknown-option",
        dir: "shapes",
        options: &["lite=true"],
        error: Some("unknown trevrpc-kotlin option \"lite\""),
    },
    // protoc's Java generator takes `lite`, the plugin only `key=value` options.
    Case {
        name: "error-option-without-value",
        dir: "shapes",
        options: &["lite"],
        error: Some("invalid trevrpc-kotlin option \"lite\"; expected key=value"),
    },
    Case {
        name: "error-empty-key",
        dir: "shapes",
        options: &["=value"],
        error: Some("unknown trevrpc-kotlin option \"\""),
    },
    Case {
        name: "error-runtime-package",
        dir: "shapes",
        options: &["runtime_package="],
        error: Some("runtime_package must not be empty"),
    },
    // Kotlin string escaping, `$` included, in the error.
    Case {
        name: "error-paths",
        dir: "shapes",
        options: &["paths=source$relative"],
        error: Some("invalid trevrpc-kotlin paths \"source\\$relative\""),
    },
    Case {
        name: "error-paths-empty",
        dir: "shapes",
        options: &["paths="],
        error: Some("expected \"import\" or \"source_relative\""),
    },
    // The options are read before the files.
    Case {
        name: "error-option-before-files",
        dir: "errors/urgency",
        options: &["paths=other"],
        error: Some("invalid trevrpc-kotlin paths \"other\""),
    },
    Case {
        name: "error-request-delivery",
        dir: "errors/request_delivery",
        options: &[],
        error: Some("a.A.Unary: request_delivery requires a client-streaming"),
    },
    Case {
        name: "error-response-delivery",
        dir: "errors/response_delivery",
        options: &[],
        error: Some("a.A.ClientStream: response_delivery requires a server-streaming"),
    },
    Case {
        name: "error-compression",
        dir: "errors/compression",
        options: &[],
        error: Some("a.A.Unary: COMPRESSION_STREAM requires a streaming method"),
    },
    Case {
        name: "error-unknown-compression",
        dir: "errors/unknown_compression",
        options: &[],
        error: Some("a.A.Stream: unknown compression 5"),
    },
    Case {
        name: "error-urgency",
        dir: "errors/urgency",
        options: &[],
        error: Some("a.A.Unary: priority urgency 8 is above 7"),
    },
    // Delivery is checked first, then compression, then urgency.
    Case {
        name: "error-order",
        dir: "errors/order",
        options: &[],
        error: Some("a.A.Unary: response_delivery requires"),
    },
    Case {
        name: "error-outer-class",
        dir: "errors/outer_class",
        options: &[],
        error: Some("requires an explicit java_outer_classname"),
    },
    Case {
        name: "error-client-class",
        dir: "errors/client_class",
        options: &[],
        error: Some("\"class a.GreeterClient\" conflicts between protobuf symbols \"a.Greeter\""),
    },
    Case {
        name: "error-outer-class-clash",
        dir: "errors/outer_class_clash",
        options: &[],
        error: Some("\"class com.example.Shared\" conflicts"),
    },
    // The runtime package goes into the declarations as it is given.
    Case {
        name: "error-members",
        dir: "errors/members",
        options: &["runtime_package=my.in.rt"],
        error: Some("my.in.rt.CallOptions.() -> my.in.rt.CallOptions"),
    },
    Case {
        name: "error-properties",
        dir: "errors/properties",
        options: &[],
        error: Some(
            "\"val a.FOO_BAR_BAZ_PATH\" conflicts between protobuf symbols \"a.Foo.BarBaz\"",
        ),
    },
    Case {
        name: "error-services",
        dir: "errors/services",
        options: &[],
        error: Some("\"class a.GreeterClient\" conflicts"),
    },
];

#[test]
fn the_kotlin_generator_writes_the_expected_files_and_errors() {
    KOTLIN.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_KOTLIN_PLUGIN, the protoc-gen-trevrpc-kotlin to compare with"]
fn protoc_gen_trevrpc_kotlin_matches_the_built_in_generator() {
    KOTLIN.check_plugin("TREVRPC_KOTLIN_PLUGIN");
}

/// Generates `tests/kotlin/editions`, an editions file, with the built-in generator, or with
/// `plugin` in its place. Its error is the code generator's, from the features the generator's
/// responses declare, so it is no [`Case`], whose errors are the generator's own.
fn generate_editions(plugin: Option<&Path>) -> Output {
    let temp = tempfile::tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_trevrpc"));
    command
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/kotlin/editions"))
        .arg("generate")
        .arg("--plugin")
        .arg(format!(
            "trevrpc-kotlin={}",
            temp.path().join("out").display()
        ));
    if let Some(plugin) = plugin {
        command
            .arg("--plugin-path")
            .arg(format!("trevrpc-kotlin={}", plugin.display()));
    }
    command.arg(".").output().unwrap()
}

#[test]
fn the_kotlin_generator_refuses_editions() {
    let output = generate_editions(None);
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: service.proto: is an editions file, but code generator trevrpc-kotlin hasn't \
         been updated to support editions yet. Please ask the owner of this code generator to \
         add support or switch back to proto2/proto3.\nnothing was written\n"
    );
}

#[test]
#[ignore = "needs TREVRPC_KOTLIN_PLUGIN, the protoc-gen-trevrpc-kotlin to compare with"]
fn protoc_gen_trevrpc_kotlin_refuses_editions_too() {
    let plugin = PathBuf::from(std::env::var_os("TREVRPC_KOTLIN_PLUGIN").unwrap());
    let (built_in, external) = (generate_editions(None), generate_editions(Some(&plugin)));
    assert!(!external.status.success());
    assert_eq!(
        String::from_utf8_lossy(&built_in.stderr),
        String::from_utf8_lossy(&external.stderr)
    );
}
