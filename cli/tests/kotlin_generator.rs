//! `protoc-gen-trevrpc-kotlin`, as `trevrpc` runs it, on every proto of `tests/kotlin` with each
//! set of options, against the files and errors of `tests/kotlin/expected`: a change to the
//! plugin's output must change them too.
//!
//! `TREVRPC_KOTLIN_PLUGIN` names the plugin's executable; the Nix checks build it from
//! `trevrpc-kotlin`, and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-kotlin)/bin/protoc-gen-trevrpc-kotlin
//! TREVRPC_KOTLIN_PLUGIN=$plugin cargo test -p trevrpc-cli --test kotlin_generator -- --ignored
//! ```
//!
//! `TREVRPC_BLESS=1` with those writes the expected files again.

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Generator};

const KOTLIN: Generator = Generator {
    name: "trevrpc-kotlin",
    corpus: "kotlin",
    variable: "TREVRPC_KOTLIN_PLUGIN",
    cases: CASES,
};

const CASES: &[Case] = &[
    Case::ok("shapes", "shapes", &[]),
    Case::ok("shapes-paths-import", "shapes", &["paths=import"]),
    Case::ok(
        "shapes-source-relative",
        "shapes",
        &["paths=source_relative"],
    ),
    // Keyword parts of the runtime's package take backticks.
    Case::ok(
        "shapes-runtime-package",
        "shapes",
        &["runtime_package=com.example.in.rpc"],
    ),
    Case::ok("shapes-file-suffix", "shapes", &["file_suffix=Rpc.kt"]),
    // An empty suffix leaves the file names without an extension.
    Case::ok("shapes-file-suffix-empty", "shapes", &["file_suffix="]),
    // Empty options are skipped, and a later value of an option replaces an earlier one.
    Case::ok(
        "shapes-repeated-options",
        "shapes",
        &[
            ",paths=source_relative,,runtime_package=a.b",
            "runtime_package=c.d,paths=import,file_suffix=.x=y.kt,",
        ],
    ),
    Case::ok("options", "options", &[]),
    Case::ok("wire-types", "wire_types", &[]),
    // Editions 2023 and 2024: delimited fields, which travel as groups, and the Java classes
    // protoc names and nests by other rules than proto2's and proto3's.
    Case::ok("editions", "editions", &[]),
    // The plugin declares the editions from proto2 to 2024, and refuses a later one itself, as it
    // can't tell what its Java classes are named.
    Case::fails(
        "error-edition-after-2024",
        "errors/edition_2026",
        &[],
        "uses edition 2026, which trevrpc-kotlin does not support; it supports PROTO2 to 2024",
    ),
    // Files of one Java package and file name in different directories share an output file under
    // the package's directory, but not beside their protos.
    Case::ok(
        "same-name-source-relative",
        "same_name",
        &["paths=source_relative"],
    ),
    Case::fails(
        "error-same-name",
        "same_name",
        &[],
        "rename one of the files or pass paths=source_relative",
    ),
    Case::fails(
        "error-unknown-option",
        "shapes",
        &["lite=true"],
        "unknown trevrpc-kotlin option \"lite\"",
    ),
    // protoc's Java generator takes `lite`, the plugin only `key=value` options.
    Case::fails(
        "error-option-without-value",
        "shapes",
        &["lite"],
        "invalid trevrpc-kotlin option \"lite\"; expected key=value",
    ),
    Case::fails(
        "error-empty-key",
        "shapes",
        &["=value"],
        "unknown trevrpc-kotlin option \"\"",
    ),
    Case::fails(
        "error-runtime-package",
        "shapes",
        &["runtime_package="],
        "runtime_package must not be empty",
    ),
    // Kotlin string escaping, `$` included, in the error.
    Case::fails(
        "error-paths",
        "shapes",
        &["paths=source$relative"],
        "invalid trevrpc-kotlin paths \"source\\$relative\"",
    ),
    Case::fails(
        "error-paths-empty",
        "shapes",
        &["paths="],
        "expected \"import\" or \"source_relative\"",
    ),
    // The options are read before the files.
    Case::fails(
        "error-option-before-files",
        "errors/urgency",
        &["paths=other"],
        "invalid trevrpc-kotlin paths \"other\"",
    ),
    Case::fails(
        "error-request-delivery",
        "errors/request_delivery",
        &[],
        "a.A.Unary: request_delivery requires a client-streaming",
    ),
    Case::fails(
        "error-response-delivery",
        "errors/response_delivery",
        &[],
        "a.A.ClientStream: response_delivery requires a server-streaming",
    ),
    Case::fails(
        "error-compression",
        "errors/compression",
        &[],
        "a.A.Unary: COMPRESSION_STREAM requires a streaming method",
    ),
    Case::fails(
        "error-unknown-compression",
        "errors/unknown_compression",
        &[],
        "a.A.Stream: unknown compression 5",
    ),
    Case::fails(
        "error-urgency",
        "errors/urgency",
        &[],
        "a.A.Unary: priority urgency 8 is above 7",
    ),
    Case::fails(
        "error-early-data",
        "errors/early_data",
        &[],
        "a.A.Upload: early_data requires a unary or server-streaming method",
    ),
    // Delivery is checked first, then compression, then urgency.
    Case::fails(
        "error-order",
        "errors/order",
        &[],
        "a.A.Unary: response_delivery requires",
    ),
    Case::fails(
        "error-outer-class",
        "errors/outer_class",
        &[],
        "requires an explicit java_outer_classname",
    ),
    Case::fails(
        "error-client-class",
        "errors/client_class",
        &[],
        "\"class a.GreeterClient\" conflicts between protobuf symbols \"a.Greeter\"",
    ),
    Case::fails(
        "error-outer-class-clash",
        "errors/outer_class_clash",
        &[],
        "\"class com.example.Shared\" conflicts",
    ),
    // The runtime package goes into the declarations as it is given.
    Case::fails(
        "error-members",
        "errors/members",
        &["runtime_package=my.in.rt"],
        "my.in.rt.CallOptions.() -> my.in.rt.CallOptions",
    ),
    Case::fails(
        "error-properties",
        "errors/properties",
        &[],
        "\"val a.FOO_BAR_BAZ_PATH\" conflicts between protobuf symbols \"a.Foo.BarBaz\"",
    ),
    Case::fails(
        "error-services",
        "errors/services",
        &[],
        "\"class a.GreeterClient\" conflicts",
    ),
];

#[test]
#[ignore = "needs TREVRPC_KOTLIN_PLUGIN, the protoc-gen-trevrpc-kotlin to test"]
fn protoc_gen_trevrpc_kotlin_writes_the_expected_files_and_errors() {
    KOTLIN.check_expected();
}
