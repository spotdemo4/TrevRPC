//! `protoc-gen-trevrpc-gleam`, as `trevrpc` runs it, on every proto of `tests/gleam` with each set
//! of options, against the files and errors of `tests/gleam/expected`: a change to the plugin's
//! output must change them too.
//!
//! `TREVRPC_GLEAM_PLUGIN` names the plugin's executable; the Nix checks build it from
//! `trevrpc-erlang`, and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-erlang.protocGenGleam)/bin/protoc-gen-trevrpc-gleam
//! TREVRPC_GLEAM_PLUGIN=$plugin cargo test -p trevrpc-cli --test gleam_generator -- --ignored
//! ```
//!
//! `TREVRPC_BLESS=1` with those writes the expected files again.

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Generator};

const GLEAM: Generator = Generator {
    name: "trevrpc-gleam",
    corpus: "gleam",
    variable: "TREVRPC_GLEAM_PLUGIN",
    cases: CASES,
};

const CASES: &[Case] = &[
    // Every field type, label and presence, enums, maps, oneofs, nested and imported messages, the
    // well-known types, extensions, proto2, and a file without a package.
    Case {
        name: "types",
        dir: "types",
        options: &[],
        error: None,
    },
    // Every method shape, and method names Gleam renames.
    Case {
        name: "services",
        dir: "services",
        options: &[],
        error: None,
    },
    // Every (trevrpc.method) option. Through `--gleam`, which generates the imports too, it
    // generates `trevrpc/options.proto` and `google/protobuf/descriptor.proto`, whose
    // `MethodOptions` leaves out the field of the extension options.proto declares.
    Case {
        name: "options",
        dir: "options",
        options: &[],
        error: None,
    },
    // Services whose file imports buf/validate/validate.proto, directly or through another file,
    // get descriptor_set(); one that imports neither doesn't.
    Case {
        name: "validated",
        dir: "validated",
        options: &[],
        error: None,
    },
    // The plugin takes no parameters.
    Case {
        name: "error-parameter",
        dir: "services",
        options: &["x=y"],
        error: Some("protoc-gen-trevrpc-gleam takes no parameters, got \"x=y\""),
    },
    // The Erlang plugin's checks of methods come first.
    Case {
        name: "error-method-checks",
        dir: "errors/method_checks",
        options: &[],
        error: Some(
            "example.errors.StreamUnary.Unary: COMPRESSION_STREAM requires a streaming method",
        ),
    },
    Case {
        name: "error-reserved-routes",
        dir: "errors/reserved_routes",
        options: &[],
        error: Some("RPC method Routes requires generated function routes, which is taken"),
    },
    Case {
        name: "error-reserved-descriptor-set",
        dir: "errors/reserved_descriptor_set",
        options: &[],
        error: Some("RPC method DescriptorSet requires generated function descriptor_set"),
    },
    // Then what Gleam can't take: groups, modules, names.
    Case {
        name: "error-groups",
        dir: "errors/groups",
        options: &[],
        error: Some("example.errors.Holder.Thing: groups are not supported"),
    },
    Case {
        name: "error-module-upper",
        dir: "errors/module_upper",
        options: &[],
        error: Some("Upper.proto: a Gleam module needs a path of lower-case letters"),
    },
    Case {
        name: "error-module-keyword",
        dir: "errors/module_keyword",
        options: &[],
        error: Some("type.proto: a Gleam module needs a path of lower-case letters"),
    },
    Case {
        name: "error-taken-type",
        dir: "errors/taken_type",
        options: &[],
        error: Some("Gleam type Result is taken by Gleam itself"),
    },
    Case {
        name: "error-taken-constructor",
        dir: "errors/taken_constructor",
        options: &[],
        error: Some("Gleam constructor Ok is taken by Gleam itself"),
    },
    Case {
        name: "error-types",
        dir: "errors/types",
        options: &[],
        error: Some("two Gleam types are named ShapeKind"),
    },
    Case {
        name: "error-constructors",
        dir: "errors/constructors",
        options: &[],
        error: Some("two Gleam constructors are named ColorUnrecognized"),
    },
    // File names gpb tells apart by their directories: a file with the base name of
    // trevrpc/options.proto, which it imports, and two files with one base name, one importing the
    // other.
    Case {
        name: "file-names",
        dir: "file_names",
        options: &[],
        error: None,
    },
    Case {
        name: "error-labels",
        dir: "errors/labels",
        options: &[],
        error: Some("example.errors.Labels: two fields are labelled ab in Gleam"),
    },
    Case {
        name: "error-invalid-label",
        dir: "errors/invalid_label",
        options: &[],
        error: Some("example.errors.Invalid: field _hidden cannot be a Gleam label"),
    },
    // The messages a file's gpb module holds, its own and those it uses, have distinct records.
    Case {
        name: "error-records",
        dir: "errors/records",
        options: &[],
        error: Some(
            "both.proto: two messages this file uses would both be Gleam's point, which a gpb \
             module cannot tell apart",
        ),
    },
    // Services' modules.
    Case {
        name: "error-function-names",
        dir: "errors/function_names",
        options: &[],
        error: Some(
            "a.proto: service example.errors.Names: two Gleam functions are named foo_method",
        ),
    },
    Case {
        name: "error-service-module",
        dir: "errors/service_module",
        options: &[],
        error: Some("x.proto: service Foo's module foo_trevrpc is a proto file's module too"),
    },
];

#[test]
#[ignore = "needs TREVRPC_GLEAM_PLUGIN, the protoc-gen-trevrpc-gleam to test"]
fn protoc_gen_trevrpc_gleam_writes_the_expected_files_and_errors() {
    GLEAM.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_GLEAM_PLUGIN, the protoc-gen-trevrpc-gleam to test"]
fn trevrpc_refuses_editions_for_protoc_gen_trevrpc_gleam() {
    GLEAM.check_refuses_editions();
}
