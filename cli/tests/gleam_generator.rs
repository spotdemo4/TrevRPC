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
    Case::ok("types", "types", &[]),
    // Every method shape, and method names Gleam renames.
    Case::ok("services", "services", &[]),
    // Every (trevrpc.method) option. Through `--gleam`, which generates the imports too, it
    // generates `trevrpc/options.proto` and `google/protobuf/descriptor.proto`, whose
    // `MethodOptions` leaves out the field of the extension options.proto declares.
    Case::ok("options", "options", &[]),
    // Services whose file imports buf/validate/validate.proto, directly or through another file,
    // get descriptor_set(); one that imports neither doesn't.
    Case::ok("validated", "validated", &[]),
    // The plugin takes no parameters.
    Case::fails(
        "error-parameter",
        "services",
        &["x=y"],
        "protoc-gen-trevrpc-gleam takes no parameters, got \"x=y\"",
    ),
    // The Erlang plugin's checks of methods come first.
    Case::fails(
        "error-method-checks",
        "errors/method_checks",
        &[],
        "example.errors.StreamUnary.Unary: COMPRESSION_STREAM requires a streaming method",
    ),
    Case::fails(
        "error-reserved-routes",
        "errors/reserved_routes",
        &[],
        "RPC method Routes requires generated function routes, which is taken",
    ),
    Case::fails(
        "error-reserved-descriptor-set",
        "errors/reserved_descriptor_set",
        &[],
        "RPC method DescriptorSet requires generated function descriptor_set",
    ),
    // Then what Gleam can't take: groups, modules, names.
    Case::fails(
        "error-groups",
        "errors/groups",
        &[],
        "example.errors.Holder.Thing: groups are not supported",
    ),
    Case::fails(
        "error-module-upper",
        "errors/module_upper",
        &[],
        "Upper.proto: a Gleam module needs a path of lower-case letters",
    ),
    Case::fails(
        "error-module-keyword",
        "errors/module_keyword",
        &[],
        "type.proto: a Gleam module needs a path of lower-case letters",
    ),
    Case::fails(
        "error-taken-type",
        "errors/taken_type",
        &[],
        "Gleam type Result is taken by Gleam itself",
    ),
    Case::fails(
        "error-taken-constructor",
        "errors/taken_constructor",
        &[],
        "Gleam constructor Ok is taken by Gleam itself",
    ),
    Case::fails(
        "error-types",
        "errors/types",
        &[],
        "two Gleam types are named ShapeKind",
    ),
    Case::fails(
        "error-constructors",
        "errors/constructors",
        &[],
        "two Gleam constructors are named ColorUnrecognized",
    ),
    // File names gpb tells apart by their directories: a file with the base name of
    // trevrpc/options.proto, which it imports, and two files with one base name, one importing the
    // other.
    Case::ok("file-names", "file_names", &[]),
    Case::fails(
        "error-labels",
        "errors/labels",
        &[],
        "example.errors.Labels: two fields are labelled ab in Gleam",
    ),
    Case::fails(
        "error-invalid-label",
        "errors/invalid_label",
        &[],
        "example.errors.Invalid: field _hidden cannot be a Gleam label",
    ),
    // The messages a file's gpb module holds, its own and those it uses, have distinct records.
    Case::fails(
        "error-records",
        "errors/records",
        &[],
        "both.proto: two messages this file uses would both be Gleam's point, which a gpb \
             module cannot tell apart",
    ),
    // Services' modules.
    Case::fails(
        "error-function-names",
        "errors/function_names",
        &[],
        "a.proto: service example.errors.Names: two Gleam functions are named foo_method",
    ),
    Case::fails(
        "error-service-module",
        "errors/service_module",
        &[],
        "x.proto: service Foo's module foo_trevrpc is a proto file's module too",
    ),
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
