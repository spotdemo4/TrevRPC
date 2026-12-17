//! `protoc-gen-trevrpc-go`, as `trevrpc` runs it, on every proto of `tests/go` with each set of
//! options, against the files and errors of `tests/go/expected`: a change to the plugin's output
//! must change them too.
//!
//! `TREVRPC_GO_PLUGIN` names the plugin's executable; the Nix checks build it from `trevrpc-go`,
//! and locally:
//!
//! ```sh
//! (cd trevrpc-go && go build -o /tmp/ ./cmd/protoc-gen-trevrpc-go)
//! TREVRPC_GO_PLUGIN=/tmp/protoc-gen-trevrpc-go cargo test -p trevrpc-cli --test go_generator -- --ignored
//! ```
//!
//! `TREVRPC_BLESS=1` with those writes the expected files again.

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Generator};

const GO: Generator = Generator {
    name: "trevrpc-go",
    corpus: "go",
    variable: "TREVRPC_GO_PLUGIN",
    cases: CASES,
};

const CASES: &[Case] = &[
    Case::ok("shapes", "shapes", &[]),
    Case::ok("shapes-paths-import", "shapes", &["paths=import"]),
    Case::ok("shapes-module", "shapes", &["module=example.com/app"]),
    Case::ok(
        "shapes-annotate-code",
        "shapes",
        &["paths=source_relative,annotate_code"],
    ),
    Case::ok(
        "shapes-module-annotate-code",
        "shapes",
        &["module=example.com/app,annotate_code=true"],
    ),
    Case::ok(
        "shapes-annotate-code-false",
        "shapes",
        &["annotate_code=false"],
    ),
    Case::ok("shapes-service-prefix", "shapes", &["service_prefix=Api"]),
    Case::ok(
        "shapes-service-prefix-underscore",
        "shapes",
        &["service_prefix=_"],
    ),
    Case::ok(
        "shapes-runtime-import-own",
        "shapes",
        &["runtime_import=example.com/app/gen/greeter/v1"],
    ),
    Case::ok(
        "shapes-runtime-import-universe",
        "shapes",
        &["runtime_import=example.com/runtime/string"],
    ),
    Case::ok("shapes-file-suffix", "shapes", &["file_suffix=_rpc.go"]),
    // Only .go files are formatted.
    Case::ok(
        "shapes-file-suffix-txt",
        "shapes",
        &["file_suffix=.trevrpc.txt"],
    ),
    Case::ok(
        "shapes-api-levels",
        "shapes",
        &[
            "default_api_level=API_OPAQUE",
            "apilevelMgreeter/v1/types.proto=API_HYBRID",
        ],
    ),
    // M parameters take precedence over go_package; the package name still comes from go_package.
    Case::ok(
        "shapes-m-import-path",
        "shapes",
        &["Mother/other.proto=example.com/elsewhere/other2"],
    ),
    Case::ok(
        "shapes-m-package-name",
        "shapes",
        &["Mother/other.proto=example.com/elsewhere;renamed"],
    ),
    Case::ok("options", "options", &[]),
    // Editions 2023 and 2024: delimited fields, Go features, and option imports, whose files
    // protogen leaves out.
    Case::ok("editions", "editions", &[]),
    Case::ok("editions-paths-import", "editions", &["paths=import"]),
    // Non-ASCII file names and import paths, which take Go's Unicode classes and quoting.
    Case::ok("unicode", "unicode", &[]),
    Case::ok("unicode-paths-import", "unicode", &["paths=import"]),
    Case::ok(
        "no-package-m",
        "no_package",
        &[
            "Mbare.proto=example.com/bare;barepkg",
            "Mdep.proto=example.com/dep",
            "Mroot.proto=example.com/root",
        ],
    ),
    Case::ok(
        "no-package-m-paths-import",
        "no_package",
        &[
            "Mbare.proto=example.com/bare",
            "Mdep.proto=example.com/dep",
            "Mroot.proto=example.com/x/root-pkg.v2",
            "paths=import",
        ],
    ),
    Case::fails(
        "error-no-import-path",
        "no_package",
        &[],
        "unable to determine Go import path for \"dep.proto\"",
    ),
    Case::fails(
        "error-m-invalid-import-path",
        "no_package",
        &[
            "Mbare.proto=example.com/bare",
            "Mdep.proto=nodots",
            "Mroot.proto=example.com/root",
        ],
        "invalid Go import path \"nodots\" for \"dep.proto\"",
    ),
    Case::fails(
        "error-import-path-option",
        "shapes",
        &["import_path=example.com/x"],
        "unknown trevrpc-go option \"import_path\"",
    ),
    Case::fails(
        "error-unknown-option",
        "shapes",
        &["unknown"],
        "unknown trevrpc-go option \"unknown\"",
    ),
    Case::fails(
        "error-runtime-import",
        "shapes",
        &["runtime_import=nodots"],
        "invalid runtime_import",
    ),
    Case::fails(
        "error-file-suffix",
        "shapes",
        &["file_suffix="],
        "file_suffix must not be empty",
    ),
    Case::fails(
        "error-service-prefix",
        "shapes",
        &["service_prefix=1x"],
        "invalid service_prefix \"1x\"",
    ),
    Case::fails(
        "error-paths",
        "shapes",
        &["paths=bogus"],
        "unknown path type \"bogus\"",
    ),
    Case::fails(
        "error-paths-empty",
        "shapes",
        &["paths"],
        "unknown path type \"\"",
    ),
    Case::fails(
        "error-annotate-code",
        "shapes",
        &["annotate_code=maybe"],
        "bad value for parameter \"annotate_code\"",
    ),
    Case::fails(
        "error-default-api-level",
        "shapes",
        &["default_api_level=API_NONE"],
        "unknown API level \"API_NONE\" for parameter \"default_api_level\"",
    ),
    Case::fails(
        "error-apilevel-m",
        "shapes",
        &["apilevelMgreeter/v1/types.proto=API_NONE"],
        "unknown API level \"API_NONE\" for parameter \"apilevelMgreeter/v1/types.proto\"",
    ),
    Case::fails(
        "error-module-source-relative",
        "shapes",
        &["module=example.com/app,paths=source_relative"],
        "cannot use module= with paths=source_relative",
    ),
    Case::fails(
        "error-module-prefix",
        "shapes",
        &["module=wrong.example"],
        "example.com/app/gen/greeter/v1/greeter.trevrpc.go: generated file does not match prefix \"wrong.example\"",
    ),
    Case::fails(
        "error-unicode-service-prefix",
        "unicode",
        &["service_prefix=x²"],
        "invalid service_prefix \"x²\"",
    ),
    Case::fails(
        "error-unicode-runtime-import",
        "unicode",
        &["runtime_import=a\u{ad}b"],
        "invalid runtime_import",
    ),
    Case::fails(
        "error-compression",
        "errors/compression",
        &[],
        "COMPRESSION_STREAM requires a streaming method",
    ),
    Case::fails(
        "error-request-delivery",
        "errors/request_delivery",
        &[],
        "request_delivery requires a client-streaming",
    ),
    Case::fails(
        "error-response-delivery",
        "errors/response_delivery",
        &[],
        "response_delivery requires a server-streaming",
    ),
    Case::fails(
        "error-urgency",
        "errors/urgency",
        &[],
        "priority urgency 8 is above 7",
    ),
    Case::fails(
        "error-early-data",
        "errors/early_data",
        &[],
        "early_data requires a unary or server-streaming method",
    ),
    Case::fails(
        "error-method-names",
        "errors/method_names",
        &[],
        "both require generated Go method GetThing",
    ),
    Case::fails(
        "error-declarations",
        "errors/declarations",
        &[],
        "both require generated declaration",
    ),
    Case::fails(
        "error-go-package-import-path",
        "errors/import_path",
        &[],
        "invalid Go import path \"nodots\" for \"a.proto\"",
    ),
];

#[test]
#[ignore = "needs TREVRPC_GO_PLUGIN, the protoc-gen-trevrpc-go to test"]
fn protoc_gen_trevrpc_go_writes_the_expected_files_and_errors() {
    GO.check_expected();
}
