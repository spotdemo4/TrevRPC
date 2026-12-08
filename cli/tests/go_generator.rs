//! The built-in Go service generator on every proto of `tests/go`, with each set of options.
//!
//! Its output is checked against the files of `tests/go/expected`, which come from
//! `protoc-gen-trevrpc-go` as it was in Go, before it ran this generator as WebAssembly: a change
//! to the output must change them too. `TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test
//! go_generator` writes them again.
//!
//! `protoc-gen-trevrpc-go`, which runs the generator as WebAssembly, is checked against the
//! built-in generator: the same files and errors. `TREVRPC_GO_PLUGIN` names its executable; the
//! Nix checks build it from `trevrpc-go`, and locally:
//!
//! ```sh
//! (cd trevrpc-go && go build -o /tmp/ ./cmd/protoc-gen-trevrpc-go)
//! TREVRPC_GO_PLUGIN=/tmp/protoc-gen-trevrpc-go cargo test -p trevrpc-cli --test go_generator -- --ignored
//! ```

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Failure, Generator};

const GO: Generator = Generator {
    name: "trevrpc-go",
    corpus: "go",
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
        name: "shapes-module",
        dir: "shapes",
        options: &["module=example.com/app"],
        error: None,
    },
    Case {
        name: "shapes-annotate-code",
        dir: "shapes",
        options: &["paths=source_relative,annotate_code"],
        error: None,
    },
    Case {
        name: "shapes-module-annotate-code",
        dir: "shapes",
        options: &["module=example.com/app,annotate_code=true"],
        error: None,
    },
    Case {
        name: "shapes-annotate-code-false",
        dir: "shapes",
        options: &["annotate_code=false"],
        error: None,
    },
    Case {
        name: "shapes-service-prefix",
        dir: "shapes",
        options: &["service_prefix=Api"],
        error: None,
    },
    Case {
        name: "shapes-service-prefix-underscore",
        dir: "shapes",
        options: &["service_prefix=_"],
        error: None,
    },
    Case {
        name: "shapes-runtime-import-own",
        dir: "shapes",
        options: &["runtime_import=example.com/app/gen/greeter/v1"],
        error: None,
    },
    Case {
        name: "shapes-runtime-import-universe",
        dir: "shapes",
        options: &["runtime_import=example.com/runtime/string"],
        error: None,
    },
    Case {
        name: "shapes-file-suffix",
        dir: "shapes",
        options: &["file_suffix=_rpc.go"],
        error: None,
    },
    // Only .go files are formatted.
    Case {
        name: "shapes-file-suffix-txt",
        dir: "shapes",
        options: &["file_suffix=.trevrpc.txt"],
        error: None,
    },
    Case {
        name: "shapes-api-levels",
        dir: "shapes",
        options: &[
            "default_api_level=API_OPAQUE",
            "apilevelMgreeter/v1/types.proto=API_HYBRID",
        ],
        error: None,
    },
    // M parameters take precedence over go_package; the package name still comes from go_package.
    Case {
        name: "shapes-m-import-path",
        dir: "shapes",
        options: &["Mother/other.proto=example.com/elsewhere/other2"],
        error: None,
    },
    Case {
        name: "shapes-m-package-name",
        dir: "shapes",
        options: &["Mother/other.proto=example.com/elsewhere;renamed"],
        error: None,
    },
    Case {
        name: "options",
        dir: "options",
        options: &[],
        error: None,
    },
    // Editions 2023 and 2024: delimited fields, Go features, and option imports, whose files
    // protogen leaves out.
    Case {
        name: "editions",
        dir: "editions",
        options: &[],
        error: None,
    },
    Case {
        name: "editions-paths-import",
        dir: "editions",
        options: &["paths=import"],
        error: None,
    },
    // Non-ASCII file names and import paths, which take Go's Unicode classes and quoting.
    Case {
        name: "unicode",
        dir: "unicode",
        options: &[],
        error: None,
    },
    Case {
        name: "unicode-paths-import",
        dir: "unicode",
        options: &["paths=import"],
        error: None,
    },
    Case {
        name: "no-package-m",
        dir: "no_package",
        options: &[
            "Mbare.proto=example.com/bare;barepkg",
            "Mdep.proto=example.com/dep",
            "Mroot.proto=example.com/root",
        ],
        error: None,
    },
    Case {
        name: "no-package-m-paths-import",
        dir: "no_package",
        options: &[
            "Mbare.proto=example.com/bare",
            "Mdep.proto=example.com/dep",
            "Mroot.proto=example.com/x/root-pkg.v2",
            "paths=import",
        ],
        error: None,
    },
    Case {
        name: "error-no-import-path",
        dir: "no_package",
        options: &[],
        error: Some("unable to determine Go import path for \"dep.proto\""),
    },
    Case {
        name: "error-m-invalid-import-path",
        dir: "no_package",
        options: &[
            "Mbare.proto=example.com/bare",
            "Mdep.proto=nodots",
            "Mroot.proto=example.com/root",
        ],
        error: Some("invalid Go import path \"nodots\" for \"dep.proto\""),
    },
    Case {
        name: "error-import-path-option",
        dir: "shapes",
        options: &["import_path=example.com/x"],
        error: Some("unknown trevrpc-go option \"import_path\""),
    },
    Case {
        name: "error-unknown-option",
        dir: "shapes",
        options: &["unknown"],
        error: Some("unknown trevrpc-go option \"unknown\""),
    },
    Case {
        name: "error-runtime-import",
        dir: "shapes",
        options: &["runtime_import=nodots"],
        error: Some("invalid runtime_import"),
    },
    Case {
        name: "error-file-suffix",
        dir: "shapes",
        options: &["file_suffix="],
        error: Some("file_suffix must not be empty"),
    },
    Case {
        name: "error-service-prefix",
        dir: "shapes",
        options: &["service_prefix=1x"],
        error: Some("invalid service_prefix \"1x\""),
    },
    Case {
        name: "error-paths",
        dir: "shapes",
        options: &["paths=bogus"],
        error: Some("unknown path type \"bogus\""),
    },
    Case {
        name: "error-paths-empty",
        dir: "shapes",
        options: &["paths"],
        error: Some("unknown path type \"\""),
    },
    Case {
        name: "error-annotate-code",
        dir: "shapes",
        options: &["annotate_code=maybe"],
        error: Some("bad value for parameter \"annotate_code\""),
    },
    Case {
        name: "error-default-api-level",
        dir: "shapes",
        options: &["default_api_level=API_NONE"],
        error: Some("unknown API level \"API_NONE\" for parameter \"default_api_level\""),
    },
    Case {
        name: "error-apilevel-m",
        dir: "shapes",
        options: &["apilevelMgreeter/v1/types.proto=API_NONE"],
        error: Some(
            "unknown API level \"API_NONE\" for parameter \"apilevelMgreeter/v1/types.proto\"",
        ),
    },
    Case {
        name: "error-module-source-relative",
        dir: "shapes",
        options: &["module=example.com/app,paths=source_relative"],
        error: Some("cannot use module= with paths=source_relative"),
    },
    Case {
        name: "error-module-prefix",
        dir: "shapes",
        options: &["module=wrong.example"],
        error: Some(
            "example.com/app/gen/greeter/v1/greeter.trevrpc.go: generated file does not match prefix \"wrong.example\"",
        ),
    },
    Case {
        name: "error-unicode-service-prefix",
        dir: "unicode",
        options: &["service_prefix=x²"],
        error: Some("invalid service_prefix \"x²\""),
    },
    Case {
        name: "error-unicode-runtime-import",
        dir: "unicode",
        options: &["runtime_import=a\u{ad}b"],
        error: Some("invalid runtime_import"),
    },
    Case {
        name: "error-compression",
        dir: "errors/compression",
        options: &[],
        error: Some("COMPRESSION_STREAM requires a streaming method"),
    },
    Case {
        name: "error-request-delivery",
        dir: "errors/request_delivery",
        options: &[],
        error: Some("request_delivery requires a client-streaming"),
    },
    Case {
        name: "error-response-delivery",
        dir: "errors/response_delivery",
        options: &[],
        error: Some("response_delivery requires a server-streaming"),
    },
    Case {
        name: "error-urgency",
        dir: "errors/urgency",
        options: &[],
        error: Some("priority urgency 8 is above 7"),
    },
    Case {
        name: "error-method-names",
        dir: "errors/method_names",
        options: &[],
        error: Some("both require generated Go method GetThing"),
    },
    Case {
        name: "error-declarations",
        dir: "errors/declarations",
        options: &[],
        error: Some("both require generated declaration"),
    },
    Case {
        name: "error-go-package-import-path",
        dir: "errors/import_path",
        options: &[],
        error: Some("invalid Go import path \"nodots\" for \"a.proto\""),
    },
];

#[test]
fn the_go_generator_writes_the_expected_files_and_errors() {
    GO.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_GO_PLUGIN, the protoc-gen-trevrpc-go to compare with"]
fn protoc_gen_trevrpc_go_matches_the_built_in_generator() {
    GO.check_plugin("TREVRPC_GO_PLUGIN");
}
