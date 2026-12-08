//! The built-in JavaScript codec generator on every proto of `tests/js`, with each set of options.
//!
//! Its output is checked against the files of `tests/js/expected`, which come from
//! `protoc-gen-trevrpc-js`, the Node plugin it was ported from: a change to the output must change
//! them too. `TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test js_generator` writes them again.
//!
//! The plugin is checked against the built-in generator: the same files and errors.
//! `TREVRPC_JS_PLUGIN` names its executable; the Nix checks build it, and locally:
//!
//! ```sh
//! TREVRPC_JS_PLUGIN=$(nix build --no-link --print-out-paths .#trevrpc-js.protocGen)/bin/protoc-gen-trevrpc-js \
//!   cargo test -p trevrpc-cli --test js_generator -- --ignored
//! ```

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Failure, Generator};

const JS: Generator = Generator {
    name: "trevrpc-js",
    corpus: "js",
    failure: Failure::Exit,
    cases: CASES,
    language: None,
};

/// A case that generates `options`, a small corpus, with `options`.
const fn options(name: &'static str, options: &'static [&'static str]) -> Case {
    Case {
        name,
        dir: "options",
        options,
        error: None,
    }
}

/// A case that fails with `options`, with `error`.
const fn error(name: &'static str, options: &'static [&'static str], error: &'static str) -> Case {
    Case {
        name,
        dir: "options",
        options,
        error: Some(error),
    }
}

const CASES: &[Case] = &[
    // proto3: every field type and label, nested, imported and well-known messages, wrapper and
    // Struct fields, names that need escaping, and files of services or enums only.
    Case {
        name: "shapes",
        dir: "shapes",
        options: &[],
        error: None,
    },
    Case {
        name: "shapes-target-ts",
        dir: "shapes",
        options: &["target=ts"],
        error: None,
    },
    // Each option, on a corpus of a few messages.
    options("options", &[]),
    options("options-target-js", &["target=js"]),
    options("options-target-dts", &["target=dts"]),
    options("options-target-all", &["target=dts+ts+js+ts"]),
    options(
        "options-import-extension-js",
        &["target=ts", "import_extension=js"],
    ),
    options("options-import-extension-ts", &["import_extension=.ts"]),
    options("options-import-extension-none", &["import_extension=none"]),
    options("options-import-extension-empty", &["import_extension="]),
    options("options-commonjs", &["js_import_style=legacy_commonjs"]),
    // Only JavaScript takes CommonJS.
    options(
        "options-commonjs-ts",
        &["js_import_style=legacy_commonjs", "target=ts+dts"],
    ),
    options("options-module", &["js_import_style=module"]),
    options("options-ts-nocheck", &["target=ts", "ts_nocheck=true"]),
    options("options-elide-plugin-version", &["elide_plugin_version=1"]),
    options(
        "options-flags-false",
        &[
            "ts_nocheck=false",
            "elide_plugin_version=0",
            "bootstrap_wkt=false",
            "keep_empty_files=0",
        ],
    ),
    options("options-keep-empty-files", &["keep_empty_files=true"]),
    // rewrite_imports is left out of the preamble.
    options(
        "options-rewrite-imports",
        &[
            "target=ts",
            "rewrite_imports=./**/*_pb.js:@acme/gen/",
            "rewrite_imports=@trevrpc/trevrpc-js/codec:@acme/codec",
            "import_extension=js",
        ],
    ),
    // The well-known types come from the output, not from protobuf-es.
    options("options-bootstrap-wkt", &["bootstrap_wkt=true"]),
    options("options-map-imports", &["map_imports=lib/**:@acme/lib/"]),
    options(
        "options-map-imports-wkt",
        &["map_imports=google/protobuf/*.proto:@acme/wkt"],
    ),
    // proto2 and editions files, whose messages protobuf-es reads and writes.
    Case {
        name: "legacy",
        dir: "legacy",
        options: &[],
        error: None,
    },
    Case {
        name: "legacy-target-ts",
        dir: "legacy",
        options: &["target=ts"],
        error: None,
    },
    // Messages of imported files that aren't generated.
    Case {
        name: "imports",
        dir: "imports/app",
        options: &[],
        error: None,
    },
    Case {
        name: "imports-map-imports",
        dir: "imports/app",
        options: &["map_imports=vendor/:@acme/vendor", "target=ts"],
        error: None,
    },
    error(
        "error-target",
        &["target=jsx"],
        "invalid option \"target=jsx\"",
    ),
    error(
        "error-target-empty",
        &["target="],
        "invalid option \"target=\"",
    ),
    error(
        "error-target-part",
        &["target=js+tsx"],
        "invalid option \"target=js+tsx\"",
    ),
    error(
        "error-ts-nocheck",
        &["ts_nocheck=maybe"],
        "invalid option \"ts_nocheck=maybe\"",
    ),
    error(
        "error-ts-nocheck-bare",
        &["ts_nocheck"],
        "invalid option \"ts_nocheck\"",
    ),
    error(
        "error-elide-plugin-version",
        &["elide_plugin_version=yes"],
        "invalid option \"elide_plugin_version=yes\"",
    ),
    error(
        "error-bootstrap-wkt",
        &["bootstrap_wkt=2"],
        "invalid option \"bootstrap_wkt=2\"",
    ),
    error(
        "error-keep-empty-files",
        &["keep_empty_files="],
        "invalid option \"keep_empty_files=\"",
    ),
    error(
        "error-import-extension",
        &["import_extension=mjs"],
        "invalid option \"import_extension=mjs\"",
    ),
    error(
        "error-js-import-style",
        &["js_import_style=commonjs"],
        "invalid option \"js_import_style=commonjs\"",
    ),
    error(
        "error-rewrite-imports",
        &["rewrite_imports=nocolon"],
        "invalid option \"rewrite_imports=nocolon\": must be in the form of <pattern>:<target>",
    ),
    error(
        "error-map-imports-pattern",
        &["map_imports=:x"],
        "invalid option \"map_imports=:x\": must be in the form of <pattern>:<target>",
    ),
    error(
        "error-map-imports-target",
        &["map_imports=x:"],
        "invalid option \"map_imports=x:\": must be in the form of <pattern>:<target>",
    ),
    // protoc-gen-es's own options, which the plugin doesn't take.
    error(
        "error-json-types",
        &["json_types=true"],
        "invalid option \"json_types=true\"",
    ),
    error(
        "error-unknown-option",
        &["codecs"],
        "invalid option \"codecs\"",
    ),
    // The first bad option is the one reported.
    error(
        "error-first-option",
        &["target=ts", "bogus=1", "target=x"],
        "invalid option \"bogus=1\"",
    ),
];

#[test]
fn the_js_generator_writes_the_expected_files_and_errors() {
    JS.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_JS_PLUGIN, the protoc-gen-trevrpc-js to compare with"]
fn protoc_gen_trevrpc_js_matches_the_built_in_generator() {
    JS.check_plugin("TREVRPC_JS_PLUGIN");
}
