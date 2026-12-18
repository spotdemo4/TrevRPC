//! `protoc-gen-trevrpc-py`, as `trevrpc` runs it, on every proto of `tests/py` with each set of
//! options, against the files and errors of `tests/py/expected`: a change to the plugin's output
//! must change them too.
//!
//! `TREVRPC_PY_PLUGIN` names the plugin's executable; the Nix checks build it from `trevrpc-py`,
//! and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-py.protocGen)/bin/protoc-gen-trevrpc-py
//! TREVRPC_PY_PLUGIN=$plugin cargo test -p trevrpc-cli --test py_generator -- --ignored
//! ```
//!
//! `TREVRPC_BLESS=1` with those writes the expected files again.

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Generator};

const PY: Generator = Generator {
    name: "trevrpc-py",
    corpus: "py",
    variable: "TREVRPC_PY_PLUGIN",
    cases: CASES,
};

const CASES: &[Case] = &[
    Case::ok("shapes", "shapes", &[]),
    Case::ok("shapes-no-fmt-off", "shapes", &["no_fmt_off"]),
    Case::ok("shapes-no-fmt-off-true", "shapes", &[" no_fmt_off =TRUE"]),
    Case::ok("shapes-no-fmt-off-false", "shapes", &["no_fmt_off=false"]),
    Case::ok(
        "shapes-escape-module-with-hash",
        "shapes",
        &["escape_module_with_hash=true"],
    ),
    Case::ok(
        "shapes-map-imports",
        "shapes",
        &[
            "map_imports=shared/**:vendor.pkg",
            "map_imports=greeter/v1/types.proto:.",
        ],
    ),
    // The first matching glob wins; well-known types come from protobuf.wkt whatever the globs say.
    Case::ok(
        "shapes-map-imports-order",
        "shapes",
        &[
            "map_imports=shared/a/:first",
            "map_imports=shared/*/shared.proto:second",
            "map_imports=google/**:wkt",
        ],
    ),
    // An empty target imports the module from its own path, absolutely.
    Case::ok(
        "shapes-map-imports-empty-target",
        "shapes",
        &["map_imports=**:"],
    ),
    // A package named like a module of the standard library is imported with it, as ruff groups
    // imports.
    Case::ok(
        "shapes-map-imports-stdlib",
        "shapes",
        &["map_imports=shared/b/*.proto:json"],
    ),
    Case::ok(
        "shapes-all-options",
        "shapes",
        &[
            "no_fmt_off=True",
            "escape_module_with_hash",
            "map_imports=**/shared.proto:vendor",
        ],
    ),
    Case::ok("options", "options", &[]),
    Case::ok("paths", "paths", &[]),
    Case::ok(
        "paths-escape-module-with-hash",
        "paths",
        &["escape_module_with_hash"],
    ),
    Case::ok(
        "paths-map-imports",
        "paths",
        &[
            "map_imports=x_pb/**:mapped",
            "map_imports=1st/types.proto:other.pkg.",
        ],
    ),
    Case::ok("editions", "editions", &[]),
    Case::ok("early-data", "early_data", &[]),
    Case::fails(
        "error-request-delivery",
        "errors/request_delivery",
        &[],
        "ValueError: errors.Bad.Unary: request_delivery requires a client-streaming or \
             bidirectional method",
    ),
    Case::fails(
        "error-response-delivery",
        "errors/response_delivery",
        &[],
        "ValueError: errors.Bad.ClientStream: response_delivery requires a server-streaming \
             or bidirectional method",
    ),
    Case::fails(
        "error-urgency",
        "errors/urgency",
        &[],
        "ValueError: errors.Bad.Urgent: priority urgency 8 is above 7",
    ),
    Case::fails(
        "error-early-data",
        "errors/early_data",
        &[],
        "ValueError: errors.Bad.Upload: early_data requires a unary or server-streaming method",
    ),
    Case::fails(
        "error-order",
        "errors/order",
        &[],
        "ValueError: errors.a.First.Urgent: priority urgency 100 is above 7",
    ),
    Case::fails(
        "error-validate-first",
        "errors/validate_first",
        &[],
        "ValueError: errors.Second.Unary: request_delivery requires",
    ),
    Case::fails(
        "error-unknown-option",
        "shapes",
        &["unknown"],
        "ValueError: plugin does not accept options but got parameter: 'unknown'",
    ),
    // The unknown options as the plugin repeats them: keys stripped, in order, with Python's
    // quoting. (The code generator drops empty options before any generator sees them.)
    Case::fails(
        "error-unknown-options-repr",
        "shapes",
        &[" it's = x ", "no_fmt_off,,tab=\t\u{e9}\u{200b}"],
        "ValueError: plugin does not accept options but got parameter: \"it's= x ,tab=\\t\
             \u{e9}\\u200b\"",
    ),
    Case::fails(
        "error-bool",
        "shapes",
        &["unknown", "no_fmt_off=yes"],
        "ValueError: option 'no_fmt_off': cannot parse 'yes' as bool; use 'true' or 'false'",
    ),
    // The options are parsed in their order in the framework's dataclass.
    Case::fails(
        "error-bool-repeated",
        "shapes",
        &[
            "map_imports",
            "escape_module_with_hash",
            "escape_module_with_hash=false",
        ],
        "ValueError: option 'escape_module_with_hash' specified 2 times but expects a single \
             value",
    ),
    Case::fails(
        "error-map-imports-bare",
        "shapes",
        &["map_imports"],
        "ValueError: option 'map_imports' requires a value in the form \
             'map_imports=key:value'",
    ),
    Case::fails(
        "error-map-imports-colon",
        "shapes",
        &["map_imports=shared"],
        "ValueError: option 'map_imports' value 'shared' must contain ':' to separate key \
             and value",
    ),
    Case::fails(
        "error-map-imports-duplicate",
        "shapes",
        &["map_imports=a:x", "map_imports=a:y"],
        "ValueError: option 'map_imports' has duplicate key 'a'",
    ),
    // Checked after the unknown options.
    Case::fails(
        "error-map-imports-empty-pattern",
        "shapes",
        &["map_imports=:x"],
        "ValueError: option 'map_imports': pattern must not be empty",
    ),
    Case::fails(
        "error-map-imports-unknown-first",
        "shapes",
        &["map_imports=:x", "other"],
        "ValueError: plugin does not accept options but got parameter: 'other'",
    ),
    Case::fails(
        "error-map-imports-target",
        "shapes",
        &["map_imports=a:x.1y"],
        "ValueError: option 'map_imports': target 'x.1y' must be a Python package path",
    ),
    Case::fails(
        "error-map-imports-target-dots",
        "shapes",
        &["map_imports=a:x.."],
        "ValueError: option 'map_imports': target 'x..' must be a Python package path",
    ),
];

#[test]
#[ignore = "needs TREVRPC_PY_PLUGIN, the protoc-gen-trevrpc-py to test"]
fn protoc_gen_trevrpc_py_writes_the_expected_files_and_errors() {
    PY.check_expected();
}
