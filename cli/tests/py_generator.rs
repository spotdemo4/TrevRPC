//! The built-in Python client generator on every proto of `tests/py`, with each set of options.
//!
//! Its output is checked against the files of `tests/py/expected`, which come from
//! `protoc-gen-trevrpc-py`, the Python plugin it was ported from: a change to the output must
//! change them too. `TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test py_generator` writes them
//! again.
//!
//! The plugin is checked against the built-in generator: the same files and errors, but for the
//! traceback before the plugin's error, which the built-in generator doesn't have.
//! `TREVRPC_PY_PLUGIN` names its executable; the Nix checks build it from `trevrpc-py`, and
//! locally:
//!
//! ```sh
//! TREVRPC_PY_PLUGIN=$(nix build --no-link --print-out-paths .#trevrpc-py.protocGen)/bin/protoc-gen-trevrpc-py \
//!   cargo test -p trevrpc-cli --test py_generator -- --ignored
//! ```

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Failure, Generator};

const PY: Generator = Generator {
    name: "trevrpc-py",
    corpus: "py",
    failure: Failure::Traceback,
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
        name: "shapes-no-fmt-off",
        dir: "shapes",
        options: &["no_fmt_off"],
        error: None,
    },
    Case {
        name: "shapes-no-fmt-off-true",
        dir: "shapes",
        options: &[" no_fmt_off =TRUE"],
        error: None,
    },
    Case {
        name: "shapes-no-fmt-off-false",
        dir: "shapes",
        options: &["no_fmt_off=false"],
        error: None,
    },
    Case {
        name: "shapes-escape-module-with-hash",
        dir: "shapes",
        options: &["escape_module_with_hash=true"],
        error: None,
    },
    Case {
        name: "shapes-map-imports",
        dir: "shapes",
        options: &[
            "map_imports=shared/**:vendor.pkg",
            "map_imports=greeter/v1/types.proto:.",
        ],
        error: None,
    },
    // The first matching glob wins; well-known types come from protobuf.wkt whatever the globs say.
    Case {
        name: "shapes-map-imports-order",
        dir: "shapes",
        options: &[
            "map_imports=shared/a/:first",
            "map_imports=shared/*/shared.proto:second",
            "map_imports=google/**:wkt",
        ],
        error: None,
    },
    // An empty target imports the module from its own path, absolutely.
    Case {
        name: "shapes-map-imports-empty-target",
        dir: "shapes",
        options: &["map_imports=**:"],
        error: None,
    },
    // A package named like a module of the standard library is imported with it, as ruff groups
    // imports.
    Case {
        name: "shapes-map-imports-stdlib",
        dir: "shapes",
        options: &["map_imports=shared/b/*.proto:json"],
        error: None,
    },
    Case {
        name: "shapes-all-options",
        dir: "shapes",
        options: &[
            "no_fmt_off=True",
            "escape_module_with_hash",
            "map_imports=**/shared.proto:vendor",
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
        name: "paths",
        dir: "paths",
        options: &[],
        error: None,
    },
    Case {
        name: "paths-escape-module-with-hash",
        dir: "paths",
        options: &["escape_module_with_hash"],
        error: None,
    },
    Case {
        name: "paths-map-imports",
        dir: "paths",
        options: &[
            "map_imports=x_pb/**:mapped",
            "map_imports=1st/types.proto:other.pkg.",
        ],
        error: None,
    },
    Case {
        name: "editions",
        dir: "editions",
        options: &[],
        error: None,
    },
    Case {
        name: "error-request-delivery",
        dir: "errors/request_delivery",
        options: &[],
        error: Some(
            "ValueError: errors.Bad.Unary: request_delivery requires a client-streaming or \
             bidirectional method",
        ),
    },
    Case {
        name: "error-response-delivery",
        dir: "errors/response_delivery",
        options: &[],
        error: Some(
            "ValueError: errors.Bad.ClientStream: response_delivery requires a server-streaming \
             or bidirectional method",
        ),
    },
    Case {
        name: "error-urgency",
        dir: "errors/urgency",
        options: &[],
        error: Some("ValueError: errors.Bad.Urgent: priority urgency 8 is above 7"),
    },
    Case {
        name: "error-order",
        dir: "errors/order",
        options: &[],
        error: Some("ValueError: errors.a.First.Urgent: priority urgency 100 is above 7"),
    },
    Case {
        name: "error-validate-first",
        dir: "errors/validate_first",
        options: &[],
        error: Some("ValueError: errors.Second.Unary: request_delivery requires"),
    },
    Case {
        name: "error-unknown-option",
        dir: "shapes",
        options: &["unknown"],
        error: Some("ValueError: plugin does not accept options but got parameter: 'unknown'"),
    },
    // The unknown options as the plugin repeats them: keys stripped, in order, with Python's
    // quoting. (The code generator drops empty options before any generator sees them.)
    Case {
        name: "error-unknown-options-repr",
        dir: "shapes",
        options: &[" it's = x ", "no_fmt_off,,tab=\t\u{e9}\u{200b}"],
        error: Some(
            "ValueError: plugin does not accept options but got parameter: \"it's= x ,tab=\\t\
             \u{e9}\\u200b\"",
        ),
    },
    Case {
        name: "error-bool",
        dir: "shapes",
        options: &["unknown", "no_fmt_off=yes"],
        error: Some(
            "ValueError: option 'no_fmt_off': cannot parse 'yes' as bool; use 'true' or 'false'",
        ),
    },
    // The options are parsed in their order in the framework's dataclass.
    Case {
        name: "error-bool-repeated",
        dir: "shapes",
        options: &[
            "map_imports",
            "escape_module_with_hash",
            "escape_module_with_hash=false",
        ],
        error: Some(
            "ValueError: option 'escape_module_with_hash' specified 2 times but expects a single \
             value",
        ),
    },
    Case {
        name: "error-map-imports-bare",
        dir: "shapes",
        options: &["map_imports"],
        error: Some(
            "ValueError: option 'map_imports' requires a value in the form \
             'map_imports=key:value'",
        ),
    },
    Case {
        name: "error-map-imports-colon",
        dir: "shapes",
        options: &["map_imports=shared"],
        error: Some(
            "ValueError: option 'map_imports' value 'shared' must contain ':' to separate key \
             and value",
        ),
    },
    Case {
        name: "error-map-imports-duplicate",
        dir: "shapes",
        options: &["map_imports=a:x", "map_imports=a:y"],
        error: Some("ValueError: option 'map_imports' has duplicate key 'a'"),
    },
    // Checked after the unknown options.
    Case {
        name: "error-map-imports-empty-pattern",
        dir: "shapes",
        options: &["map_imports=:x"],
        error: Some("ValueError: option 'map_imports': pattern must not be empty"),
    },
    Case {
        name: "error-map-imports-unknown-first",
        dir: "shapes",
        options: &["map_imports=:x", "other"],
        error: Some("ValueError: plugin does not accept options but got parameter: 'other'"),
    },
    Case {
        name: "error-map-imports-target",
        dir: "shapes",
        options: &["map_imports=a:x.1y"],
        error: Some(
            "ValueError: option 'map_imports': target 'x.1y' must be a Python package path",
        ),
    },
    Case {
        name: "error-map-imports-target-dots",
        dir: "shapes",
        options: &["map_imports=a:x.."],
        error: Some("ValueError: option 'map_imports': target 'x..' must be a Python package path"),
    },
];

#[test]
fn generates_the_expected_files() {
    PY.check_expected();
}

#[test]
#[ignore = "needs the Python plugin: TREVRPC_PY_PLUGIN names it"]
fn the_python_plugin_generates_the_same_files() {
    PY.check_plugin("TREVRPC_PY_PLUGIN");
}
