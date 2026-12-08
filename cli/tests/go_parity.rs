//! The built-in Go service generator against `protoc-gen-trevrpc-go`, the plugin it was ported
//! from: on every proto of `tests/go`, with each set of options, both write the same files, byte
//! for byte, or fail with the same error.
//!
//! `TREVRPC_GO_PLUGIN` names the plugin's executable; the Nix checks build it from `trevrpc-go`.
//! Locally:
//!
//! ```sh
//! (cd trevrpc-go && go build -o /tmp/ ./cmd/protoc-gen-trevrpc-go)
//! TREVRPC_GO_PLUGIN=/tmp/protoc-gen-trevrpc-go cargo test -p trevrpc-cli --test go_parity -- --ignored
//! ```

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![expect(clippy::unwrap_used, reason = "tests")]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// Each directory of `tests/go`, the options it runs with, and `None` when it generates files, or
/// a part of the generator's error when it fails, so that a case can't pass by failing elsewhere.
type Case = (&'static str, &'static [&'static str], Option<&'static str>);

const CASES: &[Case] = &[
    ("shapes", &[], None),
    ("shapes", &["paths=import"], None),
    ("shapes", &["module=example.com/app"], None),
    ("shapes", &["paths=source_relative,annotate_code"], None),
    (
        "shapes",
        &["module=example.com/app,annotate_code=true"],
        None,
    ),
    ("shapes", &["annotate_code=false"], None),
    ("shapes", &["service_prefix=Api"], None),
    ("shapes", &["service_prefix=_"], None),
    (
        "shapes",
        &["runtime_import=example.com/app/gen/greeter/v1"],
        None,
    ),
    (
        "shapes",
        &["runtime_import=example.com/runtime/string"],
        None,
    ),
    ("shapes", &["file_suffix=_rpc.go"], None),
    // Only .go files are formatted.
    ("shapes", &["file_suffix=.trevrpc.txt"], None),
    (
        "shapes",
        &[
            "default_api_level=API_OPAQUE",
            "apilevelMgreeter/v1/types.proto=API_HYBRID",
        ],
        None,
    ),
    // M parameters take precedence over go_package; the package name still comes from go_package.
    (
        "shapes",
        &["Mother/other.proto=example.com/elsewhere/other2"],
        None,
    ),
    (
        "shapes",
        &["Mother/other.proto=example.com/elsewhere;renamed"],
        None,
    ),
    ("options", &[], None),
    // Editions 2023 and 2024: delimited fields, Go features, and option imports, whose files
    // protogen leaves out.
    ("editions", &[], None),
    ("editions", &["paths=import"], None),
    // Non-ASCII file names and import paths, which take Go's Unicode classes and quoting.
    ("unicode", &[], None),
    ("unicode", &["paths=import"], None),
    (
        "no_package",
        &[
            "Mbare.proto=example.com/bare;barepkg",
            "Mdep.proto=example.com/dep",
            "Mroot.proto=example.com/root",
        ],
        None,
    ),
    (
        "no_package",
        &[
            "Mbare.proto=example.com/bare",
            "Mdep.proto=example.com/dep",
            "Mroot.proto=example.com/x/root-pkg.v2",
            "paths=import",
        ],
        None,
    ),
    (
        "no_package",
        &[],
        Some("unable to determine Go import path for \"dep.proto\""),
    ),
    (
        "no_package",
        &[
            "Mbare.proto=example.com/bare",
            "Mdep.proto=nodots",
            "Mroot.proto=example.com/root",
        ],
        Some("invalid Go import path \"nodots\" for \"dep.proto\""),
    ),
    (
        "shapes",
        &["import_path=example.com/x"],
        Some("unknown trevrpc-go option \"import_path\""),
    ),
    (
        "shapes",
        &["unknown"],
        Some("unknown trevrpc-go option \"unknown\""),
    ),
    (
        "shapes",
        &["runtime_import=nodots"],
        Some("invalid runtime_import"),
    ),
    (
        "shapes",
        &["file_suffix="],
        Some("file_suffix must not be empty"),
    ),
    (
        "shapes",
        &["service_prefix=1x"],
        Some("invalid service_prefix \"1x\""),
    ),
    (
        "shapes",
        &["paths=bogus"],
        Some("unknown path type \"bogus\""),
    ),
    ("shapes", &["paths"], Some("unknown path type \"\"")),
    (
        "shapes",
        &["annotate_code=maybe"],
        Some("bad value for parameter \"annotate_code\""),
    ),
    (
        "shapes",
        &["default_api_level=API_NONE"],
        Some("unknown API level \"API_NONE\" for parameter \"default_api_level\""),
    ),
    (
        "shapes",
        &["apilevelMgreeter/v1/types.proto=API_NONE"],
        Some("unknown API level \"API_NONE\" for parameter \"apilevelMgreeter/v1/types.proto\""),
    ),
    (
        "shapes",
        &["module=example.com/app,paths=source_relative"],
        Some("cannot use module= with paths=source_relative"),
    ),
    (
        "shapes",
        &["module=wrong.example"],
        Some(
            "example.com/app/gen/greeter/v1/greeter.trevrpc.go: generated file does not match prefix \"wrong.example\"",
        ),
    ),
    (
        "unicode",
        &["service_prefix=x²"],
        Some("invalid service_prefix \"x²\""),
    ),
    (
        "unicode",
        &["runtime_import=a\u{ad}b"],
        Some("invalid runtime_import"),
    ),
    (
        "errors/compression",
        &[],
        Some("COMPRESSION_STREAM requires a streaming method"),
    ),
    (
        "errors/request_delivery",
        &[],
        Some("request_delivery requires a client-streaming"),
    ),
    (
        "errors/response_delivery",
        &[],
        Some("response_delivery requires a server-streaming"),
    ),
    ("errors/urgency", &[], Some("priority urgency 8 is above 7")),
    (
        "errors/method_names",
        &[],
        Some("both require generated Go method GetThing"),
    ),
    (
        "errors/declarations",
        &[],
        Some("both require generated declaration"),
    ),
    (
        "errors/import_path",
        &[],
        Some("invalid Go import path \"nodots\" for \"a.proto\""),
    ),
];

fn corpus() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/go")
}

/// The files under `dir`, by path relative to it.
fn read_tree(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, files: &mut BTreeMap<String, Vec<u8>>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(root, &path, files);
            } else {
                let name = path.strip_prefix(root).unwrap().display().to_string();
                files.insert(name, fs::read(&path).unwrap());
            }
        }
    }
    let mut files = BTreeMap::new();
    walk(dir, dir, &mut files);
    files
}

/// Generates the case into `out`, with the built-in generator, or with `plugin` in its place.
fn generate(case: &str, options: &[&str], out: &Path, plugin: Option<&Path>) -> Output {
    let dir = corpus().join(case);
    let mut command = Command::new(env!("CARGO_BIN_EXE_trevrpc"));
    command
        .current_dir(&dir)
        .arg("generate")
        .arg("--plugin")
        .arg(format!("trevrpc-go={}", out.display()));
    for option in options {
        command
            .arg("--plugin-opt")
            .arg(format!("trevrpc-go:{option}"));
    }
    if let Some(plugin) = plugin {
        command
            .arg("--plugin-path")
            .arg(format!("trevrpc-go={}", plugin.display()));
    }
    command.arg(".").output().unwrap()
}

#[test]
#[ignore = "needs TREVRPC_GO_PLUGIN, the protoc-gen-trevrpc-go to compare with"]
fn the_built_in_go_generator_matches_protoc_gen_trevrpc_go() {
    let plugin = PathBuf::from(
        std::env::var_os("TREVRPC_GO_PLUGIN")
            .expect("TREVRPC_GO_PLUGIN names protoc-gen-trevrpc-go"),
    );
    for (index, (case, options, error)) in CASES.iter().enumerate() {
        let temp = tempfile::tempdir().unwrap();
        let (built_in_out, plugin_out) = (temp.path().join("built-in"), temp.path().join("plugin"));
        let built_in = generate(case, options, &built_in_out, None);
        let reference = generate(case, options, &plugin_out, Some(&plugin));
        let label = format!("case {index}: {case} {options:?}");
        let stderr = String::from_utf8_lossy(&reference.stderr);
        match error {
            None => assert!(reference.status.success(), "{label}: failed: {stderr}"),
            Some(error) => assert!(
                !reference.status.success()
                    && stderr.contains("trevrpc: trevrpc-go: ")
                    && stderr.contains(error),
                "{label}: expected the error {error:?}, got: {stderr}"
            ),
        }
        assert_eq!(
            String::from_utf8_lossy(&built_in.stderr),
            stderr,
            "{label}: stderr"
        );
        assert_eq!(
            built_in.status.success(),
            reference.status.success(),
            "{label}: status"
        );
        let (built_in_files, plugin_files) = (read_tree(&built_in_out), read_tree(&plugin_out));
        assert_eq!(
            built_in_files.keys().collect::<Vec<_>>(),
            plugin_files.keys().collect::<Vec<_>>(),
            "{label}: files"
        );
        assert_eq!(
            plugin_files.is_empty(),
            error.is_some(),
            "{label}: generated files"
        );
        for (name, content) in &built_in_files {
            assert_eq!(
                String::from_utf8_lossy(content),
                String::from_utf8_lossy(&plugin_files[name]),
                "{label}: {name}"
            );
        }
    }
}
