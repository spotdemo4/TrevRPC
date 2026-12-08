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

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![expect(clippy::unwrap_used, reason = "tests")]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// A run of the generator.
struct Case {
    /// The name of its expected output in `tests/go/expected`: a directory of the files it
    /// generates, or `<name>.stderr`, the error it prints.
    name: &'static str,
    /// The directory of `tests/go` it generates.
    dir: &'static str,
    /// The generator's options.
    options: &'static [&'static str],
    /// `None` when it generates files, or a part of the generator's error when it fails, so that a
    /// case can't pass by failing elsewhere.
    error: Option<&'static str>,
}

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
fn generate(case: &Case, out: &Path, plugin: Option<&Path>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_trevrpc"));
    command
        .current_dir(corpus().join(case.dir))
        .arg("generate")
        .arg("--plugin")
        .arg(format!("trevrpc-go={}", out.display()));
    for option in case.options {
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

/// Checks that `output` succeeded or failed as `case` says it does.
fn check_outcome(case: &Case, output: &Output) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    match case.error {
        None => assert!(output.status.success(), "{}: failed: {stderr}", case.name),
        Some(error) => assert!(
            !output.status.success()
                && stderr.contains("trevrpc: trevrpc-go: ")
                && stderr.contains(error),
            "{}: expected the error {error:?}, got: {stderr}",
            case.name
        ),
    }
}

#[test]
fn the_go_generator_writes_the_expected_files_and_errors() {
    let bless = std::env::var_os("TREVRPC_BLESS").is_some();
    let expected = corpus().join("expected");
    if bless {
        let _ = fs::remove_dir_all(&expected);
    }
    let mut names = std::collections::HashSet::new();
    for case in CASES {
        assert!(
            names.insert(case.name),
            "{}: two cases share the name",
            case.name
        );
        let temp = tempfile::tempdir().unwrap();
        let out = temp.path().join("out");
        let output = generate(case, &out, None);
        check_outcome(case, &output);
        let files = read_tree(&out);
        assert_eq!(
            files.is_empty(),
            case.error.is_some(),
            "{}: generated files",
            case.name
        );
        let stderr_path = expected.join(format!("{}.stderr", case.name));
        let files_path = expected.join(case.name);
        if bless {
            if case.error.is_some() {
                fs::create_dir_all(&expected).unwrap();
                fs::write(&stderr_path, &output.stderr).unwrap();
            }
            for (name, content) in &files {
                let path = files_path.join(name);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, content).unwrap();
            }
            continue;
        }
        if case.error.is_some() {
            assert_eq!(
                String::from_utf8_lossy(&output.stderr),
                fs::read_to_string(&stderr_path).unwrap_or_default(),
                "{}: stderr differs from {}",
                case.name,
                stderr_path.display()
            );
        }
        let want = read_tree(&files_path);
        assert_eq!(
            files.keys().collect::<Vec<_>>(),
            want.keys().collect::<Vec<_>>(),
            "{}: files differ from {}",
            case.name,
            files_path.display()
        );
        for (name, content) in &files {
            assert_eq!(
                String::from_utf8_lossy(content),
                String::from_utf8_lossy(&want[name]),
                "{}: {name} differs from {}",
                case.name,
                files_path.display()
            );
        }
    }
    // No expected output belongs to no case.
    for entry in fs::read_dir(&expected).unwrap() {
        let file_name = entry.unwrap().file_name();
        let file_name = file_name.to_string_lossy();
        let name = file_name.strip_suffix(".stderr").unwrap_or(&file_name);
        assert!(
            names.contains(name),
            "{} belongs to no case",
            expected.join(&*file_name).display()
        );
    }
}

#[test]
#[ignore = "needs TREVRPC_GO_PLUGIN, the protoc-gen-trevrpc-go to compare with"]
fn protoc_gen_trevrpc_go_matches_the_built_in_generator() {
    let plugin = PathBuf::from(
        std::env::var_os("TREVRPC_GO_PLUGIN")
            .expect("TREVRPC_GO_PLUGIN names protoc-gen-trevrpc-go"),
    );
    for case in CASES {
        let temp = tempfile::tempdir().unwrap();
        let (built_in_out, plugin_out) = (temp.path().join("built-in"), temp.path().join("plugin"));
        let built_in = generate(case, &built_in_out, None);
        let wrapped = generate(case, &plugin_out, Some(&plugin));
        check_outcome(case, &wrapped);
        assert_eq!(
            String::from_utf8_lossy(&built_in.stderr),
            String::from_utf8_lossy(&wrapped.stderr),
            "{}: stderr",
            case.name
        );
        assert_eq!(
            built_in.status.success(),
            wrapped.status.success(),
            "{}: status",
            case.name
        );
        assert_eq!(
            read_tree(&built_in_out),
            read_tree(&plugin_out),
            "{}: files",
            case.name
        );
    }
}
