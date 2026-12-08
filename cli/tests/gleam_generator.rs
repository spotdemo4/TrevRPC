//! The built-in Gleam generator on every proto of `tests/gleam`.
//!
//! Its output is checked against the files of `tests/gleam/expected`, which come from
//! `protoc-gen-trevrpc-gleam`, the plugin it was ported from, but for gpb's modules, which the
//! generator leaves to the plugin: a change to the output must change them too.
//! `TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test gleam_generator` writes them again.
//!
//! The plugin is checked through `--gleam`, as the language runs: the built-in generator with the
//! plugin beside it as `trevrpc-gleam-messages`, which writes gpb's modules alone, against the
//! whole plugin in the built-in generator's place. `TREVRPC_GLEAM_PLUGIN` names its executable;
//! the Nix checks build it from `trevrpc-erlang`, and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-erlang)/bin/protoc-gen-trevrpc-gleam
//! TREVRPC_GLEAM_PLUGIN=$plugin cargo test -p trevrpc-cli --test gleam_generator -- --ignored
//! ```

#![expect(clippy::unwrap_used, reason = "tests")]

#[path = "support/generators.rs"]
mod generators;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use generators::{Case, Failure, Generator, Language, Through};

const GLEAM: Generator = Generator {
    name: "trevrpc-gleam",
    corpus: "gleam",
    failure: Failure::Response,
    cases: CASES,
    language: Some(Language {
        flag: "gleam",
        half: "trevrpc-gleam-messages",
        cases: LANGUAGE_CASES,
    }),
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
    // Every (trevrpc.method) option.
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
        error: Some("protoc-gen-trevrpc-gleam takes no parameters but messages_only, got \"x=y\""),
    },
    Case {
        name: "error-parameter-messages-only",
        dir: "services",
        options: &["messages_only=true"],
        error: Some(
            "protoc-gen-trevrpc-gleam takes no parameters but messages_only, got \
             \"messages_only=true\"",
        ),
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

/// The cases checked against the plugin alone: those whose files only the plugin's half writes,
/// which the built-in generator alone doesn't tell apart.
const LANGUAGE_CASES: &[Case] = &[
    // gpb's modules alone: the built-in generator writes nothing.
    Case {
        name: "messages-only",
        dir: "services",
        options: &["messages_only"],
        error: None,
    },
];

/// How `--gleam` is checked against the whole plugin.
const THROUGH: Through<'static> = Through {
    // `--gleam` generates every import too, which fails though the corpus's own files don't: with
    // `trevrpc/options.proto`, `google/protobuf/descriptor.proto`'s `MethodOptions` has its
    // `trevrpc.method` field, so gpb's module of descriptor.proto holds both `MethodOptions`,
    // which Gleam names alike.
    failures: &[(
        "options",
        "google/protobuf/descriptor.proto: two messages this file uses would both be Gleam's \
         method_options, which a gpb module cannot tell apart",
    )],
    normalize: unordered_gpb_modules,
};

/// A file's content, with the lines of gpb's modules sorted: the plugin doesn't write their
/// introspection functions' clauses in the same order from one run to the next. gpb lists them
/// from maps keyed by the records' atoms, which Erlang/OTP orders by when each atom was made, and
/// the plugin names records after Gleam's constructors, short atoms such as `choice` that the VM
/// may have made already, at a moment that varies.
fn unordered_gpb_modules(name: &str, content: &[u8]) -> String {
    let content = String::from_utf8_lossy(content);
    if !name.ends_with("_pb.erl") {
        return content.into_owned();
    }
    let mut lines: Vec<&str> = content.lines().collect();
    lines.sort_unstable();
    lines.join("\n")
}

#[test]
fn the_gleam_generator_writes_the_expected_files_and_errors() {
    GLEAM.check_expected();
}

#[test]
#[ignore = "needs TREVRPC_GLEAM_PLUGIN, the protoc-gen-trevrpc-gleam to compare with"]
fn protoc_gen_trevrpc_gleam_matches_the_built_in_generator_and_its_messages() {
    GLEAM.check_plugin_through("TREVRPC_GLEAM_PLUGIN", &THROUGH);
}

/// Generates `tests/gleam/<dir>` with `args` for the output directory `out`, without
/// protoc-gen-trevrpc-gleam on `PATH`.
fn generate(dir: &str, args: impl FnOnce(&Path) -> Vec<String>) -> Output {
    let temp = tempfile::tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_trevrpc"));
    command.current_dir(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/gleam")
            .join(dir),
    );
    if let Some(path) = std::env::var_os("PATH") {
        let path: Vec<PathBuf> = std::env::split_paths(&path)
            .filter(|dir| !dir.join("protoc-gen-trevrpc-gleam").exists())
            .collect();
        command.env("PATH", std::env::join_paths(path).unwrap());
    }
    command
        .arg("generate")
        .args(args(&temp.path().join("out")))
        .arg(".")
        .output()
        .unwrap()
}

/// The messages' half is the plugin, which `--plugin-path` names by the half's name.
#[test]
fn gleam_needs_the_plugin_for_its_messages() {
    let output = generate("services", |out| {
        vec!["--gleam".to_owned(), out.display().to_string()]
    });
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: protoc-gen-trevrpc-gleam was not found; `nix build \
         git+https://trev.zip/llc/TrevRPC.git#trevrpc-erlang` builds it into result/bin, or \
         `rebar3 escriptize` in its directory of trevrpc-erlang, or name it with --plugin-path \
         trevrpc-gleam-messages=PATH\nnothing was written\n"
    );
}

/// Two files with one base name, by which gpb names files: the plugin fails as it reads gpb's
/// definitions (it crashes, as it looks a file up by its base name), which the built-in generator
/// reports as the plugin means to. Not a [`Case`], as the plugin's crash can't be compared. The
/// half that `--plugin trevrpc-gleam` runs too is a plugin that writes nothing.
#[test]
fn the_gleam_generator_refuses_two_files_with_one_base_name() {
    let output = generate("errors/base_names", |out| {
        let half = out.with_file_name("half-stub");
        generators::write_empty_plugin(&half);
        vec![
            "--plugin".to_owned(),
            format!("trevrpc-gleam={}", out.display()),
            "--plugin-path".to_owned(),
            format!("trevrpc-gleam-messages={}", half.display()),
        ]
    });
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: trevrpc-gleam: two proto files are named x.proto, which gpb cannot tell apart, \
         as it names files by their base name\nnothing was written\n"
    );
}

const EDITIONS_ERROR: &str = "trevrpc: service.proto: is an editions file, but code generator \
                              trevrpc-gleam hasn't been updated to support editions yet. Please \
                              ask the owner of this code generator to add support or switch back \
                              to proto2/proto3.\nnothing was written\n";

/// An editions file. Its error is the code generator's, from the features the generators'
/// responses declare, so it is no [`Case`], whose errors are the generator's own.
#[test]
fn the_gleam_generator_refuses_editions() {
    let output = generate("editions", |out| {
        vec![
            "--plugin".to_owned(),
            format!("trevrpc-gleam={}", out.display()),
        ]
    });
    assert!(!output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stderr), EDITIONS_ERROR);
}

#[test]
#[ignore = "needs TREVRPC_GLEAM_PLUGIN, the protoc-gen-trevrpc-gleam to compare with"]
fn protoc_gen_trevrpc_gleam_refuses_editions_too() {
    let plugin = PathBuf::from(std::env::var_os("TREVRPC_GLEAM_PLUGIN").unwrap());
    let run = |generator: &str| {
        generate("editions", |out| {
            vec![
                "--plugin-path".to_owned(),
                format!("{generator}={}", plugin.display()),
                "--gleam".to_owned(),
                out.display().to_string(),
            ]
        })
    };
    // As the messages' half, which isn't run on a file the built-in generator refuses.
    let split = run("trevrpc-gleam-messages");
    assert!(!split.status.success());
    assert_eq!(String::from_utf8_lossy(&split.stderr), EDITIONS_ERROR);
    // Whole, the plugin fails before trevrpc can refuse the file, as gpb can't read it.
    let whole = run("trevrpc-gleam");
    assert!(!whole.status.success());
    assert!(
        String::from_utf8_lossy(&whole.stderr).contains("{unexpected_syntax,\"editions\""),
        "{}",
        String::from_utf8_lossy(&whole.stderr)
    );
}
