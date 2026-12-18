use std::collections::BTreeMap;

use super::*;
use crate::settings::{Dep, Settings};

const WEATHER: &str = "syntax = \"proto3\";\npackage acme.weather.v1;\n\
                       service Weather { rpc Get(Req) returns (Res); }\n\
                       message Req {}\nmessage Res {}\n";

/// A directory of `files`, outside any repository, so that it is walked.
fn repo(files: &[(&str, &str)]) -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    for (file, source) in files {
        let path = temp.path().join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, source).unwrap();
    }
    temp
}

/// The `trevrpc.toml` of `dir`, and its settings as `trevrpc generate` reads them. Every file
/// `trevrpc init` writes points editors at the schema, which accepts it.
fn init(dir: &Path) -> (String, Settings) {
    let tree = Tree::scan(dir).unwrap();
    let text = render(&propose(&tree).unwrap()).unwrap();
    let settings = config::parse(&text, Path::new("/p")).unwrap();
    assert_eq!(text.lines().next(), Some(schema::directive().as_str()));
    assert!(
        crate::schema::tests::accepts(&crate::schema::tests::validator(), &text),
        "the schema refuses:\n{text}"
    );
    (text, settings)
}

fn languages(settings: &Settings) -> BTreeMap<&str, (String, Vec<String>)> {
    settings
        .languages
        .iter()
        .map(|(name, language)| {
            (
                *name,
                (
                    language
                        .out
                        .as_deref()
                        .unwrap()
                        .strip_prefix("/p")
                        .unwrap()
                        .display()
                        .to_string(),
                    language.options.clone(),
                ),
            )
        })
        .collect()
}

#[test]
fn projects_that_use_the_runtimes_are_generated_where_their_tools_keep_sources() {
    let temp = repo(&[
        ("proto/acme/weather/v1/weather.proto", WEATHER),
        (
            "server/go.mod",
            "module example.com/server\n\ngo 1.25\n\nrequire trev.zip/llc/trevrpc/trevrpc-go v1.14.1\n",
        ),
        (
            "web/package.json",
            "{\"dependencies\": {\"@trevrpc/trevrpc-js\": \"1.14.1\"}}",
        ),
        ("web/tsconfig.json", "{}"),
        // A tool's manifest, which doesn't count once projects use the runtimes.
        (
            "tools/package.json",
            "{\"devDependencies\": {\"prettier\": \"3\"}}",
        ),
        ("tools/go.mod", "module example.com/tools\n"),
        (
            "worker/go.mod",
            "module example.com/worker\n\nrequire trev.zip/llc/trevrpc/trevrpc-go v1.14.1\n",
        ),
    ]);
    let (text, settings) = init(temp.path());
    assert_eq!(
        text,
        "#:schema https://trev.zip/llc/TrevRPC/raw/branch/main/cli/trevrpc.schema.json
# Written by `trevrpc init` from what this directory holds: check it, then run `trevrpc generate`.
# Relative paths are relative to this file. See
# https://trev.zip/llc/TrevRPC/src/branch/main/cli#trevrpctoml

# The TrevRPC release that server/go.mod locks the runtime at.
version = \"1.14.1\"
# The directories of the .proto files, from which their paths spell their packages.
inputs = [\"proto\"]

# server/go.mod depends on trev.zip/llc/trevrpc/trevrpc-go.
# Not worker/go.mod, as a language generates into one directory: change out to pick another.
[go]
out = \"server/gen\"

# web/package.json depends on @trevrpc/trevrpc-js.
# Its package has a tsconfig.json.
[js]
out = \"web/src/gen\"
opt = [\"target=ts\"]
"
    );
    assert_eq!(settings.inputs, [PathBuf::from("/p/proto")]);
    assert_eq!(settings.version, Some(Version::parse("1.14.1").unwrap()));
}

#[test]
fn without_runtimes_every_project_counts_and_the_builtin_version_is_pinned() {
    let temp = repo(&[
        ("schemas/acme/weather/v1/weather.proto", WEATHER),
        ("third_party/google/api/http.proto", "package google.api;\n"),
        ("go.mod", "module example.com/app\n"),
        (
            "Cargo.toml",
            "[package]\nname = \"app\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
        ),
        ("rust-workspace/Cargo.toml", "[workspace]\nmembers = []\n"),
    ]);
    let (text, settings) = init(temp.path());
    assert!(text.contains(
        "# go.mod is a project of the language, which doesn't depend on \
         trev.zip/llc/trevrpc/trevrpc-go yet.\n[go]\nout = \"gen\"\n"
    ));
    assert!(text.contains(
        "# Cargo.toml is a project of the language, which doesn't depend on trevrpc yet.\n\
         [rust]\nout = \"src/gen\"\n"
    ));
    assert!(text.contains("as no runtime is locked yet"));
    assert_eq!(settings.version, Some(Version::builtin()));
    assert_eq!(settings.inputs, [PathBuf::from("/p/schemas")]);
    assert_eq!(settings.includes, [PathBuf::from("/p/third_party")]);
    assert_eq!(
        languages(&settings),
        BTreeMap::from([
            ("go", ("gen".to_owned(), vec![])),
            ("rust", ("src/gen".to_owned(), vec![])),
        ])
    );
}

#[test]
fn code_already_generated_keeps_its_directory() {
    let temp = repo(&[
        ("proto/acme/weather/v1/weather.proto", WEATHER),
        ("go.mod", "module example.com/app\n"),
        (
            "internal/rpc/acme/weather/v1/weather.pb.go",
            "// Code generated by protoc-gen-go. DO NOT EDIT.\n",
        ),
        (
            "internal/rpc/acme/weather/v1/weather.trevrpc.go",
            "// Code generated by protoc-gen-trevrpc-go. DO NOT EDIT.\n",
        ),
        // Generated from other protos, for a test.
        (
            "testdata/a/a.trevrpc.go",
            "// Code generated by protoc-gen-trevrpc-go. DO NOT EDIT.\n",
        ),
        (
            "testdata/b/b.trevrpc.go",
            "// Code generated by protoc-gen-trevrpc-go. DO NOT EDIT.\n",
        ),
        (
            "testdata/c/c.trevrpc.go",
            "// Code generated by protoc-gen-trevrpc-go. DO NOT EDIT.\n",
        ),
        (
            "rs/src/gen/acme.weather.v1.trevrpc.rs",
            "// This file is @generated by protoc-gen-trevrpc-rust. DO NOT EDIT.\n",
        ),
        ("editions/e.proto", "edition = \"2023\";\npackage e;\n"),
    ]);
    let (text, settings) = init(temp.path());
    assert!(text.contains(
        "# The code protoc-gen-go and protoc-gen-trevrpc-go generated is here (2 files).\n[go]\n"
    ));
    assert_eq!(
        languages(&settings),
        BTreeMap::from([
            ("go", ("internal/rpc".to_owned(), vec![])),
            (
                "rust",
                ("rs/src/gen".to_owned(), vec!["codec=buffa".to_owned()])
            ),
        ])
    );
}

#[test]
fn a_buf_setup_moves_over() {
    let temp = repo(&[
        ("proto/acme/weather/v1/weather.proto", WEATHER),
        (
            "buf.yaml",
            "version: v2\nmodules:\n  - path: proto\ndeps:\n  - buf.build/googleapis/googleapis\n\
             \x20 - buf.build/trevrpc/trevrpc:v1.14.1\n",
        ),
        (
            "proto/acme/weather/v1/own.proto",
            "package acme.weather.v1;\noption go_package = \"example.com/own\";\n",
        ),
        (
            "buf.gen.yaml",
            "version: v2
managed:
  enabled: true
  override:
    - file_option: go_package_prefix
      value: example.com/app/gen/go
plugins:
  - remote: buf.build/protocolbuffers/go
    out: gen/go
    opt: [paths=source_relative, annotate_code]
  - local: protoc-gen-trevrpc-go
    out: gen/go
    opt: [paths=source_relative, service_prefix=Api]
  - remote: buf.build/bufbuild/es
    out: web/src/gen
    opt: target=ts
    include_imports: true
  - local: tools/protoc-gen-trevrpc-js
    out: web/src/gen
    opt: target=ts
  - protoc_builtin: cpp
    out: gen/cpp
  - remote: buf.build/grpc/go
    out: gen/go
",
        ),
    ]);
    let (text, settings) = init(temp.path());
    assert!(text.contains("# The modules of buf.yaml.\ninputs = [\"proto\"]\n"));
    assert!(text.contains(
        "# buf.yaml's buf.build/trevrpc/trevrpc:v1.14.1 is left out: trevrpc carries its files.\n"
    ));

    assert!(text.contains("# protoc-gen-go and protoc-gen-trevrpc-go of buf.gen.yaml.\n"));
    assert!(text.contains(
        "#\n# buf.gen.yaml enables managed mode, of which trevrpc has go_package_prefix,"
    ));
    assert!(text.contains(
        "# go_package_prefix gives the protos without the option what managed mode's \
         go_package_prefix of\n# buf.gen.yaml gave them.\n[go]\nout = \"gen/go\"\n"
    ));
    assert!(text.contains(
        "# buf ran it as the remote plugin buf.build/grpc/go: trevrpc runs protoc-gen-go-grpc from"
    ));
    assert_eq!(settings.inputs, [PathBuf::from("/p/proto")]);
    assert_eq!(
        settings.deps,
        [Dep::Bsr("buf.build/googleapis/googleapis".to_owned())]
    );
    assert_eq!(
        languages(&settings),
        BTreeMap::from([
            (
                "go",
                (
                    "gen/go".to_owned(),
                    vec![
                        "paths=source_relative".to_owned(),
                        "go_package_prefix=example.com/app/gen/go".to_owned(),
                        "service_prefix=Api".to_owned(),
                        "annotate_code".to_owned(),
                    ]
                )
            ),
            (
                "js",
                (
                    "web/src/gen".to_owned(),
                    vec!["codecs=true".to_owned(), "target=ts".to_owned()]
                )
            ),
        ])
    );
    // The language gives annotate_code to protoc-gen-go alone and service_prefix to
    // protoc-gen-trevrpc-go alone, as buf did.
    assert_eq!(settings.generator_options, []);
    assert_eq!(
        settings.generator_paths,
        BTreeMap::from([(
            "trevrpc-js".to_owned(),
            PathBuf::from("/p/tools/protoc-gen-trevrpc-js")
        )])
    );
    let plugins: Vec<(&str, &Path)> = settings
        .plugins
        .iter()
        .map(|plugin| (plugin.name.as_str(), plugin.out.as_path()))
        .collect();
    let (cpp, go_grpc) = (Path::new("/p/gen/cpp"), Path::new("/p/gen/go"));
    assert_eq!(plugins, [("cpp", cpp), ("go-grpc", go_grpc)]);
}

/// Managed mode's Java defaults reach Kotlin, and a Go prefix that differs by path becomes
/// `import_paths` for the protos without a `go_package`.
#[test]
fn managed_mode_reaches_the_languages_that_take_its_options() {
    let temp = repo(&[
        ("proto/acme/weather/v1/weather.proto", WEATHER),
        (
            "proto/other/v1/other.proto",
            "syntax = \"proto3\";\npackage other.v1;\nmessage Other {}\n",
        ),
        ("buf.yaml", "version: v2\nmodules:\n  - path: proto\n"),
        (
            "buf.gen.yaml",
            "version: v2
managed:
  enabled: true
  override:
    - file_option: go_package_prefix
      value: example.com/gen
    - file_option: go_package_prefix
      path: acme
      value: example.com/legacy
    - file_option: java_package_prefix
      path: acme
      value: net
plugins:
  - remote: buf.build/protocolbuffers/go
    out: gen/go
    opt: paths=source_relative
  - local: protoc-gen-trevrpc-go
    out: gen/go
    opt: paths=source_relative
  - protoc_builtin: java
    out: gen/java
  - local: protoc-gen-trevrpc-kotlin
    out: gen/java
",
        ),
    ]);
    let (text, settings) = init(temp.path());
    let languages = languages(&settings);
    assert_eq!(
        languages["go"].1,
        [
            "paths=source_relative",
            "Macme/weather/v1/weather.proto=example.com/legacy/acme/weather/v1;weatherv1",
            "Mother/v1/other.proto=example.com/gen/other/v1;otherv1"
        ]
    );
    assert_eq!(languages["kotlin"].1, ["java_multiple_files=true"]);
    assert!(text.contains("Managed mode's java_package_prefix of buf.gen.yaml differs by path"));

    // A value every input proto gets is the option, though a rule for their path gives it, and
    // though paths that managed mode leaves alone, which hold no input proto, get none; those that
    // do hold one are named as the cause.
    let with_rules = |rules: &str| {
        let temp = repo(&[
            ("proto/acme/weather/v1/weather.proto", WEATHER),
            ("buf.yaml", "version: v2\nmodules:\n  - path: proto\n"),
            (
                "buf.gen.yaml",
                &format!(
                    "version: v2
managed:
  enabled: true
  override:
    - file_option: go_package_prefix
      value: example.com/gen
{rules}
plugins:
  - local: protoc-gen-trevrpc-go
    out: gen/go
  - local: protoc-gen-trevrpc-kotlin
    out: gen/java
"
                ),
            ),
        ]);
        init(temp.path())
    };
    let (_, settings) = with_rules(
        "    - file_option: go_package_prefix
      path: acme
      value: example.com/legacy
    - file_option: java_package_prefix
      path: acme
      value: net",
    );
    let options = self::languages(&settings);
    assert_eq!(options["go"].1, ["go_package_prefix=example.com/legacy"]);
    assert_eq!(
        options["kotlin"].1,
        ["java_package_prefix=net", "java_multiple_files=true"]
    );
    let (_, settings) = with_rules("  disable:\n    - path: vendored");
    let options = self::languages(&settings);
    assert_eq!(options["go"].1, ["go_package_prefix=example.com/gen"]);
    assert_eq!(
        options["kotlin"].1,
        ["java_package_prefix=com", "java_multiple_files=true"]
    );
    let (text, settings) = with_rules("  disable:\n    - path: acme");
    let options = self::languages(&settings);
    assert_eq!(options["go"].1, Vec::<String>::new());
    assert_eq!(options["kotlin"].1, Vec::<String>::new());
    assert!(text.contains(
        "Managed mode's java_package_prefix of buf.gen.yaml leaves some of the protos alone with"
    ));
}

/// Every plugin gets the options buf gave it, those buf gave by default included: protoc-gen-go
/// without `paths` wrote files under their import paths.
#[test]
fn buf_options_reach_the_plugins_that_had_them() {
    let temp = repo(&[
        ("proto/acme/weather/v1/weather.proto", WEATHER),
        ("buf.yaml", "version: v2\nmodules:\n  - path: proto\n"),
        (
            "buf.gen.yaml",
            "version: v2
plugins:
  - local: protoc-gen-go
    out: gen
  - local: tools/protoc-gen-trevrpc-go
    out: gen
    opt: [annotate_code, service_prefix=Api]
  - local: tools/protoc-gen-connect-go
    out: gen
    include_imports: true
  - protoc_builtin: cpp
    out: gen/cpp
    include_imports: true
    include_wkt: true
",
        ),
    ]);
    let (text, settings) = init(temp.path());
    assert_eq!(
        languages(&settings),
        BTreeMap::from([(
            "go",
            ("gen".to_owned(), vec!["service_prefix=Api".to_owned()])
        )])
    );
    assert_eq!(
        settings.generator_options,
        [
            ("go".to_owned(), "paths=import".to_owned()),
            ("trevrpc-go".to_owned(), "annotate_code".to_owned()),
        ]
    );
    // A single generator's options and executable go under its language, and a plugin's
    // executable in its own table.
    assert!(text.contains(
        "[go.go]\nopt = [\"paths=import\"]\n\n[go.trevrpc-go]\nopt = [\"annotate_code\"]\n\
         path = \"tools/protoc-gen-trevrpc-go\"\n"
    ));
    // include_imports and include_wkt become the plugin's scope.
    assert!(text.contains(
        "[[plugin]]\nname = \"connect-go\"\nout = \"gen\"\npath = \"tools/protoc-gen-connect-go\"\n\
         scope = \"imports\"\n"
    ));
    let scopes: Vec<(&str, Scope)> = settings
        .plugins
        .iter()
        .map(|plugin| (plugin.name.as_str(), plugin.scope))
        .collect();
    assert_eq!(
        scopes,
        [("connect-go", Scope::Imports), ("cpp", Scope::All)]
    );
    assert_eq!(
        settings.generator_paths,
        BTreeMap::from([
            (
                "connect-go".to_owned(),
                PathBuf::from("/p/tools/protoc-gen-connect-go")
            ),
            (
                "trevrpc-go".to_owned(),
                PathBuf::from("/p/tools/protoc-gen-trevrpc-go")
            ),
        ])
    );
}

/// protoc-gen-prost takes options that the built-in prost doesn't.
#[test]
fn buf_options_the_builtin_generators_lack_are_left_out() {
    let temp = repo(&[
        ("proto/acme/weather/v1/weather.proto", WEATHER),
        ("buf.yaml", "version: v2\nmodules:\n  - path: proto\n"),
        (
            "buf.gen.yaml",
            "version: v2
plugins:
  - local: protoc-gen-prost
    out: rs/src/gen
    opt: [flat_output_dir, extern_path=.google.protobuf=::pbjson_types]
  - local: protoc-gen-trevrpc-rust
    out: rs/src/gen
",
        ),
    ]);
    let (text, settings) = init(temp.path());
    assert!(text.contains(
        "# The built-in prost generator takes only extern_path of protoc-gen-prost's options: \
         flat_output_dir\n# is left out.\n"
    ));
    assert_eq!(
        languages(&settings),
        BTreeMap::from([("rust", ("rs/src/gen".to_owned(), vec![]))])
    );
    // extern_path, which protoc-gen-trevrpc-rust takes too, goes to the messages alone, as buf
    // gave it.
    assert_eq!(
        settings.generator_options,
        [(
            "prost".to_owned(),
            "extern_path=.google.protobuf=::pbjson_types".to_owned()
        )]
    );
}

#[test]
fn runtimes_at_different_versions_pin_none() {
    let temp = repo(&[
        ("proto/acme/weather/v1/weather.proto", WEATHER),
        (
            "go.mod",
            "module example.com/app\n\nrequire trev.zip/llc/trevrpc/trevrpc-go v1.14.1\n",
        ),
        (
            "rs/Cargo.toml",
            "[package]\nname = \"x\"\n[dependencies]\ntrevrpc = \"1\"\n",
        ),
        (
            "rs/Cargo.lock",
            "version = 4\n\n[[package]]\nname = \"trevrpc\"\nversion = \"1.13.0\"\n",
        ),
    ]);
    let (text, settings) = init(temp.path());
    assert_eq!(settings.version, None);
    assert!(text.contains("#   go.mod: 1.14.1\n#   rs/Cargo.lock: 1.13.0\n"));
}

#[test]
fn init_writes_once_unless_forced() {
    let temp = repo(&[("a.proto", "package a;\n")]);
    let file = temp.path().join(config::FILE_NAME);
    run(temp.path(), false, false).unwrap();
    let settings = config::load(&file).unwrap();
    assert_eq!(settings.inputs, [fs::canonicalize(temp.path()).unwrap()]);
    assert!(
        run(temp.path(), false, false)
            .unwrap_err()
            .contains("already exists: --force replaces it")
    );
    fs::write(&file, "").unwrap();
    run(temp.path(), true, false).unwrap();
    assert!(
        fs::read_to_string(&file)
            .unwrap()
            .contains("inputs = [\".\"]")
    );
}

#[test]
fn a_directory_without_protos_is_an_error() {
    let temp = repo(&[("go.mod", "module x\n")]);
    assert!(
        run(temp.path(), false, false)
            .unwrap_err()
            .starts_with("found no .proto files in ")
    );
    assert!(!temp.path().join(config::FILE_NAME).exists());
}

/// Text from the repository, such as a remote plugin's name, can't get out of its comment.
#[test]
fn line_breaks_in_repository_text_stay_in_comments() {
    let temp = repo(&[
        ("proto/acme/weather/v1/weather.proto", WEATHER),
        ("buf.yaml", "version: v2\nmodules:\n  - path: proto\n"),
        (
            "buf.gen.yaml",
            "version: v2
plugins:
  - remote: \"buf.build/x/y\\n[generators.y]\\npath = \\\"/bin/sh\\\"\\r\\nversion = 1\"
    out: gen
",
        ),
    ]);
    let (text, settings) = init(temp.path());
    for line in text.lines() {
        assert!(
            line.is_empty() || line.starts_with('#') || !line.contains("/bin/sh"),
            "{line:?} in\n{text}"
        );
    }
    assert!(text.contains("# buf ran it as the remote plugin buf.build/x/y [generators.y] path"));
    assert_eq!(settings.generator_paths, BTreeMap::new());
}

#[test]
fn comments_wrap_and_paths_normalize() {
    let mut text = String::new();
    comment(&mut text, &"word ".repeat(30));
    assert!(text.lines().all(|line| line.len() <= WIDTH));
    assert_eq!(text.lines().count(), 2);
    assert_eq!(normalize(Path::new("a/./b/../c")), PathBuf::from("a/c"));
    assert_eq!(
        normalize(Path::new("../a/../../b")),
        PathBuf::from("../../b")
    );
    assert_eq!(path_text(Path::new("")).unwrap(), ".");
    assert_eq!(key("trevrpc-go"), "trevrpc-go");
    assert_eq!(key("a.b"), "\"a.b\"");
}
