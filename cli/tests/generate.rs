//! Runs the `trevrpc` binary on the repository's interop protos, and compares it with protoc, which
//! these tests need on `PATH`.

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, SystemTime};

use buffa::Message as _;
use prost::Message;
use prost_types::SourceCodeInfo;

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

fn interop_protos() -> PathBuf {
    repo().join("interop/proto")
}

fn trevrpc() -> Command {
    Command::new(env!("CARGO_BIN_EXE_trevrpc"))
}

fn run(command: &mut Command) -> Output {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{command:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// Copies the interop protos, but not the copy of `buf/validate/validate.proto` beside them, into
/// a new directory.
fn copy_interop_protos(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    for entry in fs::read_dir(interop_protos()).unwrap() {
        let path = entry.unwrap().path();
        if path
            .extension()
            .is_some_and(|extension| extension == "proto")
        {
            fs::copy(&path, dir.join(path.file_name().unwrap())).unwrap();
        }
    }
}

/// The names of the interop protos, sorted, as `trevrpc` orders the files it is given: protoc
/// orders them as its arguments do.
fn interop_proto_names() -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = fs::read_dir(interop_protos())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().ends_with(".proto"))
        .collect();
    names.sort();
    names
}

/// The binary under the name of a protoc plugin, which makes it that built-in plugin.
fn as_plugin(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(format!("protoc-gen-{name}"));
    #[cfg(unix)]
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_trevrpc"), &path).unwrap();
    #[cfg(not(unix))]
    fs::copy(env!("CARGO_BIN_EXE_trevrpc"), &path).unwrap();
    path
}

fn read_tree(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(current) = pending.pop() {
        for entry in fs::read_dir(&current).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.insert(
                    path.strip_prefix(dir).unwrap().to_path_buf(),
                    fs::read(&path).unwrap(),
                );
            }
        }
    }
    files
}

#[test]
fn rust_services_match_the_plugin_run_by_protoc() {
    let temp = tempfile::tempdir().unwrap();
    let plugin = as_plugin(temp.path(), "trevrpc-rust");
    let (by_protoc, by_trevrpc) = (temp.path().join("protoc"), temp.path().join("trevrpc"));
    fs::create_dir_all(&by_protoc).unwrap();
    let protos = interop_proto_names();
    run(Command::new("protoc")
        .current_dir(interop_protos())
        .arg("-I.")
        .arg(format!("-I{}", repo().join("proto").display()))
        .arg(format!(
            "--plugin=protoc-gen-trevrpc-rust={}",
            plugin.display()
        ))
        .arg(format!("--trevrpc-rust_out={}", by_protoc.display()))
        .args(&protos));
    run(trevrpc()
        .arg("generate")
        .arg("--rust")
        .arg(&by_trevrpc)
        .arg(interop_protos()));

    let name = Path::new("trevrpc.interop.v1.trevrpc.rs");
    let expected = read_tree(&by_protoc)
        .remove(name)
        .expect("protoc's run generated the services");
    assert!(
        read_tree(&by_trevrpc).get(name) == Some(&expected),
        "the services differ from protoc's"
    );
}

/// The top-level fields of an encoded message, by field number, each with its encoded key and
/// value, in order.
fn fields(mut bytes: &[u8]) -> Vec<(u32, Vec<u8>)> {
    let mut fields = Vec::new();
    while !bytes.is_empty() {
        let start = bytes;
        let (tag, wire_type) = prost::encoding::decode_key(&mut bytes).unwrap();
        prost::encoding::skip_field(
            wire_type,
            tag,
            &mut bytes,
            prost::encoding::DecodeContext::default(),
        )
        .unwrap();
        let length = start.len() - bytes.len();
        fields.push((tag, start[..length].to_vec()));
    }
    fields
}

/// A file of a `FileDescriptorSet`, as its encoded fields but source info, and its encoded source
/// locations, sorted.
#[derive(Debug, PartialEq, Eq)]
struct DescriptorFile {
    definitions: Vec<Vec<u8>>,
    locations: Vec<Vec<u8>>,
}

/// The files of an encoded `FileDescriptorSet` by name.
fn descriptor_files(set: &[u8]) -> BTreeMap<String, DescriptorFile> {
    #[derive(Message)]
    struct Set {
        #[prost(bytes = "vec", repeated, tag = "1")]
        file: Vec<Vec<u8>>,
    }
    #[derive(Message)]
    struct Name {
        #[prost(string, optional, tag = "1")]
        name: Option<String>,
    }
    Set::decode(set)
        .unwrap()
        .file
        .into_iter()
        .map(|file| {
            let name = Name::decode(file.as_slice()).unwrap().name.unwrap();
            let mut definitions = Vec::new();
            let mut locations = Vec::new();
            for (tag, field) in fields(&file) {
                if tag == 9 {
                    let mut value = &field[1..];
                    let length = prost::encoding::decode_varint(&mut value).unwrap();
                    assert_eq!(Ok(length), u64::try_from(value.len()));
                    locations.extend(
                        SourceCodeInfo::decode(value)
                            .unwrap()
                            .location
                            .iter()
                            .map(Message::encode_to_vec),
                    );
                } else {
                    definitions.push(field);
                }
            }
            locations.sort();
            (
                name,
                DescriptorFile {
                    definitions,
                    locations,
                },
            )
        })
        .collect()
}

/// protox compiles the files as protoc does, extension options included, but it orders the
/// source locations differently. The well-known types are protoc's own, compiled by the flake's
/// protoc (cli/wkt.nix), which is the one on `PATH` in its shells and checks.
#[test]
fn descriptors_match_protoc_but_for_the_order_of_source_locations() {
    let temp = tempfile::tempdir().unwrap();
    let (by_protoc, by_trevrpc) = (
        temp.path().join("protoc.binpb"),
        temp.path().join("trevrpc.binpb"),
    );
    let protos = interop_proto_names();
    run(Command::new("protoc")
        .current_dir(interop_protos())
        .arg("-I.")
        .arg(format!("-I{}", repo().join("proto").display()))
        .args(["--include_imports", "--include_source_info"])
        .arg(format!("--descriptor_set_out={}", by_protoc.display()))
        .args(&protos));
    run(trevrpc()
        .arg("generate")
        .arg("--descriptor-set-out")
        .arg(&by_trevrpc)
        .arg(interop_protos()));

    let by_protoc = descriptor_files(&fs::read(by_protoc).unwrap());
    let by_trevrpc = descriptor_files(&fs::read(by_trevrpc).unwrap());
    assert_eq!(
        by_protoc.keys().collect::<Vec<_>>(),
        by_trevrpc.keys().collect::<Vec<_>>()
    );
    for (name, file) in &by_protoc {
        assert!(
            by_trevrpc.get(name) == Some(file),
            "{name} differs from protoc's"
        );
    }
}

#[test]
fn schemas_import_the_built_in_protos_without_an_include_path() {
    let temp = tempfile::tempdir().unwrap();
    let protos = temp.path().join("proto");
    copy_interop_protos(&protos);
    let out = temp.path().join("gen");
    run(trevrpc()
        .args(["generate", "--rust-opt", "validate=true", "--rust"])
        .arg(&out)
        .arg(&protos));
    let generated = read_tree(&out);
    // The messages of validated.proto use none of validate.proto's, which isn't generated.
    assert_eq!(
        generated.keys().collect::<Vec<_>>(),
        [
            Path::new("trevrpc.interop.v1.rs"),
            Path::new("trevrpc.interop.v1.trevrpc.rs")
        ]
    );
    let services =
        String::from_utf8(generated[Path::new("trevrpc.interop.v1.trevrpc.rs")].clone()).unwrap();
    assert!(services.contains("TREVRPC_VALIDATOR"));
    assert!(services.contains("Delivery::Unreliable"));
}

#[test]
fn plugins_run_as_processes_like_built_in_ones() {
    let temp = tempfile::tempdir().unwrap();
    let plugin = as_plugin(temp.path(), "trevrpc-rust");
    let (builtin, process) = (temp.path().join("builtin"), temp.path().join("process"));
    run(trevrpc()
        .arg("generate")
        .arg("--rust")
        .arg(&builtin)
        .arg(interop_protos()));
    run(trevrpc()
        .arg("generate")
        .arg("--rust")
        .arg(&process)
        .arg("--plugin-path")
        .arg(format!("trevrpc-rust={}", plugin.display()))
        .arg(interop_protos()));
    assert_eq!(read_tree(&builtin), read_tree(&process));
}

#[test]
fn a_missing_plugin_says_how_to_install_it_and_nothing_is_written() {
    let temp = tempfile::tempdir().unwrap();
    let output = trevrpc()
        .current_dir(temp.path())
        .env("PATH", "")
        .args(["generate", "--rust", "rust", "--go", "go"])
        .arg(interop_protos())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("protoc-gen-go was not found; install it with `go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`"),
        "{stderr}"
    );
    assert!(stderr.contains("nothing was written"), "{stderr}");
    assert!(!temp.path().join("rust").exists());
}

#[test]
fn generator_errors_name_the_generator() {
    let temp = tempfile::tempdir().unwrap();
    let output = trevrpc()
        .args(["generate", "--rust-opt", "no_such_option=1", "--rust"])
        .arg(temp.path())
        .arg(interop_protos())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("trevrpc: trevrpc-rust: "), "{stderr}");
}

#[test]
fn unchanged_files_are_not_rewritten() {
    let temp = tempfile::tempdir().unwrap();
    let out = temp.path().join("gen");
    let generate = || {
        run(trevrpc()
            .arg("generate")
            .arg("--rust")
            .arg(&out)
            .arg(interop_protos()));
    };
    generate();
    let file = out.join("trevrpc.interop.v1.trevrpc.rs");
    let past = SystemTime::now() - Duration::from_secs(3600);
    fs::File::options()
        .write(true)
        .open(&file)
        .unwrap()
        .set_modified(past)
        .unwrap();
    generate();
    assert_eq!(fs::metadata(&file).unwrap().modified().unwrap(), past);
}

#[test]
fn protocs_built_in_generators_run_from_the_compiled_descriptors() {
    let temp = tempfile::tempdir().unwrap();
    let protos = temp.path().join("proto");
    copy_interop_protos(&protos);
    let out = temp.path().join("java");
    run(trevrpc()
        .arg("generate")
        .arg("--plugin")
        .arg(format!("java={}", out.display()))
        .arg("--plugin-opt")
        .arg("java:lite")
        .arg(&protos));
    let generated = read_tree(&out);
    assert!(
        generated
            .keys()
            .any(|path| path.ends_with("trevrpc/interop/v1/Interop.java")),
        "{:?}",
        generated.keys().collect::<Vec<_>>()
    );
}

#[test]
fn a_file_outside_the_import_roots_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    copy_interop_protos(&temp.path().join("proto"));
    fs::create_dir(temp.path().join("elsewhere")).unwrap();
    let output = trevrpc()
        .current_dir(temp.path())
        .args([
            "generate",
            "--rust",
            "gen",
            "-I",
            "elsewhere",
            "proto/interop.proto",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("is not under an import root"), "{stderr}");
}

/// The `prost` and `buffa` messages are those `prost-build` and `buffa-codegen` generate in a build
/// script, from the same descriptors.
#[test]
fn rust_messages_match_their_generators_run_in_a_build_script() {
    let temp = tempfile::tempdir().unwrap();
    let protos = temp.path().join("proto");
    copy_interop_protos(&protos);
    let names: Vec<String> = interop_proto_names()
        .into_iter()
        .map(|name| name.into_string().unwrap())
        .collect();
    let mut compiler =
        protox::Compiler::new([protos.clone(), repo().join("proto"), interop_protos()]).unwrap();
    compiler.include_imports(true).include_source_info(true);
    compiler.open_files(&names).unwrap();

    let prost_reference = temp.path().join("prost-reference");
    fs::create_dir(&prost_reference).unwrap();
    prost_build::Config::new()
        .out_dir(&prost_reference)
        .compile_fds(compiler.file_descriptor_set())
        .unwrap();
    let prost = temp.path().join("prost");
    run(trevrpc()
        .arg("generate")
        .arg("--rust")
        .arg(&prost)
        .arg(&protos));
    let reference = read_tree(&prost_reference);
    let messages = read_tree(&prost);
    let name = Path::new("trevrpc.interop.v1.rs");
    assert!(messages.get(name) == reference.get(name) && reference.contains_key(name));

    let set = buffa_descriptor::generated::descriptor::FileDescriptorSet::decode_from_slice(
        &compiler.encode_file_descriptor_set(),
    )
    .unwrap();
    let mut config = buffa_codegen::CodeGenConfig::default();
    config.file_per_package = true;
    // In dependency order, as trevrpc requests them: buffa-codegen orders a package's messages as
    // their files are requested.
    let requested: Vec<String> = compiler
        .files()
        .filter(|file| !file.is_import())
        .map(|file| file.name().to_owned())
        .collect();
    let buffa_reference: BTreeMap<PathBuf, Vec<u8>> =
        buffa_codegen::generate(&set.file, &requested, &config)
            .unwrap()
            .into_iter()
            .map(|file| (PathBuf::from(file.name), file.content.into_bytes()))
            .collect();
    let buffa = temp.path().join("buffa");
    run(trevrpc()
        .args(["generate", "--rust-opt", "codec=buffa,views=true", "--rust"])
        .arg(&buffa)
        .arg(&protos));
    let mut generated = read_tree(&buffa);
    let services = generated
        .remove(Path::new("trevrpc.interop.v1.trevrpc.rs"))
        .unwrap();
    assert_eq!(generated, buffa_reference);
    // The services decode views, which the messages declare.
    let services = String::from_utf8(services).unwrap();
    let messages = String::from_utf8(generated[name].clone()).unwrap();
    assert!(services.contains("BuffaViewHandle<EchoRequest>"));
    assert!(messages.contains("pub struct EchoRequestView"));
}

/// A schema whose `app.proto` uses a message of `lib/shared.proto`, imports `lib/unused.proto`
/// without using it, and imports `trevrpc/options.proto` only for an option.
fn app_schema(dir: &Path) -> (PathBuf, PathBuf) {
    let app = dir.join("app");
    let vendor = dir.join("vendor");
    fs::create_dir_all(&app).unwrap();
    fs::create_dir_all(vendor.join("lib")).unwrap();
    fs::write(
        app.join("app.proto"),
        r#"syntax = "proto3";
package app;
import "lib/shared.proto";
import "lib/unused.proto";
import "trevrpc/options.proto";
import "google/protobuf/timestamp.proto";
service App {
  rpc Get(stream lib.Shared) returns (Reply) {
    option (trevrpc.method) = {request_delivery: DELIVERY_UNRELIABLE};
  }
}
message Reply {
  google.protobuf.Timestamp at = 1;
}
"#,
    )
    .unwrap();
    fs::write(
        vendor.join("lib/shared.proto"),
        "syntax = \"proto3\";\npackage lib;\nmessage Shared { string name = 1; }\n",
    )
    .unwrap();
    fs::write(
        vendor.join("lib/unused.proto"),
        "syntax = \"proto3\";\npackage lib;\nmessage Unused {}\n",
    )
    .unwrap();
    (app, vendor)
}

#[test]
fn extern_path_goes_to_both_rust_generators() {
    let temp = tempfile::tempdir().unwrap();
    let (app, vendor) = app_schema(temp.path());
    for codec in ["prost", "buffa"] {
        let out = temp.path().join(codec);
        run(trevrpc()
            .arg("generate")
            .arg("--rust-opt")
            .arg(format!("codec={codec},extern_path=.lib=::lib_crate"))
            .arg("--rust")
            .arg(&out)
            .arg("-I")
            .arg(&vendor)
            .arg(&app));
        let generated = read_tree(&out);
        let text = |name: &str| String::from_utf8(generated[Path::new(name)].clone()).unwrap();
        assert!(
            text("app.trevrpc.rs").contains("::lib_crate::Shared"),
            "{codec}"
        );
        assert!(
            generated
                .iter()
                .filter(|(path, _)| path.to_string_lossy() != "app.trevrpc.rs")
                .all(|(_, content)| !String::from_utf8_lossy(content).contains("pub struct Shared")),
            "{codec} generated lib.Shared despite its extern_path"
        );
    }
}

/// Writes stub `protoc-gen-<plugin>` executables into `dir/bin`, each of which writes the request it
/// gets to `requests/protoc-gen-<plugin>` (from `$TREVRPC_TEST_REQUESTS`), and returns `PATH` with
/// them first.
#[cfg(unix)]
fn stub_plugins(dir: &Path, requests: &Path, plugins: &[&str]) -> std::ffi::OsString {
    use std::os::unix::fs::PermissionsExt;

    let bin = dir.join("bin");
    fs::create_dir_all(&bin).unwrap();
    fs::create_dir_all(requests).unwrap();
    for plugin in plugins {
        let path = bin.join(format!("protoc-gen-{plugin}"));
        // A response that generates nothing and supports proto3 optional fields, which
        // trevrpc/options.proto has: supported_features (2) = 1.
        fs::write(
            &path,
            "#!/bin/sh\ncat > \"$TREVRPC_TEST_REQUESTS/${0##*/}\"\nprintf '\\020\\001'\n",
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::env::join_paths(
        std::iter::once(bin).chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    )
    .unwrap()
}

/// Stub plugins record the request each language's generators get: the files each generates,
/// which differ between the protobuf runtimes, and their options.
#[cfg(unix)]
#[test]
fn each_language_generates_the_files_its_runtime_needs() {
    use prost_types::compiler::CodeGeneratorRequest;

    let temp = tempfile::tempdir().unwrap();
    let (app, vendor) = app_schema(temp.path());
    let requests = temp.path().join("requests");
    let path = stub_plugins(
        temp.path(),
        &requests,
        &[
            "go",
            "trevrpc-go",
            "es",
            "trevrpc-js",
            "py",
            "trevrpc-py",
            "swift",
            "trevrpc-swift",
            "trevrpc-erlang",
            "trevrpc-gleam",
            "trevrpc-elixir",
        ],
    );
    let out = temp.path().join("gen");
    let mut command = trevrpc();
    command
        .current_dir(temp.path())
        .env("PATH", path)
        .env("TREVRPC_TEST_REQUESTS", &requests)
        .arg("generate")
        .args(["--js-opt", "target=ts,codecs"]);
    for language in ["go", "js", "python", "swift", "erlang", "gleam", "elixir"] {
        command.arg(format!("--{language}")).arg(out.join(language));
    }
    run(command.arg("-I").arg(&vendor).arg(&app));

    let request = |plugin: &str| {
        CodeGeneratorRequest::decode(
            fs::read(requests.join(format!("protoc-gen-{plugin}")))
                .unwrap()
                .as_slice(),
        )
        .unwrap()
    };
    let files = |plugin: &str| -> Vec<String> {
        let mut files = request(plugin).file_to_generate;
        files.sort();
        files
    };
    let own = ["app.proto"];
    let used = ["app.proto", "lib/shared.proto"];
    let imports = [
        "app.proto",
        "lib/shared.proto",
        "lib/unused.proto",
        "trevrpc/options.proto",
    ];
    for plugin in [
        "go",
        "trevrpc-go",
        "trevrpc-py",
        "trevrpc-swift",
        "trevrpc-erlang",
        "trevrpc-elixir",
    ] {
        assert_eq!(files(plugin), own, "{plugin}");
    }
    for plugin in ["py", "swift"] {
        assert_eq!(files(plugin), used, "{plugin}");
    }
    for plugin in ["es", "trevrpc-js"] {
        assert_eq!(files(plugin), imports, "{plugin}");
        assert_eq!(request(plugin).parameter.as_deref(), Some("target=ts"));
    }
    let gleam = files("trevrpc-gleam");
    for name in imports.iter().chain(&[
        "google/protobuf/timestamp.proto",
        "google/protobuf/descriptor.proto",
    ]) {
        assert!(gleam.iter().any(|file| file == name), "{name} in {gleam:?}");
    }
    for plugin in ["go", "trevrpc-go"] {
        assert_eq!(
            request(plugin).parameter.as_deref(),
            Some("paths=source_relative"),
            "{plugin}"
        );
    }
    // Every file a request generates comes with those it imports, as protoc sends them.
    let go = request("go");
    let sent: Vec<_> = go
        .proto_file
        .iter()
        .map(|file| file.name().to_owned())
        .collect();
    assert_eq!(sent.last().map(String::as_str), Some("app.proto"));
    assert!(sent.iter().any(|name| name == "trevrpc/options.proto"));
}

/// protoc's Java generator, which Kotlin's messages come from, gets every import but the
/// well-known types, and the Kotlin client the files given.
#[cfg(unix)]
#[test]
fn kotlin_messages_cover_every_import() {
    use prost_types::compiler::CodeGeneratorRequest;

    let temp = tempfile::tempdir().unwrap();
    let (app, vendor) = app_schema(temp.path());
    let requests = temp.path().join("requests");
    let path = stub_plugins(temp.path(), &requests, &["trevrpc-kotlin"]);
    let out = temp.path().join("kotlin");
    run(trevrpc()
        .current_dir(temp.path())
        .env("PATH", path)
        .env("TREVRPC_TEST_REQUESTS", &requests)
        .args(["generate", "--kotlin-opt", "lite", "--kotlin"])
        .arg(&out)
        .arg("-I")
        .arg(&vendor)
        .arg(&app));
    let client = CodeGeneratorRequest::decode(
        fs::read(requests.join("protoc-gen-trevrpc-kotlin"))
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(client.file_to_generate, ["app.proto"]);
    let java = read_tree(&out);
    for class in [
        "app/AppOuterClass.java",
        "lib/SharedOuterClass.java",
        "lib/UnusedOuterClass.java",
        "zip/trev/trevrpc/options/MethodOptions.java",
    ] {
        assert!(
            java.contains_key(Path::new(class)),
            "{class} in {:?}",
            java.keys().collect::<Vec<_>>()
        );
    }
    assert!(!java.keys().any(|path| path.starts_with("com/google")));
}

/// `trevrpc generate` alone takes everything from the project's `trevrpc.toml`, whose relative
/// paths are relative to it, and the command line adds to it.
#[test]
fn trevrpc_toml_holds_the_settings_and_the_command_line_adds_to_them() {
    let temp = tempfile::tempdir().unwrap();
    // A repository, so that the file is found from a directory below it.
    let project = temp.path().join("project");
    fs::create_dir_all(project.join(".git")).unwrap();
    copy_interop_protos(&project.join("proto"));
    fs::write(
        project.join("trevrpc.toml"),
        "inputs = [\"proto\"]\n\n[rust]\nout = \"gen/rust\"\nopt = [\"runtime_path=::rpc\"]\n",
    )
    .unwrap();
    let below = project.join("src");
    fs::create_dir(&below).unwrap();

    run(trevrpc().current_dir(&below).arg("generate"));
    let services = project.join("gen/rust/trevrpc.interop.v1.trevrpc.rs");
    let text = fs::read_to_string(&services).unwrap();
    assert!(text.contains("::rpc::client::"));
    assert!(!text.contains("TREVRPC_VALIDATOR"));

    // An option from the command line comes after the file's.
    run(trevrpc()
        .current_dir(&below)
        .args(["generate", "--rust-opt", "validate=true"]));
    let text = fs::read_to_string(&services).unwrap();
    assert!(text.contains("::rpc::client::") && text.contains("TREVRPC_VALIDATOR"));

    // Without the file there is nothing to generate.
    let output = trevrpc()
        .current_dir(&below)
        .args(["generate", "--no-config"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("nothing to generate"));
}

#[test]
fn a_mistake_in_trevrpc_toml_names_the_file_and_the_key() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("custom.toml");
    fs::write(&config, "[rust]\nouts = \"gen\"\n").unwrap();
    let output = trevrpc()
        .arg("generate")
        .arg("--config")
        .arg(&config)
        .arg(interop_protos())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("custom.toml: rust: unknown field `outs`"),
        "{stderr}"
    );
}
