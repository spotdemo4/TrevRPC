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
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

use buffa::Message as _;
use prost::Message;

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

/// The interop protos, in a copy of `interop/proto` without `editions.proto`: the tests give
/// `trevrpc` this directory, so every file of it goes to every generator, and `prost`, which
/// `--rust` generates the messages with unless `codec=buffa`, can't read editions files. The
/// tests of editions have schemas of their own. The copy is made once per run, in the target
/// directory, where the copies of runs that ended an hour ago are removed.
fn interop_protos() -> PathBuf {
    static COPY: OnceLock<PathBuf> = OnceLock::new();
    COPY.get_or_init(|| {
        fn copy(from: &Path, to: &Path) {
            fs::create_dir_all(to).unwrap();
            for entry in fs::read_dir(from).unwrap() {
                let path = entry.unwrap().path();
                let target = to.join(path.file_name().unwrap());
                if path.is_dir() {
                    copy(&path, &target);
                } else if path
                    .file_name()
                    .is_some_and(|name| name != "editions.proto")
                {
                    fs::copy(&path, &target).unwrap();
                }
            }
        }

        let parent = Path::new(env!("CARGO_TARGET_TMPDIR"));
        fs::create_dir_all(parent).unwrap();
        for entry in fs::read_dir(parent).unwrap().flatten() {
            let old = entry
                .metadata()
                .and_then(|metadata| metadata.modified())
                .ok()
                .and_then(|modified| modified.elapsed().ok())
                .is_some_and(|age| age > Duration::from_secs(3600));
            if old
                && entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("interop-protos-")
            {
                let _ = fs::remove_dir_all(entry.path());
            }
        }
        let dir = tempfile::Builder::new()
            .prefix("interop-protos-")
            .tempdir_in(parent)
            .unwrap()
            .keep();
        copy(&repo().join("interop/proto"), &dir);
        dir
    })
    .clone()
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

/// The import names of every proto under `dir`, `buf/validate/validate.proto` among the interop
/// protos included, sorted, as `trevrpc` orders the files of a directory: protoc orders them as its
/// arguments do.
fn proto_names_under(dir: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<std::ffi::OsString> = read_tree(dir)
        .into_keys()
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "proto")
        })
        .map(|path| path.to_string_lossy().replace('\\', "/").into())
        .collect();
    names.sort();
    names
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

/// Writes the shell script `script` to `path`, executable.
#[cfg(unix)]
fn write_executable(path: &Path, script: &str) {
    use std::os::unix::fs::PermissionsExt;

    fs::write(path, script).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

/// The executable `tool` in the test's own `PATH`.
#[cfg(unix)]
fn which(tool: &str) -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join(tool))
        .find(|path| path.is_file())
        .unwrap()
}

/// Creates `bin`, a `PATH` of its own, with links to `tools` of the test's `PATH`.
#[cfg(unix)]
fn link_tools(bin: &Path, tools: &[&str]) {
    fs::create_dir_all(bin).unwrap();
    for tool in tools {
        std::os::unix::fs::symlink(which(tool), bin.join(tool)).unwrap();
    }
}

/// A generator that answers with nothing but its support for proto3 optional fields, which
/// `trevrpc/options.proto` has: `supported_features` (2) = 1.
#[cfg(unix)]
const NOTHING_GENERATOR: &str = "#!/bin/sh\ncat > /dev/null\nprintf '\\020\\001'\n";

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

/// The names of the files of an encoded `FileDescriptorSet`, in order.
fn descriptor_names(set: &[u8]) -> Vec<String> {
    prost_types::FileDescriptorSet::decode(set)
        .unwrap()
        .file
        .into_iter()
        .map(|file| file.name().to_owned())
        .collect()
}

/// protoc's `--descriptor_set_out` of the protos `names` in `dir`, with the imports and their
/// source info, with `-I` for each of `includes` after `dir`.
fn protoc_descriptor_set(
    dir: &Path,
    includes: &[PathBuf],
    names: &[std::ffi::OsString],
) -> Vec<u8> {
    let temp = tempfile::tempdir().unwrap();
    let out = temp.path().join("protoc.binpb");
    let mut command = Command::new("protoc");
    command.current_dir(dir).arg("-I.");
    for include in includes {
        command.arg(format!("-I{}", include.display()));
    }
    run(command
        .args(["--include_imports", "--include_source_info"])
        .arg(format!("--descriptor_set_out={}", out.display()))
        .args(names));
    fs::read(out).unwrap()
}

/// libprotoc compiles the files as protoc does, and the binary carries the well-known types of the
/// protobuf it is built with, which the flake's protoc on `PATH` in its shells and checks is.
#[test]
fn descriptors_match_protoc() {
    let temp = tempfile::tempdir().unwrap();
    let by_trevrpc = temp.path().join("trevrpc.binpb");
    let by_protoc = protoc_descriptor_set(
        &interop_protos(),
        &[repo().join("proto")],
        &proto_names_under(&interop_protos()),
    );
    run(trevrpc()
        .arg("generate")
        .arg("--descriptor-set-out")
        .arg(&by_trevrpc)
        .arg(interop_protos()));
    let by_trevrpc = fs::read(by_trevrpc).unwrap();
    assert_eq!(descriptor_names(&by_trevrpc), descriptor_names(&by_protoc));
    assert!(
        by_trevrpc == by_protoc,
        "the descriptors differ from protoc's"
    );
}

/// Writes the stub `protoc-gen-stub` into `dir`, which writes the request it gets to `requests`
/// and responds with `response`, given as `printf` escapes.
#[cfg(unix)]
fn stub_plugin(dir: &Path, requests: &Path, response: &str) -> PathBuf {
    fs::create_dir_all(dir).unwrap();
    let path = dir.join("protoc-gen-stub");
    write_executable(
        &path,
        &format!(
            "#!/bin/sh\ncat > \"{}\"\nprintf '{response}'\n",
            requests.display()
        ),
    );
    path
}

/// A response that generates nothing and supports proto3 optional fields: `supported_features`
/// (2) = 1.
const PROTO3_OPTIONAL_RESPONSE: &str = "\\020\\001";

/// A generator gets the same request from the binary as from protoc: the files it generates
/// without their source-retention options, which `source_file_descriptors` keeps, the files they
/// import with them, JSON names, source info, and protoc's version.
#[cfg(unix)]
#[test]
fn generators_get_the_request_protoc_sends() {
    use prost_types::compiler::CodeGeneratorRequest;

    let temp = tempfile::tempdir().unwrap();
    let requests = temp.path().join("request.binpb");
    let plugin = stub_plugin(
        &temp.path().join("bin"),
        &requests,
        PROTO3_OPTIONAL_RESPONSE,
    );
    run(trevrpc()
        .arg("generate")
        .arg("--plugin")
        .arg(format!("stub={}", temp.path().join("out").display()))
        .arg("--plugin-path")
        .arg(format!("stub={}", plugin.display()))
        .arg(interop_protos()));
    let by_trevrpc = fs::read(&requests).unwrap();
    // protoc orders file_to_generate as its arguments.
    let files = CodeGeneratorRequest::decode(by_trevrpc.as_slice())
        .unwrap()
        .file_to_generate;
    fs::create_dir_all(temp.path().join("protoc")).unwrap();
    run(Command::new("protoc")
        .current_dir(interop_protos())
        .arg("-I.")
        .arg(format!("-I{}", repo().join("proto").display()))
        .arg(format!("--plugin=protoc-gen-stub={}", plugin.display()))
        .arg(format!(
            "--stub_out={}",
            temp.path().join("protoc").display()
        ))
        .args(&files));
    let by_protoc = fs::read(&requests).unwrap();
    assert!(by_trevrpc == by_protoc, "the request differs from protoc's");
}

/// The file options a language's options set reach its generators in the files that don't
/// declare them, rather than as options, and every generator of the language gets the same.
#[cfg(unix)]
#[test]
fn file_options_reach_the_languages_generators_in_their_requests() {
    use prost_types::compiler::CodeGeneratorRequest;

    let temp = tempfile::tempdir().unwrap();
    let protos = temp.path().join("proto");
    fs::create_dir_all(protos.join("acme/v1")).unwrap();
    fs::write(
        protos.join("acme/v1/a.proto"),
        "syntax = \"proto3\";\npackage acme.v1;\nimport \"own.proto\";\nmessage A { own.Own own = 1; }\n",
    )
    .unwrap();
    fs::write(
        protos.join("own.proto"),
        "syntax = \"proto3\";\npackage own;\noption go_package = \"example.com/own\";\n\
         option java_package = \"org.own\";\nmessage Own {}\n",
    )
    .unwrap();
    let requests = |language: &str, generators: [&str; 2], options: &[&str]| {
        let mut command = trevrpc();
        command
            .current_dir(&protos)
            .arg("generate")
            .arg(format!("--{language}"))
            .arg(temp.path().join("out"));
        for option in options {
            command.arg(format!("--{language}-opt")).arg(option);
        }
        let paths = generators.map(|generator| {
            let request = temp.path().join(format!("{generator}.binpb"));
            let stub = stub_plugin(
                &temp.path().join(generator),
                &request,
                PROTO3_OPTIONAL_RESPONSE,
            );
            command
                .arg("--plugin-path")
                .arg(format!("{generator}={}", stub.display()));
            request
        });
        run(command.arg("."));
        paths.map(|path| CodeGeneratorRequest::decode(fs::read(path).unwrap().as_slice()).unwrap())
    };
    let options = |request: &CodeGeneratorRequest, name: &str| {
        request
            .proto_file
            .iter()
            .find(|file| file.name() == name)
            .unwrap()
            .options
            .clone()
            .unwrap_or_default()
    };

    for request in requests(
        "go",
        ["go", "trevrpc-go"],
        &["go_package_prefix=example.com/gen"],
    ) {
        assert_eq!(request.parameter(), "paths=source_relative");
        assert_eq!(
            options(&request, "acme/v1/a.proto").go_package(),
            "example.com/gen/acme/v1;acmev1"
        );
        assert_eq!(
            options(&request, "own.proto").go_package(),
            "example.com/own"
        );
    }
    for request in requests(
        "kotlin",
        ["java", "trevrpc-kotlin"],
        &[
            "java_package_prefix=com.acme",
            "java_multiple_files",
            "lite",
        ],
    ) {
        let a = options(&request, "acme/v1/a.proto");
        assert_eq!(a.java_package(), "com.acme.acme.v1");
        assert_eq!(a.java_multiple_files, Some(true));
        let own = options(&request, "own.proto");
        assert_eq!(own.java_package(), "org.own");
        assert_eq!(own.java_multiple_files, Some(true));
        assert!(
            !request.parameter().contains("java_"),
            "{}",
            request.parameter()
        );
    }

    // Without the options, the files are as they declare them.
    let [plain, _] = requests(
        "go",
        ["go", "trevrpc-go"],
        &["Macme/v1/a.proto=example.com/a"],
    );
    assert_eq!(options(&plain, "acme/v1/a.proto").go_package, None);
}

/// A plugin generates the files its scope names: the inputs by default, the imports whose messages
/// they use, every import, or every import and the well-known types.
#[cfg(unix)]
#[test]
fn a_plugins_scope_names_the_files_it_generates() {
    use prost_types::compiler::CodeGeneratorRequest;

    let temp = tempfile::tempdir().unwrap();
    let protos = temp.path().join("proto");
    let vendor = temp.path().join("vendor");
    fs::create_dir_all(protos.join("app")).unwrap();
    fs::create_dir_all(vendor.join("lib")).unwrap();
    fs::write(
        protos.join("app/app.proto"),
        "syntax = \"proto3\";\npackage app;\nimport \"lib/used.proto\";\n\
         import \"lib/unused.proto\";\nimport \"google/protobuf/timestamp.proto\";\n\
         import \"trevrpc/options.proto\";\n\
         message App { lib.Used used = 1; google.protobuf.Timestamp at = 2; }\n",
    )
    .unwrap();
    fs::write(
        vendor.join("lib/used.proto"),
        "syntax = \"proto3\";\npackage lib;\nmessage Used {}\n",
    )
    .unwrap();
    fs::write(
        vendor.join("lib/unused.proto"),
        "syntax = \"proto3\";\npackage lib;\nmessage Unused {}\n",
    )
    .unwrap();
    let requests = temp.path().join("request.binpb");
    let stub = stub_plugin(
        &temp.path().join("bin"),
        &requests,
        PROTO3_OPTIONAL_RESPONSE,
    );
    let generated = |scope: Option<&str>| {
        let mut command = trevrpc();
        command
            .current_dir(&protos)
            .args(["generate", "-I"])
            .arg(&vendor)
            .arg("--plugin")
            .arg(format!("stub={}", temp.path().join("out").display()))
            .arg("--plugin-path")
            .arg(format!("stub={}", stub.display()));
        if let Some(scope) = scope {
            command.arg("--plugin-scope").arg(format!("stub={scope}"));
        }
        run(command.arg("."));
        CodeGeneratorRequest::decode(fs::read(&requests).unwrap().as_slice())
            .unwrap()
            .file_to_generate
    };
    assert_eq!(generated(None), ["app/app.proto"]);
    assert_eq!(generated(Some("used")), ["lib/used.proto", "app/app.proto"]);
    let imports = [
        "lib/used.proto",
        "lib/unused.proto",
        "trevrpc/options.proto",
        "app/app.proto",
    ];
    assert_eq!(generated(Some("imports")), imports);
    let all = generated(Some("all"));
    assert!(
        imports.iter().all(|file| all.contains(&(*file).to_owned())),
        "{all:?}"
    );
    assert!(
        all.contains(&"google/protobuf/timestamp.proto".to_owned()),
        "{all:?}"
    );
}

/// protoc's Java generator, which reads the files through `--descriptor_set_in`, writes the classes
/// that the file options a Kotlin option set give them: in edition 2023 as in proto3, a class of
/// its own for each message, in the prefixed package.
#[cfg(unix)]
#[test]
fn protocs_java_generator_reads_the_file_options() {
    let temp = tempfile::tempdir().unwrap();
    let protos = temp.path().join("proto");
    fs::create_dir_all(protos.join("acme")).unwrap();
    fs::write(
        protos.join("acme/old.proto"),
        "syntax = \"proto3\";\npackage acme.old;\nmessage Old {}\n",
    )
    .unwrap();
    fs::write(
        protos.join("acme/new.proto"),
        "edition = \"2023\";\npackage acme.edition;\nimport \"acme/old.proto\";\n\
         message New { acme.old.Old old = 1; }\n",
    )
    .unwrap();
    let stub = stub_plugin(
        &temp.path().join("bin"),
        &temp.path().join("request.binpb"),
        "\\020\\003\\030\\346\\007\\040\\351\\007",
    );
    let out = temp.path().join("out");
    run(trevrpc()
        .current_dir(&protos)
        .args(["generate", "--kotlin"])
        .arg(&out)
        .args([
            "--kotlin-opt",
            "java_package_prefix=com.example,java_multiple_files",
            "--plugin-path",
        ])
        .arg(format!("trevrpc-kotlin={}", stub.display()))
        .arg("."));
    let files: Vec<String> = read_tree(&out)
        .into_keys()
        .map(|path| path.display().to_string())
        .collect();
    for class in [
        "com/example/acme/old/Old.java",
        "com/example/acme/old/OldOrBuilder.java",
        "com/example/acme/edition/New.java",
        "com/example/acme/edition/NewOrBuilder.java",
    ] {
        assert!(files.iter().any(|file| file == class), "{class}: {files:?}");
    }
    let new = fs::read_to_string(out.join("com/example/acme/edition/New.java")).unwrap();
    assert!(new.contains("package com.example.acme.edition;"));
    assert!(new.contains("com.example.acme.old.Old"));
}

/// An editions schema, whose file sets features and imports a message of a proto3 file.
fn editions_schema(dir: &Path) -> PathBuf {
    let protos = dir.join("editions");
    fs::create_dir_all(&protos).unwrap();
    fs::write(
        protos.join("app.proto"),
        r#"edition = "2024";
package app;
import "lib.proto";
import "google/protobuf/timestamp.proto";
option features.field_presence = IMPLICIT;
// An event.
message Event {
  google.protobuf.Timestamp at = 1;
  string name = 2 [features.field_presence = EXPLICIT];
  lib.Shared shared = 3;
  local message Hidden {}
}
service Events {
  rpc Get(Event) returns (Event);
}
"#,
    )
    .unwrap();
    fs::write(
        protos.join("lib.proto"),
        "syntax = \"proto3\";\npackage lib;\nmessage Shared { string name = 1; }\n",
    )
    .unwrap();
    protos
}

/// Editions files compile as protoc compiles them.
#[cfg(unix)]
#[test]
fn editions_compile_as_protoc_compiles_them() {
    let temp = tempfile::tempdir().unwrap();
    let protos = editions_schema(temp.path());
    let descriptors = temp.path().join("trevrpc.binpb");
    run(trevrpc()
        .arg("generate")
        .arg("--descriptor-set-out")
        .arg(&descriptors)
        .arg(&protos));
    let by_protoc = protoc_descriptor_set(&protos, &[], &["app.proto".into(), "lib.proto".into()]);
    assert!(
        fs::read(&descriptors).unwrap() == by_protoc,
        "the descriptors differ from protoc's"
    );
}

/// Editions files go to the generators that support their edition, as protoc checks: buffa and the
/// Rust services, with the codec of the messages that can read editions.
#[cfg(unix)]
#[test]
fn editions_go_to_the_generators_that_support_them() {
    let temp = tempfile::tempdir().unwrap();
    let protos = editions_schema(temp.path());
    let buffa = temp.path().join("buffa");
    run(trevrpc()
        .arg("generate")
        .arg("--plugin")
        .arg(format!("buffa={}", buffa.display()))
        .arg(&protos));
    let messages = read_tree(&buffa);
    assert!(
        messages
            .values()
            .any(|content| String::from_utf8_lossy(content).contains("pub struct Event")),
        "{:?}",
        messages.keys().collect::<Vec<_>>()
    );

    // The Rust services, with the codec of the messages that can read editions.
    let services = temp.path().join("services");
    run(trevrpc()
        .arg("generate")
        .arg("--plugin")
        .arg(format!("trevrpc-rust={}", services.display()))
        .arg("--plugin-opt")
        .arg("trevrpc-rust:codec=buffa")
        .arg(&protos));
    let generated = read_tree(&services);
    let content = String::from_utf8_lossy(&generated[Path::new("app.trevrpc.rs")]);
    assert!(content.contains("pub trait Events"), "{content}");
    assert!(content.contains("::trevrpc::codec::Buffa"), "{content}");
    // With them both, as `--rust` runs them.
    let rust = temp.path().join("rust");
    run(trevrpc()
        .arg("generate")
        .arg("--rust")
        .arg(&rust)
        .arg("--rust-opt")
        .arg("codec=buffa")
        .arg(&protos));
    let tree = read_tree(&rust);
    assert_eq!(
        tree.keys()
            .map(|path| path.to_str().unwrap())
            .collect::<Vec<_>>(),
        ["app.rs", "app.trevrpc.rs", "lib.rs"]
    );
    assert_eq!(
        tree[Path::new("app.trevrpc.rs")],
        generated[Path::new("app.trevrpc.rs")]
    );
}

/// Runs `plugin` on the editions schema `protos`, which must refuse it, and returns its stderr.
#[cfg(unix)]
fn refused_editions(temp: &Path, protos: &Path, plugin: &str, extra: &[&str]) -> String {
    let output = trevrpc()
        .arg("generate")
        .arg("--plugin")
        .arg(format!("{plugin}={}", temp.join(plugin).display()))
        .args(extra)
        .arg(protos)
        .output()
        .unwrap();
    assert!(!output.status.success(), "{plugin} took an editions file");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Editions files don't go to generators that don't support their edition, as protoc checks:
/// prost and a generator that declares nothing or an earlier edition. The services' generator
/// supports the editions, but refuses them with prost's messages, which can't read them: only
/// `codec=buffa` generates for them.
#[cfg(unix)]
#[test]
fn editions_are_refused_by_the_generators_that_dont_support_them() {
    let temp = tempfile::tempdir().unwrap();
    let protos = editions_schema(temp.path());
    let refused =
        |plugin: &str, extra: &[&str]| refused_editions(temp.path(), &protos, plugin, extra);
    let stderr = refused("prost", &[]);
    assert!(
        stderr.contains(
            "app.proto: is an editions file, but code generator prost hasn't been updated to \
             support editions yet"
        ),
        "{stderr}"
    );
    // The services' generator is run, as it supports the edition, and refuses the file itself,
    // with codec=prost, the default, and which says to use buffa's.
    for extra in [&[][..], &["--plugin-opt", "trevrpc-rust:codec=prost"][..]] {
        let stderr = refused("trevrpc-rust", extra);
        assert!(
            stderr.contains("trevrpc-rust: app.proto: is an editions file, which prost can't read"),
            "{stderr}"
        );
        assert!(stderr.contains("use codec=buffa"), "{stderr}");
        assert!(!stderr.contains("hasn't been updated"), "{stderr}");
    }
    let requests = temp.path().join("request.binpb");
    let stub = stub_plugin(
        &temp.path().join("bin"),
        &requests,
        PROTO3_OPTIONAL_RESPONSE,
    );
    let stderr = refused(
        "stub",
        &["--plugin-path", &format!("stub={}", stub.display())],
    );
    assert!(
        stderr.contains("code generator stub hasn't been updated"),
        "{stderr}"
    );
    // EDITION_PROTO2 (998) to EDITION_2023 (1000): minimum_edition (3), maximum_edition (4).
    let stub = stub_plugin(
        &temp.path().join("bin"),
        &requests,
        "\\020\\003\\030\\346\\007\\040\\350\\007",
    );
    let stderr = refused(
        "stub",
        &["--plugin-path", &format!("stub={}", stub.display())],
    );
    assert!(
        stderr.contains(
            "app.proto: is a file using edition 2024, which isn't supported by code generator \
             stub. Please ask the owner of this code generator to add support or switch back to \
             a maximum of edition 2023."
        ),
        "{stderr}"
    );
}

/// The compiler's errors and warnings say where they are, in protoc's format, with the path the
/// file was read from, so that editors can jump to them.
#[test]
fn compile_errors_point_at_the_file_line_and_column() {
    let temp = tempfile::tempdir().unwrap();
    let protos = temp.path().join("proto");
    fs::create_dir_all(&protos).unwrap();
    fs::write(
        protos.join("lib.proto"),
        "syntax = \"proto3\";\npackage lib;\n",
    )
    .unwrap();
    fs::write(
        protos.join("bad.proto"),
        "syntax = \"proto3\";\nimport \"lib.proto\";\nmessage Bad {\n  int32 a = 1\n}\n",
    )
    .unwrap();
    let output = trevrpc()
        .current_dir(temp.path())
        .args(["generate", "--descriptor-set-out", "out.binpb", "proto"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("proto/bad.proto:5:1: Expected \";\"."),
        "{stderr}"
    );
    assert!(
        stderr.contains("trevrpc: failed to compile the protos"),
        "{stderr}"
    );

    fs::write(
        protos.join("bad.proto"),
        "syntax = \"proto3\";\nimport \"lib.proto\";\nmessage Bad {}\n",
    )
    .unwrap();
    let output = run(trevrpc().current_dir(temp.path()).args([
        "generate",
        "--descriptor-set-out",
        "out.binpb",
        "proto",
    ]));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("proto/bad.proto:2:1: warning: Import lib.proto is unused."),
        "{stderr}"
    );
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
        stderr.contains(
            "protoc-gen-go was not found; run again with --install to install it, or install it \
             with `go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`"
        ),
        "{stderr}"
    );
    assert!(stderr.contains("nothing was written"), "{stderr}");
    assert!(!temp.path().join("rust").exists());
}

#[test]
fn a_missing_trevrpc_plugin_says_how_to_install_it() {
    let languages: [(&str, &[&str], &str); 8] = [
        (
            "go",
            &[],
            "run again with --install to install it, or install it with `go install \
             trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@latest`, or pin it in \
             go.mod with `go get -tool trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go`",
        ),
        (
            "js",
            &["--js-opt", "codecs"],
            "run again with --install to install it, or install it with `npm install \
             --save-dev @trevrpc/protoc-gen-trevrpc-js`",
        ),
        (
            "kotlin",
            &[],
            "run again with --install to download the \
             zip.trev.trevrpc:protoc-gen-trevrpc-kotlin:<version>:jdk21 JAR from Maven Central, \
             which runs with `java -jar`, or `nix shell \
             git+https://trev.zip/llc/TrevRPC.git#trevrpc-kotlin`",
        ),
        (
            "py",
            &[],
            "run again with --install to install it, or install it with `uv tool install \
             protoc-gen-trevrpc-py` or `pip install protoc-gen-trevrpc-py`",
        ),
        (
            "swift",
            &[],
            "run again with --install to build it with `swift build` from the newest release of \
             https://github.com/trev-zip/trevrpc-swift, or build it with `swift build -c release \
             --product protoc-gen-trevrpc-swift` in a package that depends on trevrpc-swift; a \
             Swift package or Xcode project can generate its client with trevrpc-swift's \
             TrevRPCGenerator build plugin instead",
        ),
        (
            "erlang",
            &[],
            "run again with --install to install it, or install it with `mix escript.install \
             hex protoc_gen_trevrpc_erlang`",
        ),
        (
            "elixir",
            &[],
            "run again with --install to install it, or install it with `mix escript.install \
             hex protoc_gen_trevrpc_elixir`",
        ),
        (
            "gleam",
            &[],
            "run again with --install in a Gleam project to add it as a dev dependency, or add \
             it with `gleam add --dev protoc_gen_trevrpc_gleam`",
        ),
    ];
    for (language, options, install) in languages {
        let temp = tempfile::tempdir().unwrap();
        let output = trevrpc()
            .current_dir(temp.path())
            .env("PATH", "")
            // No escripts that mix escript.install put in the user's ~/.mix.
            .env("MIX_HOME", temp.path().join("mix"))
            .arg("generate")
            .arg(format!("--{language}"))
            .arg("out")
            .args(options)
            .arg(interop_protos())
            .output()
            .unwrap();
        assert!(!output.status.success(), "{language}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let error = format!(
            "trevrpc: protoc-gen-trevrpc-{language} was not found; {install}, or name it with \
             --plugin-path trevrpc-{language}=PATH\n"
        );
        assert!(stderr.contains(&error), "{language}: {stderr}");
        assert!(
            stderr.ends_with("nothing was written\n"),
            "{language}: {stderr}"
        );
        assert!(!temp.path().join("out").exists(), "{language}");
    }
}

/// A Git repository whose protos the Go, JavaScript and Python generators generate into its Go
/// module, npm package and uv project, with `go`, `npm` and `uv` in `bin` that record how they
/// were run in `installs` and install generators that answer with nothing, and `--version` with
/// the version they were installed at, and `cat`, `mkdir` and `chmod`, which they run, as all of
/// `PATH`, so that no other generator is found.
#[cfg(unix)]
struct Installs {
    _temp: tempfile::TempDir,
    repo: PathBuf,
    bin: PathBuf,
    log: PathBuf,
}

#[cfg(unix)]
impl Installs {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        fs::create_dir_all(repo.join(".git")).unwrap();
        copy_interop_protos(&repo.join("proto"));
        // The Go runtime, required, pins protoc-gen-trevrpc-go to its version; protobuf, not
        // required, leaves protoc-gen-go at the latest.
        fs::write(
            repo.join("go.mod"),
            "module example.com/app\n\ngo 1.24\n\nrequire trev.zip/llc/trevrpc/trevrpc-go v1.14.1\n",
        )
        .unwrap();
        fs::write(repo.join("package.json"), "{}").unwrap();
        fs::write(repo.join("pyproject.toml"), "").unwrap();
        fs::write(repo.join("uv.lock"), "").unwrap();
        let bin = temp.path().join("bin");
        link_tools(&bin, &["cat", "mkdir", "chmod"]);
        // The generator that the package managers install copies of.
        let generator = temp.path().join("generator");
        write_executable(&generator, NOTHING_GENERATOR);
        let log = temp.path().join("installs");
        let (generator, log) = (generator.display(), log.display());
        // Writes the generator NAME, at VERSION, to PATH: it answers `--version` as TrevRPC's
        // generators do, and anything else as the generator does.
        let install = format!(
            "install() {{ printf '#!/bin/sh\\n[ \"$1\" = --version ] && echo \"%s %s\" && exit 0\\n\
             exec \"{generator}\"\\n' \"$1\" \"$2\" > \"$3\"; chmod +x \"$3\"; }}\n"
        );
        // Each records how it was run, then installs: `go get -tool PACKAGE@VERSION` pins it, and
        // `go tool PACKAGE` runs it; npm takes `PACKAGE[@VERSION]`, uv `PACKAGE[==VERSION]`.
        let tools = [
            (
                "go",
                format!(
                    "#!/bin/sh\n{install}case $1 in\n\
                     get) echo \"$PWD go $*\" >> \"{log}\"; echo \"tool ${{3%@*}}\" >> go.mod\n\
                     path=${{3%@*}}; version=${{3##*@}}; mkdir -p .tools\n\
                     install \"${{path##*/}}\" \"${{version#v}}\" \".tools/${{path##*/}}\" ;;\n\
                     tool) name=${{2##*/}}; shift 2; exec \"$PWD/.tools/$name\" \"$@\" ;;\nesac\n"
                ),
            ),
            (
                "npm",
                format!(
                    "#!/bin/sh\n{install}echo \"$PWD npm $*\" >> \"{log}\"\nmkdir -p node_modules/.bin\n\
                     spec=${{3##*/}}; name=${{spec%@*}}; version=\n\
                     case $spec in *@*) version=${{spec##*@}} ;; esac\n\
                     install \"$name\" \"$version\" \"node_modules/.bin/$name\"\n"
                ),
            ),
            (
                "uv",
                format!(
                    "#!/bin/sh\n{install}echo \"$PWD uv $*\" >> \"{log}\"\nmkdir -p .venv/bin\n\
                     name=${{3%%==*}}; version=\n\
                     case $3 in *==*) version=${{3##*==}} ;; esac\n\
                     install \"$name\" \"$version\" \".venv/bin/$name\"\n"
                ),
            ),
        ];
        for (name, script) in tools {
            write_executable(&bin.join(name), &script);
        }
        let log = temp.path().join("installs");
        Self {
            _temp: temp,
            repo,
            bin,
            log,
        }
    }

    /// `trevrpc generate` of Go, JavaScript with its codecs and Python, with `args`.
    fn generate(&self, args: &[&str]) -> Output {
        trevrpc()
            .current_dir(&self.repo)
            .env("PATH", &self.bin)
            .args([
                "generate", "--go", "gen/go", "--js", "gen/js", "--js-opt", "codecs",
            ])
            .args(["--python", "gen/py"])
            .args(args)
            .arg("proto")
            .output()
            .unwrap()
    }

    /// How the package managers were run: in which directory, with what.
    fn log(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }
}

#[cfg(unix)]
#[test]
fn install_installs_the_missing_generators_into_the_project() {
    let installs = Installs::new();
    let output = installs.generate(&["--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let repo = installs.repo.display();
    assert_eq!(
        installs.log(),
        format!(
            "{repo} go get -tool google.golang.org/protobuf/cmd/protoc-gen-go@latest\n\
             {repo} go get -tool trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@v1.14.1\n\
             {repo} npm install --save-dev @bufbuild/protoc-gen-es\n\
             {repo} npm install --save-dev @trevrpc/protoc-gen-trevrpc-js\n\
             {repo} uv add --dev protoc-gen-py\n\
             {repo} uv add --dev protoc-gen-trevrpc-py\n"
        )
    );
    assert!(
        stderr.contains(&format!(
            "trevrpc: installing protoc-gen-es with `npm install --save-dev \
             @bufbuild/protoc-gen-es` in {repo}\n"
        )),
        "{stderr}"
    );
    // Installed, they are found the next time.
    let output = installs.generate(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(installs.log().lines().count(), 6);
}

/// On a terminal, trevrpc asks before it installs each generator, and installs those the user
/// agrees to.
#[cfg(unix)]
#[test]
fn on_a_terminal_each_install_is_asked_first() {
    use std::io::{Read, Write};

    use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};

    let installs = Installs::new();
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&master).unwrap();
    unlockpt(&master).unwrap();
    let terminal = fs::File::options()
        .read(true)
        .write(true)
        .open(ptsname(&master, Vec::new()).unwrap().to_str().unwrap())
        .unwrap();
    let mut child = trevrpc()
        .current_dir(&installs.repo)
        .env("PATH", &installs.bin)
        .args([
            "generate", "--go", "gen/go", "--js", "gen/js", "--js-opt", "codecs",
        ])
        .args(["--python", "gen/py", "proto"])
        .stdin(terminal.try_clone().unwrap())
        .stderr(terminal)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut master = fs::File::from(master);
    // The answers for protoc-gen-go, -trevrpc-go, -es, -trevrpc-js, -py and -trevrpc-py, then the
    // end of the input (^D), so that a question too many is a no rather than a hang.
    master.write_all(b"\ny\nn\nY\nyes\nno\n\x04").unwrap();
    // Everything the terminal shows, until trevrpc exits and it closes, when reading fails.
    let mut shown = Vec::new();
    let mut buffer = [0; 4096];
    while let Ok(read @ 1..) = master.read(&mut buffer) {
        shown.extend_from_slice(&buffer[..read]);
    }
    let status = child.wait().unwrap();
    let shown = String::from_utf8_lossy(&shown);
    assert!(!status.success(), "{shown}");
    let repo = installs.repo.display();
    assert!(
        shown.contains(&format!(
            "trevrpc: protoc-gen-es was not found. Install it with `npm install --save-dev \
             @bufbuild/protoc-gen-es` in {repo}? [Y/n] "
        )),
        "{shown}"
    );
    assert_eq!(
        installs.log(),
        format!(
            "{repo} go get -tool google.golang.org/protobuf/cmd/protoc-gen-go@latest\n\
             {repo} go get -tool trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@v1.14.1\n\
             {repo} npm install --save-dev @trevrpc/protoc-gen-trevrpc-js\n\
             {repo} uv add --dev protoc-gen-py\n"
        )
    );
    // Those it didn't install fail as they would have.
    assert!(
        shown.contains("trevrpc: protoc-gen-es was not found; run again with --install"),
        "{shown}"
    );
    assert!(
        shown.contains("trevrpc: protoc-gen-trevrpc-py was not found; run again with --install"),
        "{shown}"
    );
}

#[cfg(unix)]
#[test]
fn without_install_or_a_terminal_nothing_is_installed() {
    let installs = Installs::new();
    // Not a terminal: the command's input and error output are pipes.
    let output = installs.generate(&[]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "trevrpc: protoc-gen-es was not found; run again with --install to install it, or \
             install it with `npm install --save-dev @bufbuild/protoc-gen-es`"
        ),
        "{stderr}"
    );
    assert_eq!(installs.log(), "");
}

#[cfg(unix)]
#[test]
fn a_failed_install_stops_the_run() {
    let installs = Installs::new();
    write_executable(
        &installs.bin.join("npm"),
        "#!/bin/sh\necho npm is broken >&2\nexit 3\n",
    );
    let output = installs.generate(&["--install"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.ends_with(&format!(
            "npm is broken\ntrevrpc: installing protoc-gen-es: `npm install --save-dev \
             @bufbuild/protoc-gen-es` in {} failed (exit status: 3)\n",
            installs.repo.display()
        )),
        "{stderr}"
    );
    assert!(!installs.repo.join("gen").exists());
}

/// A Go generator installed at the version go.mod requires of its module that fails names the
/// version, which may not provide it.
#[cfg(unix)]
#[test]
fn a_failed_install_at_the_required_version_names_it() {
    let installs = Installs::new();
    write_executable(
        &installs.bin.join("go"),
        "#!/bin/sh\ncase $3 in\n*@latest) ;;\n*) exit 1 ;;\nesac\necho \"tool ${3%@*}\" >> go.mod\n",
    );
    let output = installs.generate(&["--install"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.ends_with(&format!(
            "trevrpc: installing protoc-gen-trevrpc-go: `go get -tool \
             trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@v1.14.1` in {} failed \
             (exit status: 1); v1.14.1 is the version go.mod requires of its module: if that \
             version doesn't provide it, upgrade the module, or run `go get -tool \
             trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@latest` there\n",
            installs.repo.display()
        )),
        "{stderr}"
    );
}

/// With a `TrevRPC` version pinned, `TrevRPC`'s generators are installed at it, and the others as their
/// package managers choose.
#[cfg(unix)]
#[test]
fn a_pinned_version_installs_trevrpcs_generators_at_it() {
    let installs = Installs::new();
    let output = installs.generate(&["--trevrpc-version", "1.15.0", "--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let repo = installs.repo.display();
    assert_eq!(
        installs.log(),
        format!(
            "{repo} go get -tool google.golang.org/protobuf/cmd/protoc-gen-go@latest\n\
             {repo} go get -tool trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@v1.15.0\n\
             {repo} npm install --save-dev @bufbuild/protoc-gen-es\n\
             {repo} npm install --save-dev @trevrpc/protoc-gen-trevrpc-js@1.15.0\n\
             {repo} uv add --dev protoc-gen-py\n\
             {repo} uv add --dev protoc-gen-trevrpc-py==1.15.0\n"
        )
    );
    // The Go runtime that go.mod requires isn't at it.
    assert!(
        stderr.contains(&format!(
            "trevrpc: warning: trev.zip/llc/trevrpc/trevrpc-go ({repo}/go.mod) is 1.14.1, but \
             TrevRPC 1.15.0 is pinned; run `trevrpc validate` for every version\n"
        )),
        "{stderr}"
    );

    // Pinned to another version, those found at the one before are installed at it.
    let output = installs.generate(&["--trevrpc-version", "1.16.0", "--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "trevrpc: installing protoc-gen-trevrpc-js 1.16.0, in place of 1.15.0, with `npm \
             install --save-dev @trevrpc/protoc-gen-trevrpc-js@1.16.0` in {repo}\n"
        )),
        "{stderr}"
    );
    let log = installs.log();
    let reinstalled: Vec<&str> = log.lines().skip(6).collect();
    assert_eq!(
        reinstalled,
        [
            format!(
                "{repo} go get -tool trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@v1.16.0"
            ),
            format!("{repo} npm install --save-dev @trevrpc/protoc-gen-trevrpc-js@1.16.0"),
            format!("{repo} uv add --dev protoc-gen-trevrpc-py==1.16.0"),
        ]
    );

    // Without --install or a terminal, they run as they are, with a warning.
    let output = installs.generate(&["--trevrpc-version", "1.17.0"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(installs.log().lines().count(), 9);
    assert!(
        stderr.contains(&format!(
            "trevrpc: warning: protoc-gen-trevrpc-py ({repo}/.venv/bin/protoc-gen-trevrpc-py) is \
             1.16.0, but TrevRPC 1.17.0 is pinned"
        )),
        "{stderr}"
    );
}

/// Only `TrevRPC`'s generators are asked their version: another, such as protoc-gen-es, runs only to
/// generate, with a pin or without.
#[cfg(unix)]
#[test]
fn other_generators_are_not_asked_their_version() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    fs::create_dir_all(repo.join(".git")).unwrap();
    copy_interop_protos(&repo.join("proto"));
    let bin = temp.path().join("bin");
    link_tools(&bin, &["cat"]);
    let runs = temp.path().join("runs");
    write_executable(
        &bin.join("protoc-gen-es"),
        &format!(
            "#!/bin/sh\necho \"es $*\" >> \"{}\"\ncat > /dev/null\nprintf '\\020\\001'\n",
            runs.display()
        ),
    );
    // With --install, which asks the versions of the generators found.
    for args in [&[][..], &["--trevrpc-version", "1.14.1"]] {
        let output = trevrpc()
            .current_dir(&repo)
            .env("PATH", &bin)
            .args(["generate", "--install", "--js", "gen"])
            .args(args)
            .arg("proto")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    // Each run once, without arguments.
    assert_eq!(fs::read_to_string(&runs).unwrap(), "es \nes \n");
}

/// `trevrpc validate` of the Go, JavaScript and Python of [`Installs`], with `args`.
#[cfg(unix)]
fn validate(installs: &Installs, args: &[&str]) -> Output {
    trevrpc()
        .current_dir(&installs.repo)
        .env("PATH", &installs.bin)
        .args([
            "validate", "--go", "gen/go", "--js", "gen/js", "--js-opt", "codecs",
        ])
        .args(["--python", "gen/py"])
        .args(args)
        .output()
        .unwrap()
}

/// `trevrpc validate` lists the versions of `TrevRPC`'s generators and runtimes, and fails when one
/// is at another than the pinned one, or without a pin, than most.
#[cfg(unix)]
#[test]
fn validate_checks_generators_and_runtimes_against_one_version() {
    let installs = Installs::new();
    let output = installs.generate(&["--trevrpc-version", "1.14.1", "--install"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let repo = installs.repo.display();
    let output = validate(&installs, &[]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        stdout,
        format!(
            "TrevRPC 1.14.1, as most are at (pin a version with `version` in trevrpc.toml)\n  \
             go      protoc-gen-trevrpc-go            1.14.1    ok  go tool in {repo}\n  \
             go      trev.zip/llc/trevrpc/trevrpc-go  1.14.1    ok  {repo}/go.mod\n  \
             js      protoc-gen-trevrpc-js            1.14.1    ok  {repo}/node_modules/.bin/protoc-gen-trevrpc-js\n  \
             js      @trevrpc/trevrpc-js              -         not found\n  \
             python  protoc-gen-trevrpc-py            1.14.1    ok  {repo}/.venv/bin/protoc-gen-trevrpc-py\n  \
             python  trevrpc                          -         not found\n"
        )
    );

    // A runtime locked at another version fails it.
    fs::write(
        installs.repo.join("package-lock.json"),
        r#"{"packages":{"node_modules/@trevrpc/trevrpc-js":{"version":"1.13.0"}}}"#,
    )
    .unwrap();
    let output = validate(&installs, &["--trevrpc-version", "1.14.1"]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{stdout}");
    assert!(
        stdout.starts_with("TrevRPC 1.14.1, as pinned\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!(
            "@trevrpc/trevrpc-js              1.13.0    expected 1.14.1  {repo}/package-lock.json\n"
        )),
        "{stdout}"
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: 1 generator or runtime is out of sync\n"
    );
}

/// The version of the Rust services' generator built into the binary: trevrpc-rust's.
fn builtin_version() -> String {
    let manifest =
        fs::read_to_string(repo().join("trevrpc-rust/crates/protoc-gen-trevrpc-rust/Cargo.toml"))
            .unwrap();
    manifest
        .parse::<toml::Table>()
        .unwrap()
        .get("package")
        .and_then(|package| package.get("version"))
        .and_then(toml::Value::as_str)
        .unwrap()
        .to_owned()
}

/// Writes a cargo to `cargo` that records how it was run in `log` and installs, into --root, a
/// generator that answers --version with 0.0.1, and a request with `rust.txt`, holding `from
/// cargo`, and its support for proto3 optional fields.
#[cfg(unix)]
fn fake_cargo(cargo: &Path, log: &Path) {
    write_executable(
        cargo,
        &format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\nwhile [ \"$1\" != --root ]; do shift; done\n\
             mkdir -p \"$2/bin\"\n\
             printf '#!/bin/sh\\n[ \"$1\" = --version ] && echo \"protoc-gen-trevrpc-rust 0.0.1\" && exit 0\\n\
             cat > /dev/null\\nprintf %s\\n' \"'\\\\020\\\\001\\\\172\\\\026\\\\012\\\\010rust.txt\\\\172\\\\012from cargo'\" \\\n\
             > \"$2/bin/protoc-gen-trevrpc-rust\"\nchmod +x \"$2/bin/protoc-gen-trevrpc-rust\"\n",
            log.display()
        ),
    );
}

/// A version pinned in trevrpc.toml other than the built-in Rust services' generator's is built
/// from its crate with cargo install into the cache, and runs from there; the built-in one's runs
/// built in.
#[cfg(unix)]
#[test]
fn a_pinned_rust_generator_is_built_with_cargo_install() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    fs::create_dir_all(repo.join(".git")).unwrap();
    copy_interop_protos(&repo.join("proto"));
    let config = |version: &str| {
        fs::write(
            repo.join("trevrpc.toml"),
            format!("version = \"{version}\"\ninputs = [\"proto\"]\n\n[rust]\nout = \"gen\"\n"),
        )
        .unwrap();
    };
    config("0.0.1");
    let bin = temp.path().join("bin");
    link_tools(&bin, &["cat", "mkdir", "chmod"]);
    let log = temp.path().join("cargo");
    let cache = temp.path().join("cache");
    fake_cargo(&bin.join("cargo"), &log);
    let generate = |args: &[&str]| {
        trevrpc()
            .current_dir(&repo)
            .env("PATH", &bin)
            .env("TREVRPC_CACHE_DIR", &cache)
            .arg("generate")
            .args(args)
            .output()
            .unwrap()
    };
    let output = generate(&["--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let dir = cache.join("cargo/protoc-gen-trevrpc-rust");
    assert!(
        stderr.contains(&format!(
            "trevrpc: installing protoc-gen-trevrpc-rust by building release 0.0.1 of the \
             protoc-gen-trevrpc-rust crate with `cargo install` into {}\n",
            dir.display()
        )),
        "{stderr}"
    );
    let args = fs::read_to_string(&log).unwrap();
    assert!(
        args.starts_with(&format!(
            "install --locked --quiet --version =0.0.1 --root {}/.trevrpc-",
            dir.display()
        )) && args.ends_with(" protoc-gen-trevrpc-rust\n"),
        "{args}"
    );
    assert_eq!(
        fs::read_to_string(repo.join("gen/rust.txt")).unwrap(),
        "from cargo"
    );
    // prost's messages are still built in.
    assert!(
        fs::read_dir(repo.join("gen"))
            .unwrap()
            .any(|entry| entry.unwrap().file_name() != "rust.txt")
    );

    // Built, it runs from the cache the next time, without cargo, and validate finds its version.
    fs::remove_file(bin.join("cargo")).unwrap();
    fs::remove_file(repo.join("gen/rust.txt")).unwrap();
    let output = generate(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(repo.join("gen/rust.txt").is_file());
    let output = trevrpc()
        .current_dir(&repo)
        .env("PATH", &bin)
        .env("TREVRPC_CACHE_DIR", &cache)
        .arg("validate")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(
        stdout.contains(&format!(
            "rust  protoc-gen-trevrpc-rust  0.0.1     ok  {}/0.0.1/bin/protoc-gen-trevrpc-rust",
            dir.display()
        )),
        "{stdout}"
    );

    // Pinned to its own version, the built-in one runs.
    let builtin = builtin_version();
    config(&builtin);
    fs::remove_file(repo.join("gen/rust.txt")).unwrap();
    let output = generate(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!repo.join("gen/rust.txt").exists());
}

/// A Git repository with a Gleam project, whose files the Erlang family's generators generate,
/// with `mix` and `gleam` in `bin` that record how they were run in `runs`, and `cat`, `mkdir`
/// and `chmod`, which they run, as all of `PATH`: `mix escript.install` installs a generator that
/// answers with nothing into `MIX_HOME`'s escripts, `gleam add --dev` adds the package to
/// gleam.toml, and `gleam run` runs that generator, which, as one from before `--version`, prints
/// nothing for it.
#[cfg(unix)]
struct Beam {
    temp: tempfile::TempDir,
    bin: PathBuf,
    runs: PathBuf,
}

#[cfg(unix)]
impl Beam {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        fs::create_dir_all(repo.join(".git")).unwrap();
        copy_interop_protos(&repo.join("proto"));
        fs::write(
            repo.join("gleam.toml"),
            "name = \"app\"\nversion = \"1.0.0\"\n",
        )
        .unwrap();
        let bin = temp.path().join("bin");
        // tr, which the mix below runs, besides cat, mkdir and chmod.
        link_tools(&bin, &["cat", "mkdir", "chmod", "tr"]);
        let generator = temp.path().join("generator");
        write_executable(&generator, NOTHING_GENERATOR);
        let runs = temp.path().join("runs");
        let (generator_path, log) = (generator.display(), runs.display());
        let tools = [
            (
                "mix",
                format!(
                    "#!/bin/sh\necho \"$PWD mix $*\" >> \"{log}\"\nmkdir -p \"$MIX_HOME/escripts\"\n\
                     escript=\"$MIX_HOME/escripts/$(echo \"$3\" | tr _ -)\"\n\
                     cat \"{generator_path}\" > \"$escript\"\nchmod +x \"$escript\"\n"
                ),
            ),
            (
                "gleam",
                format!(
                    "#!/bin/sh\necho \"$PWD gleam $*\" >> \"{log}\"\ncase $1 in\n\
                     add) package=${{3%@*}}; case $(cat gleam.toml) in *\"$package =\"*) ;; *)\n\
                     printf '\\n[dev-dependencies]\\n%s = \">= 1.0.0 and < 2.0.0\"\\n' \"$package\" >> gleam.toml ;; esac ;;\n\
                     run) eval \"response=\\${{$#}}\"; [ \"$response\" = --version ] && exit 0\n\
                     exec \"{generator_path}\" > \"$response\" ;;\nesac\n"
                ),
            ),
        ];
        for (name, script) in tools {
            write_executable(&bin.join(name), &script);
        }
        Self { temp, bin, runs }
    }

    fn repo(&self) -> PathBuf {
        self.temp.path().join("repo")
    }

    fn mix_home(&self) -> PathBuf {
        self.temp.path().join("mix")
    }

    /// `trevrpc generate` of Erlang, Elixir and Gleam, with `args`.
    fn generate(&self, args: &[&str]) -> Output {
        trevrpc()
            .current_dir(self.repo())
            .env("PATH", &self.bin)
            .env("MIX_HOME", self.mix_home())
            .args(["generate", "--erlang", "gen/erl", "--elixir", "gen/ex"])
            .args(["--gleam", "src/gen"])
            .args(args)
            .arg("proto")
            .output()
            .unwrap()
    }

    fn runs(&self) -> String {
        fs::read_to_string(&self.runs).unwrap_or_default()
    }
}

#[cfg(unix)]
#[test]
fn install_installs_the_erlang_familys_generators_with_mix_and_gleam() {
    let beam = Beam::new();
    let output = beam.generate(&["--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let repo = beam.repo();
    let repo = repo.display();
    // mix escript.install installs the escripts for the user, and gleam add --dev adds the Gleam
    // generator to the project, where gleam run runs it, first for its version.
    // The response file's path follows gleam run's arguments.
    let runs = beam.runs();
    assert!(runs.ends_with("/response.binpb\n"), "{runs}");
    assert_eq!(
        runs.rsplit_once(' ').unwrap().0,
        format!(
            "{repo} mix escript.install hex protoc_gen_trevrpc_erlang --force\n\
             {repo} gleam add --dev protoc_gen_trevrpc_gleam\n\
             {repo} mix escript.install hex protoc_gen_trevrpc_elixir --force\n\
             {repo} gleam run --target erlang --no-print-progress -m protoc_gen_trevrpc_gleam/run -- --version\n\
             {repo} gleam run --target erlang --no-print-progress -m protoc_gen_trevrpc_gleam/run --"
        )
    );
    assert!(!beam.repo().join("--version").exists());
    assert!(
        stderr.contains(&format!(
            "trevrpc: installing protoc-gen-trevrpc-gleam with `gleam add --dev \
             protoc_gen_trevrpc_gleam` in {repo}\n"
        )),
        "{stderr}"
    );
    assert!(
        beam.mix_home()
            .join("escripts/protoc-gen-trevrpc-erlang")
            .is_file()
    );

    // Installed, they are found the next time: the escripts in MIX_HOME, and the Gleam generator
    // as the project's dependency.
    let output = beam.generate(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let last = beam.runs().lines().last().unwrap().to_owned();
    assert!(
        last.starts_with(&format!(
            "{repo} gleam run --target erlang --no-print-progress -m protoc_gen_trevrpc_gleam/run -- "
        )),
        "{last}"
    );
    assert_eq!(beam.runs().lines().count(), 7);
}

/// With a pin, generators whose version can't be told, as the Erlang family's from before
/// `--version`, are installed at it, and `trevrpc validate` fails on them.
#[cfg(unix)]
#[test]
fn a_pin_reinstalls_generators_whose_version_cant_be_told() {
    let beam = Beam::new();
    let output = beam.generate(&["--install"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let installed = beam.runs().lines().count();
    let output = beam.generate(&["--trevrpc-version", "1.15.0", "--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let repo = beam.repo();
    let repo = repo.display();
    assert!(
        stderr.contains(
            "trevrpc: installing protoc-gen-trevrpc-erlang 1.15.0, in place of one whose version \
             can't be told, with `mix escript.install hex protoc_gen_trevrpc_erlang 1.15.0 --force`"
        ),
        "{stderr}"
    );
    let runs = beam.runs();
    let reinstalls: Vec<&str> = runs
        .lines()
        .skip(installed)
        .filter(|run| !run.contains(" gleam run "))
        .collect();
    assert_eq!(
        reinstalls,
        [
            format!("{repo} mix escript.install hex protoc_gen_trevrpc_erlang 1.15.0 --force"),
            format!("{repo} gleam add --dev protoc_gen_trevrpc_gleam@1.15.0"),
            format!("{repo} mix escript.install hex protoc_gen_trevrpc_elixir 1.15.0 --force"),
        ]
    );
    // Still unknown, as these fakes print no version: validate fails on them with the pin, and
    // lists them without it.
    let validate = |args: &[&str]| {
        trevrpc()
            .current_dir(beam.repo())
            .env("PATH", &beam.bin)
            .env("MIX_HOME", beam.mix_home())
            .args(["validate", "--erlang", "gen/erl", "--elixir", "gen/ex"])
            .args(["--gleam", "src/gen"])
            .args(args)
            .output()
            .unwrap()
    };
    let output = validate(&["--trevrpc-version", "1.15.0"]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{stdout}");
    assert!(stdout.contains("unknown, expected 1.15.0"), "{stdout}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: 3 generators and runtimes are out of sync\n"
    );
    let output = validate(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[cfg(unix)]
#[test]
fn the_gleam_generator_is_installed_only_into_a_gleam_project() {
    let beam = Beam::new();
    fs::remove_file(beam.repo().join("gleam.toml")).unwrap();
    let output = trevrpc()
        .current_dir(beam.repo())
        .env("PATH", &beam.bin)
        .env("MIX_HOME", beam.mix_home())
        .args(["generate", "--gleam", "src/gen", "--install", "proto"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "trevrpc: can't install protoc-gen-trevrpc-gleam: it runs in a Gleam project, but \
             neither the output directory nor the current directory is in one\n"
        ),
        "{stderr}"
    );
    assert_eq!(beam.runs(), "");
}

/// A Maven repository with the Kotlin generator's version metadata, a JAR of `RELEASE`, and its
/// checksum, served one request per connection at its `TREVRPC_MAVEN_URL`, which counts the
/// requests it gets.
#[cfg(unix)]
mod maven {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use sha1::{Digest, Sha1};

    pub const RELEASE: &str = "1.14.1";
    const DIR: &str = "/zip/trev/trevrpc/protoc-gen-trevrpc-kotlin";

    /// The "JAR", which the fake java runs with sh: a generator that answers with one file,
    /// `kotlin.txt`, holding `from the jar`, and its support for proto3 optional fields.
    pub const JAR: &[u8] = b"cat > /dev/null\n\
        printf '\\020\\001\\172\\032\\012\\012kotlin.txt\\172\\014from the jar'\n";

    pub struct Repository {
        pub url: String,
        pub requests: Arc<AtomicUsize>,
    }

    /// Starts the repository, which sends `checksum` as the JAR's, or its own.
    pub fn start(checksum: Option<&str>) -> Repository {
        let sha1 = Sha1::digest(JAR)
            .iter()
            .fold(String::new(), |mut hex, byte| {
                let _ = write!(hex, "{byte:02x}");
                hex
            });
        let jar = format!("{DIR}/{RELEASE}/protoc-gen-trevrpc-kotlin-{RELEASE}-jdk21.jar");
        let files: BTreeMap<String, Vec<u8>> = [
            (
                format!("{DIR}/maven-metadata.xml"),
                format!(
                    "<metadata><versioning><latest>{RELEASE}</latest><release>{RELEASE}</release>\
                     </versioning></metadata>"
                )
                .into_bytes(),
            ),
            (
                format!("{jar}.sha1"),
                checksum.unwrap_or(&sha1).as_bytes().to_vec(),
            ),
            (jar, JAR.to_vec()),
        ]
        .into_iter()
        .collect();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&requests);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                counted.fetch_add(1, Ordering::SeqCst);
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let path = line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_owned();
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).unwrap();
                    if header.trim().is_empty() {
                        break;
                    }
                }
                let (status, body) = files
                    .get(&path)
                    .map_or(("404 Not Found", &b""[..]), |body| ("200 OK", body));
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(body);
            }
        });
        Repository { url, requests }
    }
}

/// A project that generates Swift with `bin` as all of `PATH`, which holds a protoc-gen-swift that
/// generates nothing, `cat`, `cp` and `mkdir`, and, with `tools`, a git whose remote has the
/// release tags v1.2.0 and v1.10.0 and a swift that builds `protoc-gen-trevrpc-swift` as a generator
/// that writes `swift.txt`, holding `from source`. Both record how they were run in `runs`.
#[cfg(unix)]
struct Swift {
    temp: tempfile::TempDir,
    bin: PathBuf,
    cache: PathBuf,
    runs: PathBuf,
}

#[cfg(unix)]
impl Swift {
    const REPOSITORY: &str = "https://example.com/trevrpc-swift.git";

    fn new(tools: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir_all(temp.path().join("repo/.git")).unwrap();
        copy_interop_protos(&temp.path().join("repo/proto"));
        let bin = temp.path().join("bin");
        link_tools(&bin, &["cat", "cp", "mkdir"]);
        let runs = temp.path().join("runs");
        // The generator that the fake swift builds: it answers with `swift.txt` and its support for
        // proto3 optional fields.
        let generator = temp.path().join("generator");
        write_executable(
            &generator,
            "#!/bin/sh\ncat > /dev/null\n\
             printf '\\020\\001\\172\\030\\012\\011swift.txt\\172\\013from source'\n",
        );
        let mut scripts = vec![("protoc-gen-swift", NOTHING_GENERATOR.to_owned())];
        if tools {
            let runs = runs.display();
            scripts.push((
                "git",
                format!(
                    "#!/bin/sh\necho \"git $*\" >> \"{runs}\"\n\
                     case \"$1\" in\n\
                     ls-remote) printf '1111111111111111111111111111111111111111\\trefs/tags/v1.2.0\\n\
                     2222222222222222222222222222222222222222\\trefs/tags/v1.10.0\\n' ;;\n\
                     -c) for last; do :; done; mkdir -p \"$last\" ;;\n\
                     *) exit 9 ;;\n\
                     esac\n"
                ),
            ));
            scripts.push((
                "swift",
                format!(
                    "#!/bin/sh\necho \"swift $*\" >> \"{runs}\"\n\
                     while [ $# -gt 0 ]; do\n\
                     case \"$1\" in\n\
                     --scratch-path) scratch=$2; shift ;;\n\
                     --product) product=$2; shift ;;\n\
                     --show-bin-path) echo \"$scratch/release\"; exit 0 ;;\n\
                     esac\n\
                     shift\n\
                     done\n\
                     mkdir -p \"$scratch/release\"\n\
                     cp \"{}\" \"$scratch/release/$product\"\n",
                    generator.display()
                ),
            ));
        }
        for (name, script) in scripts {
            write_executable(&bin.join(name), &script);
        }
        let cache = temp.path().join("cache");
        Self {
            temp,
            bin,
            cache,
            runs,
        }
    }

    fn repo(&self) -> PathBuf {
        self.temp.path().join("repo")
    }

    /// The generator built from v1.10.0 in the cache.
    fn built(&self) -> PathBuf {
        self.cache
            .join("swift/protoc-gen-trevrpc-swift/1.10.0/protoc-gen-trevrpc-swift")
    }

    /// `trevrpc generate --swift gen` with `args`.
    fn generate(&self, args: &[&str]) -> Output {
        trevrpc()
            .current_dir(self.repo())
            .env("PATH", &self.bin)
            .env("TREVRPC_CACHE_DIR", &self.cache)
            .env("TREVRPC_SWIFT_GIT_URL", Self::REPOSITORY)
            .args(["generate", "--swift", "gen"])
            .args(args)
            .arg("proto")
            .output()
            .unwrap()
    }
}

#[cfg(unix)]
#[test]
fn install_builds_the_swift_generator_from_its_newest_release() {
    let swift = Swift::new(true);
    let output = swift.generate(&["--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "trevrpc: installing protoc-gen-trevrpc-swift by building it with `swift build` from \
             the newest release of {} into {}\n",
            Swift::REPOSITORY,
            swift.cache.join("swift/protoc-gen-trevrpc-swift").display()
        )),
        "{stderr}"
    );
    assert_eq!(
        fs::read_to_string(swift.repo().join("gen/swift.txt")).unwrap(),
        "from source"
    );
    assert!(swift.built().is_file());
    // The newest tag, cloned into and built in a directory beside the versions, which is gone.
    let runs = fs::read_to_string(&swift.runs).unwrap();
    let lines: Vec<&str> = runs.lines().collect();
    assert_eq!(lines.len(), 4, "{runs}");
    assert_eq!(
        lines[0],
        format!("git ls-remote --tags --refs {}", Swift::REPOSITORY)
    );
    let clone = format!(
        "git -c advice.detachedHead=false clone --quiet --depth 1 --branch v1.10.0 {} ",
        Swift::REPOSITORY
    );
    let source = lines[1].strip_prefix(&clone).expect(&runs);
    let dir = swift.cache.join("swift/protoc-gen-trevrpc-swift");
    assert!(
        Path::new(source).starts_with(&dir) && source.ends_with("/source"),
        "{runs}"
    );
    let build = format!("swift build -c release --package-path {source} --scratch-path ");
    assert!(
        lines[2].starts_with(&build) && lines[2].ends_with(" --product protoc-gen-trevrpc-swift"),
        "{runs}"
    );
    assert!(
        lines[3].starts_with(&build) && lines[3].ends_with(" --show-bin-path"),
        "{runs}"
    );
    let versions: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(versions, ["1.10.0"]);

    // Built, it runs from the cache the next time, without git or swift.
    fs::remove_dir_all(swift.repo().join("gen")).unwrap();
    fs::remove_file(swift.bin.join("git")).unwrap();
    fs::remove_file(swift.bin.join("swift")).unwrap();
    let output = swift.generate(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(swift.repo().join("gen/swift.txt").is_file());
}

/// A pinned version builds its own release tag, and only its build runs.
#[cfg(unix)]
#[test]
fn a_pinned_swift_generator_is_built_from_its_release_tag() {
    let swift = Swift::new(true);
    let output = swift.generate(&["--trevrpc-version", "1.2.0", "--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "trevrpc: installing protoc-gen-trevrpc-swift by building it with `swift build` from \
             release 1.2.0 of {}",
            Swift::REPOSITORY
        )),
        "{stderr}"
    );
    let runs = fs::read_to_string(&swift.runs).unwrap();
    assert!(
        runs.contains(&format!(" --branch v1.2.0 {} ", Swift::REPOSITORY)),
        "{runs}"
    );
    let dir = swift.cache.join("swift/protoc-gen-trevrpc-swift");
    let versions: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(versions, ["1.2.0"]);

    // Another pin doesn't run it, and says which release to build.
    let output = swift.generate(&["--trevrpc-version", "1.10.0"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "trevrpc: protoc-gen-trevrpc-swift was not found; run again with --install to build \
             it with `swift build` from release 1.10.0 of {}",
            Swift::REPOSITORY
        )),
        "{stderr}"
    );
    // A release without a tag can't be built.
    let output = swift.generate(&["--trevrpc-version", "1.3.0", "--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!(
            "{} has no release tag v1.3.0 or 1.3.0",
            Swift::REPOSITORY
        )),
        "{stderr}"
    );
}

#[cfg(unix)]
#[test]
fn install_of_the_swift_generator_needs_git_and_swift() {
    let swift = Swift::new(false);
    let output = swift.generate(&["--install"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "trevrpc: can't install protoc-gen-trevrpc-swift: git was not found, which would \
             build it"
        ),
        "{stderr}"
    );
    assert!(!swift.cache.exists());
}

/// A project that generates Kotlin with `bin` as all of `PATH`, which holds a protoc that
/// generates nothing, so that only the Kotlin generator writes, `cat`, and, with `java`, a java
/// that runs its JAR with sh and records how it was run in `runs`.
#[cfg(unix)]
struct Kotlin {
    temp: tempfile::TempDir,
    bin: PathBuf,
    cache: PathBuf,
    runs: PathBuf,
}

#[cfg(unix)]
impl Kotlin {
    fn new(java: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir_all(temp.path().join("repo/.git")).unwrap();
        copy_interop_protos(&temp.path().join("repo/proto"));
        let bin = temp.path().join("bin");
        link_tools(&bin, &["cat"]);
        let runs = temp.path().join("runs");
        let mut scripts = vec![("protoc", "#!/bin/sh\nexit 0\n".to_owned())];
        if java {
            scripts.push((
                "java",
                format!(
                    "#!/bin/sh\necho \"$*\" >> \"{}\"\n[ \"$1\" = -jar ] || exit 9\nexec \"{}\" \"$2\"\n",
                    runs.display(),
                    which("sh").display()
                ),
            ));
        }
        for (name, script) in scripts {
            write_executable(&bin.join(name), &script);
        }
        let cache = temp.path().join("cache");
        Self {
            temp,
            bin,
            cache,
            runs,
        }
    }

    fn repo(&self) -> PathBuf {
        self.temp.path().join("repo")
    }

    /// The JAR of `maven::RELEASE` in the cache.
    fn jar(&self) -> PathBuf {
        self.cache.join(format!(
            "maven/zip.trev.trevrpc/protoc-gen-trevrpc-kotlin/{0}/protoc-gen-trevrpc-kotlin-{0}-jdk21.jar",
            maven::RELEASE
        ))
    }

    /// `trevrpc generate --kotlin gen` with `args`, from `repository`.
    fn generate(&self, repository: &maven::Repository, args: &[&str]) -> Output {
        trevrpc()
            .current_dir(self.repo())
            .env("PATH", &self.bin)
            .env("TREVRPC_CACHE_DIR", &self.cache)
            .env("TREVRPC_MAVEN_URL", &repository.url)
            .env_remove("JAVA_HOME")
            .args(["generate", "--kotlin", "gen"])
            .args(args)
            .arg("proto")
            .output()
            .unwrap()
    }
}

#[cfg(unix)]
#[test]
fn install_downloads_the_kotlin_generator_and_runs_it_with_java() {
    use std::sync::atomic::Ordering;

    let kotlin = Kotlin::new(true);
    let repository = maven::start(None);
    let output = kotlin.generate(&repository, &["--install"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "trevrpc: installing protoc-gen-trevrpc-kotlin by downloading the newest release of \
             zip.trev.trevrpc:protoc-gen-trevrpc-kotlin (jdk21 JAR) from Maven Central into {}\n",
            kotlin
                .cache
                .join("maven/zip.trev.trevrpc/protoc-gen-trevrpc-kotlin")
                .display()
        )),
        "{stderr}"
    );
    // The repository is plain HTTP, over which the checksum guards against corruption only.
    assert!(
        stderr.contains(&format!(
            "trevrpc: warning: downloading protoc-gen-trevrpc-kotlin over {}/zip/trev/trevrpc/protoc-gen-trevrpc-kotlin/, which isn't https",
            repository.url
        )),
        "{stderr}"
    );
    assert_eq!(fs::read(kotlin.jar()).unwrap(), maven::JAR);
    assert_eq!(
        fs::read_to_string(kotlin.repo().join("gen/kotlin.txt")).unwrap(),
        "from the jar"
    );
    assert_eq!(
        fs::read_to_string(&kotlin.runs).unwrap(),
        format!("-jar {}\n", kotlin.jar().display())
    );
    // The metadata, the JAR and its checksum.
    assert_eq!(repository.requests.load(Ordering::SeqCst), 3);

    // Installed, it runs from the cache the next time, without the repository.
    fs::remove_dir_all(kotlin.repo().join("gen")).unwrap();
    let output = kotlin.generate(&repository, &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(kotlin.repo().join("gen/kotlin.txt").is_file());
    assert_eq!(repository.requests.load(Ordering::SeqCst), 3);

    // A cached JAR that changed since it was written isn't run.
    fs::write(kotlin.jar(), "exit 1\n").unwrap();
    let output = kotlin.generate(&repository, &[]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(
            "trevrpc: protoc-gen-trevrpc-kotlin was not found; run again with --install to \
             download the zip.trev.trevrpc:protoc-gen-trevrpc-kotlin:<version>:jdk21 JAR from \
             Maven Central"
        ),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A pinned version is downloaded without the version metadata, and only its JAR runs.
#[cfg(unix)]
#[test]
fn a_pinned_kotlin_generator_is_downloaded_at_its_version() {
    use std::sync::atomic::Ordering;

    let kotlin = Kotlin::new(true);
    let repository = maven::start(None);
    let output = kotlin.generate(
        &repository,
        &["--trevrpc-version", maven::RELEASE, "--install"],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "trevrpc: installing protoc-gen-trevrpc-kotlin by downloading release {} of \
             zip.trev.trevrpc:protoc-gen-trevrpc-kotlin (jdk21 JAR)",
            maven::RELEASE
        )),
        "{stderr}"
    );
    assert_eq!(fs::read(kotlin.jar()).unwrap(), maven::JAR);
    // The JAR and its checksum.
    assert_eq!(repository.requests.load(Ordering::SeqCst), 2);

    // Pinned to another, the cached JAR doesn't run.
    let output = kotlin.generate(&repository, &["--trevrpc-version", "1.0.0"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(
        stderr.contains(
            "download the zip.trev.trevrpc:protoc-gen-trevrpc-kotlin:1.0.0:jdk21 JAR from Maven \
             Central"
        ),
        "{stderr}"
    );
}

#[cfg(unix)]
#[test]
fn a_kotlin_generator_that_does_not_match_its_checksum_is_not_installed() {
    let kotlin = Kotlin::new(true);
    let repository = maven::start(Some("0000000000000000000000000000000000000000"));
    let output = kotlin.generate(&repository, &["--install"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!(
            "protoc-gen-trevrpc-kotlin-{0}-jdk21.jar does not match its checksum: expected \
             0000000000000000000000000000000000000000, got ",
            maven::RELEASE
        )),
        "{stderr}"
    );
    assert!(!kotlin.jar().exists());
    assert!(!kotlin.repo().join("gen").exists());
}

#[cfg(unix)]
#[test]
fn the_kotlin_generator_is_not_downloaded_without_java() {
    use std::sync::atomic::Ordering;

    let kotlin = Kotlin::new(false);
    let repository = maven::start(None);
    let output = kotlin.generate(&repository, &["--install"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "trevrpc: can't install protoc-gen-trevrpc-kotlin: java was not found, which would \
             run it: set JAVA_HOME, or put java on PATH\n"
        ),
        "{stderr}"
    );
    assert_eq!(repository.requests.load(Ordering::SeqCst), 0);
}

#[cfg(unix)]
#[test]
fn an_install_that_trevrpc_cant_find_afterwards_is_an_error() {
    let installs = Installs::new();
    // An npm that installs somewhere neither the project nor PATH has.
    write_executable(&installs.bin.join("npm"), "#!/bin/sh\n");
    let output = installs.generate(&["--install"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.ends_with(&format!(
            "trevrpc: protoc-gen-es was installed with `npm install --save-dev \
             @bufbuild/protoc-gen-es` in {}, but it is in neither the project nor PATH: add the \
             directory it went into to PATH, or name it with --plugin-path es=PATH\n",
            installs.repo.display()
        )),
        "{stderr}"
    );
}

#[test]
fn install_says_why_it_cant_install_a_generator() {
    let temp = tempfile::tempdir().unwrap();
    let output = trevrpc()
        .current_dir(temp.path())
        .env("PATH", "")
        .args(["generate", "--install", "--go", "go"])
        .arg(interop_protos())
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "trevrpc: can't install protoc-gen-go: go was not found, which would install it\n"
    );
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
    let descriptors = protoc_descriptor_set(
        &protos,
        &[repo().join("proto"), interop_protos()],
        &interop_proto_names(),
    );

    let prost_reference = temp.path().join("prost-reference");
    fs::create_dir(&prost_reference).unwrap();
    prost_build::Config::new()
        .out_dir(&prost_reference)
        .compile_fds(prost_types::FileDescriptorSet::decode(descriptors.as_slice()).unwrap())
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

    let set =
        buffa_descriptor::generated::descriptor::FileDescriptorSet::decode_from_slice(&descriptors)
            .unwrap();
    let mut config = buffa_codegen::CodeGenConfig::default();
    config.file_per_package = true;
    // In dependency order, as trevrpc requests them: buffa-codegen orders a package's messages as
    // their files are requested.
    let requested: Vec<String> = descriptor_names(&descriptors)
        .into_iter()
        .filter(|name| names.contains(name))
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
    let bin = dir.join("bin");
    fs::create_dir_all(&bin).unwrap();
    fs::create_dir_all(requests).unwrap();
    for plugin in plugins {
        // A response that generates nothing and supports proto3 optional fields, which
        // trevrpc/options.proto has: supported_features (2) = 1.
        write_executable(
            &bin.join(format!("protoc-gen-{plugin}")),
            "#!/bin/sh\ncat > \"$TREVRPC_TEST_REQUESTS/${0##*/}\"\nprintf '\\020\\001'\n",
        );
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
    // The Erlang family's plugins write gpb's messages too, whole, without options of trevrpc's.
    for plugin in ["trevrpc-erlang", "trevrpc-gleam", "trevrpc-elixir"] {
        assert_eq!(request(plugin).parameter, None, "{plugin}");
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
        .arg("generate")
        .args(["--kotlin-opt", "lite", "--kotlin"])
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
        "inputs = [\"proto\"]\n\n[rust]\nout = \"gen/rust\"\nruntime_path = \"::rpc\"\n",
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

/// `trevrpc schema` prints the committed schema of `trevrpc.toml`, needing neither the file nor
/// protos.
#[test]
fn schema_prints_the_committed_schema() {
    let temp = tempfile::tempdir().unwrap();
    let output = run(trevrpc().current_dir(temp.path()).arg("schema"));
    let printed: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let committed: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("trevrpc.schema.json"))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(printed, committed);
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
        stderr.contains("custom.toml: rust: unknown key \"outs\": expected out, opt, codec,"),
        "{stderr}"
    );
}

/// Writes a `go` into `bin` that records how it was run in `$TREVRPC_TEST_REQUESTS/go`, and
/// answers as a generator.
#[cfg(unix)]
fn fake_go(bin: &Path) {
    write_executable(
        &bin.join("go"),
        "#!/bin/sh\necho \"$PWD $*\" > \"$TREVRPC_TEST_REQUESTS/go\"\ncat > /dev/null\nprintf '\\020\\001'\n",
    );
}

/// A generator that the `go.mod` of the output's module pins as a tool runs with `go tool` in
/// that module, before one on `PATH`; one it doesn't pin runs from `PATH`.
#[cfg(unix)]
#[test]
fn generators_pinned_in_go_mod_run_with_go_tool() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    let backend = repo.join("backend");
    fs::create_dir_all(repo.join(".git")).unwrap();
    fs::create_dir_all(&backend).unwrap();
    fs::create_dir_all(repo.join("proto")).unwrap();
    fs::write(
        repo.join("proto/greeter.proto"),
        "syntax = \"proto3\";\npackage greeter;\noption go_package = \"example.com/backend/gen\";\n\
         service Greeter { rpc Greet(Hello) returns (Hello); }\nmessage Hello {}\n",
    )
    .unwrap();
    fs::write(
        backend.join("go.mod"),
        "module example.com/backend\n\ngo 1.24\n\ntool example.com/backend/cmd/protoc-gen-go\n",
    )
    .unwrap();
    let requests = temp.path().join("requests");
    let path = stub_plugins(temp.path(), &requests, &["go", "trevrpc-go"]);
    fake_go(&temp.path().join("bin"));

    run(trevrpc()
        .current_dir(&repo)
        .env("PATH", path)
        .env("TREVRPC_TEST_REQUESTS", &requests)
        .args(["generate", "--go", "backend/gen", "proto"]));
    assert_eq!(
        fs::read_to_string(requests.join("go")).unwrap().trim(),
        format!(
            "{} tool example.com/backend/cmd/protoc-gen-go",
            fs::canonicalize(&backend).unwrap().display()
        )
    );
    assert!(!requests.join("protoc-gen-go").exists());
    assert!(requests.join("protoc-gen-trevrpc-go").is_file());
}

/// A `go.mod` that pins `protoc-gen-trevrpc-go` keeps that version: it runs with `go tool`, with
/// none on `PATH`.
#[cfg(unix)]
#[test]
fn a_go_mod_that_pins_the_go_service_generator_runs_it_with_go_tool() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    fs::create_dir_all(repo.join(".git")).unwrap();
    copy_interop_protos(&repo.join("proto"));
    fs::write(
        repo.join("go.mod"),
        "module example.com/repo\n\ngo 1.24\n\ntool trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go\n",
    )
    .unwrap();
    let requests = temp.path().join("requests");
    let path = stub_plugins(temp.path(), &requests, &["go"]);
    fake_go(&temp.path().join("bin"));
    run(trevrpc()
        .current_dir(&repo)
        .env("PATH", path)
        .env("TREVRPC_TEST_REQUESTS", &requests)
        .args(["generate", "--go", "gen", "proto"]));
    assert_eq!(
        fs::read_to_string(requests.join("go")).unwrap().trim(),
        format!(
            "{} tool trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go",
            fs::canonicalize(&repo).unwrap().display()
        )
    );
    assert!(!repo.join("gen/interop.trevrpc.go").exists());
}

/// A buf Schema Registry answering the Connect calls `trevrpc dep update` and `generate` make, one
/// per connection, at `<url>/<registry>/<service>/<method>`, as `TREVRPC_BSR_URL`'s `{registry}`
/// lays them out.
///
/// buf.build has `acme/base`, at `commit-base` and the older `commit-base-old`, and `acme/api`,
/// which was pushed with `commit-base`. other.example has `acme/thing`, which was pushed with
/// buf.build's `commit-base-old`, which its graphs bring in by federation. With `corrupt` set, it
/// sends `commit-base` with changed files; with `federated` set, buf.build's graphs put
/// `commit-base` on other.example.
mod registry {
    use std::fmt::Write as _;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use base64::Engine;
    use serde_json::{Value, json};
    use shake::{ExtendableOutput, Shake256, Update};

    pub const BASE: &str = "acme/base/v1/base.proto";
    pub const API: &str = "acme/api/v1/api.proto";
    pub const THING: &str = "acme/thing/v1/thing.proto";

    fn shake256(data: &[u8]) -> String {
        let mut hasher = Shake256::default();
        hasher.update(data);
        let mut digest = [0u8; 64];
        hasher.finalize_xof_into(&mut digest);
        digest.iter().fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
    }

    /// buf's b5 digest, written out again here to check the binary's.
    pub fn b5(files: &[(&str, &str)], deps: &[&str]) -> String {
        let mut files = files.to_vec();
        files.sort_unstable();
        let manifest = files
            .iter()
            .fold(String::new(), |mut manifest, (path, content)| {
                let _ = writeln!(
                    manifest,
                    "shake256:{}  {path}",
                    shake256(content.as_bytes())
                );
                manifest
            });
        let mut lines = vec![format!("shake256:{}", shake256(manifest.as_bytes()))];
        let mut deps: Vec<String> = deps.iter().map(|dep| (*dep).to_owned()).collect();
        deps.sort();
        lines.extend(deps);
        format!("b5:{}", shake256(lines.join("\n").as_bytes()))
    }

    pub fn base_files() -> Vec<(&'static str, &'static str)> {
        vec![
            (
                BASE,
                "syntax = \"proto3\";\npackage acme.base.v1;\nmessage Thing { string id = 1; }\n",
            ),
            ("LICENSE", "MIT\n"),
        ]
    }

    pub fn base_old_files() -> Vec<(&'static str, &'static str)> {
        vec![(
            BASE,
            "syntax = \"proto3\";\npackage acme.base.v1;\nmessage Thing { string id = 1; string old = 2; }\n",
        )]
    }

    pub fn api_files() -> Vec<(&'static str, &'static str)> {
        vec![(
            API,
            "syntax = \"proto3\";\npackage acme.api.v1;\nimport \"acme/base/v1/base.proto\";\nmessage GetThing { acme.base.v1.Thing thing = 1; }\n",
        )]
    }

    pub fn thing_files() -> Vec<(&'static str, &'static str)> {
        vec![(
            THING,
            "syntax = \"proto3\";\npackage acme.thing.v1;\nimport \"acme/base/v1/base.proto\";\nmessage Box { acme.base.v1.Thing thing = 1; }\n",
        )]
    }

    pub fn base_digest() -> String {
        b5(&base_files(), &[])
    }

    pub fn base_old_digest() -> String {
        b5(&base_old_files(), &[])
    }

    pub fn api_digest() -> String {
        b5(&api_files(), &[&base_digest()])
    }

    pub fn thing_digest() -> String {
        b5(&thing_files(), &[&base_old_digest()])
    }

    fn commit(id: &str, module: &str, digest: &str) -> Value {
        let value: Vec<u8> = digest.as_bytes()[3..]
            .chunks(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        json!({
            "id": id, "ownerId": "owner-acme", "moduleId": module,
            "digest": {"type": "DIGEST_TYPE_B5", "value": base64::engine::general_purpose::STANDARD.encode(value)}
        })
    }

    fn files(files: &[(&str, &str)]) -> Value {
        let files: Vec<Value> = files
            .iter()
            .map(|(path, content)| {
                json!({"path": path, "content": base64::engine::general_purpose::STANDARD.encode(content)})
            })
            .collect();
        json!({"contents": [{"files": files}]})
    }

    /// The commits of a graph of `refs`, and the registries federation puts some of them on.
    fn graph(refs: &[Value]) -> (Vec<Value>, Vec<Value>) {
        let api = || commit("commit-api", "module-api", &api_digest());
        let base = || commit("commit-base", "module-base", &base_digest());
        let base_old = || commit("commit-base-old", "module-base", &base_old_digest());
        let thing = || commit("commit-thing", "module-thing", &thing_digest());
        let federated_base_old = || json!({"commitId": "commit-base-old", "registry": "buf.build"});
        if let [only] = refs
            && let Some(id) = only.get("id").and_then(Value::as_str)
        {
            return match id {
                "commit-api" => (vec![api(), base()], vec![]),
                "commit-base-old" => (vec![base_old()], vec![]),
                "commit-thing" => (vec![thing(), base_old()], vec![federated_base_old()]),
                _ => (vec![base()], vec![]),
            };
        }
        let named = |module: &str| {
            refs.iter()
                .find(|reference| reference.pointer("/name/module") == Some(&json!(module)))
        };
        let old_base = named("base")
            .and_then(|reference| reference.pointer("/name/ref"))
            .is_some_and(|reference| reference == "commit-base-old");
        let mut commits = Vec::new();
        let mut federated = Vec::new();
        if named("api").is_some() {
            commits.push(api());
        }
        if named("thing").is_some() {
            commits.push(thing());
            commits.push(base_old());
            federated.push(federated_base_old());
        } else if old_base {
            commits.push(base_old());
        } else if named("api").is_some() || named("base").is_some() {
            commits.push(base());
        }
        (commits, federated)
    }

    fn respond(method: &str, request: &Value, corrupt: bool) -> Value {
        let id = request
            .pointer("/values/0/resourceRef/id")
            .and_then(Value::as_str);
        match method {
            "GetGraph" => {
                let refs = request["resourceRefs"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let (commits, federated) = graph(&refs);
                json!({"graph": {"commits": commits, "registryCommitIds": federated}})
            }
            "GetModules" => json!({"modules": [
                {"id": "module-api", "name": "api", "ownerId": "owner-acme"},
                {"id": "module-base", "name": "base", "ownerId": "owner-acme"},
                {"id": "module-thing", "name": "thing", "ownerId": "owner-acme"},
            ]}),
            "GetOwners" => {
                json!({"owners": [{"organization": {"id": "owner-acme", "name": "acme"}}]})
            }
            "Download" => match id {
                Some("commit-api") => files(&api_files()),
                Some("commit-base-old") => files(&base_old_files()),
                Some("commit-thing") => files(&thing_files()),
                _ if corrupt => files(&[
                    (BASE, "syntax = \"proto3\";\npackage changed;\n"),
                    ("LICENSE", "MIT\n"),
                ]),
                _ => files(&base_files()),
            },
            _ => json!({}),
        }
    }

    /// A running registry.
    pub struct Registry {
        /// The `TREVRPC_BSR_URL` of the registry.
        pub url: String,
        /// Whether it sends `commit-base` with changed files.
        pub corrupt: Arc<AtomicBool>,
        /// The `Authorization` headers of the requests it got.
        pub authorizations: Arc<Mutex<Vec<String>>>,
        /// Whether buf.build's graphs put `commit-base` on other.example, as federation has it.
        pub federated: Arc<AtomicBool>,
        /// The calls it got: their registry, method, and request.
        pub calls: Arc<Mutex<Vec<(String, String, Value)>>>,
    }

    /// Starts the registry.
    pub fn start() -> Registry {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/{{registry}}", listener.local_addr().unwrap());
        let registry = Registry {
            url,
            corrupt: Arc::new(AtomicBool::new(false)),
            authorizations: Arc::new(Mutex::new(Vec::new())),
            federated: Arc::new(AtomicBool::new(false)),
            calls: Arc::new(Mutex::new(Vec::new())),
        };
        let corrupt = Arc::clone(&registry.corrupt);
        let authorizations = Arc::clone(&registry.authorizations);
        let federated = Arc::clone(&registry.federated);
        let calls = Arc::clone(&registry.calls);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let path = line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_owned();
                let mut length = 0usize;
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).unwrap();
                    if header.trim().is_empty() {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap();
                        } else if name.eq_ignore_ascii_case("authorization") {
                            authorizations.lock().unwrap().push(value.trim().to_owned());
                        }
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                // /<registry>/<service>/<method>
                let parts: Vec<&str> = path.split('/').collect();
                let (registry, method) = (parts[1].to_owned(), parts[3].to_owned());
                calls
                    .lock()
                    .unwrap()
                    .push((registry.clone(), method.clone(), request.clone()));
                let mut response = respond(&method, &request, corrupt.load(Ordering::SeqCst));
                if federated.load(Ordering::SeqCst)
                    && registry == "buf.build"
                    && method == "GetGraph"
                {
                    response["graph"]["registryCommitIds"] =
                        json!([{"commitId": "commit-base", "registry": "other.example"}]);
                }
                let response = response.to_string();
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                    response.len()
                );
            }
        });
        registry
    }
}

/// `trevrpc dep update` locks a module and what it depends on, and `generate` compiles against
/// them, checking every download against its digest.
#[test]
fn bsr_dependencies_are_locked_checked_and_imported() {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    let registry = registry::start();
    let url = registry.url.clone();
    let corrupt = Arc::clone(&registry.corrupt);
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    fs::create_dir_all(project.join("proto")).unwrap();
    fs::write(
        project.join("trevrpc.toml"),
        "inputs = [\"proto\"]\ndeps = [\"buf.build/acme/api\"]\n\n[rust]\nout = \"gen\"\n",
    )
    .unwrap();
    fs::write(
        project.join("proto/app.proto"),
        "syntax = \"proto3\";\npackage app;\nimport \"acme/api/v1/api.proto\";\nservice App {\n  rpc Get(acme.api.v1.GetThing) returns (acme.api.v1.GetThing);\n}\n",
    )
    .unwrap();
    let trevrpc_in = |cache: &str| {
        let mut command = trevrpc();
        command
            .current_dir(&project)
            .env("TREVRPC_BSR_URL", &url)
            .env("TREVRPC_CACHE_DIR", temp.path().join(cache))
            .env_remove("BUF_TOKEN");
        command
    };

    run(trevrpc_in("cache").args(["dep", "update"]));
    let lock = fs::read_to_string(project.join("trevrpc.lock")).unwrap();
    for expected in [
        "name = \"buf.build/acme/api\"\ncommit = \"commit-api\"".to_owned(),
        format!("digest = \"{}\"", registry::api_digest()),
        format!("dep_digests = [\"{}\"]", registry::base_digest()),
        "name = \"buf.build/acme/base\"\ncommit = \"commit-base\"".to_owned(),
        format!("digest = \"{}\"", registry::base_digest()),
    ] {
        assert!(lock.contains(&expected), "{expected} in {lock}");
    }

    run(trevrpc_in("cache").arg("generate"));
    let services = fs::read_to_string(project.join("gen/app.trevrpc.rs")).unwrap();
    assert!(services.contains("acme::api::v1::GetThing"), "{services}");
    // The messages of the modules whose messages the services use.
    assert!(project.join("gen/acme.base.v1.rs").is_file());

    // Changed deps, here a reference, make the lock stale.
    fs::write(
        project.join("trevrpc.toml"),
        "inputs = [\"proto\"]\ndeps = [\"buf.build/acme/api:v2\"]\n\n[rust]\nout = \"gen\"\n",
    )
    .unwrap();
    let output = trevrpc_in("cache").arg("generate").output().unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("deps differ from those") && stderr.contains("run `trevrpc dep update`"),
        "{stderr}"
    );
    fs::write(
        project.join("trevrpc.toml"),
        "inputs = [\"proto\"]\ndeps = [\"buf.build/acme/api\"]\n\n[rust]\nout = \"gen\"\n",
    )
    .unwrap();

    // A download that doesn't match its locked digest is refused.
    corrupt.store(true, Ordering::SeqCst);
    let output = trevrpc_in("fresh-cache").arg("generate").output().unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("buf.build/acme/base commit commit-base does not match its digest"),
        "{stderr}"
    );
}

/// A token alone in `BUF_TOKEN` is buf.build's, so a dependency on another registry, which anyone
/// can add to trevrpc.toml, doesn't receive it; a token for that registry does go to it.
#[test]
fn buf_token_goes_only_to_the_registry_it_names() {
    let registry = registry::start();
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    fs::create_dir_all(&project).unwrap();
    fs::write(
        project.join("trevrpc.toml"),
        "deps = [\"other.example/acme/api\"]\n",
    )
    .unwrap();
    let update = |token: &str| {
        run(trevrpc()
            .current_dir(&project)
            .env("TREVRPC_BSR_URL", &registry.url)
            .env("TREVRPC_CACHE_DIR", temp.path().join("cache"))
            .env("BUF_TOKEN", token)
            .args(["dep", "update"]));
    };
    update("secret");
    assert!(registry.authorizations.lock().unwrap().is_empty());
    update("secret@other.example");
    let authorizations = registry.authorizations.lock().unwrap().clone();
    // Every call of the update carries it.
    assert_ne!(authorizations, Vec::<String>::new());
    assert!(authorizations.iter().all(|value| value == "Bearer secret"));
}

/// `--plugin-path go=...` names protoc-gen-go, not the go that runs the tools a go.mod pins.
#[cfg(unix)]
#[test]
fn go_tool_ignores_a_plugin_path_for_the_go_generator() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    fs::create_dir_all(repo.join(".git")).unwrap();
    copy_interop_protos(&repo.join("proto"));
    fs::write(
        repo.join("go.mod"),
        "module example.com/repo\n\ngo 1.24\n\ntool example.com/repo/cmd/protoc-gen-trevrpc-go\n",
    )
    .unwrap();
    let requests = temp.path().join("requests");
    let path = stub_plugins(temp.path(), &requests, &["go"]);
    fake_go(&temp.path().join("bin"));
    run(trevrpc()
        .current_dir(&repo)
        .env("PATH", path)
        .env("TREVRPC_TEST_REQUESTS", &requests)
        .arg("generate")
        .arg("--plugin-path")
        .arg(format!(
            "go={}",
            temp.path().join("bin/protoc-gen-go").display()
        ))
        .args(["--go", "gen", "proto"]));
    assert!(requests.join("protoc-gen-go").exists());
    assert!(
        fs::read_to_string(requests.join("go"))
            .unwrap()
            .trim()
            .ends_with(" tool example.com/repo/cmd/protoc-gen-trevrpc-go")
    );
}

/// A generator can insert into the file of one before it in the same directory, at an insertion
/// point, as protoc lets it.
#[cfg(unix)]
#[test]
fn generators_insert_at_the_insertion_points_of_those_before_them() {
    use prost_types::compiler::{CodeGeneratorResponse, code_generator_response::File};

    let temp = tempfile::tempdir().unwrap();
    let bin = temp.path().join("bin");
    fs::create_dir_all(&bin).unwrap();
    let file = |name: &str, point: Option<&str>, content: &str| File {
        name: Some(name.to_owned()),
        insertion_point: point.map(str::to_owned),
        content: Some(content.to_owned()),
        ..File::default()
    };
    // Each stub answers with its response, whatever it is asked.
    for (plugin, files) in [
        (
            "base",
            vec![file(
                "things.py",
                None,
                "class Things:\n    # @@protoc_insertion_point(class_scope:Things)\n    pass\n",
            )],
        ),
        (
            "inject",
            vec![file(
                "things.py",
                Some("class_scope:Things"),
                "extra = True",
            )],
        ),
    ] {
        let response = bin.join(format!("{plugin}.response"));
        fs::write(
            &response,
            CodeGeneratorResponse {
                supported_features: Some(1),
                file: files,
                ..CodeGeneratorResponse::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
        write_executable(
            &bin.join(format!("protoc-gen-{plugin}")),
            &format!("#!/bin/sh\ncat > /dev/null\ncat '{}'\n", response.display()),
        );
    }
    let out = temp.path().join("gen");
    let plugin_path = |plugin: &str| {
        format!(
            "{plugin}={}",
            bin.join(format!("protoc-gen-{plugin}")).display()
        )
    };
    run(trevrpc()
        .current_dir(temp.path())
        .args(["generate", "--no-config"])
        .arg("--plugin")
        .arg(format!("base={}", out.display()))
        .arg("--plugin")
        .arg(format!("inject={}", out.display()))
        .arg("--plugin-path")
        .arg(plugin_path("base"))
        .arg("--plugin-path")
        .arg(plugin_path("inject"))
        .arg(interop_protos()));
    assert_eq!(
        fs::read_to_string(out.join("things.py")).unwrap(),
        "class Things:\n    extra = True\n    # @@protoc_insertion_point(class_scope:Things)\n    pass\n"
    );
}

/// A module that federation puts on another registry is named, locked and downloaded there.
#[test]
fn modules_of_other_registries_are_locked_under_their_registry() {
    use std::sync::atomic::Ordering;

    let registry = registry::start();
    registry.federated.store(true, Ordering::SeqCst);
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    fs::create_dir_all(project.join("proto")).unwrap();
    fs::write(
        project.join("trevrpc.toml"),
        "inputs = [\"proto\"]\ndeps = [\"buf.build/acme/api\"]\n\n[rust]\nout = \"gen\"\n",
    )
    .unwrap();
    fs::write(
        project.join("proto/app.proto"),
        "syntax = \"proto3\";\npackage app;\nimport \"acme/api/v1/api.proto\";\nmessage Wrapper { acme.api.v1.GetThing thing = 1; }\n",
    )
    .unwrap();
    let trevrpc_in = || {
        let mut command = trevrpc();
        command
            .current_dir(&project)
            .env("TREVRPC_BSR_URL", &registry.url)
            .env("TREVRPC_CACHE_DIR", temp.path().join("cache"))
            .env_remove("BUF_TOKEN");
        command
    };
    run(trevrpc_in().args(["dep", "update"]));
    let lock = fs::read_to_string(project.join("trevrpc.lock")).unwrap();
    assert!(
        lock.contains("name = \"other.example/acme/base\"\ncommit = \"commit-base\""),
        "{lock}"
    );
    assert!(lock.contains("name = \"buf.build/acme/api\""), "{lock}");
    run(trevrpc_in().arg("generate"));
    assert!(project.join("gen/acme.base.v1.rs").is_file());

    // base's name, its own graph and its files come from other.example.
    let calls = registry.calls.lock().unwrap().clone();
    let called = |registry: &str, method: &str, id: Option<&str>| {
        calls.iter().any(|(called, called_method, request)| {
            called == registry
                && called_method == method
                && id.is_none_or(|id| request.to_string().contains(id))
        })
    };
    assert!(called("other.example", "GetModules", Some("module-base")));
    assert!(called("other.example", "GetGraph", Some("commit-base")));
    assert!(called("other.example", "Download", Some("commit-base")));
    assert!(!called("buf.build", "Download", Some("commit-base\"")));
}

/// A project depending on `deps`, with `trevrpc dep update` against `registry`.
struct DepProject {
    temp: tempfile::TempDir,
    url: String,
}

impl DepProject {
    fn new(registry: &registry::Registry, deps: &[&str]) -> Self {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir_all(temp.path().join("project")).unwrap();
        let project = Self {
            temp,
            url: registry.url.clone(),
        };
        project.write("trevrpc.toml", &format!("deps = {deps:?}\n"));
        project
    }

    fn dir(&self) -> PathBuf {
        self.temp.path().join("project")
    }

    fn write(&self, path: &str, content: &str) {
        let path = self.dir().join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    fn lock(&self) -> String {
        fs::read_to_string(self.dir().join("trevrpc.lock")).unwrap()
    }

    /// `trevrpc dep update` with `args`, and its stderr if it failed.
    fn update(&self, args: &[&str]) -> Result<(), String> {
        let output = trevrpc()
            .current_dir(self.dir())
            .env("TREVRPC_BSR_URL", &self.url)
            .env("TREVRPC_CACHE_DIR", self.temp.path().join("cache"))
            .env_remove("BUF_TOKEN")
            .args(["dep", "update"])
            .args(args)
            .output()
            .unwrap();
        if output.status.success() {
            Ok(())
        } else {
            Err(String::from_utf8(output.stderr).unwrap())
        }
    }
}

/// A buf.lock of version 2 pinning `pins`, each `(name, commit, digest)`.
fn buf_lock_v2(pins: &[(&str, &str, String)]) -> String {
    use std::fmt::Write as _;

    let mut lock = "# Generated by buf. DO NOT EDIT.\nversion: v2\ndeps:\n".to_owned();
    for (name, commit, digest) in pins {
        let _ = write!(
            lock,
            "  - name: {name}\n    commit: {commit}\n    digest: {digest}\n"
        );
    }
    lock
}

/// `trevrpc dep update --buf-lock` keeps the commits buf.lock pins, those of the modules the deps
/// depend on included, rather than the latest ones.
#[test]
fn dep_update_keeps_the_commits_of_buf_lock() {
    let registry = registry::start();
    let project = DepProject::new(&registry, &["buf.build/acme/api"]);
    let pinned = buf_lock_v2(&[
        ("buf.build/acme/api", "commit-api", registry::api_digest()),
        (
            "buf.build/acme/base",
            "commit-base-old",
            registry::base_old_digest(),
        ),
    ]);

    // Without buf.lock, base resolves to its latest commit.
    project.update(&[]).unwrap();
    assert!(project.lock().contains("commit = \"commit-base\""));

    // With it, to the older one buf.lock pins, which base, a dependency of api, takes from a
    // second graph.
    project.write("buf.lock", &pinned);
    project.update(&["--buf-lock"]).unwrap();
    let lock = project.lock();
    assert!(
        lock.contains(&format!(
            "name = \"buf.build/acme/base\"\ncommit = \"commit-base-old\"\ndigest = \"{}\"",
            registry::base_old_digest()
        )),
        "{lock}"
    );
    assert!(lock.contains("commit = \"commit-api\""));
    let pinned_graph = registry
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, method, request)| {
            method == "GetGraph" && request.to_string().contains("\"ref\":\"commit-base-old\"")
        });
    assert!(pinned_graph);

    // Another buf.lock that --buf-lock names, here of version 1, whose digests aren't checked.
    project.write(
        "migrating/buf.lock",
        "version: v1\ndeps:\n  - remote: buf.build\n    owner: acme\n    repository: base\n    commit: commit-base-old\n    digest: shake256:00\n",
    );
    fs::remove_file(project.dir().join("trevrpc.lock")).unwrap();
    project
        .update(&["--buf-lock", "migrating/buf.lock"])
        .unwrap();
    assert!(project.lock().contains("commit = \"commit-base-old\""));
}

#[test]
fn a_buf_lock_that_disagrees_with_the_registry_or_the_deps_is_refused() {
    let registry = registry::start();
    let project = DepProject::new(&registry, &["buf.build/acme/api"]);
    let refused = |lock: String, deps: &[&str], expected: &str| {
        project.write("trevrpc.toml", &format!("deps = {deps:?}\n"));
        project.write("buf.lock", &lock);
        let error = project.update(&["--buf-lock"]).unwrap_err();
        assert!(error.contains(expected), "{expected} in {error}");
    };
    let api = || ("buf.build/acme/api", "commit-api", registry::api_digest());

    // A digest that differs from the registry's.
    refused(
        buf_lock_v2(&[(
            "buf.build/acme/api",
            "commit-api",
            format!("b5:{}", "00".repeat(64)),
        )]),
        &["buf.build/acme/api"],
        "buf.lock's digest of buf.build/acme/api does not match",
    );
    // A pin the graph doesn't keep.
    refused(
        buf_lock_v2(&[
            api(),
            (
                "buf.build/acme/base",
                "commit-older",
                registry::base_digest(),
            ),
        ]),
        &["buf.build/acme/api"],
        "buf.lock pins buf.build/acme/base at commit-older, but the deps resolve it to commit-base",
    );
    // A reference in deps wins over a pin, which it disagrees with.
    refused(
        buf_lock_v2(&[(
            "buf.build/acme/base",
            "commit-base-old",
            registry::base_old_digest(),
        )]),
        &["buf.build/acme/base:commit-base"],
        "buf.lock pins buf.build/acme/base at commit-base-old, but the deps resolve it to commit-base",
    );
    // A pin of a module the deps don't reach.
    refused(
        buf_lock_v2(&[
            api(),
            (
                "buf.build/acme/gone",
                "commit-gone",
                registry::base_digest(),
            ),
        ]),
        &["buf.build/acme/api"],
        "buf.lock pins buf.build/acme/gone, which the deps don't reach",
    );
    // A buf.lock that pins nothing, such as one whose deps aren't indented.
    refused(
        "version: v2\ndeps:\n".to_owned(),
        &["buf.build/acme/api"],
        "pins no modules",
    );
}

/// A module that the graphs of two registries resolve to different commits is refused.
#[test]
fn a_module_two_registries_resolve_differently_is_refused() {
    let registry = registry::start();
    let project = DepProject::new(
        &registry,
        &["buf.build/acme/api", "other.example/acme/thing"],
    );
    let error = project.update(&[]).unwrap_err();
    assert!(
        error.contains(
            "buf.build/acme/base resolves to two commits, commit-base and commit-base-old"
        ),
        "{error}"
    );
}

/// buf.lock can't pin a module that federation brings in from another registry.
#[test]
fn buf_lock_cannot_pin_a_module_of_another_registry() {
    use std::sync::atomic::Ordering;

    let registry = registry::start();
    registry.federated.store(true, Ordering::SeqCst);
    let project = DepProject::new(&registry, &["buf.build/acme/api"]);
    project.write(
        "buf.lock",
        &buf_lock_v2(&[(
            "other.example/acme/base",
            "commit-base-old",
            registry::base_old_digest(),
        )]),
    );
    let error = project.update(&["--buf-lock"]).unwrap_err();
    assert!(error.contains("which --buf-lock can't pin"), "{error}");
}

/// Keeps a git command, the binary's included, from the user's and the system's git config, such
/// as commit signing or `insteadOf` rules.
fn isolate_git(command: &mut Command) -> &mut Command {
    command
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_ALLOW_PROTOCOL")
}

/// A git repository, served from the bare repository `remote.git`, which commits from the work
/// tree `work` are pushed to.
struct GitRepo {
    dir: PathBuf,
}

impl GitRepo {
    fn new(dir: &Path) -> Self {
        let repo = Self {
            dir: dir.to_path_buf(),
        };
        fs::create_dir_all(dir).unwrap();
        Self::git(dir, &["init", "--quiet", "--bare", "remote.git"]);
        Self::git(dir, &["init", "--quiet", "-b", "main", "work"]);
        repo
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let output = run(isolate_git(Command::new("git").current_dir(dir))
            .args(["-c", "user.name=test", "-c", "user.email=test@example.com"])
            .args(["-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"])
            .args(args));
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn url(&self) -> String {
        format!("file://{}", self.dir.join("remote.git").display())
    }

    /// Commits `files`, each `(path, content)`, and pushes `main` and the tags; returns the commit.
    fn commit(&self, files: &[(&str, &str)]) -> String {
        let work = self.dir.join("work");
        for (path, content) in files {
            let path = work.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }
        Self::git(&work, &["add", "-A"]);
        Self::git(&work, &["commit", "--quiet", "-m", "change"]);
        self.push();
        Self::git(&work, &["rev-parse", "HEAD"])
    }

    /// Runs git with `args` in the work tree.
    fn work(&self, args: &[&str]) -> String {
        Self::git(&self.dir.join("work"), args)
    }

    /// Tags the last commit with an annotated tag, which git peels to it, and pushes it.
    fn tag(&self, name: &str) {
        let work = self.dir.join("work");
        Self::git(&work, &["tag", "-a", name, "-m", name]);
        self.push();
    }

    fn push(&self) {
        let work = self.dir.join("work");
        let remote = self.dir.join("remote.git");
        let remote = remote.to_str().unwrap();
        Self::git(&work, &["push", "--quiet", "--tags", remote, "main"]);
    }
}

const THING_V1: &str = "syntax = \"proto3\";\npackage acme.v1;\nmessage Thing { string id = 1; }\n";
const THING_V2: &str =
    "syntax = \"proto3\";\npackage acme.v1;\nmessage Thing { string id = 1; string extra = 2; }\n";

/// A project whose input imports `acme/v1/thing.proto` from the git repository of `dep`, a
/// `deps` table, generating Rust into `gen`.
fn git_project(dir: &Path, dep: &str) -> PathBuf {
    let project = dir.join("project");
    fs::create_dir_all(project.join("proto")).unwrap();
    fs::write(
        project.join("trevrpc.toml"),
        format!("inputs = [\"proto\"]\ndeps = [{dep}]\n\n[rust]\nout = \"gen\"\n"),
    )
    .unwrap();
    fs::write(
        project.join("proto/app.proto"),
        "syntax = \"proto3\";\npackage app;\nimport \"acme/v1/thing.proto\";\nmessage Box { acme.v1.Thing thing = 1; }\n",
    )
    .unwrap();
    project
}

/// `trevrpc` in `project` with the cache `cache` and an isolated git.
fn trevrpc_in(project: &Path, cache: &Path) -> Command {
    let mut command = trevrpc();
    command.current_dir(project).env("TREVRPC_CACHE_DIR", cache);
    isolate_git(&mut command);
    command
}

/// Every file under `dir`, by path relative to it.
fn tree(dir: &Path) -> Vec<String> {
    let mut files: Vec<String> = read_tree(dir)
        .into_keys()
        .map(|path| path.to_string_lossy().into_owned())
        .collect();
    files.sort();
    files
}

#[test]
fn git_deps_pin_a_tag_and_keep_the_protos_under_path() {
    let temp = tempfile::tempdir().unwrap();
    let repo = GitRepo::new(&temp.path().join("repo"));
    let tagged = repo.commit(&[
        ("proto/acme/v1/thing.proto", THING_V1),
        ("proto/README.md", "not a proto\n"),
        (
            "other/outside.proto",
            "syntax = \"proto3\";\npackage other;\n",
        ),
    ]);
    repo.tag("v1.0.0");
    // A later commit on main, which the tag doesn't move to.
    repo.commit(&[("proto/acme/v1/thing.proto", THING_V2)]);
    let project = git_project(
        temp.path(),
        &format!(
            "{{ git = \"{}\", ref = \"v1.0.0\", path = \"proto\" }}",
            repo.url()
        ),
    );
    let cache = temp.path().join("cache");

    run(trevrpc_in(&project, &cache).args(["dep", "update"]));
    let lock = fs::read_to_string(project.join("trevrpc.lock")).unwrap();
    assert!(
        lock.contains(&format!(
            "[[git]]\nurl = \"{}\"\nref = \"v1.0.0\"\npath = \"proto\"\ncommit = \"{tagged}\"",
            repo.url()
        )),
        "{lock}"
    );
    run(trevrpc_in(&project, &cache).arg("generate"));
    let messages = fs::read_to_string(project.join("gen/acme.v1.rs")).unwrap();
    assert!(!messages.contains("extra"), "{messages}");
    // Only the .proto files under path, relative to it.
    let cached = fs::read_dir(cache.join("git"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(tree(&cached), ["acme/v1/thing.proto"]);

    // A changed ref, or a changed path, makes the lock stale.
    for dep in [
        format!(
            "{{ git = \"{}\", ref = \"main\", path = \"proto\" }}",
            repo.url()
        ),
        format!("{{ git = \"{}\", ref = \"v1.0.0\" }}", repo.url()),
    ] {
        git_project(temp.path(), &dep);
        let output = trevrpc_in(&project, &cache)
            .arg("generate")
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("run `trevrpc dep update`"), "{stderr}");
    }
}

#[test]
fn a_git_branch_moves_only_with_dep_update() {
    let temp = tempfile::tempdir().unwrap();
    let repo = GitRepo::new(&temp.path().join("repo"));
    let first = repo.commit(&[("acme/v1/thing.proto", THING_V1)]);
    let project = git_project(
        temp.path(),
        &format!("{{ git = \"{}\", ref = \"main\" }}", repo.url()),
    );
    let cache = temp.path().join("cache");
    run(trevrpc_in(&project, &cache).args(["dep", "update"]));

    // main moves on, but generate keeps the locked commit, from the cache or, with a fresh cache,
    // fetching that exact commit.
    let second = repo.commit(&[("acme/v1/thing.proto", THING_V2)]);
    for cache in [cache.clone(), temp.path().join("fresh-cache")] {
        run(trevrpc_in(&project, &cache).arg("generate"));
        let messages = fs::read_to_string(project.join("gen/acme.v1.rs")).unwrap();
        assert!(!messages.contains("extra"), "{messages}");
    }
    let lock = fs::read_to_string(project.join("trevrpc.lock")).unwrap();
    assert!(lock.contains(&format!("commit = \"{first}\"")), "{lock}");

    // dep update follows it.
    run(trevrpc_in(&project, &cache).args(["dep", "update"]));
    let lock = fs::read_to_string(project.join("trevrpc.lock")).unwrap();
    assert!(lock.contains(&format!("commit = \"{second}\"")), "{lock}");
    run(trevrpc_in(&project, &cache).arg("generate"));
    let messages = fs::read_to_string(project.join("gen/acme.v1.rs")).unwrap();
    assert!(messages.contains("extra"), "{messages}");
}

#[test]
fn a_tampered_git_cache_is_fetched_again() {
    let temp = tempfile::tempdir().unwrap();
    let repo = GitRepo::new(&temp.path().join("repo"));
    let commit = repo.commit(&[("acme/v1/thing.proto", THING_V1)]);
    let project = git_project(
        temp.path(),
        &format!("{{ git = \"{}\", ref = \"main\" }}", repo.url()),
    );
    let cache = temp.path().join("cache");
    run(trevrpc_in(&project, &cache).args(["dep", "update"]));
    let cached = fs::read_dir(cache.join("git"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let file = cached.join("acme/v1/thing.proto");

    // Generating offline needs nothing but the cache.
    fs::rename(repo.dir.join("remote.git"), repo.dir.join("away.git")).unwrap();
    run(trevrpc_in(&project, &cache).arg("generate"));

    // A changed file is refused, and needs the repository to be fetched again.
    fs::write(&file, THING_V2).unwrap();
    let output = trevrpc_in(&project, &cache)
        .arg("generate")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!("fetching {commit} of ")),
        "{stderr}"
    );
    fs::rename(repo.dir.join("away.git"), repo.dir.join("remote.git")).unwrap();
    run(trevrpc_in(&project, &cache).arg("generate"));
    assert_eq!(fs::read_to_string(&file).unwrap(), THING_V1);
    // The changed directory, renamed aside, is gone.
    let leftovers: Vec<_> = fs::read_dir(cache.join("git"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().starts_with(".trevrpc-"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[test]
fn git_deps_need_git() {
    let temp = tempfile::tempdir().unwrap();
    let repo = GitRepo::new(&temp.path().join("repo"));
    repo.commit(&[("acme/v1/thing.proto", THING_V1)]);
    let project = git_project(
        temp.path(),
        &format!("{{ git = \"{}\", ref = \"main\" }}", repo.url()),
    );
    let output = trevrpc_in(&project, &temp.path().join("cache"))
        .env("PATH", "")
        .args(["dep", "update"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("git was not found on PATH"), "{stderr}");
}

/// Sets git's protocol to version 0, whose servers won't send a commit that no ref points at by its
/// SHA, which the fallback to fetching the ref covers.
fn protocol_v0(command: &mut Command) -> &mut Command {
    command
        .env("GIT_CONFIG_COUNT", "1")
        .env("GIT_CONFIG_KEY_0", "protocol.version")
        .env("GIT_CONFIG_VALUE_0", "0")
}

#[test]
fn a_server_that_wont_send_a_commit_by_its_sha_is_fetched_by_ref() {
    let temp = tempfile::tempdir().unwrap();
    let repo = GitRepo::new(&temp.path().join("repo"));
    let tagged = repo.commit(&[("acme/v1/thing.proto", THING_V1)]);
    repo.tag("v1");
    // main moves past the tag, which only the tag then points at.
    repo.commit(&[("acme/v1/thing.proto", THING_V2)]);
    // The precondition: the server won't send the tag's commit by its SHA, so that the fetch below
    // takes the fallback.
    let scratch = temp.path().join("scratch.git");
    GitRepo::git(temp.path(), &["init", "--quiet", "--bare", "scratch.git"]);
    // The flags of the binary's fetch by SHA, and git's messages in English.
    let by_sha = protocol_v0(isolate_git(Command::new("git").current_dir(&scratch)))
        .env("LC_ALL", "C")
        .args([
            "fetch",
            "--quiet",
            "--depth=1",
            "--no-tags",
            "--",
            &repo.url(),
            &tagged,
        ])
        .output()
        .unwrap();
    assert!(!by_sha.status.success());
    assert!(
        String::from_utf8_lossy(&by_sha.stderr).contains("unadvertised object"),
        "{}",
        String::from_utf8_lossy(&by_sha.stderr)
    );
    let project = git_project(
        temp.path(),
        &format!("{{ git = \"{}\", ref = \"v1\" }}", repo.url()),
    );
    let cache = temp.path().join("cache");
    run(protocol_v0(&mut trevrpc_in(&project, &cache)).args(["dep", "update"]));
    let lock = fs::read_to_string(project.join("trevrpc.lock")).unwrap();
    assert!(lock.contains(&format!("commit = \"{tagged}\"")), "{lock}");
    run(protocol_v0(&mut trevrpc_in(&project, &temp.path().join("fresh"))).arg("generate"));
    let messages = fs::read_to_string(project.join("gen/acme.v1.rs")).unwrap();
    assert!(!messages.contains("extra"), "{messages}");

    // A branch that moved past the locked commit no longer leads to it.
    let project = git_project(
        temp.path(),
        &format!("{{ git = \"{}\", ref = \"main\" }}", repo.url()),
    );
    run(protocol_v0(&mut trevrpc_in(&project, &cache)).args(["dep", "update"]));
    repo.commit(&[("acme/v1/thing.proto", THING_V1)]);
    let output = protocol_v0(&mut trevrpc_in(&project, &temp.path().join("fresher")))
        .arg("generate")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("no longer has commit"), "{stderr}");
}

/// The ext transport, which runs a command, isn't allowed.
#[test]
fn git_deps_refuse_the_ext_transport() {
    let temp = tempfile::tempdir().unwrap();
    let marker = temp.path().join("ran");
    let project = git_project(
        temp.path(),
        &format!(
            "{{ git = \"ext::sh -c touch% {}\", ref = \"main\" }}",
            marker.display()
        ),
    );
    let output = trevrpc_in(&project, &temp.path().join("cache"))
        .args(["dep", "update"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("transport 'ext' not allowed"), "{stderr}");
    assert!(!marker.exists());
}

/// Symbolic links and submodules of a repository aren't kept, only regular files.
#[cfg(unix)]
#[test]
fn git_deps_keep_regular_files_only() {
    let temp = tempfile::tempdir().unwrap();
    let repo = GitRepo::new(&temp.path().join("repo"));
    let work = repo.dir.join("work");
    fs::create_dir_all(work.join("acme/v1")).unwrap();
    fs::write(work.join("acme/v1/thing.proto"), THING_V1).unwrap();
    std::os::unix::fs::symlink("acme/v1/thing.proto", work.join("link.proto")).unwrap();
    repo.work(&["add", "-A"]);
    // A submodule, as git records it: a commit in the tree.
    repo.work(&[
        "update-index",
        "--add",
        "--cacheinfo",
        "160000,71c9e417bb721e3f3a6f10ee164c8a2e28cc9c7a,vendor/sub.proto",
    ]);
    repo.work(&["commit", "--quiet", "-m", "links"]);
    repo.push();
    let project = git_project(
        temp.path(),
        &format!("{{ git = \"{}\", ref = \"main\" }}", repo.url()),
    );
    let cache = temp.path().join("cache");
    run(trevrpc_in(&project, &cache).args(["dep", "update"]));
    let cached = fs::read_dir(cache.join("git"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(tree(&cached), ["acme/v1/thing.proto"]);
}

/// A lock whose entries don't match its requested deps, as a hand edit leaves it, is stale.
#[test]
fn a_lock_without_the_entries_its_deps_need_is_stale() {
    let temp = tempfile::tempdir().unwrap();
    let repo = GitRepo::new(&temp.path().join("repo"));
    repo.commit(&[("acme/v1/thing.proto", THING_V1)]);
    let project = git_project(
        temp.path(),
        &format!("{{ git = \"{}\", ref = \"main\" }}", repo.url()),
    );
    let cache = temp.path().join("cache");
    run(trevrpc_in(&project, &cache).args(["dep", "update"]));
    let lock_path = project.join("trevrpc.lock");
    let lock = fs::read_to_string(&lock_path).unwrap();
    let (without_repos, _) = lock.split_once("[[git]]").unwrap();
    fs::write(&lock_path, without_repos).unwrap();
    let output = trevrpc_in(&project, &cache)
        .arg("generate")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("doesn't hold what its requested deps need"),
        "{stderr}"
    );
}
