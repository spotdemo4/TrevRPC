//! Editions files, which `protoc` compiles and hands to the generator, the executable, as it
//! would to any plugin: it runs the generator on them only because of the editions the generator
//! declares, so these tests also check that declaration. `protoc` is the one on `PATH`, or
//! `PROTOC`, as `prost-build` finds it.

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

mod common;

/// Runs `protoc` on the files of `tests/proto/editions`, which import each other, the options
/// of `proto/trevrpc`, and the interop protos' `buf/validate/validate.proto`, with the generator
/// and the options `parameter`. Returns the generated files by name, or `protoc`'s error.
fn generate(
    test: &str,
    files: &[&str],
    parameter: &str,
) -> Result<BTreeMap<String, String>, String> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let editions = manifest_dir.join("tests/proto/editions");
    let out = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("editions-{test}"));
    let _ = fs::remove_dir_all(&out);
    fs::create_dir_all(&out).unwrap();

    let mut plugin = OsString::from("--plugin=protoc-gen-trevrpc-rust=");
    plugin.push(env!("CARGO_BIN_EXE_protoc-gen-trevrpc-rust"));
    let output = Command::new(std::env::var_os("PROTOC").unwrap_or_else(|| "protoc".into()))
        .arg(format!("-I{}", editions.display()))
        .arg(format!(
            "-I{}",
            manifest_dir.join("../../../proto").display()
        ))
        .arg(format!(
            "-I{}",
            manifest_dir.join("../../../interop/proto").display()
        ))
        .arg(plugin)
        .arg(format!("--trevrpc-rust_out={}", out.display()))
        .arg(format!("--trevrpc-rust_opt={parameter}"))
        .args(files)
        .output()
        .expect("protoc should run");
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    let generated = fs::read_dir(&out)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read_to_string(&path).unwrap(),
            )
        })
        .collect();
    fs::remove_dir_all(&out).unwrap();
    Ok(generated)
}

/// Generates `file`, whose one package has the only generated file.
fn services(test: &str, file: &str, parameter: &str) -> String {
    let mut generated = generate(test, &[file], parameter).expect("protoc should succeed");
    assert_eq!(generated.len(), 1, "{:?}", generated.keys());
    generated.pop_first().unwrap().1
}

/// An edition 2024 file that uses an exported message of another file, the well-known types, a
/// delimited field, and the `(trevrpc.method)` option through `import option`, with the buffa
/// codec: the services refer to the messages as `buffa` names them, the options reach the routes,
/// and `export` and `local` messages resolve like any other.
#[test]
fn buffa_services_are_generated_for_edition_2024() {
    let content = services("2024", "service.proto", "codec=buffa");

    assert!(content.contains("pub trait Telemetry: Send + Sync + 'static"));
    assert!(content.contains(
        "async fn report(&self, context: ::trevrpc::server::RequestContext, request: Request) -> ::core::result::Result<crate::editions::lib::v1::Holder, ::trevrpc::Status>;"
    ));
    assert!(content.contains(
        "request: ::buffa_types::google::protobuf::Empty) -> ::core::result::Result<::trevrpc::BoxStream<Request>, ::trevrpc::Status>;"
    ));
    assert!(content.contains(
        "::trevrpc::client::call::ServerStreaming<::buffa_types::google::protobuf::Empty, Request, ::trevrpc::codec::Buffa>"
    ));
    assert!(
        content.contains("::trevrpc::codec::decode::<Request>(&::trevrpc::codec::Buffa, body)?")
    );
    // `(trevrpc.method).response_delivery`, from an option that the file imports with
    // `import option`.
    assert!(content.contains(
        "::trevrpc::MethodDelivery::new(::trevrpc::Delivery::Reliable, ::trevrpc::Delivery::Droppable)"
    ));
}

#[test]
fn buffa_services_are_generated_for_edition_2023() {
    let content = services("2023", "v2023.proto", "codec=buffa");

    assert!(content.contains("pub trait Notes: Send + Sync + 'static"));
    assert!(content.contains(
        "-> ::core::result::Result<::buffa_types::google::protobuf::StringValue, ::trevrpc::Status>;"
    ));
}

#[test]
fn buffa_views_are_generated_for_editions() {
    let content = services("views", "service.proto", "codec=buffa,views=true");

    assert!(content.contains(
        "request: ::trevrpc::codec::BuffaViewHandle<Request>) -> ::core::result::Result<crate::editions::lib::v1::Holder"
    ));
}

/// A file with no service generates nothing, as one of an earlier edition does, but takes part in
/// the names of the files that use it.
#[test]
fn editions_files_without_services_generate_nothing() {
    let generated = generate("library", &["lib.proto", "service.proto"], "codec=buffa").unwrap();

    assert_eq!(
        generated.keys().collect::<Vec<_>>(),
        ["editions.app.v1.trevrpc.rs"]
    );
}

/// `import option` files, which an edition 2024 file imports for its options only, are in the
/// descriptors the validator holds: the rules are options, so it needs the file that defines them
/// for its own descriptor to load.
#[test]
fn the_validator_holds_the_files_that_edition_2024_imports_for_options() {
    let content = services("validated", "checked.proto", "codec=buffa,validate=true");

    assert!(content.contains("validator.message(\"editions.validated.v1.Request\")"));
    let names = common::validator_files(&content);
    let position = |name: &str| names.iter().position(|file| file == name).unwrap();
    assert!(position("google/protobuf/descriptor.proto") < position("buf/validate/validate.proto"));
    assert!(position("buf/validate/validate.proto") < position("checked.proto"));
    assert_eq!(names.last().map(String::as_str), Some("checked.proto"));
}

/// `prost` reads files only as proto2 or proto3, so the generator refuses an editions file with
/// it, whichever way it is chosen, and says which file and what to do.
#[test]
fn prost_refuses_editions_files() {
    for file in ["service.proto", "v2023.proto", "checked.proto"] {
        for parameter in ["", "codec=prost", "runtime_path=::trevrpc"] {
            let error = generate("prost", &[file], parameter).unwrap_err();

            assert!(
                error.contains(&format!(
                    "{file}: is an editions file, which prost can't read"
                )),
                "{file} {parameter:?}: {error}"
            );
            assert!(error.contains("use codec=buffa"), "{error}");
        }
    }
}

/// The refusal is the generator's own, not `protoc`'s about editions it doesn't declare: it is the
/// message of a generator that supports the file's edition.
#[test]
fn the_refusal_is_the_generators_not_protocs() {
    let error = generate("declared", &["service.proto"], "codec=prost").unwrap_err();

    assert!(
        error.contains("--trevrpc-rust_out: service.proto"),
        "{error}"
    );
    assert!(!error.contains("hasn't been updated"), "{error}");
    assert!(
        !error.contains("isn't supported by code generator"),
        "{error}"
    );
}
