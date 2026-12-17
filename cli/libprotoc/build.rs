//! Builds `src/compile.cc` against the protobuf that pkg-config finds, links it with libprotoc,
//! libprotobuf and Abseil (statically for static targets), and lists the well-known types of that
//! protobuf, which the crate carries (see `src/well_known_types.rs`). On docs.rs, which has no
//! protobuf 36, it does neither.

use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

/// The oldest protobuf whose libprotoc the shim builds against: it uses the descriptor pool's
/// editions and option imports as protoc 36 sets them up.
const MINIMUM_PROTOBUF: &str = "36.0";

#[expect(clippy::panic, reason = "a build script fails by panicking")]
fn main() {
    if let Err(error) = run() {
        panic!("{error}");
    }
}

fn run() -> Result<(), String> {
    println!("cargo:rerun-if-changed=src/compile.cc");
    // docs.rs documents the crate without the protobuf it needs. Documenting it compiles no C++ and
    // links nothing, so the build only has to write an empty list of well-known types.
    println!("cargo:rerun-if-env-changed=DOCS_RS");
    if env::var_os("DOCS_RS").is_some() {
        return write_well_known_types(&[]);
    }
    let statik = env::var("CARGO_CFG_TARGET_FEATURE")
        .is_ok_and(|features| features.split(',').any(|feature| feature == "crt-static"));
    let protobuf = pkg_config::Config::new()
        .atleast_version(MINIMUM_PROTOBUF)
        .statik(statik)
        .cargo_metadata(false)
        .probe("protobuf")
        .map_err(|error| {
            format!(
                "libprotoc needs protobuf {MINIMUM_PROTOBUF} or later, with its pkg-config file \
                 (protobuf.pc), headers and libprotoc: {error}"
            )
        })?;

    let mut build = cc::Build::new();
    build
        .cpp(true)
        .std("c++20")
        .file("src/compile.cc")
        .includes(&protobuf.include_paths)
        // Linked after libprotoc and Abseil instead, below.
        .cpp_link_stdlib(None)
        .warnings(false);
    for (key, value) in &protobuf.defines {
        build.define(key, value.as_deref());
    }
    build.compile("libprotoc_shim");

    // libprotoc is not in protobuf.pc. It comes before libprotobuf and Abseil, whose symbols it
    // uses, and without a kind, so that the linker takes whichever of the static and shared
    // libraries the target links.
    for path in &protobuf.link_paths {
        println!("cargo:rustc-link-search=native={}", path.display());
    }
    println!("cargo:rustc-link-lib=protoc");
    for lib in &protobuf.libs {
        println!("cargo:rustc-link-lib={lib}");
    }
    for flag in &protobuf.ld_args {
        println!("cargo:rustc-link-arg={}", flag.join(","));
    }
    // The C++ standard library comes last: a static link resolves an archive only against those
    // before it, and libprotoc and Abseil use it too. MSVC links its own without being asked.
    println!("cargo:rerun-if-env-changed=CXXSTDLIB");
    let stdlib = env::var("CXXSTDLIB").unwrap_or_else(|_| {
        let os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
        if env::var("CARGO_CFG_TARGET_ENV").is_ok_and(|target_env| target_env == "msvc") {
            String::new()
        } else if matches!(
            os.as_str(),
            "macos" | "ios" | "freebsd" | "openbsd" | "android"
        ) {
            "c++".to_owned()
        } else {
            "stdc++".to_owned()
        }
    });
    if !stdlib.is_empty() {
        println!("cargo:rustc-link-lib={stdlib}");
    }

    write_well_known_types(&find_well_known_types(&protobuf.include_paths)?)
}

/// Every `google/protobuf/**/*.proto` of the protobuf that libprotoc comes from, by import name, in
/// name order.
fn find_well_known_types(include_paths: &[PathBuf]) -> Result<Vec<(String, PathBuf)>, String> {
    let root = include_paths
        .iter()
        .find(|path| path.join("google/protobuf/descriptor.proto").is_file())
        .ok_or_else(|| {
            format!(
                "the protobuf headers ({}) have no google/protobuf/descriptor.proto: libprotoc \
                 carries the well-known types of the protobuf it is built with",
                include_paths
                    .iter()
                    .map(|path| path.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })?;
    let mut files = Vec::new();
    find_protos(root, &root.join("google/protobuf"), &mut files)?;
    files.sort();
    Ok(files)
}

/// Writes `$OUT_DIR/well_known_types.rs`, which carries `files`, by import name.
fn write_well_known_types(files: &[(String, PathBuf)]) -> Result<(), String> {
    let mut source = String::from(
        "/// The well-known types of the protobuf libprotoc is built with, by import name.\n\
         pub const WELL_KNOWN_TYPES: &[(&str, &str)] = &[\n",
    );
    for (name, path) in files {
        let path =
            fs::canonicalize(path).map_err(|error| format!("{}: {error}", path.display()))?;
        writeln!(
            source,
            "    ({name:?}, include_str!({:?})),",
            path.display().to_string()
        )
        .map_err(|error| error.to_string())?;
        println!("cargo:rerun-if-changed={}", path.display());
    }
    source.push_str("];\n");
    let out = PathBuf::from(env::var("OUT_DIR").map_err(|error| format!("OUT_DIR: {error}"))?);
    fs::write(out.join("well_known_types.rs"), source)
        .map_err(|error| format!("{}: {error}", out.display()))
}

/// Adds the `.proto` files under `dir`, by their names relative to `root`.
fn find_protos(root: &Path, dir: &Path, files: &mut Vec<(String, PathBuf)>) -> Result<(), String> {
    for entry in fs::read_dir(dir).map_err(|error| format!("{}: {error}", dir.display()))? {
        let path = entry
            .map_err(|error| format!("{}: {error}", dir.display()))?
            .path();
        if path.is_dir() {
            find_protos(root, &path, files)?;
        } else if path
            .extension()
            .is_some_and(|extension| extension == "proto")
        {
            let name = path
                .strip_prefix(root)
                .map_err(|error| error.to_string())?
                .components()
                .map(|component| component.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            files.push((name, path));
        }
    }
    Ok(())
}
