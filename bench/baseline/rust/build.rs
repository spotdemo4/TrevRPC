//! Generates the Echo service of `interop/proto/interop.proto` twice: prost messages and a tonic
//! client and server for gRPC, and buffa messages and a connect-rust client and server for Connect.
//! The proto directory defaults to the repository checkout and can be overridden with
//! `TREVRPC_INTEROP_PROTO`, as the Nix build does.

use std::env;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-env-changed=TREVRPC_INTEROP_PROTO");
    let proto_dir = env::var_os("TREVRPC_INTEROP_PROTO").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../interop/proto"),
        PathBuf::from,
    );
    let proto = proto_dir.join("interop.proto");
    let out = PathBuf::from(env::var_os("OUT_DIR").ok_or("OUT_DIR is not set")?);

    std::fs::create_dir_all(out.join("grpc"))?;
    std::fs::create_dir_all(out.join("connect"))?;
    tonic_prost_build::configure()
        .out_dir(out.join("grpc"))
        .compile_protos(&[&proto], &[&proto_dir])?;

    connectrpc_build::Config::new()
        .files(&[&proto])
        .includes(&[&proto_dir])
        .out_dir(out.join("connect"))
        .generate_json(false)
        .include_file("_connectrpc.rs")
        .compile()?;
    Ok(())
}
