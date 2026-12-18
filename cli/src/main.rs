#![forbid(unsafe_code)]
//! `trevrpc`, which compiles protobuf schemas and generates `TrevRPC` services and messages for
//! every `TrevRPC` language, without protoc or buf.

mod bsr;
mod buflock;
mod cache;
mod cachebuild;
mod cargo;
mod cli;
mod compile;
mod config;
mod deps;
mod digest;
mod embedded;
mod fileoptions;
mod generate;
mod git;
mod gleamtool;
mod gotool;
mod http;
mod init;
mod install;
mod jar;
mod languages;
mod output;
mod plugin;
mod process;
mod project;
mod runtime;
mod schema;
mod scope;
mod settings;
mod swiftpm;
mod sync;
mod version;
mod watch;

use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::Path;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().collect();
    // Run under the name `protoc-gen-<plugin>`, the binary is that built-in plugin, one of the Rust
    // generators, so protoc and buf can run it too.
    if let Some(plugin) = args
        .first()
        .and_then(|arg0| Path::new(arg0).file_stem())
        .and_then(|stem| stem.to_str())
        .and_then(|stem| stem.strip_prefix("protoc-gen-"))
        .and_then(plugin::builtin)
    {
        // As TrevRPC's generators print their version, for `trevrpc validate`.
        if plugin.name == plugin::TREVRPC_RUST.name
            && args.get(1).is_some_and(|arg| arg == "--version")
        {
            println!("protoc-gen-{} {}", plugin.name, version::BUILTIN);
            return ExitCode::SUCCESS;
        }
        return serve_plugin(plugin);
    }
    cli::main(args)
}

/// Runs the built-in `plugin` on the `CodeGeneratorRequest` on stdin, writing its response to
/// stdout, as protoc runs plugins.
fn serve_plugin(plugin: &plugin::Builtin) -> ExitCode {
    let mut request = Vec::new();
    let result = std::io::stdin()
        .lock()
        .read_to_end(&mut request)
        .map_err(|error| format!("failed to read the request: {error}"))
        .and_then(|_| (plugin.generate)(&request))
        .and_then(|response| {
            std::io::stdout()
                .lock()
                .write_all(&response)
                .map_err(|error| format!("failed to write the response: {error}"))
        });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("protoc-gen-{}: {error}", plugin.name);
            ExitCode::FAILURE
        }
    }
}
