// Only the bindings to libprotoc are unsafe.
#![deny(unsafe_code)]
//! `trevrpc`, which compiles protobuf schemas and generates `TrevRPC` services and messages for
//! every `TrevRPC` language, without protoc or buf.

mod bsr;
mod buflock;
mod cli;
mod compile;
mod config;
mod deps;
mod descriptor;
mod digest;
mod embedded;
mod generators;
mod git;
mod gotool;
mod languages;
#[allow(unsafe_code)]
mod libprotoc;
mod output;
mod plugin;
mod project;
mod scope;
mod settings;

use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::Path;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().collect();
    // Run under the name `protoc-gen-<plugin>`, the binary is that built-in plugin, so protoc and
    // buf can run it too.
    if let Some(plugin) = args
        .first()
        .and_then(|arg0| Path::new(arg0).file_stem())
        .and_then(|stem| stem.to_str())
        .and_then(|stem| stem.strip_prefix("protoc-gen-"))
        .and_then(plugin::builtin)
    {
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
