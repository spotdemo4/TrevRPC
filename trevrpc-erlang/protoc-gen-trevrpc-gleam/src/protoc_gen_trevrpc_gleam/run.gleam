//// Runs protoc-gen-trevrpc-gleam from a Gleam project that has this package
//// as a dev dependency: `gleam run -m protoc_gen_trevrpc_gleam/run` reads a
//// `CodeGeneratorRequest` from standard input and writes the
//// `CodeGeneratorResponse` to standard output, as the escript does, or to
//// the file named after the module, as `trevrpc generate --gleam` asks:
//// `gleam run` passes on to standard output what rebar3 prints while it
//// builds the plugin's dependencies.

/// Runs the plugin, which halts the VM when it has written its response.
pub fn main() -> Nil {
  run()
}

@external(erlang, "protoc_gen_trevrpc_gleam", "run")
fn run() -> Nil
