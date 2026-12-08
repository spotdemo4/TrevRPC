# The CLI's checks, which the flake names trevrpc-cli-<name>.
{
  clippy,
  lib,
  rustfmt,
  stdenv,
  self,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
  package = packages.trevrpc-cli;
in
{
  # The tests, then protoc-gen-trevrpc-go, which runs the Go service generator as WebAssembly,
  # against the built-in generator, on the protos of tests/go (tests/go_generator.rs).
  test = {
    src = package;
    script = ''
      ${package.testCommands}
      TREVRPC_GO_PLUGIN=${lib.getExe packages.trevrpc-go} \
        cargo test --offline -p trevrpc-cli --test go_generator -- --ignored
    '';
  };

  # That the WebAssembly module protoc-gen-trevrpc-go embeds is the one the Go service generator
  # builds into, on x86_64-linux on every system (see generators/wasm/default.nix).
  go-wasm = {
    root = ../trevrpc-go/cmd/protoc-gen-trevrpc-go;
    files = ../trevrpc-go/cmd/protoc-gen-trevrpc-go/trevrpc-go.wasm;
    script = ''
      if ! cmp ${self.packages.x86_64-linux.trevrpc-cli.goWasm}/trevrpc-go.wasm trevrpc-go.wasm; then
        echo "trevrpc-go/cmd/protoc-gen-trevrpc-go/trevrpc-go.wasm is out of date: run nix run .#sync-go-wasm" >&2
        exit 1
      fi
    '';
  };

  lint = {
    src = package;
    packages = [
      rustfmt
      clippy
    ];
    script = ''
      cargo fmt --package trevrpc-cli --package libprotoc --check
      ${package.lintCommands}
    '';
  };
}
