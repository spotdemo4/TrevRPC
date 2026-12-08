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
  # The tests, then the built-in Go service generator against protoc-gen-trevrpc-go, the plugin it
  # was ported from, on the protos of tests/go (tests/go_parity.rs).
  test = {
    src = package;
    script = ''
      ${package.testCommands}
      TREVRPC_GO_PLUGIN=${lib.getExe packages.trevrpc-go} \
        cargo test --offline -p trevrpc-cli --test go_parity -- --ignored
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
