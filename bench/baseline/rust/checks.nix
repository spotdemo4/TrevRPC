# The Rust baseline's checks, which the flake names trevrpc-bench-baseline-rust-<name>.
{
  clippy,
  rustfmt,
  stdenv,
  self,
}:
let
  package = self.packages.${stdenv.hostPlatform.system}.trevrpc-bench-baseline-rust;
in
{
  # The unit and smoke tests, on the package's source and dependency artifacts.
  test = {
    src = package;
    script = package.testCommands;
  };

  lint = {
    src = package;
    packages = [
      rustfmt
      clippy
    ];
    script = ''
      cargo fmt --check
      ${package.lintCommands}
    '';
  };
}
