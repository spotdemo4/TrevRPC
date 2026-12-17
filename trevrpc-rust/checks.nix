# The Rust workspace's checks, which the flake names trevrpc-rust-<name>.
{
  clippy,
  rustfmt,
  stdenv,
  self,
}:
let
  package = self.packages.${stdenv.hostPlatform.system}.trevrpc-rust;
in
{
  # The workspace's tests, on the package's source and dependency artifacts. A check of its own, so
  # that what needs only the executables doesn't wait for them.
  test = {
    src = package;
    packages = package.testInputs;
    script = package.testCommands;
  };

  lint = {
    src = package;
    packages = [
      rustfmt
      clippy
    ];
    script = ''
      cargo fmt --all --check
      ${package.lintCommands}
    '';
  };
}
