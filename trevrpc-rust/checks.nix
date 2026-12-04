# The Rust workspace's checks, which the flake names trevrpc-rust-<name>. The package runs the tests.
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
  lint = {
    src = package;
    packages = [
      rustfmt
      clippy
    ];
    script = ''
      cargo fmt --all --check
      cargo clippy --workspace --all-targets --offline -- -D warnings
      cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
      ${package.eachOtherProvider "clippy --all-targets" "-- -D warnings"}
    '';
  };
}
