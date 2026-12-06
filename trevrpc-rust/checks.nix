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
      # Rustdoc's lints, such as broken intra-doc links. trevrpc also on its own with its default
      # features, where its links must resolve without the buffa feature that other crates in the
      # workspace turn on.
      export RUSTDOCFLAGS="-D warnings"
      ${package.docCommands}
    '';
  };
}
