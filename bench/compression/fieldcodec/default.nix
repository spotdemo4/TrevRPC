# The prototype, built for copying to the bench host:
#
#   nix build --no-link --print-out-paths --impure --expr \
#     'let pkgs = import (builtins.getFlake "github:nixos/nixpkgs/5845f98838c97f955775009bea141c8e442b692c") { }; in pkgs.callPackage ./bench/compression/fieldcodec { }'
#
# Pass `{ features = [ "profile" ]; }` for a build whose decoder helpers perf can tell apart.
{
  rustPlatform,
  lib,
  features ? [ ],
}:
rustPlatform.buildRustPackage {
  pname = "fieldcodec";
  buildFeatures = features;
  version = "0.0.0";
  # The repository, for the trevrpc-rust module the benchmark includes by path.
  src = lib.fileset.toSource {
    root = ../../..;
    fileset = lib.fileset.unions [
      ./Cargo.toml
      ./Cargo.lock
      ./src
      ../../../trevrpc-rust/src/compression/fields.rs
      ../../../trevrpc-rust/src/compression/fields/tests.rs
    ];
  };
  cargoRoot = "bench/compression/fieldcodec";
  buildAndTestSubdir = "bench/compression/fieldcodec";
  cargoLock.lockFile = ./Cargo.lock;
  # Build the bundled libzstd, as trevrpc-rust does, instead of linking the system one.
  dontCargoUseSystemLibs = true;
  # Keep frame pointers and symbols for perf.
  dontStrip = true;
  RUSTFLAGS = "-C force-frame-pointers=yes";
}
