# The files cargo builds the cli workspace with, without their Nix files: its members, trevrpc-cli
# and libprotoc, and the Rust services generator that trevrpc-cli depends on by path, with the
# trevrpc-rust workspace manifest whose lints the generator inherits. The trevrpc-cli package builds
# from them, and the release publishes libprotoc from them.
{ lib }:
let
  withoutNix = dir: lib.fileset.difference dir (lib.fileset.fileFilter (file: file.hasExt "nix") dir);
in
lib.fileset.unions [
  ../trevrpc-rust/Cargo.toml
  (withoutNix ../trevrpc-rust/crates/protoc-gen-trevrpc-rust)
  (withoutNix ./.)
]
