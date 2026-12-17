# The crate's source, which the rust release job publishes; trevrpc-rust builds it.
{ crateSource }:
crateSource {
  pname = "trevrpc-rust-protoc-gen";
  version = "1.14.1";
  directory = ./.;
  # The trevrpc-rust workspace.
  fileset = ../..;
  description = "protoc and buf plugin that generates TrevRPC services for Rust";
}
