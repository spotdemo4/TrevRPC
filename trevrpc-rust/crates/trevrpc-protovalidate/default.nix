# The crate's source, which the rust release job publishes; trevrpc-rust builds it.
{ crateSource }:
crateSource {
  pname = "trevrpc-rust-protovalidate";
  version = "1.14.1";
  directory = ./.;
  # The trevrpc-rust workspace.
  fileset = ../..;
  description = "buf.validate request validation for TrevRPC servers";
}
