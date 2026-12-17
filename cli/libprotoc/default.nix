# The crate's source, which the rust release job publishes; trevrpc-cli builds and tests it.
{
  lib,
  crateSource,
}:
crateSource {
  pname = "trevrpc-cli-libprotoc";
  version = "0.1.0";
  directory = ./.;
  fileset = import ../workspace.nix { inherit lib; };
  description = "Compiles protobuf schemas in-process with libprotoc, as protoc does, editions included";
  # src/compile.cc ports protoc's checks, which are BSD-3-Clause.
  license = with lib.licenses; [
    mit
    bsd3
  ];
}
