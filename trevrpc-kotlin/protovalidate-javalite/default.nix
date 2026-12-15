# zip.trev.trevrpc:protovalidate-javalite, which keeps a version of its own; see
# ../own-version-module.nix.
{
  callPackage,
  trevrpc-kotlin,
}:
callPackage ../own-version-module.nix {
  inherit trevrpc-kotlin;
  module = "protovalidate-javalite";
  version = "1.14.1";
  description = "buf.validate request validation for TrevRPC Kotlin clients on protobuf-javalite";
}
