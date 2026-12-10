{
  callPackage,
  licenseFile,
}:
callPackage ../crate-source.nix { inherit licenseFile; } {
  pname = "trevrpc-rust-protoc-gen";
  version = "1.14.1";
  directory = ./.;
  description = "protoc and buf plugin that generates TrevRPC services for Rust";
}
