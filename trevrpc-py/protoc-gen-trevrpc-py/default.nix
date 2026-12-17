# protoc-gen-trevrpc-py, which generates TrevRPC clients for protobuf-py's messages.
{
  lib,
  trev,
  python314,
}:
trev.libs.mkUvPackage {
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./LICENSE
      ./README.md
      ./pyproject.toml
      ./uv.lock
      ./src
      ./tests
    ];
  };
  python = python314;
  # pytest, which the build runs on the tests.
  groups = [ "dev" ];

  meta = {
    description = "Generates TrevRPC clients for protobuf-py messages";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    mainProgram = "protoc-gen-trevrpc-py";
  };
}
