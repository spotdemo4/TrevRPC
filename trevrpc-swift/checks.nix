# The Swift client's checks, which the flake names trevrpc-swift-<name>. The package runs the tests.
{
  lib,
  protobuf,
  self,
  stdenv,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
in
{
  # The tests, on the package's source and vendored dependencies. A check of its own, so that the
  # package's release binaries are built without the testability the tests need.
  test = {
    src = packages.trevrpc-swift;
    # The package's postBuild builds protoc-gen-swift, which the tests don't need.
    postBuild = "";
    script = packages.trevrpc-swift.testCommands;
  };

  # The interop bindings are what interop/generate.sh generates from interop/proto with the
  # package's protoc-gen-swift and protoc-gen-trevrpc-swift, and the plugin's own
  # trevrpc/options.pb.swift what protoc-gen-swift generates from proto/.
  generated = {
    root = ../.;
    files = [
      ../interop/proto
      ../proto
      ./interop/generate.sh
      ./interop/gen
      ./Sources/protoc-gen-trevrpc-swift/trevrpc/options.pb.swift
    ];
    packages = [
      protobuf
      packages.trevrpc-swift
    ];
    script = ''
      bash trevrpc-swift/interop/generate.sh "$TMPDIR/gen"
      diff -ru trevrpc-swift/interop/gen "$TMPDIR/gen"
      mkdir "$TMPDIR/options"
      protoc -I proto --swift_out="$TMPDIR/options" trevrpc/options.proto
      diff -u trevrpc-swift/Sources/protoc-gen-trevrpc-swift/trevrpc/options.pb.swift \
        "$TMPDIR/options/trevrpc/options.pb.swift"
    '';
    meta.platforms = lib.platforms.linux;
  };
}
