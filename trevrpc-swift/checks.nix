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
  # The tests, on the package's source and dependency artifacts. A check of its own, so that what
  # needs only the executables doesn't wait for them.
  test = {
    src = packages.trevrpc-swift;
    env = packages.trevrpc-swift.testEnv;
    script = packages.trevrpc-swift.testCommands;
  };

  # The interop bindings are what interop/generate.sh generates from interop/proto with the
  # package's protoc-gen-swift and protoc-gen-trevrpc-swift, the plugin's own
  # trevrpc/options.pb.swift what protoc-gen-swift generates from proto/, and the package's
  # proto/trevrpc/options.proto, which the TrevRPCGenerator build plugin compiles against since the
  # package's mirror and registry releases hold trevrpc-swift/ alone, a copy of proto/'s.
  generated = {
    root = ../.;
    files = [
      ../interop/proto
      ../proto
      ./interop/generate.sh
      ./interop/gen
      ./Sources/protoc-gen-trevrpc-swift/trevrpc/options.pb.swift
      ./proto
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
      diff -ru proto/trevrpc trevrpc-swift/proto/trevrpc
    '';
    meta.platforms = lib.platforms.linux;
  };
}
