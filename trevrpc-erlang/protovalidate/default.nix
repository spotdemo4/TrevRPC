# The trevrpc_protovalidate package, built and tested with rebar3, with the runtime and qmux, its
# path dependencies, from the source beside it. Its tests check the request types of test/proto,
# whose descriptor sets protoc writes, with a server and a channel on loopback. gleam is the same
# package built and tested by Gleam, as gleam publish builds it for Hex.
{
  lib,
  callPackage,
  beamMinimal29Packages,
  protobuf,
  # The runtime and qmux, which rebar3 takes from _checkouts.
  trevrpc-erlang,
  qmux,
}:
let
  inherit (beamMinimal29Packages) buildRebar3;
  # The package's Hex dependencies and the runtime's, which its lock holds one level deeper.
  lock = callPackage ../deps.nix { } ./rebar.lock;
  # The test check's script, which rebar3 runs with every dependency in _checkouts: the locked Hex
  # packages, the runtime and qmux.
  checks = callPackage ../rebar3-checks.nix { } {
    name = "trevrpc_protovalidate";
    root = ../..;
    directory = ./.;
    hexCheckouts = lock.checkouts;
    pathCheckouts = [
      {
        name = "trevrpc";
        src = "${trevrpc-erlang.src}/trevrpc-erlang";
        directory = ../.;
      }
      {
        name = "qmux";
        src = "${qmux.src}/trevrpc-erlang/qmux";
        directory = ../qmux;
      }
    ];
  };
in
(buildRebar3 (final: {
  name = "trevrpc_protovalidate";
  version = "0.1.1";

  # The package plus buf/validate/validate.proto, which its tests' protos import.
  src = lib.fileset.toSource {
    root = ../..;
    fileset = lib.fileset.unions [
      ../../interop/proto/buf
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./default.nix
          ./gleam.nix
          # links for local builds; the build copies what they link
          ./_checkouts
          (lib.fileset.maybeMissing ./_build)
          (lib.fileset.maybeMissing ./build)
        ]
      ))
    ];
  };
  # sourceRoot, so that flake-release finds gleam.toml there.
  sourceRoot = "${final.src.name}/trevrpc-erlang/protovalidate";

  # The direct dependencies; the rest come with them.
  beamDeps = [ trevrpc-erlang ] ++ lock.direct;

  # The trevrpc-erlang-protovalidate-test check runs the tests.
  doCheck = false;

  meta = {
    description = "protovalidate request validation with CEL rules for TrevRPC";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/protovalidate";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
  };
})).overrideAttrs
  # buildRebar3 sets passthru itself.
  (
    previous: {
      passthru = previous.passthru // {
        inherit (checks) testScript;
        # The tests write the descriptor sets of test/proto with protoc. The test check lists it
        # itself, as a check built from a package that doesn't run its tests doesn't get the
        # package's nativeCheckInputs.
        testInputs = [ protobuf ];
        gleam = callPackage ./gleam.nix { inherit (previous) version; };
      };
    }
  )
