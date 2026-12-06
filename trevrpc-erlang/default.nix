{
  lib,
  callPackage,
  beamMinimal29Packages,
  wireGolden,
  zstdGolden,
  trevrpcProto,
  # The qmux package next door (./qmux), a dependency rebar3 takes from _checkouts.
  qmux,
}:
let
  inherit (beamMinimal29Packages) buildRebar3;
  lock = callPackage ./deps.nix { } ./rebar.lock;
  # The test check's script, which rebar3 runs with every dependency in _checkouts: the locked Hex
  # packages and qmux.
  checks = callPackage ./rebar3-checks.nix { } {
    name = "trevrpc";
    root = ../.;
    directory = ./.;
    hexCheckouts = lock.checkouts;
    pathCheckouts = [
      {
        name = "qmux";
        src = "${qmux.src}/trevrpc-erlang/qmux";
        directory = ./qmux;
      }
    ];
  };
  # protoc-gen-trevrpc-erlang, protoc-gen-trevrpc-gleam and protoc-gen-trevrpc-elixir, which this
  # package provides like the other runtimes' packages provide their plugins. Each is an escript of
  # its own, built and tested in its own derivation.
  protocGen = callPackage ./protoc-gen-trevrpc-erlang { inherit trevrpcProto; };
  protocGenGleam = callPackage ./protoc-gen-trevrpc-gleam { inherit trevrpcProto; };
  protocGenElixir = callPackage ./protoc-gen-trevrpc-elixir { inherit trevrpcProto; };
in
(buildRebar3 (final: {
  name = "trevrpc";
  version = "1.14.1";

  # The application plus the golden vectors its tests read. rebar3 leaves the Gleam binding's
  # sources alone; gleam.nix builds and tests them. qmux, Gleam's path dependency, stays for
  # gleam publish, which flake-release runs here.
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      wireGolden
      zstdGolden
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./checks.nix
          ./default.nix
          ./deps.nix
          ./elp-lint.nix
          ./gleam.nix
          ./rebar3-checks.nix
          # The hex tarball check and its watchdog, which this build does not use.
          ./hex-tarball.nix
          ./hex-tarball-watchdog.sh
          ./erlang_deps.py
          ./test_erlang_deps.py
          (lib.fileset.maybeMissing ./_build)
          (lib.fileset.maybeMissing ./build)
          (lib.fileset.maybeMissing ./test/greet)
          # links for local builds; the build copies what they link
          ./_checkouts
          ./qmux/default.nix
          (lib.fileset.maybeMissing ./qmux/_build)
          # the interop executable, the protoc plugins and the OpenTelemetry, protovalidate and
          # autocert packages, packages of their own
          ./interop
          ./protoc-gen-trevrpc-erlang
          ./protoc-gen-trevrpc-gleam
          ./protoc-gen-trevrpc-elixir
          ./opentelemetry
          ./protovalidate
          ./autocert
        ]
      ))
    ];
  };
  sourceRoot = "${final.src.name}/trevrpc-erlang";

  # The direct dependencies; the rest come with them.
  beamDeps = lock.direct ++ [ qmux ];

  # The trevrpc-erlang-test check runs the tests.
  doCheck = false;

  postInstall = ''
    mkdir -p $out/bin
    ln -s ${protocGen}/bin/protoc-gen-trevrpc-erlang $out/bin/protoc-gen-trevrpc-erlang
    ln -s ${protocGenGleam}/bin/protoc-gen-trevrpc-gleam $out/bin/protoc-gen-trevrpc-gleam
    ln -s ${protocGenElixir}/bin/protoc-gen-trevrpc-elixir $out/bin/protoc-gen-trevrpc-elixir
  '';

  meta = {
    mainProgram = "protoc-gen-trevrpc-erlang";
    description = "Erlang runtime and Gleam binding for TrevRPC, with Erlang, Gleam and Elixir codegen";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
  };
})).overrideAttrs
  # buildRebar3 sets passthru itself. gleam is the same package built and tested by Gleam, as gleam
  # publish builds it for Hex.
  (
    previous: {
      passthru = previous.passthru // {
        inherit (checks) testScript;
        inherit
          protocGen
          protocGenGleam
          protocGenElixir
          ;
        gleam = callPackage ./gleam.nix {
          inherit (previous) version;
          inherit trevrpcProto;
          protocGen = protocGenGleam;
        };
      };
    }
  )
