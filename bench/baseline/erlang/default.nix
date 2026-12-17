# The grpcbox baseline of the load benchmarks (see README.md): an Erlang executable that does not
# depend on TrevRPC, with grpcbox and its dependencies from rebar.lock.
{
  lib,
  applyPatches,
  callPackage,
  beamMinimal29Packages,
  erlangBuildEnv,
  makeWrapper,
  stdenvNoCC,
  interopProto,
}:
let
  inherit (beamMinimal29Packages) buildRebar3 erlang;
  deps = callPackage ../../../trevrpc-erlang/deps.nix { };
  # grpcbox and what it needs, which rebar.lock holds.
  lock = deps ./rebar.lock;
  # gpb, which generate.sh compiles interop.proto with, from generate/rebar.lock.
  gpb = (deps ./generate/rebar.lock).deps.gpb;

  # chatterbox with chatterbox-rollback.patch, which stops a send that overdraws the connection's
  # send window from queuing its body twice (see README.md). The executable loads it in place of
  # the locked chatterbox, and the tests compile against it; grpcbox, compiled against the locked
  # one, uses none of the patched code at compile time.
  chatterboxSource = applyPatches {
    name = "ts_chatterbox-patched";
    src = lock.sources.chatterbox;
    patches = [ ./chatterbox-rollback.patch ];
  };
  chatterbox = lock.deps.chatterbox.overrideAttrs { src = chatterboxSource; };
  patched = dep: if dep.outPath == lock.deps.chatterbox.outPath then chatterbox else dep;
  sources = lock.sources // {
    chatterbox = chatterboxSource;
  };
  # deps.nix's checkouts, with the patched chatterbox.
  hexCheckouts = ''
    mkdir -p _checkouts
    ${lib.concatMapStrings (name: "cp -R ${sources.${name}} _checkouts/${name}\n") (
      builtins.attrNames sources
    )}
    chmod -R u+w _checkouts
  '';

  # The test check's script: xref, Dialyzer, and the tests, which check the records payload against
  # bench/payload.py and run every scenario against the server. rebar3 takes the dependencies from
  # _checkouts instead of fetching them.
  checks = callPackage ../../../trevrpc-erlang/rebar3-checks.nix { } {
    name = "trevrpc_bench_baseline";
    root = ./.;
    directory = ./.;
    inherit hexCheckouts;
    commands = [
      "xref"
      "dialyzer"
      "eunit"
    ];
  };

  app = buildRebar3 {
    name = "trevrpc_bench_baseline";
    version = "0.0.0";
    src = lib.fileset.toSource {
      root = ./.;
      fileset = lib.fileset.unions [
        ./rebar.config
        ./src
        ./test
      ];
    };
    beamDeps = lock.direct;

    # The trevrpc-bench-baseline-erlang-test check runs checks.testScript.
    doCheck = false;
  };

  # Every application the executable loads, the patched chatterbox in place of the locked one.
  closure = deps: lib.unique (lib.concatMap (dep: [ dep ] ++ closure (dep.beamDeps or [ ])) deps);
  erlLibs = lib.concatMapStringsSep ":" (dep: "${patched dep}/lib/erlang/lib") (closure [ app ]);
in
stdenvNoCC.mkDerivation {
  pname = "trevrpc-bench-baseline-erlang";
  inherit (app) version;

  dontUnpack = true;
  nativeBuildInputs = [ makeWrapper ];
  # The install check's VM's; the executable runs with the VM's defaults.
  env = erlangBuildEnv;

  installPhase = ''
    runHook preInstall
    makeWrapper ${erlang}/bin/erl $out/bin/trevrpc-bench-baseline-erlang \
      --set ERL_LIBS ${erlLibs} \
      --add-flags "-noshell -s trevrpc_bench_baseline main -extra"
    runHook postInstall
  '';

  # The VM boots and loads the executable: a bad command line is a usage error.
  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    export HOME=$(mktemp -d)
    status=0
    $out/bin/trevrpc-bench-baseline-erlang nope 2> usage.out || status=$?
    test "$status" = 2
    grep -q 'server|bench' usage.out
    runHook postInstallCheck
  '';

  passthru = {
    # The application, which the test check checks with testScript, and gpb and the VM for the
    # check that src/generated is current.
    inherit
      app
      gpb
      erlang
      erlangBuildEnv
      interopProto
      ;
    inherit (checks) testScript;
  };

  meta = {
    mainProgram = "trevrpc-bench-baseline-erlang";
    description = "grpcbox baseline for TrevRPC's load benchmarks";
    license = lib.licenses.mit;
    platforms = erlang.meta.platforms;
  };
}
