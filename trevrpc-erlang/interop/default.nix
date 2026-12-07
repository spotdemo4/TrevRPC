{
  lib,
  callPackage,
  beamMinimal29Packages,
  erlangBuildEnv,
  makeWrapper,
  stdenvNoCC,
  trevrpc-erlang,
  trevrpc-erlang-protovalidate,
  qmux,
}:
let
  inherit (beamMinimal29Packages) buildRebar3 erlang;
  # The Hex dependencies of the runtime and of trevrpc_protovalidate, which rebar.lock holds.
  lock = callPackage ../deps.nix { } ./rebar.lock;

  # The test check's script: xref, dialyzer, which checks the generated bindings' specs against the
  # runtime's types, and the tests, which check the bench client's records payload against
  # bench/payload.py. rebar3 takes the runtime, trevrpc_protovalidate and their dependencies from
  # _checkouts instead of fetching them.
  checks = callPackage ../rebar3-checks.nix { } {
    name = "trevrpc_interop";
    root = ./.;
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
      {
        name = "trevrpc_protovalidate";
        src = "${trevrpc-erlang-protovalidate.src}/trevrpc-erlang/protovalidate";
        directory = ../protovalidate;
      }
    ];
    commands = [
      "xref"
      "dialyzer"
      "eunit"
    ];
  };

  app = buildRebar3 {
    name = "trevrpc_interop";
    version = "1.14.1";
    # Without _checkouts, which links the runtime for local builds.
    src = lib.fileset.toSource {
      root = ./.;
      fileset = lib.fileset.unions [
        ./rebar.config
        ./src
        ./test
      ];
    };
    beamDeps = [
      trevrpc-erlang
      trevrpc-erlang-protovalidate
    ];

    # The trevrpc-erlang-interop-test check runs checks.testScript.
    doCheck = false;
  };

  # Every application the executable loads.
  closure = deps: lib.unique (lib.concatMap (dep: [ dep ] ++ closure (dep.beamDeps or [ ])) deps);
  libs = closure [ app ];
  # The executable's ERL_LIBS, which the install check loads too.
  erlLibs = lib.concatMapStringsSep ":" (dep: "${dep}/lib/erlang/lib") libs;

  # erlang_quic's crypto NIF loads, and shares OTP's libcrypto: once crypto and the NIF are both
  # loaded, the VM maps one libcrypto. Platforms without /proc/self/maps check only the first.
  nifCheck = ''
    true = quic_crypto_nif:is_loaded(),
    _ = crypto:info_lib(),
    case file:read_file("/proc/self/maps") of
        {ok, Maps} ->
            [_] = lists:usort([
                lists:last(string:lexemes(Line, " "))
             || Line <- string:lexemes(binary_to_list(Maps), "\n"),
                string:find(Line, "libcrypto") =/= nomatch
            ]);
        {error, _} ->
            ok
    end,
    halt().
  '';
in
stdenvNoCC.mkDerivation {
  pname = "trevrpc-interop-erlang";
  inherit (app) version;

  dontUnpack = true;
  nativeBuildInputs = [ makeWrapper ];
  # The install check's VMs'; the executable runs with the VM's defaults.
  env = erlangBuildEnv;

  installPhase = ''
    runHook preInstall
    makeWrapper ${erlang}/bin/erl $out/bin/trevrpc-interop-erlang \
      --set ERL_LIBS ${erlLibs} \
      --add-flags "-noshell -s trevrpc_interop main -extra"
    runHook postInstall
  '';

  # The VM boots and loads the executable: a bad command line is a usage error. erlang_quic's crypto
  # NIF loads too (nifCheck); without it, erlang_quic falls back to OTP's crypto, which works but is
  # slower.
  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    export HOME=$(mktemp -d)
    status=0
    $out/bin/trevrpc-interop-erlang nope 2>/dev/null || status=$?
    test "$status" = 2
    ERL_LIBS=${erlLibs} ${erlang}/bin/erl -noshell -eval ${lib.escapeShellArg nifCheck}
    runHook postInstallCheck
  '';

  # The application, which the test check checks with testScript.
  passthru = {
    inherit app;
    inherit (checks) testScript;
  };

  meta = {
    mainProgram = "trevrpc-interop-erlang";
    description = "TrevRPC interop executable for the Erlang runtime";
    license = lib.licenses.mit;
    platforms = erlang.meta.platforms;
  };
}
