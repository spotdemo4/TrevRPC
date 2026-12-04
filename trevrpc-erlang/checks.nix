# The Erlang runtime's and the Gleam binding's checks, which the flake names trevrpc-erlang-<name>.
# The packages run the tests.
{
  beamMinimal29Packages,
  callPackage,
  erlfmt,
  pkgs,
  protobuf,
  python3,
  stdenv,
  self,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
  # trevrpc/options.proto, which the Elixir fixture's proto imports.
  trevrpcProto = ../proto;
  hexTarball = callPackage ./hex-tarball.nix { };
in
{
  lint = {
    src = packages.trevrpc-erlang;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  qmux-lint = {
    src = packages.trevrpc-erlang-qmux;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  # The generated bindings in src/generated are left as generated.
  interop-lint = {
    root = ./interop;
    files = [
      ./interop/rebar.config
      ./interop/src
    ];
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src
    '';
  };

  otel-lint = {
    src = packages.trevrpc-erlang-otel;
    packages = [
      erlfmt
      pkgs.gleam
    ];
    script = ''
      erlfmt --check src/*.erl test/*.erl
      gleam format --check src test
    '';
    # The package's dialyzer run, which needs what its tests built.
    postCheck = "";
  };

  autocert-lint = {
    src = packages.trevrpc-erlang-autocert;
    packages = [
      erlfmt
      pkgs.gleam
    ];
    script = ''
      erlfmt --check src/*.erl test/*.erl
      gleam format --check src test
    '';
    # The package's dialyzer run, which needs what its tests built.
    postCheck = "";
  };

  protovalidate-lint = {
    src = packages.trevrpc-erlang-protovalidate;
    packages = [
      erlfmt
      pkgs.gleam
    ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
      gleam format --check src test
    '';
  };

  # trevrpc_protovalidate as Gleam builds and publishes it: the binding's tests.
  protovalidate-gleam = packages.trevrpc-erlang-protovalidate.gleam;

  # The interop bindings are what protoc-gen-trevrpc-erlang generates from interop/proto.
  interop-generated = {
    root = ../.;
    files = [
      ../interop/proto
      ../proto
      ./interop/generate.sh
      ./interop/src/generated
    ];
    packages = [
      protobuf
      packages.trevrpc-erlang
    ];
    script = ''
      PROTOC_GEN_TREVRPC_ERLANG=$(command -v protoc-gen-trevrpc-erlang) \
        bash trevrpc-erlang/interop/generate.sh "$TMPDIR/generated"
      diff -ru trevrpc-erlang/interop/src/generated "$TMPDIR/generated"
    '';
  };

  # trevrpc as Gleam builds and publishes it: the binding's tests, a Gleam server and client on
  # loopback.
  gleam = packages.trevrpc-erlang.gleam;

  # Every package flake-release publishes with Gleam, as gleam export hex-tarball builds it before
  # publishing: for production, without the dev dependencies the tests have.
  hex-tarball = hexTarball packages.trevrpc-erlang.gleam;
  otel-hex-tarball = hexTarball packages.trevrpc-erlang-otel;
  protovalidate-hex-tarball = hexTarball packages.trevrpc-erlang-protovalidate.gleam;
  autocert-hex-tarball = hexTarball packages.trevrpc-erlang-autocert;

  # The hex tarball watchdog's report reads the crash dump of the Erlang/OTP the checks build with:
  # a process blocked in a call shows with its name, current function and stack.
  hex-tarball-watchdog = {
    root = ./.;
    files = [ ./hex-tarball-watchdog.sh ];
    packages = [ beamMinimal29Packages.erlang ];
    script = ''
      source hex-tarball-watchdog.sh
      export ERL_CRASH_DUMP=$TMPDIR/erl_crash.dump
      READY=$TMPDIR/ready erl -noshell -eval '
        Silent = spawn(fun() -> receive after infinity -> ok end end),
        Waiter = spawn(fun() -> gen_server:call(Silent, never_answered, infinity) end),
        register(watchdog_test, Waiter),
        Wait = fun Wait() ->
          case erlang:process_info(Waiter, status) of
            {status, waiting} -> ok;
            _ -> timer:sleep(10), Wait()
          end
        end,
        Wait(),
        ok = file:write_file(os:getenv("READY"), <<>>),
        receive after infinity -> ok end' &
      erl=$!
      for ((i = 0; i < 600; i++)); do
        [ -e "$TMPDIR/ready" ] && break
        sleep 0.1
      done
      report=$(watchdogDumpErlang "$erl")
      wait "$erl" || true
      echo "$report"
      grep -E 'watchdog_test, queue 0: gen:do_call/4 \+ [0-9]+ < gen_server:call/3' <<<"$report"
    '';
  };

  # The Gleam code protoc-gen-trevrpc-gleam generates compiles, every value survives gpb, and
  # protoc reads the bytes.
  protoc-gen-gleam = callPackage ./protoc-gen-trevrpc-gleam/test/gleam {
    protocGen = packages.trevrpc-erlang.protocGenGleam;
  };

  # The Elixir code protoc-gen-trevrpc-elixir generates compiles, and an Elixir server and client
  # call each other through it.
  protoc-gen-elixir = callPackage ./protoc-gen-trevrpc-elixir/test/elixir {
    inherit (packages) trevrpc-erlang;
    inherit trevrpcProto;
    protocGen = packages.trevrpc-erlang.protocGenElixir;
  };

  elixir-lint = {
    root = ./protoc-gen-trevrpc-elixir/test/elixir;
    files = [
      ./protoc-gen-trevrpc-elixir/test/elixir/mix.exs
      ./protoc-gen-trevrpc-elixir/test/elixir/test
    ];
    packages = [ beamMinimal29Packages.elixir ];
    script = ''
      HOME=$(mktemp -d) mix format --check-formatted mix.exs 'test/**/*.exs'
    '';
  };

  gleam-lint = {
    root = ../.;
    files = [
      ./src
      ./test
      ./protoc-gen-trevrpc-gleam/test/gleam/test
    ];
    # pkgs.gleam, as gleam is the check above
    packages = [ pkgs.gleam ];
    script = ''
      gleam format --check trevrpc-erlang/src trevrpc-erlang/test \
        trevrpc-erlang/protoc-gen-trevrpc-gleam/test/gleam/test
    '';
  };

  protoc-gen-gleam-lint = {
    src = packages.trevrpc-erlang.protocGenGleam;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  # trevrpc's rebar3 files are what sync-erlang-deps makes of gleam.toml and manifest.toml.
  deps = {
    root = ../.;
    files = [
      ./erlang_deps.py
      ./gleam.toml
      ./manifest.toml
      ./rebar.config
      ./rebar.lock
      ./interop/rebar.lock
      ./protovalidate/gleam.toml
      ./protovalidate/manifest.toml
      ./protovalidate/rebar.config
      ./protovalidate/rebar.lock
      ./protoc-gen-trevrpc-erlang/rebar.config
      ./protoc-gen-trevrpc-erlang/rebar.lock
      ./protoc-gen-trevrpc-gleam/rebar.config
      ./protoc-gen-trevrpc-gleam/rebar.lock
      ./protoc-gen-trevrpc-elixir/rebar.config
      ./protoc-gen-trevrpc-elixir/rebar.lock
    ];
    packages = [ python3 ];
    script = ''
      python3 -I trevrpc-erlang/erlang_deps.py check
    '';
  };

  protoc-gen-elixir-lint = {
    src = packages.trevrpc-erlang.protocGenElixir;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  protoc-gen-lint = {
    src = packages.trevrpc-erlang.protocGen;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl test/support/*.erl
    '';
  };
}
