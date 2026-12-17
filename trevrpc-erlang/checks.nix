# The Erlang runtime's and the Gleam binding's checks, which the flake names trevrpc-erlang-<name>.
{
  beamMinimal29Packages,
  callPackage,
  erlangBuildEnv,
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
  # The tests of a rebar3 package, with its xref, Dialyzer and ELP runs (see ./rebar3-checks.nix),
  # on the package's source. Checks of their own, so that what needs only the built applications,
  # such as the interop matrix, doesn't wait for them.
  test = package: {
    src = package;
    packages = package.testInputs or [ ];
    script = package.testScript;
  };
in
{
  test = test packages.trevrpc-erlang;
  qmux-test = test packages.trevrpc-erlang-qmux;
  protovalidate-test = test packages.trevrpc-erlang-protovalidate;
  # The interop executable's application.
  interop-test = {
    src = packages.trevrpc-erlang-interop.app;
    script = packages.trevrpc-erlang-interop.testScript;
  };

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
    env = erlangBuildEnv;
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
    env = erlangBuildEnv;
    script = ''
      PROTOC_GEN_TREVRPC_ERLANG=$(command -v protoc-gen-trevrpc-erlang) \
        bash trevrpc-erlang/interop/generate.sh "$TMPDIR/generated"
      diff -ru trevrpc-erlang/interop/src/generated "$TMPDIR/generated"
    '';
  };

  # trevrpc as Gleam builds and publishes it: the binding's tests, a Gleam server and client on
  # loopback.
  gleam = packages.trevrpc-erlang.gleam;

  # The protoc_gen_trevrpc_gleam Hex package builds with Gleam, and runs with gleam run -m.
  protoc-gen-gleam-package = packages.trevrpc-erlang.protocGenGleam.gleam;

  # The Gleam code protoc-gen-trevrpc-gleam generates compiles, every value survives gpb, and
  # protoc reads the bytes.
  protoc-gen-gleam = callPackage ./protoc-gen-trevrpc-gleam/test/gleam {
    inherit trevrpcProto;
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
    env = erlangBuildEnv;
    script = ''
      HOME=$(mktemp -d) mix format --check-formatted mix.exs 'test/**/*.exs'
    '';
  };

  # The mix.exs with which `mix escript.install hex` builds the Erlang and Elixir plugins' escripts:
  # protoc-gen-trevrpc-elixir's is a copy of protoc-gen-trevrpc-erlang's, and both are formatted.
  mix = {
    root = ./.;
    files = [
      ./protoc-gen-trevrpc-erlang/mix.exs
      ./protoc-gen-trevrpc-elixir/mix.exs
    ];
    packages = [ beamMinimal29Packages.elixir ];
    env = erlangBuildEnv;
    script = ''
      cmp protoc-gen-trevrpc-erlang/mix.exs protoc-gen-trevrpc-elixir/mix.exs
      HOME=$(mktemp -d) mix format --check-formatted protoc-gen-trevrpc-erlang/mix.exs
    '';
  };

  gleam-lint = {
    root = ../.;
    files = [
      ./src
      ./test
      ./protoc-gen-trevrpc-gleam/test/gleam/test
      ./protoc-gen-trevrpc-gleam/src/protoc_gen_trevrpc_gleam
    ];
    # pkgs.gleam, as gleam is the check above
    packages = [ pkgs.gleam ];
    script = ''
      gleam format --check trevrpc-erlang/src trevrpc-erlang/test \
        trevrpc-erlang/protoc-gen-trevrpc-gleam/test/gleam/test \
        trevrpc-erlang/protoc-gen-trevrpc-gleam/src/protoc_gen_trevrpc_gleam
    '';
  };

  protoc-gen-gleam-lint = {
    src = packages.trevrpc-erlang.protocGenGleam;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  # trevrpc's rebar3 files are what sync-erlang-deps makes of gleam.toml and manifest.toml, and
  # the manifest.toml of each package on the runtime locks the runtime's packages at its versions.
  deps = {
    root = ../.;
    files = [
      ./erlang_deps.py
      ./gleam.toml
      ./manifest.toml
      ./rebar.config
      ./rebar.lock
      ./interop/rebar.lock
      ./opentelemetry/manifest.toml
      ./protovalidate/gleam.toml
      ./protovalidate/manifest.toml
      ./protovalidate/rebar.config
      ./protovalidate/rebar.lock
      ./protoc-gen-trevrpc-erlang/gleam.toml
      ./protoc-gen-trevrpc-erlang/manifest.toml
      ./protoc-gen-trevrpc-erlang/rebar.config
      ./protoc-gen-trevrpc-erlang/rebar.lock
      ./protoc-gen-trevrpc-gleam/rebar.config
      ./protoc-gen-trevrpc-gleam/rebar.lock
      ./protoc-gen-trevrpc-gleam/manifest.toml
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
