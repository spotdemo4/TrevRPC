# The grpcbox baseline's checks, which the flake names trevrpc-bench-baseline-erlang-<name>.
{
  erlfmt,
  stdenv,
  self,
}:
let
  package = self.packages.${stdenv.hostPlatform.system}.trevrpc-bench-baseline-erlang;
in
{
  # xref, Dialyzer, ELP's lint and the tests, on the application's source (see
  # ../../../trevrpc-erlang/rebar3-checks.nix).
  test = {
    src = package.app;
    script = package.testScript;
  };

  # The generated message module is left as generated.
  lint = {
    root = ./.;
    files = [
      ./rebar.config
      ./generate/rebar.config
      ./src
      ./test
    ];
    packages = [ erlfmt ];
    env = package.erlangBuildEnv;
    script = ''
      erlfmt --check rebar.config generate/rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  # src/generated is what gpb generates from interop/proto with grpcbox_plugin's options.
  generated = {
    root = ../../..;
    files = [
      package.interopProto
      ./generate.sh
      ./src/generated
    ];
    packages = [ package.erlang ];
    env = package.erlangBuildEnv;
    script = ''
      GPB_EBIN=$(echo ${package.gpb}/lib/erlang/lib/gpb-*/ebin) \
        bash bench/baseline/erlang/generate.sh "$TMPDIR/generated"
      diff -ru bench/baseline/erlang/src/generated "$TMPDIR/generated"
    '';
  };
}
