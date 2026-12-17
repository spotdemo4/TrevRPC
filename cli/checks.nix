# The CLI's checks, which the flake names trevrpc-cli-<name>.
{
  clippy,
  lib,
  rustfmt,
  stdenv,
  self,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
  package = packages.trevrpc-cli;

  # TrevRPC's plugins, which trevrpc runs: the test of each on its corpus, the variable that names
  # the plugin to it, and the plugin.
  plugins = [
    {
      test = "go_generator";
      variable = "TREVRPC_GO_PLUGIN";
      executable = lib.getExe packages.trevrpc-go;
    }
    {
      test = "kotlin_generator";
      variable = "TREVRPC_KOTLIN_PLUGIN";
      executable = lib.getExe packages.trevrpc-kotlin;
    }
    {
      test = "py_generator";
      variable = "TREVRPC_PY_PLUGIN";
      executable = lib.getExe packages.trevrpc-py.protocGen;
    }
    {
      test = "erlang_generator";
      variable = "TREVRPC_ERLANG_PLUGIN";
      executable = lib.getExe packages.trevrpc-erlang.protocGen;
    }
    {
      test = "elixir_generator";
      variable = "TREVRPC_ELIXIR_PLUGIN";
      executable = "${packages.trevrpc-erlang.protocGenElixir}/bin/protoc-gen-trevrpc-elixir";
    }
    {
      test = "gleam_generator";
      variable = "TREVRPC_GLEAM_PLUGIN";
      executable = lib.getExe packages.trevrpc-erlang.protocGenGleam;
    }
    {
      test = "js_generator";
      variable = "TREVRPC_JS_PLUGIN";
      executable = lib.getExe packages.trevrpc-js.protocGen;
    }
  ]
  # protoc-gen-trevrpc-swift, whose package builds on Linux only, and the flake leaves out
  # elsewhere.
  ++ lib.optional (packages ? trevrpc-swift) {
    test = "swift_generator";
    variable = "TREVRPC_SWIFT_PLUGIN";
    executable = "${packages.trevrpc-swift}/bin/protoc-gen-trevrpc-swift";
  };
in
{
  # The tests, then each plugin on its corpus (tests/<test>.rs and tests/support/generators.rs).
  test = {
    src = package;
    packages = package.testInputs;
    script =
      package.testCommands
      + lib.concatMapStrings (plugin: ''
        ${plugin.variable}=${plugin.executable} \
          cargo test --offline -p trevrpc-cli --test ${plugin.test} -- --ignored
      '') plugins;
  };

  lint = {
    src = package;
    packages = [
      rustfmt
      clippy
    ];
    script = ''
      cargo fmt --package trevrpc-cli --package libprotoc --check
      ${package.lintCommands}
    '';
  };
}
