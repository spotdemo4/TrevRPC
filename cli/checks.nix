# The CLI's checks, which the flake names trevrpc-cli-<name>.
{
  clippy,
  lib,
  runCommand,
  rustfmt,
  stdenv,
  self,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
  package = packages.trevrpc-cli;

  # The Unicode version of the flake's Go (unicode.Version), which unicode-properties is held at.
  goUnicodeVersion =
    runCommand "go-unicode-version" { nativeBuildInputs = [ packages.trevrpc-go.go ]; }
      ''
        export HOME=$TMPDIR GOCACHE=$TMPDIR/go-cache
        printf 'package main\nimport ("fmt"; "unicode")\nfunc main() { fmt.Print(unicode.Version) }\n' > main.go
        go run main.go > $out
      '';

  # The WebAssembly modules committed beside their plugins (see default.nix), and the x86_64-linux
  # build of a language's module, which they must be.
  inherit (package) committedWasm;
  builtWasm =
    language: "${self.packages.x86_64-linux.trevrpc-cli.wasm.${language}}/trevrpc-${language}.wasm";

  # The plugins the built-in generators were ported from: the test that compares each with its
  # generator, the variable that names the plugin to it, and the plugin.
  plugins = [
    # protoc-gen-trevrpc-go, which now runs the Go service generator as WebAssembly.
    {
      test = "go_generator";
      variable = "TREVRPC_GO_PLUGIN";
      executable = lib.getExe packages.trevrpc-go;
    }
    # protoc-gen-trevrpc-kotlin, which now runs the Kotlin client generator as WebAssembly, compiled
    # to JVM classes with Chicory.
    {
      test = "kotlin_generator";
      variable = "TREVRPC_KOTLIN_PLUGIN";
      executable = lib.getExe packages.trevrpc-kotlin;
    }
    # protoc-gen-trevrpc-py, the Python plugin the Python client generator was ported from.
    {
      test = "py_generator";
      variable = "TREVRPC_PY_PLUGIN";
      executable = lib.getExe packages.trevrpc-py.protocGen;
    }
    # protoc-gen-trevrpc-erlang, the escript the Erlang service generator was ported from, which
    # writes gpb's message modules beside it; checked through --erlang (see tests/erlang_generator.rs).
    {
      test = "erlang_generator";
      variable = "TREVRPC_ERLANG_PLUGIN";
      executable = lib.getExe packages.trevrpc-erlang.protocGen;
    }
    # protoc-gen-trevrpc-elixir, the escript the Elixir service generator was ported from, which
    # writes gpb's message modules beside it; checked through --elixir (see tests/elixir_generator.rs).
    {
      test = "elixir_generator";
      variable = "TREVRPC_ELIXIR_PLUGIN";
      executable = "${packages.trevrpc-erlang.protocGenElixir}/bin/protoc-gen-trevrpc-elixir";
    }
    # protoc-gen-trevrpc-gleam, the escript the Gleam generator was ported from, which writes gpb's
    # modules beside it; checked through --gleam (see tests/gleam_generator.rs).
    {
      test = "gleam_generator";
      variable = "TREVRPC_GLEAM_PLUGIN";
      executable = lib.getExe packages.trevrpc-erlang.protocGenGleam;
    }
    # protoc-gen-trevrpc-js, which now runs the JavaScript codec generator as WebAssembly.
    {
      test = "js_generator";
      variable = "TREVRPC_JS_PLUGIN";
      executable = lib.getExe packages.trevrpc-js.protocGen;
    }
  ]
  # protoc-gen-trevrpc-swift, which the Swift client generator was ported from; the package builds
  # on Linux only, and the flake leaves it out elsewhere.
  ++ lib.optional (packages ? trevrpc-swift) {
    test = "swift_generator";
    variable = "TREVRPC_SWIFT_PLUGIN";
    executable = "${packages.trevrpc-swift}/bin/protoc-gen-trevrpc-swift";
  };
in
{
  # The tests, then that unicode-properties has the Unicode version of the flake's Go
  # (generators/src/go/names.rs), then each plugin a built-in generator was ported from against that
  # generator, on the protos of the generator's corpus (tests/<test>.rs and
  # tests/support/generators.rs).
  test = {
    src = package;
    script =
      package.testCommands
      + ''
        TREVRPC_GO_UNICODE_VERSION=$(< ${goUnicodeVersion}) \
          cargo test --workspace --offline --lib go::names::tests::unicode_version_is_go_s -- --ignored --exact
      ''
      + lib.concatMapStrings (plugin: ''
        ${plugin.variable}=${plugin.executable} \
          cargo test --offline -p trevrpc-cli --test ${plugin.test} -- --ignored
      '') plugins;
  };

  # That each WebAssembly module committed beside its plugin is the one its generator builds into,
  # on x86_64-linux on every system (see generators/wasm/default.nix): `nix run .#sync-wasm` writes
  # them.
  wasm = {
    root = ../.;
    files = map (module: ../. + "/${module.file}") committedWasm;
    script = lib.concatMapStrings (module: ''
      if ! cmp ${builtWasm module.language} ${module.file}; then
        echo "${module.file} is out of date: run nix run .#sync-wasm" >&2
        exit 1
      fi
    '') committedWasm;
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
