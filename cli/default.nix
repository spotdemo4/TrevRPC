{
  lib,
  stdenv,
  callPackage,
  mkRustPackage,
  pkg-config,
  protobuf,
  git,
  clippy,
  licenseFile,
  trevrpcProto,
  interopProto,
}:
let
  # The tests of the code generator and the libprotoc crate, which the trevrpc-cli-test check runs.
  # They compare both with protoc.
  testCommands = ''
    cargo test --workspace --offline
  '';

  # Clippy's run, which the trevrpc-cli-lint check runs after rustfmt's. The dependency derivation
  # runs it as it is, so that the check finds its artifacts fresh, and ignores its failures, which
  # are the lint check's to report.
  lintCommands = ''
    cargo clippy --workspace --all-targets --offline -- -D warnings
  '';

  # Cross and static builds, such as trevrpc-cli.x86_64-unknown-linux-musl, are only built: the
  # tests and lints run on the native one.
  checked = lib.systems.equals stdenv.buildPlatform stdenv.hostPlatform;

  # The protobuf whose libprotoc compiles the protos (libprotoc/build.rs), and whose well-known
  # types the binary carries. Its static build fails upb's ArenaTest.FuzzRefArenaRace with a segfault; upb
  # is protobuf's C runtime, which libprotoc's compiler doesn't use.
  libprotoc =
    if stdenv.hostPlatform.isStatic then
      protobuf.overrideAttrs { GTEST_FILTER = "-ArenaTest.FuzzRefArenaRace"; }
    else
      protobuf;
in
mkRustPackage (final: {
  pname = "trevrpc-cli";
  version = "0.1.0";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      licenseFile
      # The protos the binary carries: trevrpc/options.proto, and buf/validate/validate.proto from
      # the interop protos, which the tests generate.
      trevrpcProto
      interopProto
      # The Rust services generator, and the workspace manifest whose lints it inherits.
      ../trevrpc-rust/Cargo.toml
      ../trevrpc-rust/crates/protoc-gen-trevrpc-rust
      # The Python plugin's manifest, whose version the Python client generator's files name.
      ../trevrpc-py/protoc-gen-trevrpc-py/pyproject.toml
      # The JavaScript codec generator's version, which its generated files carry.
      ../trevrpc-js/protoc-gen-trevrpc-js/package.json
      (lib.fileset.difference ./. (lib.fileset.fileFilter (file: file.hasExt "nix") ./.))
    ];
  };
  sourceRoot = "${final.src.name}/cli";
  cargoLock.lockFile = ./Cargo.lock;

  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ libprotoc ];

  # The trevrpc-cli-test check runs testCommands.
  doCheck = false;
  # The tests run protoc, the binary under its plugin names, and git, which serves the git
  # dependencies' repositories.
  nativeCheckInputs = [
    protobuf
    git
  ];
  # The dependency tests serve a buf Schema Registry on a loopback socket.
  __darwinAllowLocalNetworking = true;

  # The dependencies of the tests and of Clippy, which run in the checks.
  cargoArtifactsArgs = lib.optionalAttrs checked {
    doCheck = true;
    nativeCheckInputs = [
      protobuf
      git
      clippy
    ];
    checkPhase = ''
      runHook preCheck
      ${testCommands}
      (
        ${lintCommands}
      ) || true
      runHook postCheck
    '';
  };

  passthru = {
    inherit lintCommands testCommands;
    # The generators that plugins run as WebAssembly, each language's module of its own:
    # wasm.go for protoc-gen-trevrpc-go, wasm.js for protoc-gen-trevrpc-js, and wasm.kotlin for
    # protoc-gen-trevrpc-kotlin.
    wasm = lib.genAttrs [ "go" "js" "kotlin" ] (
      language:
      callPackage ./generators/wasm {
        inherit (final) src;
        inherit language;
        lockFile = ./Cargo.lock;
      }
    );
    # The modules committed beside their plugins, where a package manager fetches the plugin's
    # source, as Go's fetches protoc-gen-trevrpc-go's: the language, and the module's path from the
    # repository's root. `nix run .#sync-wasm` writes them, and the trevrpc-cli-wasm check compares
    # them with the modules. The npm package of protoc-gen-trevrpc-js embeds its module instead.
    committedWasm = [
      {
        language = "go";
        file = "trevrpc-go/cmd/protoc-gen-trevrpc-go/trevrpc-go.wasm";
      }
    ];
  };

  doInstallCheck = checked;
  installCheckPhase = ''
    runHook preInstallCheck
    "$out/bin/trevrpc" --version
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "trevrpc";
    description = "Generates TrevRPC and protobuf code for every TrevRPC language, without protoc or buf";
    # The binary links libprotoc and libprotobuf (BSD-3-Clause) and Abseil (Apache-2.0), statically
    # in static builds.
    license = with lib.licenses; [
      mit
      bsd3
      asl20
    ];
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
