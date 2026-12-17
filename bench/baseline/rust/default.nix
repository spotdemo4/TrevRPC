{
  lib,
  trev,
  protobuf,
  clippy,
  interopProto,
}:
let
  # The unit tests and the smoke tests, which run the executable's server and client over loopback;
  # the trevrpc-bench-baseline-rust-test check runs them.
  testCommands = ''
    cargo test --offline
  '';

  # Clippy's run, which the trevrpc-bench-baseline-rust-lint check runs after rustfmt's. The
  # dependency derivation runs it as it is, so that the check finds its artifacts fresh, and ignores
  # its failures, which are the lint check's to report.
  lintCommands = ''
    cargo clippy --all-targets --offline -- -D warnings
  '';
in
trev.libs.mkRustPackage (final: {
  pname = "trevrpc-bench-baseline-rust";
  version = "0.0.0";

  src = lib.fileset.toSource {
    root = ../../..;
    fileset = lib.fileset.unions [
      # build.rs generates both libraries' Echo bindings from interop.proto.
      interopProto
      (lib.fileset.difference ./. (lib.fileset.fileFilter (file: file.hasExt "nix") ./.))
    ];
  };
  sourceRoot = "${final.src.name}/bench/baseline/rust";
  cargoLock.lockFile = ./Cargo.lock;
  # tonic-prost-build and connectrpc-build run protoc.
  nativeBuildInputs = [ protobuf ];
  # Build the bundled libzstd that crates.io users get by default, instead of the system one that
  # cargoSetupHook would otherwise make zstd-sys link.
  dontCargoUseSystemLibs = true;

  # The trevrpc-bench-baseline-rust-test check runs testCommands.
  doCheck = false;
  # The smoke tests serve on loopback.
  __darwinAllowLocalNetworking = true;

  # The dependencies of the tests and of Clippy, which run in the checks.
  cargoArtifactsArgs = {
    doCheck = true;
    nativeCheckInputs = [ clippy ];
    checkPhase = ''
      runHook preCheck
      ${testCommands}
      (
        ${lintCommands}
      ) || true
      runHook postCheck
    '';
  };

  passthru = { inherit lintCommands testCommands; };

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    if "$out/bin/trevrpc-bench-baseline-rust" 2> usage.out; then
      echo "trevrpc-bench-baseline-rust without a subcommand must fail" >&2
      exit 1
    fi
    grep -q 'server|bench' usage.out
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "trevrpc-bench-baseline-rust";
    description = "tonic and connect-rust baselines for TrevRPC's load benchmarks";
    license = lib.licenses.mit;
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
