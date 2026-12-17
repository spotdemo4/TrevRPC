{
  lib,
  trev,
  protobuf,
  rustfmt,
  clippy,
  gnugrep,
  pebble,
  licenseFile,
  wireGolden,
  qmuxGolden,
  zstdGolden,
  fieldsGolden,
  interopProto,
  trevrpcProto,
}:
let
  # `cargo COMMAND ... ARGS` on trevrpc with each crypto provider but the default one, rind, on its
  # own, with every other feature: --all-features enables all three, and rind wins.
  eachOtherProvider = command: args: ''
    for provider in aws-lc-rs ring; do
      cargo ${command} -p trevrpc --offline --no-default-features \
        --features "$provider,webpki-roots,dev-certificate,buffa" ${args}
    done
  '';

  # Clippy's and rustdoc's runs, which the trevrpc-rust-lint check runs after rustfmt's. The
  # dependency derivation runs them as they are, so that the check finds its artifacts fresh: Clippy
  # checks a crate again when its arguments change. It ignores their failures, which are the lint
  # check's to report, so that a warning doesn't fail the package and its tests too.
  lintCommands = ''
    cargo clippy --workspace --all-targets --offline -- -D warnings
    cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
    ${eachOtherProvider "clippy --all-targets" "-- -D warnings"}
    # Rustdoc's lints, such as broken intra-doc links. trevrpc also on its own with its default
    # features, where its links must resolve without the buffa feature that other crates in the
    # workspace turn on.
    export RUSTDOCFLAGS="-D warnings"
    cargo doc --workspace --no-deps --offline
    cargo doc --workspace --no-deps --all-features --offline
    cargo doc -p trevrpc --no-deps --offline
  '';

  # What the tests need on PATH, which the trevrpc-rust-test check lists itself, as a check built
  # from a package that doesn't run its tests doesn't get the package's nativeCheckInputs: the
  # generator tests format its output to compare against the checked-in bindings, and the ACME test
  # gets a certificate from Pebble.
  testInputs = [
    rustfmt
    pebble
  ];

  # The tests, which the trevrpc-rust-test check runs, so that the interop and bench checks start
  # once the package has built the executables instead of after the tests.
  testCommands = ''
    cargo test --workspace --all-features --offline
    # Run every benchmark once so they keep compiling and working; the numbers are not checked.
    # Without --bench in its arguments Divan runs each benchmark once, as a test, so they are
    # built in the test profile next to the tests instead of a third time, optimized, by
    # `cargo bench`. A separate run, because --all-targets would leave out the doctests.
    cargo test --workspace --all-features --offline --bench '*'
    ${eachOtherProvider "test" ""}
  '';
in
trev.libs.mkRustPackage (final: {
  pname = "trevrpc-rust";
  version = "1.14.1";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      licenseFile
      interopProto
      trevrpcProto
      wireGolden
      qmuxGolden
      zstdGolden
      fieldsGolden
      # The workspace without the Nix files, which neither cargo nor the release needs, so that
      # they don't rebuild the workspace or end up in the published crate.
      (lib.fileset.difference ./. (lib.fileset.fileFilter (file: file.hasExt "nix") ./.))
    ];
  };
  sourceRoot = "${final.src.name}/trevrpc-rust";
  cargoLock.lockFile = ./Cargo.lock;
  cargoBuildFlags = [ "--workspace" ];
  # The build script of prost-protovalidate-types, which trevrpc-protovalidate needs, runs protoc.
  nativeBuildInputs = [ protobuf ];
  # Build the bundled C libraries (libzstd) that crates.io users get by default, instead of the
  # system ones that cargoSetupHook would otherwise make the -sys crates link.
  dontCargoUseSystemLibs = true;

  # The trevrpc-rust-test check runs testCommands.
  doCheck = false;
  # The tests and benchmarks bind loopback UDP sockets and run the interop executable against itself.
  __darwinAllowLocalNetworking = true;

  # The dependencies of the tests, and of Clippy and rustdoc, which run in the trevrpc-rust-lint
  # check. doCheck, as this derivation takes the package's otherwise.
  cargoArtifactsArgs = {
    doCheck = true;
    nativeCheckInputs = [
      rustfmt
      clippy
      pebble
    ];
    checkPhase = ''
      runHook preCheck
      ${testCommands}
      # In a subshell left by ||, where errexit is off: each command runs, and none fails the
      # build (see lintCommands).
      (
        ${lintCommands}
      ) || true
      runHook postCheck
    '';
  };

  installPhase = ''
    runHook preInstall
    for binary in protoc-gen-trevrpc-rust trevrpc-interop-rust; do
      path=$(find target -path "*/release/$binary" -type f -perm -0100 | head -n1)
      install -Dm755 "$path" "$out/bin/$binary"
    done
    runHook postInstall
  '';

  passthru = { inherit lintCommands testCommands testInputs; };

  doInstallCheck = true;
  nativeInstallCheckInputs = [ gnugrep ];
  installCheckPhase = ''
    runHook preInstallCheck
    ! grep -Eq '^tonic(-prost)?[[:space:]]*=' Cargo.toml
    test -x "$out/bin/protoc-gen-trevrpc-rust"
    test -x "$out/bin/trevrpc-interop-rust"
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "protoc-gen-trevrpc-rust";
    description = "Protobuf over QUIC, HTTP/3 & WebTransport";
    license = lib.licenses.mit;
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-rust/v${final.version}";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
