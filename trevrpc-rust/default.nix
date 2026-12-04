{
  lib,
  mkRustPackage,
  protobuf,
  rustfmt,
  clippy,
  gnugrep,
  pebble,
  licenseFile,
  wireGolden,
  zstdGolden,
  interopProto,
  trevrpcProto,
}:
let
  # `cargo COMMAND ... ARGS` on trevrpc with each crypto provider but the default one, rind, on its
  # own, with every other feature: --all-features enables all three, and rind wins. The lint check
  # uses it too.
  eachOtherProvider = command: args: ''
    for provider in aws-lc-rs ring; do
      cargo ${command} -p trevrpc --offline --no-default-features \
        --features "$provider,webpki-roots,dev-certificate,buffa" ${args}
    done
  '';
in
mkRustPackage (final: {
  pname = "trevrpc-rust";
  version = "1.14.1";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      licenseFile
      interopProto
      trevrpcProto
      wireGolden
      zstdGolden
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

  doCheck = true;
  # The tests and benchmarks bind loopback UDP sockets and run the interop executable against itself.
  __darwinAllowLocalNetworking = true;
  # The generator tests format its output to compare against the checked-in bindings, and the ACME
  # test gets a certificate from Pebble.
  nativeCheckInputs = [
    rustfmt
    pebble
  ];
  checkPhase = ''
    runHook preCheck
    cargo test --workspace --all-features --offline
    # Run every benchmark once so they keep compiling and working; the numbers are not checked.
    # Without --bench in its arguments Divan runs each benchmark once, as a test, so they are
    # built in the test profile next to the tests instead of a third time, optimized, by
    # `cargo bench`. A separate run, because --all-targets would leave out the doctests.
    cargo test --workspace --all-features --offline --bench '*'
    ${eachOtherProvider "test" ""}
    runHook postCheck
  '';

  # The dependencies are also checked for Clippy, whose lints run in the trevrpc-rust-lint check.
  cargoArtifactsArgs = {
    # The dependency build stubs every crate of the workspace, crates/ring-rind among them, but the
    # registry crates that call ring compile against that crate there, as the workspace patches ring
    # with it: give it its real source. Only this file goes in, so other changes keep the cache.
    postPatch = ''
      install -m644 ${./crates/ring-rind/src/lib.rs} crates/ring-rind/src/lib.rs
    '';
    nativeCheckInputs = [
      rustfmt
      clippy
      pebble
    ];
    checkPhase = ''
      runHook preCheck
      cargo test --workspace --all-features --offline
      cargo test --workspace --all-features --offline --bench '*'
      cargo clippy --workspace --all-targets --offline
      cargo clippy --workspace --all-targets --all-features --offline
      ${eachOtherProvider "test" ""}
      ${eachOtherProvider "clippy --all-targets" ""}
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

  passthru = { inherit eachOtherProvider; };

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
