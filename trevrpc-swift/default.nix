# The Swift client: the TrevRPC library, its native QUIC transport over swift-nio-quic, the protoc
# plugin, the TrevRPCGenerator build plugin that runs it, and the interop client, built for release as an app would build them. The trevrpc-swift-test
# check runs the tests, which check the runtime against the wire, QMux and zstd golden vectors and a
# scripted transport; the interop matrix checks it against every server.
{
  lib,
  stdenv,
  callPackage,
  protobuf,
  swift,
  swiftpm,
  qmuxGolden,
  wireGolden,
  zstdGolden,
}:
stdenv.mkDerivation (finalAttrs: {
  pname = "trevrpc-swift";
  version = "1.14.1";

  # flake-release archives this source as the registry release, so it holds the README, the
  # license and the registry metadata too.
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./LICENSE
      ./README.md
      ./package-metadata.json
      ./Package.swift
      ./Package.resolved
      ./Plugins
      ./Sources
      ./Tests
      ./interop
      ./proto
    ];
  };

  nativeBuildInputs = [
    swift
    swiftpm
  ];

  # Each fetched by the commit Package.resolved pins, so there is no hash to update with them.
  swiftpmDeps = callPackage ./swiftpm-deps.nix { } {
    name = "${finalAttrs.pname}-${finalAttrs.version}";
    resolved = ./Package.resolved;
  };

  # The products it installs, rather than every target: the TrevRPCGenerator plugin's protoc, which
  # swift-protobuf builds from source, is only for the plugin's own test target. protoc-gen-swift
  # comes from the swift-protobuf the runtime is built against, so that generated messages always
  # match the runtime's SwiftProtobuf. With the SwiftPM hook's flags, which find the toolchain's
  # modules, as its build phase passes them.
  buildPhase = ''
    runHook preBuild
    flags=()
    concatTo flags swiftpmFlags swiftpmFlagsArray
    for product in protoc-gen-trevrpc-swift protoc-gen-swift trevrpc-interop-swift; do
      TERM=dumb swift build --disable-sandbox -c release -j "$NIX_BUILD_CORES" "''${flags[@]}" \
        --product "$product"
    done
    runHook postBuild
  '';

  # The trevrpc-swift-test check runs the tests, in a debug build of their own: they reach the
  # runtime's internals, which a release build allows only with -enable-testing, and that costs the
  # release binaries a few percent of their speed.
  doCheck = false;
  # Nix shows only the last 1000 lines of a failed build, and the targets that run first fall
  # outside them, so a failed run ends with its failed tests and their issues again.
  passthru.testCommands = ''
    flags=()
    concatTo flags swiftpmFlags swiftpmFlagsArray
    # So that the status is swift test's, not tee's.
    set -o pipefail
    status=0
    TERM=dumb swift test --disable-sandbox -j "$NIX_BUILD_CORES" "''${flags[@]}" 2>&1 \
      | tee "$TMPDIR/swift-test.log" || status=$?
    if [ "$status" != 0 ]; then
      echo "swift test exited with $status. Its failures:"
      awk '/^✘/ { issue = 1; print; next } issue && /^↳/ { print; next } { issue = 0 }' \
        "$TMPDIR/swift-test.log"
      exit "$status"
    fi
  '';
  # The test check's.
  env = {
    TREVRPC_WIRE_GOLDEN = "${wireGolden}";
    TREVRPC_QMUX_GOLDEN = "${qmuxGolden}";
    TREVRPC_ZSTD_GOLDEN = "${zstdGolden}";
    # swift-testing captures a backtrace for every thrown error, and with this toolchain on Linux
    # unwinding through Task.sleep crashes the test runner.
    SWT_SWIFT_ERROR_BACKTRACING_ENABLED = "0";
  };

  installPhase = ''
    runHook preInstall
    bin="$(swiftpmBinPath)"
    for exe in protoc-gen-trevrpc-swift protoc-gen-swift trevrpc-interop-swift; do
      install -D -m 755 "$bin/$exe" "$out/bin/$exe"
    done
    runHook postInstall
  '';

  # The plugins run from the package and generate a client, the plugin prints its version, and the
  # interop client starts.
  doInstallCheck = true;
  nativeInstallCheckInputs = [ protobuf ];
  installCheckPhase = ''
    runHook preInstallCheck
    mkdir -p "$TMPDIR/proto" "$TMPDIR/generated"
    cat > "$TMPDIR/proto/echo.proto" <<'EOF'
    syntax = "proto3";
    package echo;
    message Message { string text = 1; }
    message Secret { string token = 1 [debug_redact = true]; }
    message Wrapper { map<string, Secret> secrets = 1; }
    service Echo {
      rpc Say(Message) returns (Message);
      rpc Keep(Wrapper) returns (Message);
    }
    EOF
    protoc --plugin=protoc-gen-swift="$out/bin/protoc-gen-swift" \
      --plugin=protoc-gen-trevrpc-swift="$out/bin/protoc-gen-trevrpc-swift" \
      --swift_out="$TMPDIR/generated" --trevrpc-swift_out="$TMPDIR/generated" \
      --proto_path="$TMPDIR/proto" echo.proto
    grep -q 'struct Echo_EchoClient' "$TMPDIR/generated/echo.trevrpc.swift"
    # A field marked debug_redact, however deeply nested, marks its message type.
    test "$(grep -c 'requestRedacted: true' "$TMPDIR/generated/echo.trevrpc.swift")" = 1
    ! grep -q 'responseRedacted' "$TMPDIR/generated/echo.trevrpc.swift"
    test -s "$TMPDIR/generated/echo.pb.swift"
    $out/bin/trevrpc-interop-swift client --help >/dev/null
    # The version Version.swift names, which bumper keeps current, is this package's.
    test "$("$out/bin/protoc-gen-trevrpc-swift" --version < /dev/null)" = "protoc-gen-trevrpc-swift ${finalAttrs.version}"
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "protoc-gen-trevrpc-swift";
    description = "A client and code generator for TrevRPC, a protobuf RPC framework over QUIC";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    # swift-nio-quic needs the 27 releases of Apple's platforms, newer than the SDK nixpkgs builds
    # with, so the package builds on Linux; Apple platforms build it with Xcode.
    platforms = lib.platforms.linux;
  };
})
