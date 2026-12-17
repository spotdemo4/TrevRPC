# The Swift client: the TrevRPC library, its native QUIC transport over swift-nio-quic, the protoc
# plugin, the TrevRPCGenerator build plugin that runs it, and the interop client, built for release
# as an app would build them. The trevrpc-swift-test check runs the tests, which check the runtime
# against the wire, QMux and zstd golden vectors and a scripted transport; the interop matrix checks
# it against every server.
{
  lib,
  stdenv,
  trev,
  apple-sdk_27,
  protobuf,
  qmuxGolden,
  wireGolden,
  zstdGolden,
  fieldsGolden,
}:
let
  # The products it installs, rather than every target: the TrevRPCGenerator plugin's protoc, which
  # swift-protobuf builds from source, is only for the plugin's own test target. protoc-gen-swift
  # comes from the swift-protobuf the runtime is built against, so that generated messages always
  # match the runtime's SwiftProtobuf. With the SwiftPM hook's flags, which find the toolchain's
  # modules, as its build phase passes them. The dependency artifacts build the same products, so
  # that the package finds them all built.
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

  # The tests, which the trevrpc-swift-test check runs, so that the interop matrix starts once the
  # package has built the executables instead of after the tests. A debug build in a scratch path of
  # their own, as mkSwiftPackage's check phase uses: they reach the runtime's internals, which a
  # release build allows only with -enable-testing, which costs the release binaries a few percent of
  # their speed, and a debug build keeps the runtime's assertions. Nix shows only the last 1000 lines
  # of a failed build, and the targets that run first fall outside them, so a failed run ends with
  # its failed tests and their issues again.
  testCommands = ''
    flags=()
    concatTo flags swiftpmFlags swiftpmFlagsArray
  ''
  # A debug build signs its products ad hoc with the entitlement that lets a debugger attach, and
  # nixpkgs' codesign can't sign the resource bundles that have no executable. XCTest comes with
  # Xcode, and the tests use swift-testing.
  + lib.optionalString stdenv.hostPlatform.isDarwin ''
    flags+=(--disable-get-task-allow-entitlement --disable-xctest)
  ''
  + ''
    mkdir -p .build-test
    if [ ! -e .build-test/workspace-state.json ]; then
      cp .build/workspace-state.json .build-test/
    fi
    # So that the status is swift test's, not tee's.
    set -o pipefail
    status=0
    TERM=dumb swift test --disable-sandbox --scratch-path .build-test -j "$NIX_BUILD_CORES" \
      "''${flags[@]}" 2>&1 | tee "$TMPDIR/swift-test.log" || status=$?
    if [ "$status" != 0 ]; then
      echo "swift test exited with $status. Its failures:"
      awk '/^✘/ { issue = 1; print; next } issue && /^↳/ { print; next } { issue = 0 }' \
        "$TMPDIR/swift-test.log"
      exit "$status"
    fi
  '';
in
trev.libs.mkSwiftPackage (finalAttrs: {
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
  # Read as the package is evaluated: mkSwiftPackage fetches each dependency by the commit it pins,
  # so there is no hash to update with them.
  resolved = ./Package.resolved;

  inherit buildPhase;

  # swift-nio-quic's APIs are available from the 27 releases of Apple's platforms, which nixpkgs'
  # default SDK predates.
  buildInputs = lib.optionals stdenv.hostPlatform.isDarwin [ apple-sdk_27 ];

  # The trevrpc-swift-test check runs testCommands.
  doCheck = false;

  # The dependencies of the executables and of the tests, built against stubs of the package's own
  # targets, so that a change to its sources rebuilds only those. doCheck, as this derivation takes
  # the package's otherwise.
  swiftpmArtifactsArgs = {
    inherit buildPhase;
    doCheck = true;
    checkPhase = ''
      runHook preCheck
      ${testCommands}
      runHook postCheck
    '';
  };

  env = {
    # swift-testing captures a backtrace for every thrown error, and with this toolchain on Linux
    # unwinding through Task.sleep crashes the test runner.
    SWT_SWIFT_ERROR_BACKTRACING_ENABLED = "0";
  };

  passthru = {
    inherit testCommands;
    # The test check's, rather than the package's, so that the dependency artifacts don't change
    # with the golden vectors.
    testEnv = {
      TREVRPC_WIRE_GOLDEN = "${wireGolden}";
      TREVRPC_QMUX_GOLDEN = "${qmuxGolden}";
      TREVRPC_ZSTD_GOLDEN = "${zstdGolden}";
      TREVRPC_FIELDS_GOLDEN = "${fieldsGolden}";
    };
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
  };
})
