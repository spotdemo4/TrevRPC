# The grpc-swift baseline of the load benchmarks: its bench client, built for release as an app
# would build it, and the protoc plugins of the generated check. The trevrpc-bench-baseline-swift
# checks run its tests, compare its generated code, and run it against the Go baseline's server.
{
  lib,
  stdenv,
  trev,
  apple-sdk_27,
  zlib,
  # The proto the generated code comes from, which the generated check compiles from the checkout.
  interopProto,
}:
let
  # The client, and the plugins from the swift-protobuf and grpc-swift-protobuf it is built against,
  # so that the generated check always compares with what the pinned versions generate. With the
  # SwiftPM hook's flags, as its build phase passes them; the dependency artifacts build the same
  # products, so that the package finds them all built.
  buildPhase = ''
    runHook preBuild
    flags=()
    concatTo flags swiftpmFlags swiftpmFlagsArray
    for product in trevrpc-bench-baseline-swift protoc-gen-swift protoc-gen-grpc-swift-2; do
      TERM=dumb swift build --disable-sandbox -c release -j "$NIX_BUILD_CORES" "''${flags[@]}" \
        --product "$product"
    done
    runHook postBuild
  '';

  # The tests, which the trevrpc-bench-baseline-swift-test check runs: a debug build in a scratch
  # path of their own, as they reach the client's internals, which a release build allows only with
  # -enable-testing.
  testCommands = ''
    flags=()
    concatTo flags swiftpmFlags swiftpmFlagsArray
  ''
  + lib.optionalString stdenv.hostPlatform.isDarwin ''
    flags+=(--disable-get-task-allow-entitlement --disable-xctest)
  ''
  + ''
    mkdir -p .build-test
    if [ ! -e .build-test/workspace-state.json ]; then
      cp .build/workspace-state.json .build-test/
    fi
    TERM=dumb swift test --disable-sandbox --scratch-path .build-test -j "$NIX_BUILD_CORES" \
      "''${flags[@]}"
  '';
in
trev.libs.mkSwiftPackage {
  pname = "trevrpc-bench-baseline-swift";
  version = "0.0.0";

  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./Package.swift
      ./Package.resolved
      ./Sources
      ./Tests
    ];
  };
  # Read as the package is evaluated: mkSwiftPackage fetches each dependency by the commit it pins.
  resolved = ./Package.resolved;

  inherit buildPhase;

  # grpc-swift's HTTP/2 transport compresses with zlib, which it links. grpc-swift 2's APIs are
  # available from the 15 releases of Apple's platforms, which nixpkgs' default SDK predates.
  buildInputs = [ zlib ] ++ lib.optionals stdenv.hostPlatform.isDarwin [ apple-sdk_27 ];

  # The trevrpc-bench-baseline-swift-test check runs testCommands.
  doCheck = false;

  # The dependencies of the executables and of the tests, built against stubs of the package's own
  # targets, so that a change to its sources rebuilds only those.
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
    # unwinding through Task.sleep crashes the test runner (see trevrpc-swift/default.nix).
    SWT_SWIFT_ERROR_BACKTRACING_ENABLED = "0";
  };

  passthru = {
    inherit testCommands interopProto;
  };

  installPhase = ''
    runHook preInstall
    bin="$(swiftpmBinPath)"
    for exe in trevrpc-bench-baseline-swift protoc-gen-swift protoc-gen-grpc-swift-2; do
      install -D -m 755 "$bin/$exe" "$out/bin/$exe"
    done
    runHook postInstall
  '';

  # It starts, and refuses the Connect transport, which it does not have.
  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    "$out/bin/trevrpc-bench-baseline-swift" bench --help >/dev/null
    if "$out/bin/trevrpc-bench-baseline-swift" 2> usage.out; then
      echo "trevrpc-bench-baseline-swift without a subcommand must fail" >&2
      exit 1
    fi
    grep -q 'usage: trevrpc-bench-baseline-swift bench' usage.out
    status=0
    "$out/bin/trevrpc-bench-baseline-swift" bench --addr 127.0.0.1:1 --ca ca.pem --scenario unary \
      --transport connect 2> connect.out || status=$?
    test "$status" = 2
    grep -q 'speaks grpc only' connect.out
    runHook postInstallCheck
  '';

  meta = {
    mainProgram = "trevrpc-bench-baseline-swift";
    description = "grpc-swift baseline for TrevRPC's load benchmarks";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
  };
}
