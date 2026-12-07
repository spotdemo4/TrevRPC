{
  lib,
  stdenv,
  callPackage,
  trevrpc-erlang-interop,
  trevrpc-go-interop,
  trevrpc-js,
  trevrpc-py-interop,
  trevrpc-rust,
  trevrpc-swift,
}:
callPackage ./runner.nix {
  name = "trevrpc-interop";
  script = "interop/run.py";
  # trevrpc-interop-browser drives the browsers.
  runtimeInputs = [ trevrpc-js ];
  # Every server and native client, and the browsers playwright-driver ships, which is only on
  # Linux, as the Swift client is. Safari needs its CA trusted through sudo, so it runs only when
  # asked for. The Swift client has native QUIC only, and none of the compression, datagram and
  # message stream scenarios, so its cells may skip them.
  defaults = {
    server = [
      "go=${lib.getExe' trevrpc-go-interop "trevrpc-interop-go"}"
      "rust=${lib.getExe' trevrpc-rust "trevrpc-interop-rust"}"
      "erlang=${lib.getExe trevrpc-erlang-interop}"
    ];
    client = [
      "go=${lib.getExe' trevrpc-go-interop "trevrpc-interop-go"}"
      "rust=${lib.getExe' trevrpc-rust "trevrpc-interop-rust"}"
      "erlang=${lib.getExe trevrpc-erlang-interop}"
      "python=${lib.getExe trevrpc-py-interop}"
    ]
    ++ lib.optionals (lib.meta.availableOn stdenv.hostPlatform trevrpc-swift) [
      "swift=${lib.getExe' trevrpc-swift "trevrpc-interop-swift"}"
    ];
    may-skip = lib.optionals (lib.meta.availableOn stdenv.hostPlatform trevrpc-swift) [ "swift" ];
    browser = lib.optionals stdenv.hostPlatform.isLinux [
      "chromium"
      "firefox"
    ];
  };
}
