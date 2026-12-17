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
  # Every server and native client, and on Linux the browsers playwright-driver ships. Safari needs
  # its CA trusted through sudo, so it runs only when asked for. Every client runs every scenario,
  # so a skip fails the run.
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
      "swift=${lib.getExe' trevrpc-swift "trevrpc-interop-swift"}"
    ];
    browser = lib.optionals stdenv.hostPlatform.isLinux [
      "chromium"
      "firefox"
    ];
  };
}
