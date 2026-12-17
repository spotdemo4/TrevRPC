{
  lib,
  stdenv,
  callPackage,
  iproute2,
  util-linux,
  zstd,
  trevrpc-bench-baseline-go,
  trevrpc-bench-baseline-python,
  trevrpc-bench-baseline-rust,
  trevrpc-bench-baseline-swift,
  trevrpc-go-interop,
  trevrpc-js,
  trevrpc-py-interop,
  trevrpc-rust,
  trevrpc-swift,
}:
callPackage ../interop/runner.nix {
  name = "trevrpc-bench";
  script = "bench/run.py";
  # zstd trains the dictionary of the dictionary compression modes. --netem runs the benchmark
  # in network namespaces, which only Linux has: unshare creates them and ip and tc shape their
  # loopback link.
  # trevrpc-interop-browser drives the browsers' lanes.
  runtimeInputs = [
    trevrpc-js
    zstd
  ]
  ++ lib.optionals stdenv.hostPlatform.isLinux [
    iproute2
    util-linux
  ];
  # The traces that profiles name with `trace NAME`; see traces.nix.
  env.TREVRPC_BENCH_TRACES = "${callPackage ./traces.nix { }}";
  # Every server and client (Python and Swift have a client only), plus the same languages' gRPC
  # and Connect baselines (see baseline/README.md), and on Linux Chromium, from the browsers
  # playwright-driver ships. The Erlang runtime and its baseline are named on the command line.
  defaults = {
    server = [
      "go=${lib.getExe' trevrpc-go-interop "trevrpc-interop-go"}"
      "rust=${lib.getExe' trevrpc-rust "trevrpc-interop-rust"}"
    ];
    client = [
      "go=${lib.getExe' trevrpc-go-interop "trevrpc-interop-go"}"
      "rust=${lib.getExe' trevrpc-rust "trevrpc-interop-rust"}"
      "python=${lib.getExe trevrpc-py-interop}"
      "swift=${lib.getExe' trevrpc-swift "trevrpc-interop-swift"}"
    ];
    baseline = [
      "go=${lib.getExe trevrpc-bench-baseline-go}"
      "rust=${lib.getExe trevrpc-bench-baseline-rust}"
      "python=${lib.getExe trevrpc-bench-baseline-python}"
      "swift=${lib.getExe trevrpc-bench-baseline-swift}"
    ];
    browser = lib.optionals stdenv.hostPlatform.isLinux [ "chromium" ];
  };
}
