# trevrpc-bench-baseline-python: the grpcio and connect-py baselines of the load benchmarks, a load
# client only (see README.md). The scripts run on the locked dependencies, with the Echo bindings
# generate.sh generates from interop.proto when the package builds.
{
  lib,
  makeWrapper,
  python314,
  runCommand,
  trev,
  interopProto,
}:
let
  # The locked dependencies with the generators, and the dev group for the tests and the checks.
  env = trev.libs.mkUvEnv {
    pname = "trevrpc-bench-baseline-python-env";
    version = "0.0.0";
    src = ./.;
    python = python314;
    groups = [
      "generate"
      "dev"
    ];
  };

  # gen/: grpcio's and connect-py's bindings of interop.proto.
  gen =
    runCommand "trevrpc-bench-baseline-python-gen"
      {
        nativeBuildInputs = [ env ];
        TREVRPC_INTEROP_PROTO = interopProto;
      }
      ''
        mkdir -p "$out"
        bash ${./generate.sh} "$out"
      '';
in
trev.libs.mkUvPackage {
  pname = "trevrpc-bench-baseline-python";
  version = "0.0.0";

  # payload.py links to the benchmarks' payload generator, ../../payload.py.
  src = lib.fileset.toSource {
    root = ../..;
    fileset = lib.fileset.unions [
      ../../payload.py
      ./pyproject.toml
      ./uv.lock
      ./payload.py
      ./bench.py
      ./trevrpc_bench_baseline.py
      ./test_bench.py
    ];
  };
  sourceRoot = "source/baseline/python";
  lock = ./uv.lock;
  python = python314;
  groups = [ "dev" ];

  nativeBuildInputs = [ makeWrapper ];

  postPatch = ''
    cp -R ${gen}/gen gen
    chmod -R u+w gen
  '';

  # The venv mkUvPackage installs the locked dependencies into is $out; the scripts go next to it.
  # Python puts the script's directory first on sys.path, which finds the other modules and gen/;
  # -E and -s keep the environment and the user's site-packages out of it.
  postInstall = ''
    share=$out/share/trevrpc-bench-baseline-python
    mkdir -p "$share"
    cp -RL bench.py trevrpc_bench_baseline.py payload.py gen "$share"
    makeWrapper $out/bin/python $out/bin/trevrpc-bench-baseline-python \
      --add-flags "-E -s $share/trevrpc_bench_baseline.py"
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    if $out/bin/trevrpc-bench-baseline-python 2> usage.out; then
      echo "trevrpc-bench-baseline-python without a subcommand must fail" >&2
      exit 1
    fi
    grep -q 'bench' usage.out
    $out/bin/trevrpc-bench-baseline-python bench --help > /dev/null
    runHook postInstallCheck
  '';

  passthru = { inherit env gen; };

  meta = {
    mainProgram = "trevrpc-bench-baseline-python";
    description = "grpcio and connect-py baselines for TrevRPC's load benchmarks";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC";
  };
}
