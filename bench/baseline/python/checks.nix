# The Python baseline's checks, which the flake names trevrpc-bench-baseline-python-<name>. The
# package runs the unit tests.
{
  openssl,
  pyrefly,
  self,
  stdenv,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
  package = packages.trevrpc-bench-baseline-python;
  inherit (package) env gen;
in
{
  # Strict pyrefly over the scripts and their tests, with the locked dependencies and the generated
  # bindings.
  typecheck = {
    root = ../../..;
    files = [
      ../../../interop/harness.py
      ../../payload.py
      ./pyproject.toml
      ./payload.py
      ./bench.py
      ./trevrpc_bench_baseline.py
      ./test_bench.py
      ./test_smoke.py
    ];
    packages = [ pyrefly ];
    script = ''
      cd bench/baseline/python
      cp -R ${gen}/gen gen
      pyrefly check --min-severity warn --python-interpreter-path ${env}/bin/python
    '';
  };

  # The packaged client against the Go baseline's servers (see test_smoke.py).
  smoke = {
    root = ../../..;
    files = [
      ../../../interop/harness.py
      ../../payload.py
      ./pyproject.toml
      ./payload.py
      ./bench.py
      ./test_smoke.py
    ];
    packages = [ openssl ];
    script = ''
      cd bench/baseline/python
      TREVRPC_BENCH_BASELINE_GO=${packages.trevrpc-bench-baseline-go}/bin/trevrpc-bench-baseline-go \
        TREVRPC_BENCH_BASELINE_PYTHON=${package}/bin/trevrpc-bench-baseline-python \
        ${env}/bin/python -E -s -m pytest -q -p no:cacheprovider test_smoke.py
    '';
  };
}
