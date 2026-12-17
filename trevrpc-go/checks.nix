# The Go modules' checks, which the flake names trevrpc-go-<name>: each module's lint and tests.
{
  golangci-lint,
  lib,
  stdenv,
  self,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
  modules = {
    "" = packages.trevrpc-go;
    qmux- = packages.trevrpc-go-qmux;
    otel- = packages.trevrpc-go-otel;
    interop- = packages.trevrpc-go-interop;
    protovalidate- = packages.trevrpc-go-protovalidate;
  };
in
lib.concatMapAttrs (prefix: package: {
  "${prefix}lint" = {
    src = package;
    packages = [ golangci-lint ];
    script = ''
      golangci-lint run ./...
    '';
  };

  # The module's tests, on the package's source and dependency cache (see ./module.nix).
  "${prefix}test" = {
    src = package;
    packages = package.testInputs;
    script = package.testScript;
  };
}) modules
