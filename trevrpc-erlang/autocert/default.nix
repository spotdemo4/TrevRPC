# The autocert Hex package: certificates from an ACME certificate authority through TLS-ALPN-01,
# for any TLS server on the BEAM, TrevRPC's among them, which it does not depend on. Gleam builds
# and tests it, as gleam publish builds it; its tests get a certificate from Pebble.
{
  lib,
  callPackage,
  beamMinimal29Packages,
  mkGleamPackage,
  pebble,
}:
let
  elpLint = callPackage ../elp-lint.nix { };
in
mkGleamPackage (finalAttrs: {
  pname = "autocert";
  version = "0.1.1";

  src = lib.fileset.toSource {
    root = ../../.;
    fileset = lib.fileset.difference ./. (
      lib.fileset.unions [
        ./default.nix
        (lib.fileset.maybeMissing ./build)
      ]
    );
  };
  # sourceRoot, not gleamRoot, so that flake-release finds gleam.toml there.
  sourceRoot = "${finalAttrs.src.name}/trevrpc-erlang/autocert";

  gleamLibrary = true;
  # OTP 29's json module, and what TrevRPC's runtime needs.
  beamPackages = beamMinimal29Packages;

  # Pebble, the ACME test server, and its mock DNS server.
  nativeCheckInputs = [ pebble ];

  # Gleam compiles the Erlang modules without checking their calls, so dialyzer checks them, not
  # the tests that share their ebin, against OTP. Exit status 2 is warnings, which building the PLT
  # has for OTP's own calls.
  postCheck = ''
    ebin=build/dev/erlang/autocert/ebin
    dialyzer --build_plt --output_plt "$TMPDIR/plt" \
      --apps erts kernel stdlib crypto public_key ssl inets asn1 || [ $? -eq 2 ]
    dialyzer --plt "$TMPDIR/plt" -Werror_handling -Wmissing_return -Wunmatched_returns \
      $ebin/autocert{,_acme,_x509,_cache,_gleam_ffi}.beam
    ${lib.getExe elpLint} src test
  '';

  meta = {
    description = "ACME certificates through TLS-ALPN-01 for TLS servers on the BEAM";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/autocert";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
  };
})
