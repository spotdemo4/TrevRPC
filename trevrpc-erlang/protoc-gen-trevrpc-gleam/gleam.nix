# The protoc_gen_trevrpc_gleam package as Gleam builds it, which is how gleam publish builds it for
# Hex: the plugin's Erlang modules and its Gleam entry module, with protoc_gen_trevrpc_erlang, its
# path dependency, from the source beside it. Then protoc runs it as Gleam projects do, with
# `gleam run -m protoc_gen_trevrpc_gleam/run`, through the script the README gives, which has it
# write its response to a file; and without a file, to standard output. default.nix builds and
# tests the plugin's escript with rebar3; this is its passthru.gleam.
{
  lib,
  beamMinimal29Packages,
  mkGleamPackage,
  protobuf,
  trevrpcProto,
  version,
}:

mkGleamPackage (finalAttrs: {
  pname = "protoc-gen-trevrpc-gleam-package";
  inherit version;

  src = lib.fileset.toSource {
    root = ../../.;
    fileset = lib.fileset.unions [
      # trevrpc/options.proto, which the test proto imports.
      trevrpcProto
      # protoc_gen_trevrpc_erlang as Gleam builds it, and the proto protoc runs the plugin on.
      ../protoc-gen-trevrpc-erlang/gleam.toml
      ../protoc-gen-trevrpc-erlang/src
      ../protoc-gen-trevrpc-erlang/test/proto/methods.proto
      # The package, without the tests of the escript, whose Gleam fixture project Gleam would
      # take for test modules of this package.
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./default.nix
          ./gleam.nix
          ./_checkouts
          ./test
          (lib.fileset.maybeMissing ./_build)
          (lib.fileset.maybeMissing ./build)
        ]
      ))
    ];
  };
  sourceRoot = "${finalAttrs.src.name}/trevrpc-erlang/protoc-gen-trevrpc-gleam";

  gleamLibrary = true;
  # The package has no Gleam tests: the checks below run it.
  doCheck = false;
  # The plugin needs Erlang/OTP 29.
  beamPackages = beamMinimal29Packages;

  doInstallCheck = true;
  nativeInstallCheckInputs = [ protobuf ];
  installCheckPhase = ''
    runHook preInstallCheck

    # The README's script for protoc, which runs the plugin in this project.
    plugin=$(mktemp -d)/protoc-gen-trevrpc-gleam
    cat > "$plugin" <<EOF
    #!/bin/sh
    set -e
    response=\$(mktemp)
    trap 'rm -f "\$response"' EXIT
    cd "$PWD"
    gleam run --target erlang --no-print-progress -m protoc_gen_trevrpc_gleam/run -- "\$response" >&2
    cat "\$response"
    EOF
    chmod +x "$plugin"
    out_dir=$(mktemp -d)
    protoc --plugin=protoc-gen-trevrpc-gleam="$plugin" \
      -I ../protoc-gen-trevrpc-erlang/test/proto -I ../../proto \
      --trevrpc-gleam_out="$out_dir" methods.proto
    test -f "$out_dir/methods.gleam"
    test -f "$out_dir/methods_trevrpc.gleam"
    test -f "$out_dir/methods_pb.erl"

    # Without a file, the response goes to standard output, as the escript writes it: an empty
    # request has no files to generate, which answers with the supported features alone.
    response=$(gleam run --target erlang --no-print-progress -m protoc_gen_trevrpc_gleam/run < /dev/null | od -An -tx1 | tr -d ' \n')
    test "$response" = 1001

    # More than one argument is refused.
    status=0
    gleam run --target erlang --no-print-progress -m protoc_gen_trevrpc_gleam/run -- a b < /dev/null 2> stderr || status=$?
    test "$status" = 2
    grep -q "usage: gleam run -m protoc_gen_trevrpc_gleam/run \[--version | RESPONSE\]" stderr

    # --version prints the name and version, as trevrpc runs it, after what Gleam prints while it
    # builds. Gleam takes an option before `--` for one of its own.
    gleam run --target erlang --no-print-progress -m protoc_gen_trevrpc_gleam/run -- --version \
      < /dev/null > version
    test "$(tail -n 1 version)" = "protoc-gen-trevrpc-gleam ${version}"

    runHook postInstallCheck
  '';

  meta = {
    description = "protoc plugin generating Gleam code for TrevRPC services, built by Gleam";
    license = lib.licenses.mit;
    homepage = "https://trev.zip/llc/TrevRPC";
  };
})
