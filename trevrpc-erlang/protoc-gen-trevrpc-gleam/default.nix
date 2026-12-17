{
  lib,
  callPackage,
  stdenv,
  beamMinimal29Packages,
  erlangBuildEnv,
  protobuf,
  trevrpcProto,
}:
let
  inherit (beamMinimal29Packages) erlang rebar3;
  lock = callPackage ../deps.nix { } ./rebar.lock;
  elpLint = callPackage ../elp-lint.nix { };
  # protoc-gen-trevrpc-erlang, which this builds on: its modules, the test helpers and protos
  # the tests share, and its rebar.config, with which rebar3 compiles it.
  erlangPlugin = ../protoc-gen-trevrpc-erlang;
in
stdenv.mkDerivation (final: {
  pname = "protoc-gen-trevrpc-gleam";
  version = "1.14.1";

  # The plugin, protoc-gen-trevrpc-erlang, and trevrpc/options.proto and
  # buf/validate/validate.proto, which the tests' protos import.
  src = lib.fileset.toSource {
    root = ../..;
    fileset = lib.fileset.unions [
      trevrpcProto
      ../../interop/proto/buf
      (erlangPlugin + "/rebar.config")
      (erlangPlugin + "/src")
      (erlangPlugin + "/test/support")
      (erlangPlugin + "/test/proto")
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./default.nix
          ./gleam.nix
          # The link to protoc-gen-trevrpc-erlang, which configurePhase copies instead.
          ./_checkouts
          # The Gleam fixture, which builds this.
          ./test/gleam/default.nix
          (lib.fileset.maybeMissing ./_build)
        ]
      ))
    ];
  };
  sourceRoot = "${final.src.name}/trevrpc-erlang/protoc-gen-trevrpc-gleam";

  nativeBuildInputs = [ rebar3 ];
  # The escript runs on this Erlang, which patchShebangs points it at.
  buildInputs = [ erlang ];
  env = erlangBuildEnv;
  nativeCheckInputs = [ protobuf ];
  nativeInstallCheckInputs = [ protobuf ];

  # rebar3 takes gpb and protoc-gen-trevrpc-erlang from _checkouts instead of fetching them, and
  # the escript carries them.
  configurePhase = ''
    runHook preConfigure
    export HOME=$(mktemp -d)
    ${lock.checkouts}
    cp -R ../protoc-gen-trevrpc-erlang _checkouts/protoc_gen_trevrpc_erlang
    chmod -R u+w _checkouts
    runHook postConfigure
  '';

  buildPhase = ''
    runHook preBuild
    rebar3 escriptize
    runHook postBuild
  '';

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    rebar3 eunit
    rebar3 xref
    rebar3 dialyzer
    ${lib.getExe elpLint} src test
    runHook postCheck
  '';

  installPhase = ''
    runHook preInstall
    install -Dm755 _build/default/bin/protoc-gen-trevrpc-gleam $out/bin/protoc-gen-trevrpc-gleam
    runHook postInstall
  '';

  # protoc runs the installed plugin, which also prints its version.
  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    test "$($out/bin/protoc-gen-trevrpc-gleam --version < /dev/null)" = "protoc-gen-trevrpc-gleam ${final.version}"
    out_dir=$(mktemp -d)
    protoc --plugin=protoc-gen-trevrpc-gleam=$out/bin/protoc-gen-trevrpc-gleam \
      -I test/gleam/proto --trevrpc-gleam_out=$out_dir fixture/v1/shapes.proto
    test -f $out_dir/fixture/v1/shapes.gleam
    test -f $out_dir/fixture/v1/fixture@v1@shapes_shim.erl
    runHook postInstallCheck
  '';

  # The package as gleam publish builds it for Hex, which Gleam projects run with gleam run -m.
  passthru.gleam = callPackage ./gleam.nix {
    inherit trevrpcProto;
    inherit (final) version;
  };

  meta = {
    mainProgram = "protoc-gen-trevrpc-gleam";
    description = "protoc plugin generating Gleam code for TrevRPC services";
    # The escript carries gpb, which is LGPL-2.1-or-later.
    license = with lib.licenses; [
      mit
      lgpl21Plus
    ];
    homepage = "https://trev.zip/llc/TrevRPC";
    platforms = erlang.meta.platforms;
  };
})
