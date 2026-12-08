# @trevrpc/protoc-gen-trevrpc-js: a loader for the code generator's JavaScript generator, compiled
# to WebAssembly (`.#trevrpc-cli.wasm.js`), which it carries as src/trevrpc-js.wasm. It has no
# dependencies, so it has no lock. The release publishes `.#trevrpc-js.protocGen.src` from its
# sourceRoot, as it does the other npm packages.
{
  lib,
  stdenvNoCC,
  runCommand,
  makeWrapper,
  nodejs_26,
  protobuf,
  interopProto,
  trevrpcProto,
  # The generator module, from the code generator (cli/generators/wasm).
  jsWasm,
}:
let
  pluginPackage = lib.importJSON ./package.json;

  # The plugin, the root oxlint config that ours extends, the trevrpc-js oxfmt config, and the
  # interop protos the checks generate from.
  sourceTree = lib.fileset.toSource {
    root = ../../.;
    fileset = lib.fileset.unions [
      ../../.oxlintrc.json
      ../.oxfmtrc.json
      interopProto
      trevrpcProto
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./default.nix
          (lib.fileset.maybeMissing ./node_modules)
          (lib.fileset.maybeMissing ./src/trevrpc-js.wasm)
        ]
      ))
    ];
  };
in
stdenvNoCC.mkDerivation (final: {
  pname = "trevrpc-js-protoc-gen";
  inherit (pluginPackage) version;

  # The source tree with src/trevrpc-js.wasm already embedded, which .gitignore keeps out of the
  # checkout. The release job publishes this source and not the build: flake-release evaluates
  # `.#trevrpc-js.protocGen.src`, copies it and runs `npm publish` in its sourceRoot, where nothing
  # embeds the module. The trevrpc-js-release check packs this source as the release does.
  src =
    runCommand "source"
      {
        nativeBuildInputs = [ nodejs_26 ];
        TREVRPC_JS_WASM = "${jsWasm}/trevrpc-js.wasm";
      }
      ''
        cp -R ${sourceTree} "$out"
        chmod -R u+w "$out"
        node "$out/trevrpc-js/protoc-gen-trevrpc-js/tools/embed.js"
      '';
  sourceRoot = "${final.src.name}/trevrpc-js/protoc-gen-trevrpc-js";

  nativeBuildInputs = [
    makeWrapper
    nodejs_26
    protobuf
  ];

  # The checks run the executable, which protoc executes directly, and whose `/usr/bin/env node`
  # the sandbox lacks.
  postPatch = ''
    patchShebangs bin
  '';

  dontConfigure = true;
  dontBuild = true;

  doCheck = true;
  checkPhase = ''
    runHook preCheck

    node --test test/*.test.js

    # It generates a codec file per proto file, in each target.
    for target in js+dts ts; do
      generated="$TMPDIR/generated-$target"
      mkdir -p "$generated"
      protoc --plugin=protoc-gen-trevrpc-js=bin/protoc-gen-trevrpc-js \
        --trevrpc-js_out="$generated" --trevrpc-js_opt=target=$target \
        --proto_path=../../interop/proto --proto_path=../../proto \
        interop.proto compressed.proto
      ls "$generated" | sort > generated.list
      if [ "$target" = ts ]; then
        printf '%s\n' compressed_trevrpc.ts interop_trevrpc.ts | diff -u - generated.list
      else
        printf '%s\n' compressed_trevrpc.d.ts compressed_trevrpc.js interop_trevrpc.d.ts \
          interop_trevrpc.js | diff -u - generated.list
        echo '{ "type": "module" }' > "$generated/package.json"
        node --check "$generated/interop_trevrpc.js"
        grep -q 'export const EchoCodecs = \[EchoRequestCodec, EchoResponseCodec\];' \
          "$generated/interop_trevrpc.js"
      fi
    done

    runHook postCheck
  '';

  # Installs what `npm pack` puts in the tarball, as an installed npm package would be laid out,
  # and the executable, which runs it with this Node.
  installPhase = ''
    runHook preInstall
    export HOME="$TMPDIR/home"
    package="$out/lib/node_modules/@trevrpc/protoc-gen-trevrpc-js"
    mkdir -p "$HOME" "$package"
    tarball="$(npm pack . --silent --pack-destination "$TMPDIR")"
    tar -xzf "$TMPDIR/$tarball" -C "$package" --strip-components=1
    makeWrapper ${nodejs_26}/bin/node "$out/bin/protoc-gen-trevrpc-js" \
      --add-flags "$package/bin/protoc-gen-trevrpc-js"
    runHook postInstall
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    test -x "$out/bin/protoc-gen-trevrpc-js"
    mkdir -p "$TMPDIR/installed"
    protoc --plugin=protoc-gen-trevrpc-js="$out/bin/protoc-gen-trevrpc-js" \
      --trevrpc-js_out="$TMPDIR/installed" --proto_path=../../interop/proto interop.proto
    test -s "$TMPDIR/installed/interop_trevrpc.js"
    runHook postInstallCheck
  '';

  passthru.wasm = jsWasm;

  meta = {
    mainProgram = "protoc-gen-trevrpc-js";
    description = "Generates message codecs for TrevRPC browser clients";
    license = lib.licenses.mit;
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-js/protoc-gen-trevrpc-js/v${final.version}";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
