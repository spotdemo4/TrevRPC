# @trevrpc/zstd: libzstd as WebAssembly for JavaScript, which trevrpc-js depends on. It has no
# dependencies, so it has no lock; its tests read the shared zstd golden vectors for a trained
# dictionary. The release publishes `.#trevrpc-js-zstd.src` from its sourceRoot, as it does the
# other npm packages.
{
  lib,
  stdenvNoCC,
  callPackage,
  runCommand,
  nodejs_26,
  zstdGolden,
}:
let
  zstdPackage = lib.importJSON ./package.json;
  # The libzstd WebAssembly module that src/libzstd.js embeds.
  wasm = callPackage ./wasm { };

  # The package, the golden vectors its tests read, and the root oxlint config and the trevrpc-js
  # oxfmt config that the zstd-lint check uses. The crate is built on its own; only the script that
  # embeds its module is needed here.
  sourceTree = lib.fileset.toSource {
    root = ../../.;
    fileset = lib.fileset.unions [
      zstdGolden
      ../../.oxlintrc.json
      ../.oxfmtrc.json
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./default.nix
          ./wasm
          (lib.fileset.maybeMissing ./node_modules)
        ]
      ))
      ./wasm/embed.js
    ];
  };
in
stdenvNoCC.mkDerivation (final: {
  pname = "trevrpc-js-zstd";
  inherit (zstdPackage) version;

  # The source tree with src/libzstd.js already embedded, which .gitignore keeps out of the
  # checkout. The release job publishes this source and not the build: flake-release evaluates
  # `.#trevrpc-js-zstd.src`, copies it and runs `npm publish` in its sourceRoot, where nothing
  # generates the file. Without it the published package cannot load (#416). The trevrpc-js-release
  # check packs this source as the release does.
  src =
    runCommand "source"
      {
        nativeBuildInputs = [ nodejs_26 ];
        TREVRPC_ZSTD_WASM = "${wasm}/libzstd.wasm";
      }
      ''
        cp -R ${sourceTree} "$out"
        chmod -R u+w "$out"
        node "$out/trevrpc-js/zstd/wasm/embed.js"
      '';
  sourceRoot = "${final.src.name}/trevrpc-js/zstd";

  nativeBuildInputs = [ nodejs_26 ];

  dontConfigure = true;
  dontBuild = true;

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    node --test test/*.test.js
    runHook postCheck
  '';

  # Installs what `npm pack` puts in the tarball, as an installed npm package would be laid out.
  installPhase = ''
    runHook preInstall
    export HOME="$TMPDIR/home"
    mkdir -p "$HOME" "$out/lib/node_modules/@trevrpc/zstd"
    tarball="$(npm pack . --silent --pack-destination "$TMPDIR")"
    tar -xzf "$TMPDIR/$tarball" -C "$out/lib/node_modules/@trevrpc/zstd" --strip-components=1
    runHook postInstall
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    (
      cd "$out/lib"
      node --input-type=module -e '
        import assert from "node:assert/strict";
        const zstd = await import("@trevrpc/zstd");
        assert.deepEqual(Object.keys(zstd).sort(), ["ZstdError", "createZstd"]);
        const instance = await zstd.createZstd();
        const message = new TextEncoder().encode("installed ".repeat(64));
        const frame = instance.compressor().compress(message);
        assert.deepEqual(instance.decompressor().decompress(frame, message.byteLength), message);
      '
    )
    runHook postInstallCheck
  '';

  passthru = { inherit wasm; };

  meta = {
    description = zstdPackage.description;
    license = [
      lib.licenses.mit
      lib.licenses.bsd3
    ];
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-js/zstd/v${final.version}";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
