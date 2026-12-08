# The npm tarballs as the release packs them.
#
# flake-release does not publish what Nix builds. For each package it builds `.#<package>.src`,
# copies that source tree to a writable directory, enters the package's `sourceRoot` and runs
# `npm publish` there. A tarball therefore holds only what the source tree holds: the build output,
# where `npm run build` has already written the generated files, is never looked at, and the
# `.npmrc` of the package (ignore-scripts) rules out generating them with an npm lifecycle script.
# A tarball packed from the build output also holds the files only the build produces, so it cannot
# show that the release tarball lacks them: trevrpc-js 1.6.0 to 1.8.0 were published without the
# libzstd module (then src/zstd-wasm.js, now @trevrpc/zstd's src/libzstd.js) while the
# installCheckPhase of trevrpc-js, which checked such a tarball, passed.
#
# This check packs the same trees the same way and loads the tarballs as a consumer would, and it is
# the only check of what the tarballs hold: their names and files. It uses
# `npm pack`, which applies the `files` list as `npm publish` does; the sandbox has no network for
# the `npm ci` that only installs dependencies, or for the registry round trip of
# `npm publish --dry-run`.
{
  lib,
  runCommand,
  nodejs_26,
  protobuf,
  trevrpc-js,
  trevrpc-js-effect,
  trevrpc-js-protovalidate,
  trevrpc-js-qmux,
  trevrpc-js-zstd,
}:
let
  packages = [
    trevrpc-js
    trevrpc-js-effect
    trevrpc-js-protovalidate
    trevrpc-js-qmux
    trevrpc-js-zstd
    trevrpc-js.protocGen
  ];
  # The directory flake-release enters: the package's sourceRoot within its source.
  directory = package: lib.removePrefix "${package.src.name}/" package.sourceRoot;
  # The tarball npm names after the package: its name without the scope's @, with - for /.
  tarballs = {
    trevrpc-js = "trevrpc-trevrpc-js";
    trevrpc-js-effect = "trevrpc-effect";
    trevrpc-js-protovalidate = "trevrpc-protovalidate";
    trevrpc-js-qmux = "trevrpc-qmux";
    trevrpc-js-zstd = "trevrpc-zstd";
    trevrpc-js-protoc-gen = "trevrpc-protoc-gen-trevrpc-js";
  };
in
runCommand "trevrpc-js-release-check"
  {
    nativeBuildInputs = [
      nodejs_26
      protobuf
    ];
    # The peer dependency, which the built trevrpc-js carries.
    peerModules = "${trevrpc-js}/lib/node_modules/@trevrpc/trevrpc-js/node_modules";
  }
  ''
    export HOME="$TMPDIR/home"
    mkdir -p "$HOME" "$out"

    # Copies a package's source tree like flake-release does, enters its package directory and
    # packs it as npm would publish it, printing the tarball's name.
    pack() {
      local source="$1" directory="$2" staged="$3"
      cp -R "$source" "$staged"
      chmod -R u+w "$staged"
      mkdir -p "$TMPDIR/tarballs"
      (cd "$staged/$directory" && npm pack --silent --pack-destination "$TMPDIR/tarballs")
    }

    # Every relative import of the packed JavaScript and declarations must resolve inside the
    # tarball, since a consuming bundler resolves them there and nowhere else.
    cat > "$TMPDIR/closure.mjs" <<'EOF'
    import { existsSync, readFileSync, readdirSync } from "node:fs";
    import { dirname, join, resolve } from "node:path";
    const root = process.argv[2];
    const specifier = /\b(?:from|import)\s*\(?\s*["'](\.{1,2}\/[^"']+)["']/g;
    const missing = [];
    const walk = (directory) => {
      for (const entry of readdirSync(directory, { withFileTypes: true })) {
        const path = join(directory, entry.name);
        if (entry.isDirectory()) {
          walk(path);
        } else if (/\.(?:js|d\.ts)$/.test(entry.name)) {
          for (const [, target] of readFileSync(path, "utf8").matchAll(specifier)) {
            const file = resolve(dirname(path), target);
            // A declaration may name its sibling with the extension of the code it describes.
            if (!existsSync(file) && !existsSync(file.replace(/\.js$/, ".d.ts"))) {
              missing.push(path.slice(root.length + 1) + " imports " + target);
            }
          }
        }
      }
    };
    walk(join(root, "package"));
    if (missing.length > 0) {
      console.error("the tarball lacks files that it imports:\n" + missing.join("\n"));
      process.exit(1);
    }
    EOF

    ${lib.concatMapStringsSep "\n" (package: ''
      tarball="$(pack ${package.src} ${directory package} "$TMPDIR/staged-${package.pname}")"
      test "$tarball" = "${tarballs.${package.pname}}-${package.version}.tgz"
      mkdir "$TMPDIR/unpacked-${package.pname}"
      tar -xzf "$TMPDIR/tarballs/$tarball" -C "$TMPDIR/unpacked-${package.pname}"
      tar -tzf "$TMPDIR/tarballs/$tarball" | sort > "$out/${package.pname}.list"
      node "$TMPDIR/closure.mjs" "$TMPDIR/unpacked-${package.pname}"
    '') packages}

    # The published client is its entry points and their modules, nothing of the tests, the
    # interop and bench tooling, the workspace packages or the build.
    for entry in index codec zstd; do
      grep -qx "package/src/$entry.js" "$out/trevrpc-js.list"
      grep -qx "package/src/$entry.d.ts" "$out/trevrpc-js.list"
    done
    ! grep -E 'interop|test/|build/|bin/|tools/|native|node_modules|qmux/|zstd/|libzstd|\.rs$|Cargo' "$out/trevrpc-js.list"

    # The plugin and the adapters ship exactly these files: the plugin its loader and the generator
    # module it runs, nothing of its tests or tools, and the adapters generate nothing and carry
    # nothing of trevrpc-js.
    printf '%s\n' package/LICENSE package/README.md package/bin/protoc-gen-trevrpc-js \
      package/package.json package/src/generator.js package/src/plugin.js \
      package/src/trevrpc-js.wasm | diff -u - "$out/trevrpc-js-protoc-gen.list"
    for adapter in trevrpc-js-effect trevrpc-js-protovalidate; do
      printf '%s\n' package/LICENSE package/README.md package/package.json \
        package/src/index.d.ts package/src/index.js | diff -u - "$out/$adapter.list"
    done

    # @trevrpc/qmux ships its modules and declarations, nothing of its tests or the golden vectors.
    printf '%s\n' package/LICENSE package/README.md package/package.json package/src/errors.js \
      package/src/frames.js package/src/index.d.ts package/src/index.js package/src/params.js \
      package/src/scheduler.js package/src/session.js package/src/varint.js | diff -u - "$out/trevrpc-js-qmux.list"

    # @trevrpc/zstd ships its modules, declarations and licenses, with the generated module that
    # embeds libzstd, nothing of its tests or the wasm crate.
    printf '%s\n' package/LICENSE package/README.md package/THIRD-PARTY-LICENSES package/package.json \
      package/src/core.js package/src/errors.js package/src/index.d.ts package/src/index.js \
      package/src/libzstd.js \
      | diff -u - "$out/trevrpc-js-zstd.list"

    # The generated module reaches the tarball with the libzstd module in it, not as an empty file.
    wasm="$TMPDIR/unpacked-trevrpc-js-zstd/package/src/libzstd.js"
    head -c 80 "$wasm" | grep -q '^// Generated by wasm/embed.js'
    test "$(wc -c < "$wasm")" -gt 100000

    # The plugin's executable runs with the node on PATH.
    head -n 1 "$TMPDIR/unpacked-trevrpc-js-protoc-gen/package/bin/protoc-gen-trevrpc-js" \
      | grep -qx '#!/usr/bin/env node'

    # The plugin, installed from its tarball alone, generates codecs: it carries its generator
    # module and needs no dependency.
    plugin="$TMPDIR/plugin-consumer/node_modules/@trevrpc/protoc-gen-trevrpc-js"
    mkdir -p "$(dirname "$plugin")" "$TMPDIR/plugin-generated"
    cp -R "$TMPDIR/unpacked-trevrpc-js-protoc-gen/package" "$plugin"
    printf '#!%s\nawait import(%s);\n' "$(command -v node)" "\"$plugin/bin/protoc-gen-trevrpc-js\"" \
      > "$TMPDIR/protoc-gen-trevrpc-js"
    chmod +x "$TMPDIR/protoc-gen-trevrpc-js"
    protoc --plugin=protoc-gen-trevrpc-js="$TMPDIR/protoc-gen-trevrpc-js" \
      --trevrpc-js_out="$TMPDIR/plugin-generated" \
      --proto_path=${trevrpc-js.protocGen.src}/interop/proto interop.proto
    grep -q 'export const EchoCodecs = \[EchoRequestCodec, EchoResponseCodec\];' \
      "$TMPDIR/plugin-generated/interop_trevrpc.js"

    # A consumer installing the tarball, with its dependencies @trevrpc/qmux and @trevrpc/zstd,
    # loads every entry point, the zstd one with the libzstd module.
    consumer="$TMPDIR/consumer"
    mkdir -p "$consumer/node_modules/@trevrpc"
    cp -R "$TMPDIR/unpacked-trevrpc-js/package" "$consumer/node_modules/@trevrpc/trevrpc-js"
    cp -R "$TMPDIR/unpacked-trevrpc-js-qmux/package" "$consumer/node_modules/@trevrpc/qmux"
    cp -R "$TMPDIR/unpacked-trevrpc-js-zstd/package" "$consumer/node_modules/@trevrpc/zstd"
    ln -s "$peerModules/@bufbuild" "$consumer/node_modules/@bufbuild"
    (
      cd "$consumer"
      node --input-type=module -e '
        import assert from "node:assert/strict";
        await import("@trevrpc/trevrpc-js");
        const qmux = await import("@trevrpc/qmux");
        assert.equal(typeof qmux.QMuxSession, "function");
        // The runtime that generated codecs import.
        const codec = await import("@trevrpc/trevrpc-js/codec");
        assert.equal(typeof codec.defineCodec, "function");
        assert.equal(typeof codec.Reader, "function");
        const zstd = await import("@trevrpc/trevrpc-js/zstd");
        assert.deepEqual(Object.keys(zstd), ["createCompression"]);
        assert.deepEqual((await zstd.createCompression()).query, [{}]);
        const { createZstd } = await import("@trevrpc/zstd");
        const message = new TextEncoder().encode("published ".repeat(64));
        const instance = await createZstd();
        const frame = instance.compressor().compress(message);
        assert.deepEqual(instance.decompressor().decompress(frame, message.byteLength), message);
      '
    )
  ''
