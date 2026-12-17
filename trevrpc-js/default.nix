{
  lib,
  stdenv,
  callPackage,
  buildNpmPackage,
  importNpmLock,
  nodejs_26,
  makeWrapper,
  protobuf,
  gnugrep,
  libeatmydata,
  playwright-driver,
  wireGolden,
  zstdGolden,
  fieldsGolden,
  interopProto,
  trevrpcProto,
  trevrpc-js-qmux,
  trevrpc-js-zstd,
}:
let
  jsPackage = builtins.fromJSON (builtins.readFile ./package.json);
  packageLock = lib.importJSON ./package-lock.json;
  # trevrpc-js depends on @trevrpc/qmux and @trevrpc/zstd, which are the npm workspaces in qmux/ and
  # zstd/ and packages of their own. The lock records them as links to those directories, which the
  # source leaves out, so the build installs without them and links the built packages instead, as
  # adapter.nix does with trevrpc-js.
  workspaceModules = {
    "@trevrpc/qmux" = "${trevrpc-js-qmux}/lib/node_modules/@trevrpc/qmux";
    "@trevrpc/zstd" = "${trevrpc-js-zstd}/lib/node_modules/@trevrpc/zstd";
  };
  withoutWorkspaces = attrs: removeAttrs attrs (builtins.attrNames workspaceModules);
  installedPackage = removeAttrs jsPackage [ "workspaces" ] // {
    dependencies = withoutWorkspaces jsPackage.dependencies;
  };
  installedLock = packageLock // {
    packages =
      removeAttrs packageLock.packages (
        [ "" ]
        ++ jsPackage.workspaces
        ++ map (name: "node_modules/${name}") (builtins.attrNames workspaceModules)
      )
      // {
        "" = removeAttrs packageLock.packages."" [ "workspaces" ] // {
          dependencies = withoutWorkspaces packageLock.packages."".dependencies;
        };
      };
  };
  # Shell commands that link the workspace packages into a node_modules directory.
  linkWorkspaces =
    directory:
    lib.concatStrings (
      lib.mapAttrsToList (name: module: ''
        mkdir -p "${directory}/${dirOf name}"
        ln -s ${module} "${directory}/${name}"
      '') workspaceModules
    );
  playwrightManifestVersion = jsPackage.devDependencies.playwright;
  playwrightVersion = packageLock.packages."node_modules/playwright".version;
  playwrightCoreVersion = packageLock.packages."node_modules/playwright-core".version;
  expectedPlaywrightVersion = playwright-driver.version;
  # protoc-gen-trevrpc-js, which this package provides like the Go, Rust and Kotlin packages provide
  # their plugins. It is an npm package of its own, and flake-release publishes one package.json per
  # flake attribute, so the release publishes it from `.#trevrpc-js.protocGen`.
  protocGen = callPackage ./protoc-gen-trevrpc-js { inherit interopProto trevrpcProto; };
  # On Linux the interop CLI runs the Playwright browsers with libeatmydata preloaded, so their
  # throwaway profiles never wait on fsync (#625; see browserEnvironment in
  # interop-browser/driver.js). --set-default lets an empty TREVRPC_BROWSER_PRELOAD turn it off.
  browserWrapperFlags = lib.optionals stdenv.hostPlatform.isLinux [
    "--set-default"
    "TREVRPC_BROWSER_PRELOAD"
    "${libeatmydata}/lib/libeatmydata.so"
  ];

  # The interop descriptors are generated from the shared interop protos, which import the TrevRPC
  # schema options, and the wire and compression tests read the shared golden vectors; all of them
  # live outside this directory, as does the root oxlint config that ours extends. The Effect adapter
  # in effect/ and the protovalidate adapter in protovalidate/ are packages of their own, which
  # adapter.nix builds, and so are @trevrpc/qmux in qmux/ and @trevrpc/zstd in zstd/; of the
  # protovalidate adapter only src/ is kept, which the bench page bundles. The source of
  # protoc-gen-trevrpc-js/ is kept: the build runs it to generate the codecs it tests.
  sourceTree = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../.oxlintrc.json
      wireGolden
      zstdGolden
      fieldsGolden
      interopProto
      trevrpcProto
      (lib.fileset.difference ./. (
        lib.fileset.unions [
          ./effect
          ./protovalidate
          ./qmux
          ./zstd
          ./protoc-gen-trevrpc-js/default.nix
          ./checks.nix
          ./release-check.nix
          ./adapter.nix
        ]
      ))
      # The load benchmark's page bundles the source of @trevrpc/protovalidate, for
      # --client-validation, and resolves what it imports from here: without the package's own
      # package.json, @trevrpc/trevrpc-js is this package, and @bufbuild/protovalidate is a dev
      # dependency.
      ./protovalidate/src
    ];
  };
in
assert lib.assertMsg (playwrightManifestVersion == expectedPlaywrightVersion) ''
  trevrpc-js playwright manifest ${playwrightManifestVersion} must exactly match
  nixpkgs playwright-driver ${expectedPlaywrightVersion}
'';
assert lib.assertMsg (playwrightVersion == expectedPlaywrightVersion) ''
  trevrpc-js locked playwright ${playwrightVersion} must match
  nixpkgs playwright-driver ${expectedPlaywrightVersion}
'';
assert lib.assertMsg (playwrightCoreVersion == expectedPlaywrightVersion) ''
  trevrpc-js locked playwright-core ${playwrightCoreVersion} must match
  nixpkgs playwright-driver ${expectedPlaywrightVersion}
'';
buildNpmPackage (final: {
  pname = "trevrpc-js";
  inherit (jsPackage) version;

  # The release job publishes this source and not the build: flake-release evaluates
  # `.#trevrpc-js.src`, copies it and runs `npm publish` in its sourceRoot, so the published
  # package holds no generated files. The libzstd module lives in @trevrpc/zstd, whose source embeds
  # it. The trevrpc-js-release check packs this source as the release does.
  src = sourceTree;
  sourceRoot = "${final.src.name}/trevrpc-js";
  nodejs = nodejs_26;

  inherit (importNpmLock) npmConfigHook;
  npmDeps = importNpmLock {
    npmRoot = ./.;
    package = installedPackage;
    packageLock = installedLock;
  };

  # The build, the bundles and the tests import @trevrpc/qmux and @trevrpc/zstd like any dependency.
  preBuild = ''
    ${linkWorkspaces "node_modules"}
  '';

  # Generates the protobuf-es descriptors of the interop and test protos with protoc, and bundles
  # the interop page into build/interop/. `npm run build` also embeds the libzstd module in the
  # zstd workspace first, which the source leaves out: the build links @trevrpc/zstd built.
  npmBuildScript = "build:client";
  PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD = "1";

  nativeBuildInputs = [
    makeWrapper
    protobuf
  ];

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    npm test
    runHook postCheck
  '';

  # The pruned install drops devDependencies; the interop CLI needs playwright at runtime, and the
  # library its peer dependency @bufbuild/protobuf, which the installed package carries so that it
  # loads on its own, as the Effect adapter's build and the checks below load it. The prune runs
  # with the manifest and lock without the workspaces, and without the links to @trevrpc/qmux and
  # @trevrpc/zstd, which it would see as extraneous; the installed package gets its manifest back
  # and links them next to the peer dependency.
  preInstall = ''
    rm node_modules/@trevrpc/qmux node_modules/@trevrpc/zstd
    cp package.json "$TMPDIR/package.json.orig"
    cp ${builtins.toFile "package.json" (builtins.toJSON installedPackage)} package.json
    cp ${builtins.toFile "package-lock.json" (builtins.toJSON installedLock)} package-lock.json
    mkdir -p "$TMPDIR/interop-node_modules" "$TMPDIR/peer-node_modules/@bufbuild"
    cp -R node_modules/playwright node_modules/playwright-core "$TMPDIR/interop-node_modules/"
    cp -R node_modules/@bufbuild/protobuf "$TMPDIR/peer-node_modules/@bufbuild/"
  '';

  postInstall = ''
    library="$out/lib/node_modules/@trevrpc/trevrpc-js"
    cp -R "$TMPDIR/peer-node_modules/@bufbuild" "$library/node_modules/"
    ${linkWorkspaces "$library/node_modules"}
    cp "$TMPDIR/package.json.orig" "$library/package.json"

    interop="$out/lib/trevrpc-interop-browser"
    mkdir -p "$interop/interop-browser" "$interop/build/interop"
    cp interop-browser/cli.js interop-browser/arguments.js interop-browser/interop-cli.js \
      interop-browser/driver.js interop-browser/names.js interop-browser/safari.js \
      interop-browser/bench-cli.js interop-browser/bench-lanes.js \
      "$interop/interop-browser/"
    cp build/interop/page.js build/interop/bench.js "$interop/build/interop/"
    cp -R "$TMPDIR/interop-node_modules" "$interop/node_modules"
    chmod -R u+w "$interop"
    makeWrapper ${nodejs_26}/bin/node "$out/bin/trevrpc-interop-browser" \
      --add-flags "$interop/interop-browser/cli.js" \
      --set PLAYWRIGHT_BROWSERS_PATH "${playwright-driver.browsers}" \
      ${lib.escapeShellArgs browserWrapperFlags}

    ln -s ${protocGen}/bin/protoc-gen-trevrpc-js "$out/bin/protoc-gen-trevrpc-js"
  '';

  doInstallCheck = true;
  nativeInstallCheckInputs = [ gnugrep ];
  installCheckPhase = ''
    runHook preInstallCheck
    library="$out/lib/node_modules/@trevrpc/trevrpc-js"

    test -x "$out/bin/trevrpc-interop-browser"
    test -x "$out/bin/protoc-gen-trevrpc-js"
    mkdir -p "$TMPDIR/generated"
    protoc --plugin=protoc-gen-trevrpc-js="$out/bin/protoc-gen-trevrpc-js" \
      --trevrpc-js_out="$TMPDIR/generated" --proto_path=../interop/proto --proto_path=../proto \
      interop.proto
    test -s "$TMPDIR/generated/interop_trevrpc.js"

    # What the published tarball holds is checked in release-check.nix, against the tarball the
    # release packs from the source rather than one packed from this build.

    (
      cd "$out/lib"
      ${nodejs_26}/bin/node --input-type=module -e '
        import assert from "node:assert/strict";
        const runtime = await import("@trevrpc/trevrpc-js");
        assert.deepEqual(Object.keys(runtime).sort(), [
          "Channel", "Code", "TrevRpcError", "bearerMetadata", "codeName", "connect", "createChannel",
          "createClient", "fetchServerCertificateHashes",
        ]);
        const codec = await import("@trevrpc/trevrpc-js/codec");
        assert.deepEqual(Object.keys(codec).sort(), [
          "EmptyBytes", "Int64Zero", "Reader", "RecursionLimit", "Writer", "boolKey", "defineCodec",
          "depthError", "emptyMessage", "foreignError", "hasOwn", "int64Key", "intKey",
          "messagePrototype", "readMessage", "requiredError", "setMapEntry", "uint64Key",
          "writeMessage",
        ]);
        const zstd = await import("@trevrpc/trevrpc-js/zstd");
        assert.deepEqual(Object.keys(zstd), ["createCompression"]);
        // Without dictionaries, a channel still queries compression without one (ID 0).
        assert.deepEqual((await zstd.createCompression()).query, [{}]);
      '
    )

    # The load benchmark's subcommand validates its arguments before launching a browser.
    status=0
    "$out/bin/trevrpc-interop-browser" bench 2> bench.out || status=$?
    test "$status" -eq 2
    grep -q 'usage: trevrpc-interop-browser bench' bench.out

    ${lib.optionalString stdenv.hostPlatform.isLinux ''
      # The CLI must launch each browser, with libeatmydata preloaded, and report a clean failure
      # when no server listens.
      grep -q 'TREVRPC_BROWSER_PRELOAD.*libeatmydata\.so' "$out/bin/trevrpc-interop-browser"
      export HOME="$TMPDIR/home"
      mkdir -p "$HOME"
      hash=0000000000000000000000000000000000000000000000000000000000000000
      scenarios=$(${nodejs_26}/bin/node --input-type=module -e '
        const { ScenarioNames } = await import(process.argv[1]);
        console.log(ScenarioNames.length);
      ' "$out/lib/trevrpc-interop-browser/interop-browser/names.js")
      for browser in chromium firefox; do
        status=0
        "$out/bin/trevrpc-interop-browser" --browser "$browser" \
          --url https://127.0.0.1:49999/trevrpc --cert-hash "$hash" > "$browser.out" || status=$?
        test "$status" -eq 1
        test "$(grep -c '^fail ' "$browser.out")" -eq "$scenarios"
        ! grep -q '^ok ' "$browser.out"
      done
    ''}

    runHook postInstallCheck
  '';

  passthru = { inherit protocGen; };

  meta = {
    mainProgram = "protoc-gen-trevrpc-js";
    description = "Browser WebTransport client and code generator for TrevRPC, on protobuf-es";
    license = lib.licenses.mit;
    # The interop CLI needs the Playwright browsers from nixpkgs.
    platforms = [
      "x86_64-linux"
      "aarch64-linux"
      "aarch64-darwin"
    ];
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-js/v${final.version}";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
