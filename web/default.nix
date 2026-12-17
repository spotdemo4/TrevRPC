{
  lib,
  buildNpmPackage,
  importNpmLock,
  nodejs_26,
}:
buildNpmPackage (final: {
  pname = "trevrpc-web";
  version = "0.0.0";

  # The root oxlint config that ours extends lives outside this directory, and so do the wiki pages
  # whose benchmark figures the site shows, which its tests check them against.
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../.oxlintrc.json
      ../wiki/Benchmarks.md
      ../wiki/Streaming-Media.md
      ./.
    ];
  };
  sourceRoot = "${final.src.name}/web";
  nodejs = nodejs_26;
  inherit (importNpmLock) npmConfigHook;
  npmDeps = importNpmLock {
    npmRoot = ./.;
  };

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    CI=true NO_COLOR=1 npm test
    runHook postCheck
  '';

  # The site is static: the build is the directory a web server serves.
  installPhase = ''
    runHook preInstall
    cp -r dist "$out"
    runHook postInstall
  '';

  meta = {
    description = "TrevRPC's website";
    license = lib.licenses.mit;
  };
})
