# The site itself, the directory the server in default.nix serves. It is the same on every platform.
{
  lib,
  buildNpmPackage,
  importNpmLock,
  nodejs_26,
  brotli,
  zstd,
  version,
}:
let
  # The formats that are compressed already, which the build leaves as they are. Every other file
  # gets a gzip, Brotli and zstd copy, so a text format the site starts using is compressed too.
  compressed = [
    "avif"
    "gif"
    "jpeg"
    "jpg"
    "mp4"
    "png"
    "webm"
    "webp"
    "woff"
    "woff2"
  ];
in
buildNpmPackage (final: {
  pname = "trevrpc-web-site";
  inherit version;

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

  nativeBuildInputs = [
    brotli
    zstd
  ];

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    CI=true NO_COLOR=1 npm test
    runHook postCheck
  '';

  # The build is the directory a web server serves. Its files are compressed here, once and at each
  # format's best level, next to the originals, so that the server sends those to the browsers that
  # accept them instead of compressing every response.
  installPhase = ''
    runHook preInstall
    cp -r dist "$out"
    find "$out" -type f -not \( ${
      lib.concatMapStringsSep " -o " (extension: "-name '*.${extension}'") compressed
    } \) -print0 |
      while IFS= read -r -d "" path; do
        gzip -9 --keep --no-name "$path"
        brotli --best --keep "$path"
        zstd -19 --quiet --keep "$path"
      done
    runHook postInstall
  '';

  # The serve check in checks.nix holds every other file to its compressed copies.
  passthru = { inherit compressed; };

  meta = {
    description = "TrevRPC's website, as the files a web server serves";
    license = lib.licenses.mit;
  };
})
