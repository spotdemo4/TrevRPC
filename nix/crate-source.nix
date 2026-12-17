# The source of a crate that a release job publishes to crates.io. flake-release finds the crate's
# Cargo.toml in sourceRoot and runs cargo publish there, which builds the crate with the rest of its
# workspace. The package that builds the workspace builds, tests and lints the crate.
{
  lib,
  stdenvNoCC,
  licenseFile,
}:
{
  pname,
  version,
  # The crate's directory.
  directory,
  # The files cargo publish builds the crate with: its workspace's manifest, lockfile and members,
  # and their path dependencies. Their Nix files are left out.
  fileset,
  description,
  license ? lib.licenses.mit,
}:
stdenvNoCC.mkDerivation (final: {
  inherit pname version;

  # The files, and the repository's license, which a crate's LICENSE links to.
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      licenseFile
      (lib.fileset.difference fileset (lib.fileset.fileFilter (file: file.hasExt "nix") ../.))
    ];
  };
  sourceRoot = "${final.src.name}/${lib.removePrefix "./" (lib.path.removePrefix ../. directory)}";

  dontConfigure = true;
  dontBuild = true;
  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    runHook postInstall
  '';

  meta = {
    inherit description license;
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
