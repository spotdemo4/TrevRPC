# The source of one of the protoc plugins' Hex packages, which the erlang release job publishes:
# the plugin's directory, and the directories of the plugins it builds on, which it takes from
# _checkouts or from a path in its gleam.toml, without their Nix files. flake-release finds the
# package's manifests and its _checkouts in it. The trevrpc-erlang package builds and tests the
# plugins.
{
  lib,
  stdenvNoCC,
}:
{
  pname,
  version,
  # The plugin's directory.
  directory,
  # The directories of the plugins it builds on.
  dependencies ? [ ],
  description,
}:
let
  withoutNix = dir: lib.fileset.difference dir (lib.fileset.fileFilter (file: file.hasExt "nix") dir);
in
stdenvNoCC.mkDerivation (final: {
  inherit pname version;

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions (map withoutNix ([ directory ] ++ dependencies));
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
    inherit description;
    license = lib.licenses.mit;
    platforms = lib.platforms.all;
    homepage = "https://trev.zip/llc/TrevRPC";
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
