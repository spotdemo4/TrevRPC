# The website with the server that serves it: `nix run .#trevrpc-web` serves it at
# http://localhost:8080, and the trevrpc-web image runs the same.
{
  lib,
  stdenv,
  stdenvNoCC,
  buildPackages,
  pkgsBuildBuild,
  makeBinaryWrapper,
  static-web-server,
}:
let
  version = "0.1.0";
  port = 8080;

  # The site's files are the same on every platform, so a cross-compiled image reuses the build
  # platform's site and only builds the server for its own.
  site = buildPackages.callPackage ./site.nix { inherit version; };

  # static-web-server's build script, which runs on the build platform, records the Git revision with
  # libgit2. Cross-compiled, nixpkgs gives it the target's libgit2, which it fails to link, so it
  # finds the build platform's through HOST_PKG_CONFIG, which the pkg-config crate asks before
  # PKG_CONFIG for whatever builds for the build platform. A static build also records its inputs'
  # dev outputs as propagated (NixOS/nixpkgs#83667), which would put them, and bash and glibc with
  # them, in the image; the executable needs none of them. A native build keeps nixpkgs' server,
  # which the binary cache has.
  server =
    if lib.systems.equals stdenv.buildPlatform stdenv.hostPlatform then
      static-web-server
    else
      static-web-server.overrideAttrs (prev: {
        depsBuildBuild = (prev.depsBuildBuild or [ ]) ++ [
          pkgsBuildBuild.pkg-config
          pkgsBuildBuild.libgit2
        ];
        env = (prev.env or { }) // {
          HOST_PKG_CONFIG = lib.getExe pkgsBuildBuild.pkg-config;
        };
        postFixup = (prev.postFixup or "") + ''
          rm -f "$out/nix-support/propagated-build-inputs"
        '';
      });
in
stdenvNoCC.mkDerivation {
  pname = "trevrpc-web";
  inherit version;

  dontUnpack = true;
  nativeBuildInputs = [ makeBinaryWrapper ];

  # Each setting is a default that the server's own environment variable (or a flag) overrides: the
  # port, for one, with SERVER_PORT. The server picks the compressed copies of the site's files that
  # the browser accepts, and answers /health for container health checks. static-web-server.toml sets
  # how long browsers keep each file.
  installPhase = ''
    runHook preInstall
    makeWrapper ${lib.getExe server} "$out/bin/trevrpc-web" \
      --set-default SERVER_ROOT ${site} \
      --set-default SERVER_CONFIG_FILE ${./static-web-server.toml} \
      --set-default SERVER_PORT ${toString port} \
      --set-default SERVER_COMPRESSION_STATIC true \
      --set-default SERVER_HEALTH true
    runHook postInstall
  '';

  passthru = {
    inherit site port;
  };

  meta = {
    description = "TrevRPC's website";
    license = lib.licenses.mit;
    mainProgram = "trevrpc-web";
    # Its releases, and its image's, are tagged web/v<version>, after this directory.
    releaseNamespace = baseNameOf ./.;
    inherit (server.meta) platforms;
  };
}
