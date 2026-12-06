# A check of a package mkGleamPackage builds: gleam export hex-tarball, which flake-release runs to
# verify a Gleam package before it publishes it. It builds the package as Hex gets it, for
# production, without the dev dependencies gleam test has, so it fails where the package would fail
# to publish, as when its test modules include a dev dependency's headers.
#
# Gleam refuses to write a path dependency into the tarball's metadata, its last step, after the
# build and every other check. flake-release replaces path dependencies with their Hex versions
# first, which the sandbox cannot resolve, so a package with path dependencies passes when Gleam
# refuses only those.
{
  gdb,
  jq,
  lib,
  # The library that lets the watchdog's gdb attach to the processes the export starts, or ""
  # where there is none.
  watchdogPreload,
}:

package:
package.overrideAttrs (old: {
  pname = "${old.pname}-hex-tarball";

  nativeBuildInputs = old.nativeBuildInputs ++ [ jq ] ++ lib.optional (watchdogPreload != "") gdb;

  inherit watchdogPreload;

  # Seconds gleam export hex-tarball gets before the watchdog stops it, under the 900 seconds of
  # silence after which CI's nix flake check stops a build without its log. The export takes well
  # under a minute.
  hexTarballTimeout = 600;

  buildPhase = ''
    runHook preBuild
    pushd "''${gleamRoot:-.}"

    # Gleam's output reaches the build log as it comes, not once the export is done, so that
    # max-silent-time sees a stalled step rather than the whole export.
    source ${./hex-tarball-watchdog.sh}
    log=$TMPDIR/hex-tarball.log
    exportStatus=0
    runWithWatchdog "$hexTarballTimeout" "$log" gleam export hex-tarball || exportStatus=$?

    if [ "$exportStatus" -ne 0 ]; then
      gleam export package-information --out "$TMPDIR/package.json"
      paths=$(jq -r '."gleam.toml".dependencies | to_entries[] | select(.value.path) | .key' \
        "$TMPDIR/package.json")
      if [ -z "$paths" ] || ! grep -qx 'error: Unpublished dependencies' "$log"; then
        exit 1
      fi
      echo "Gleam refused only the path dependencies, which flake-release replaces: ''${paths//$'\n'/ }"
    fi

    popd
    runHook postBuild
  '';

  doCheck = false;

  # The tarball, when Gleam wrote one.
  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    shopt -s nullglob
    for tarball in "''${gleamRoot:-.}"/build/*.tar; do
      cp "$tarball" "$out"
    done
    runHook postInstall
  '';

  meta = old.meta // {
    description = "${old.meta.description}, as gleam export hex-tarball builds it for Hex";
  };
})
