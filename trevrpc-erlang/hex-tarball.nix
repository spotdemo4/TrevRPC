# A check of a package mkGleamPackage builds: gleam export hex-tarball, which flake-release runs to
# verify a Gleam package before it publishes it. It builds the package as Hex gets it, for
# production, without the dev dependencies gleam test has, so it fails where the package would fail
# to publish, as when its test modules include a dev dependency's headers.
#
# Gleam refuses to write a path dependency into the tarball's metadata, its last step, after the
# build and every other check. flake-release replaces path dependencies with their Hex versions
# first, which the sandbox cannot resolve, so a package with path dependencies passes when Gleam
# refuses only those.
{ jq }:

package:
package.overrideAttrs (old: {
  pname = "${old.pname}-hex-tarball";

  nativeBuildInputs = old.nativeBuildInputs ++ [ jq ];

  buildPhase = ''
    runHook preBuild
    pushd "''${gleamRoot:-.}"

    log=$TMPDIR/hex-tarball.log
    if gleam export hex-tarball >"$log" 2>&1; then
      cat "$log"
    else
      cat "$log"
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
