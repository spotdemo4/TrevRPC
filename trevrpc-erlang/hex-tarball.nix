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

  # Seconds gleam export hex-tarball gets before the watchdog stops it, under the 900 seconds of
  # silence after which CI's nix flake check stops a build without its log. The export takes well
  # under a minute.
  hexTarballTimeout = 600;

  buildPhase = ''
    runHook preBuild
    pushd "''${gleamRoot:-.}"

    # A process and its descendants, from /proc on Linux; without /proc/<pid>/task/*/children,
    # the process alone.
    hexTarballProcesses() {
      local child
      echo "$1"
      for child in $(cat /proc/"$1"/task/*/children 2>/dev/null || true); do
        hexTarballProcesses "$child"
      done
    }

    # Stops the export, whose process group is $1, when it outlasts hexTarballTimeout, first
    # printing each of its processes' state and kernel wait channel, so that the failed build's log
    # shows the step that stalled.
    hexTarballWatchdog() {
      local sleeper="" pid state pids
      trap 'kill "$sleeper" 2>/dev/null; exit 0' TERM
      # Without the build's output, so that it cannot hold the log open after the build.
      sleep "$hexTarballTimeout" </dev/null >/dev/null 2>&1 &
      sleeper=$!
      wait "$sleeper"
      touch "$TMPDIR/hex-tarball.stalled"
      echo "gleam export hex-tarball is still running after $hexTarballTimeout seconds:"
      mapfile -t pids < <(hexTarballProcesses "$1")
      for pid in "''${pids[@]}"; do
        state=$(sed 's/.*) //' /proc/"$pid"/stat 2>/dev/null | cut -d ' ' -f 1 || true)
        echo "  $pid ''${state:-?} $(cat /proc/"$pid"/wchan 2>/dev/null || true):" \
          "$(tr '\0' ' ' </proc/"$pid"/cmdline 2>/dev/null || true)"
      done
      # The group holds gleam and tee wherever /proc cannot list them; the processes found add
      # any that left it.
      kill -KILL -- "-$1" "''${pids[@]}" 2>/dev/null || true
    }

    # Gleam's output reaches the build log as it comes, not once the export is done, so that
    # max-silent-time sees a stalled step rather than the whole export. With job control on, the
    # export runs in a process group of its own, which the watchdog kills whole.
    log=$TMPDIR/hex-tarball.log
    set -m
    (
      set +m -o pipefail
      gleam export hex-tarball 2>&1 | tee "$log"
    ) &
    exportPid=$!
    set +m
    hexTarballWatchdog "$exportPid" &
    watchdogPid=$!
    exportStatus=0
    wait "$exportPid" || exportStatus=$?
    kill "$watchdogPid" 2>/dev/null || true
    wait "$watchdogPid" || true
    if [ -e "$TMPDIR/hex-tarball.stalled" ]; then
      exit 1
    fi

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
