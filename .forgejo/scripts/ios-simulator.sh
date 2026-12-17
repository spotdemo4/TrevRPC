#!/usr/bin/env bash
set -euo pipefail

# Manages the iOS simulator the interop client runs in.
#
#   ios-simulator.sh boot NAME    deletes every simulator named NAME, then
#                                 creates and boots a new one, printing its
#                                 UDID on stdout once it has booted
#   ios-simulator.sh delete NAME  deletes every simulator named NAME
#
# A Mac persists between jobs, so the simulator has a name of its own, and
# boot first deletes whatever an earlier run left behind. simctl takes one
# device per name at a time, so delete loops until none is left.
#
# boot picks a new iPhone on the newest iOS runtime. A runtime that Xcode ships
# for one device, such as iOS-27-2-iPhone19-4, has the version of the plain
# runtime but offers that device alone, so only the plain runtimes are
# considered.

usage() {
  echo "usage: $0 boot|delete NAME" >&2
  exit 2
}

delete() {
  while xcrun simctl shutdown "$1" 2>/dev/null; xcrun simctl delete "$1" 2>/dev/null; do :; done
}

boot() {
  delete "$1"
  local choice runtime device udid
  choice=$(xcrun simctl list -j runtimes ios available | jq -r '
    [.runtimes[] | select(.identifier | test("^com\\.apple\\.CoreSimulator\\.SimRuntime\\.iOS-[0-9]+-[0-9]+$"))]
    | max_by(.version | split(".") | map(tonumber)) // empty
    | [.identifier, (first(.supportedDeviceTypes[] | select(.productFamily == "iPhone")) // empty).identifier]
    | @tsv')
  read -r runtime device <<<"$choice" || true
  if [ -z "$runtime" ] || [ -z "$device" ]; then
    echo "no iOS simulator runtime with an iPhone is available" >&2
    xcrun simctl list runtimes >&2
    exit 1
  fi
  echo "$device on $runtime" >&2
  udid=$(xcrun simctl create "$1" "$device" "$runtime")
  xcrun simctl boot "$udid" >&2
  xcrun simctl bootstatus "$udid" -b >&2
  echo "$udid"
}

[ $# -eq 2 ] || usage
case "$1" in
boot) boot "$2" ;;
delete) delete "$2" ;;
*) usage ;;
esac
