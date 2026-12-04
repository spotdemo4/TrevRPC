#!/usr/bin/env bash
set -euo pipefail

# Sets up a new git worktree of this repository: copies .env and .envrc.local
# and loads the Nix dev shell through direnv. T3 Code (t3.json) and Zed
# (.zed/tasks.json) run it when they create a worktree.
#
# Usage: scripts/setup-worktree.sh [main worktree root]
#
# Each of .env and .envrc.local is copied only when the main worktree has one and
# this worktree does not.

root="${1:-}"

cd "$(dirname "${BASH_SOURCE[0]}")/.."

for file in .env .envrc.local; do
  if [[ ! -e $file && -n $root && -e $root/$file ]]; then
    cp -P "$root/$file" .
  fi
done

direnv allow
direnv exec . true
