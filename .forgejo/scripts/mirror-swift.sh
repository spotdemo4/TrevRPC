#!/usr/bin/env bash
set -euo pipefail

# Mirrors trevrpc-swift/ to github.com/trev-zip/trevrpc-swift for the release
# tagged on HEAD, with MIRROR_KEY, a deploy key with write access to the mirror
# only.
#
# SwiftPM only reads a Package.swift at the root of a repository, tagged with a
# bare version, and the Swift Package Index only lists GitHub repositories. So
# trevrpc-swift/ goes to the mirror as its own history: git subtree split
# rebuilds the same commits from the same history every time, and the
# release's trevrpc-swift/vX.Y.Z tag becomes vX.Y.Z there. main only moves
# forward: it takes the split only when the mirror's main is an ancestor of it,
# so an older release, rerun or run behind a newer one, pushes just its tag.
# The push is atomic, so a tag on the mirror that points elsewhere fails it
# without moving main, and so does a newer release that moved main after the
# check; a rerun then pushes the tag alone. Rerunning the newest release pushes
# the same commits again, which changes nothing.

mirror=git@github.com:trev-zip/trevrpc-swift.git
# github.com's published Ed25519 host key (`gh api meta`).
github_host_key='ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl'

tag=$(git tag --points-at HEAD --list 'trevrpc-swift/v*')
if [ -z "$tag" ]; then
  echo "no trevrpc-swift tag on $(git rev-parse HEAD), nothing to mirror"
  exit 0
fi
if [ -z "${MIRROR_KEY:-}" ]; then
  echo "MIRROR_KEY is not set" >&2
  exit 1
fi

split=$(git subtree split --quiet --prefix=trevrpc-swift HEAD)

ssh_dir=$(mktemp -d)
trap 'rm -rf "$ssh_dir"' EXIT
printf '%s\n' "$MIRROR_KEY" >"$ssh_dir/key"
chmod 600 "$ssh_dir/key"
printf 'github.com %s\n' "$github_host_key" >"$ssh_dir/known_hosts"
export GIT_SSH_COMMAND="ssh -i $ssh_dir/key -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$ssh_dir/known_hosts"

refs=("$split:refs/tags/${tag#trevrpc-swift/}")
# Assigned first, so that set -e stops at a failed ls-remote instead of reading
# it as an empty mirror.
mirror_main=$(git ls-remote "$mirror" refs/heads/main)
if [ -z "$mirror_main" ]; then
  refs+=("$split:refs/heads/main")
else
  git fetch --quiet "$mirror" main
  if git merge-base --is-ancestor FETCH_HEAD "$split"; then
    refs+=("$split:refs/heads/main")
  else
    echo "the mirror's main is not an ancestor of $tag, pushing only its tag"
  fi
fi
git push --atomic "$mirror" "${refs[@]}"
