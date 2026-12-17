#!/usr/bin/env bash
set -euo pipefail

# Publishes wiki/ on main to the project wiki, llc/TrevRPC.wiki, with
# WIKI_TOKEN, a token of an account that can write to the wiki.
#
# The pages live in wiki/ so that pull requests change them like any other
# file, and only what reaches main is published. The script publishes main as
# it is when it runs, not the commit that started the run, so a rerun, or a run
# queued behind a newer one, never brings back older pages. wiki/'s tree goes
# on top of the wiki's main as one commit that lists the commits on main it
# publishes, pushed without force, so a run racing another fails instead of
# overwriting it.
#
# The wiki is only edited through wiki/. Before publishing, the wiki's main has
# to hold pages that main has had at some point; anything else is an edit made
# on the wiki itself, such as in the web editor, which publishing would throw
# away. The script fails instead, and the edit has to be brought into wiki/, or
# dropped, by hand.

wiki=https://trev.zip/llc/TrevRPC.wiki.git

if [ -z "${WIKI_TOKEN:-}" ]; then
  echo "WIKI_TOKEN is not set" >&2
  exit 1
fi

# The token goes to git in the environment, not on its command line, and only
# for the wiki.
export GIT_CONFIG_COUNT=1
export GIT_CONFIG_KEY_0="http.$wiki.extraHeader"
export GIT_CONFIG_VALUE_0="Authorization: token $WIKI_TOKEN"

git fetch --quiet origin +refs/heads/main:refs/publish-wiki/main
git fetch --quiet "$wiki" +refs/heads/main:refs/publish-wiki/wiki
main=$(git rev-parse refs/publish-wiki/main)
wiki_main=$(git rev-parse refs/publish-wiki/wiki)
pages=$(git rev-parse "$main:wiki")
published=$(git rev-parse "$wiki_main^{tree}")
if [ "$pages" = "$published" ]; then
  echo "the wiki already has the pages of main at $main"
  exit 0
fi

# The newest commit on main with the pages the wiki has: the last one published.
# Before wiki/ was a directory it was a submodule, and main's commits pointed
# at a wiki commit instead of holding a tree, so a commit that pointed at the
# wiki's main counts too. Assigned first, so that set -e stops at a failed
# rev-list.
commits=$(git rev-list "$main" -- wiki)
last=
for commit in $commits; do
  entry=$(git rev-parse --quiet --verify "$commit:wiki" || true)
  if [ "$entry" = "$published" ] || [ "$entry" = "$wiki_main" ]; then
    last=$commit
    break
  fi
done
if [ -z "$last" ]; then
  echo "the wiki's main, $wiki_main, has pages that main never had, such as an edit made on the wiki itself; bring it into wiki/ or drop it, then rerun" >&2
  exit 1
fi

newest=$(git rev-list -n 1 "$main" -- wiki)
GIT_AUTHOR_NAME=$(git log -1 --format=%an "$newest")
GIT_AUTHOR_EMAIL=$(git log -1 --format=%ae "$newest")
GIT_COMMITTER_NAME=$GIT_AUTHOR_NAME
GIT_COMMITTER_EMAIL=$GIT_AUTHOR_EMAIL
export GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL

message=$(
  git log -1 --format=%s "$newest"
  echo
  echo "Published from:"
  echo
  git log --reverse --format='- llc/TrevRPC@%H %s' "$last..$main" -- wiki
)
commit=$(git commit-tree "$pages" -p "$wiki_main" -m "$message")
git push "$wiki" "$commit:refs/heads/main"
