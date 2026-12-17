---
name: bump
description: Releases a new version with bumper, then follows the release through CI until every registry has it, rerunning or fixing what fails. Use when asked to bump the version or cut, publish or check a release, optionally with a bump type (patch, minor or major) or the packages to release.
argument-hint: "[patch|minor|major] [package...]"
---

# Bump

[bumper](https://trev.zip/llc/bumper) works out each package's next version from the [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) since its last tag: `feat` is minor, `fix` is patch, and the `ci` and `docs` scopes and other types don't release. `bumper.toml` sets `breaking-changes = false`, so a `!` or `BREAKING CHANGE` footer bumps the minor version like any other `feat`, and nothing moves to a new major version on its own. bumper writes the versions to the project's files, commits them as `bump: ...` and tags the commit: `v1.2.3` for the root and `<dir>/v1.2.3` for each package in a subdirectory.

`bumper.toml` puts the root, the runtimes, their code generators and the packages only used to test them in one group, `trevrpc`, which releases together at one version. The other packages (the QMux implementations, the OpenTelemetry, protovalidate, Effect and autocert integrations, and the website in `web/`) keep their own versions. A package inside a runtime's directory releases that runtime, and with it the group, with a patch, and the website releases the root, and with it the group, the same way.

Pushing the unscoped `v*` tag starts the `release` workflow in `.forgejo/workflows/release.yaml`, with a job for each runtime. Each job's `flake-release` releases the packages in its `PACKAGES` that are tagged on that commit, each to its own tag and release, uploads their archives, and publishes them to the Forgejo package registry and to their public registry: hex.pm, pkg.go.dev, npm, Maven Central, PyPI and crates.io. The `swift` job also mirrors `trevrpc-swift/` to github.com/trev-zip/trevrpc-swift, the `cli` job uploads the static `trevrpc` executables, the `web` job pushes the website's container image to the Forgejo container registry, and the `buf` job pushes `proto/` to the Buf Schema Registry. The `bump` workflow runs bumper on demand. This skill does it now, and makes sure every part of the release was published.

Releases run on Forgejo only, at `origin` (trev.zip/llc/TrevRPC). Use the Forgejo MCP tools when they're available, or else its REST API with `curl` at `https://trev.zip/api/v1`.

## Before bumping

1. Run `git fetch --tags origin`, check that the working tree is clean and on `main`, and pull with `git pull --ff-only`. Stop and tell the user if it isn't clean, isn't on `main` or can't fast-forward.
2. Check that the `check` workflow passed for `HEAD`, waiting for it if it's still running. Don't release a commit whose check failed; tell the user instead.
3. Check that no `bump` or `release` run is queued or running. Wait for them to finish, then pull again, as a manual bump may have just released.
4. Check that the previous release succeeded, every job of it. A new release won't repair it, so tell the user about one that didn't.

## Bump

1. Run bumper from the `bump` dev shell without pushing, so the bump can be checked before anything is published:

   ```sh
   nix develop .#bump -c bumper --no-push
   ```

   It prints the release plan, then commits and tags the bump locally. Add flags for what the user asked for:
   - A bump type: `--bump-type <type>`, which replaces the type the commits imply for each package that releases.
   - A release without releasing commits: `--force-package .`, which releases the `trevrpc` group, as the `bump` workflow's manual run does by default, with `--force-bump-type <type>` for more than a patch. For one of the independently versioned packages, `--force-package <dir>`. Don't use `--force`, which releases every library too. bumper always releases the packages that have releasing commits too.

2. If nothing releases, bumper changes nothing. Tell the user which commits it skipped and ask whether to force a release.
3. Read the plan, `git show --stat HEAD` and `git tag --points-at HEAD`. Check that there's a `v*` tag, without which nothing is released. If they hold a major bump or a package the user didn't ask for, or change files that shouldn't hold the version, ask the user before going on. bumper's commit is the same release commit the `bump` workflow makes, so leave its message as it is.
4. Run `nix flake check`. The release builds the bumped version, so a failure here would fail it too.
5. Push the bump commit and its tags together, with `git push --atomic origin main <tag>...`. Never force push.

To drop a bump that hasn't been pushed, such as when the check fails or the push is rejected because `main` moved, delete its tags with `git tag -d <tag>...` and run `git reset --hard @{u}`. The tree was clean, so this only drops bumper's commit. Fix the cause in its own commit if there is one, and start again from the beginning.

## Follow the release

Releases take a while to build, so check every few minutes rather than continuously until every run has finished.

1. The `release` run for the `v*` tag succeeded, every job of it.
2. hex.pm holds each package published with an API key as a staged release until an owner approves it on the dashboard. The `erlang` job waits up to 30 minutes for each approval before it publishes the packages that depend on it, printing the approval link in its log. When the job is waiting, give the user the link straight away.
3. The `check` run for the bump commit on `main` succeeded.
4. For each new package tag, the release exists, isn't a draft or prerelease, and its changelog lists the commits since the previous tag of its package.
5. The job logs have no warnings about skipped packages. flake-release skips a package with no version, or no tag for its version, with only a warning, and the run still succeeds when anything else released.
6. Each release has its assets, named with the new version. Compare them with the previous release of the same package, which still has its assets (flake-release keeps the assets of the latest two). The names should match apart from the version, and the sizes should be similar. The `trevrpc-cli` release has an executable for each target in the `cli` job's `PACKAGES`.
7. The release's `## Packages` section lists each registry the package went to at the new version, and its links open.
8. For a `trevrpc-swift/v*` tag, github.com/trev-zip/trevrpc-swift has the tag without its prefix, and its `main` points at it when it's the newest release. For the `buf` job, buf.build/trevrpc/trevrpc has a commit labelled with the `v*` tag.

## Fix what failed

Read the failed job's log and find the cause:

- **Transient**, such as a network, registry or runner error, or a timeout: rerun the failed jobs with `POST /api/v1/repos/llc/TrevRPC/actions/runs/<run-id>/rerun`, where `<run-id>` is the run's ID rather than the run number in its URL, or `.../actions/jobs/<job-id>/rerun` for one job. Rerunning is safe: flake-release updates the existing release and skips what registries already have, and the Swift mirror only pushes what's missing.
- **A staged hex.pm release that wasn't approved in time**: once the user has approved it, rerun the `erlang` job.
- **In the project**, such as a failed build or a wrong version: don't move, delete or recreate a pushed tag, release or package. Explain the cause to the user, and with their go-ahead, fix it on `main` in a `fix` commit and release it as a new patch with this skill.
- **In the forge's or a registry's setup**, such as a missing secret, an expired token or a token without permission: tell the user what to change, which can't be done from the repository, then rerun the release once they have.

Check the release again after each rerun.

## Finish

Summarize the versions and tags released and the bump commit. Give the release links, and the assets and registries each published to. Note anything that was rerun or fixed, and anything still wrong.
