---
name: fix-vulnerable
description: Fixes failures reported by the vulnerable workflow, which runs zizmor, flake-checker and each runtime's dependency audit. Use when the vulnerable workflow fails, or when asked about an outdated nixpkgs input, a zizmor finding or a vulnerable dependency it reports.
---

# Fix Vulnerable

The `vulnerable` workflow runs weekly in `.forgejo` and `.github`, with a job for each tool. Read the failed job's log to find which tool failed and why, then reproduce it locally in the `vulnerable` dev shell, from the directory the job's step runs in (its `working-directory`):

| job       | tool                                                                       | runs in                                                                        |
| --------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `actions` | `zizmor`                                                                   | the forge's `workflows/`                                                       |
| `nix`     | `flake-checker -f`                                                         | the root                                                                       |
| `erlang`  | `go_over --format detailed` (Forgejo only)                                 | `trevrpc-erlang/` and its `opentelemetry/`, `protovalidate/` and `autocert/`   |
| `go`      | `govulncheck ./...`                                                        | `trevrpc-go/` and its `qmux/`, `oteltrevrpc/` and `protovalidatetrevrpc/`      |
| `kotlin`  | `.forgejo/scripts/osv-scan-kotlin.sh`                                      | the root                                                                       |
| `npm`     | `npm audit --audit-level moderate --omit=dev`                              | `trevrpc-js/` and its `effect/`, `protovalidate/` and `protoc-gen-trevrpc-js/` |
| `python`  | `uv audit --frozen --no-dev --preview-features audit-command`              | `trevrpc-py/` and its `protoc-gen-trevrpc-py/`                                 |
| `rust`    | `cargo-audit audit`                                                        | `trevrpc-rust/`, and on Forgejo also `trevrpc-js/zstd/wasm/` and `cli/`        |
| `swift`   | `osv-scanner scan source -L trevrpc-swift/Package.resolved` (Forgejo only) | the root                                                                       |

```sh
nix develop .#vulnerable -c flake-checker -f
nix develop .#vulnerable -c zizmor .forgejo/workflows/*.yaml
nix develop .#vulnerable -c sh -c 'cd trevrpc-go && govulncheck ./...'
```

## flake-checker

flake-checker fails when a nixpkgs input is outdated (over 30 days old), not owned by `NixOS`, or tracks an unsupported branch. Renovate only updates Nix inputs during its weekly lock file maintenance, which automerges.

1. Check for an open Renovate lock file maintenance PR. If one exists, its checks are probably failing, so fix the failure on that PR's branch instead of opening a competing one.
2. Otherwise run `nix flake update`, then fix anything the update breaks.
3. For an owner or branch failure, change the input's URL in `flake.nix` to a supported `NixOS/nixpkgs` branch.

## zizmor

zizmor audits the workflows for security issues. CI runs its online audits with a GitHub token. Locally, set `GH_TOKEN` to enable them, for example with `GH_TOKEN=$(gh auth token)`, or they're skipped. On Forgejo, the job leaves out workflows with URL-form action references (`uses: https://...`), which the online audits can't read; the `actions-fj` flake check audits them offline.

1. Fix the finding in every forge directory that has the workflow, not only the one that failed. The forges' workflows differ: GitHub sets `permissions`, while Forgejo doesn't support them and uses `enable-openid-connect`. Adapt the fix to each forge rather than copying it.
2. Pinned action updates (`unpinned-uses`, known vulnerable versions) are Renovate's job, so check for an open Renovate PR first.
3. Only when a finding doesn't apply to a forge, ignore it with an inline `# zizmor: ignore[<audit>]` comment on the flagged line, as the Forgejo workflows do for `excessive-permissions`.

## Dependency audits

The other jobs report advisories for the dependencies that the published packages ship. Renovate's `osvVulnerabilityAlerts` opens fix PRs for direct dependencies and for indirect Go modules, labelled `security`, and automerges them.

1. Check for an open Renovate PR that updates the vulnerable dependency. If one exists, fix whatever fails on its branch instead of opening a competing one.
2. For a transitive dependency, update it within the ranges its dependents allow with the ecosystem's own tooling, then run the project's sync for the lock files Renovate's post-upgrade tasks keep in step, such as `nix run .#update-go-deps`, `nix run .#update-kotlin-deps`, `nix run .#sync-erlang-deps` or `nix run .#update-swift-deps`.
3. When no fixed version exists or a dependent pins the vulnerable range, don't silence the audit. Tell the user what's affected, whether TrevRPC uses the vulnerable code, and the upstream issue or advisory to follow.

## Finish

Confirm each tool that failed now passes locally, then run `nix flake check`.
