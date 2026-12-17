# Local Development

This page is for working on TrevRPC itself. To use TrevRPC in an application, start with [Getting Started](Getting-Started.md).

## Requirements

[Nix](https://nixos.org/) provides the development shell and every check. From the repository root:

```sh
nix develop
```

Layout:

| Directory         | Contents                                                                                                                                                                |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `trevrpc-go/`     | Go runtime, `protoc-gen-trevrpc-go`, `qmux`, `oteltrevrpc`, `protovalidatetrevrpc`, examples                                                                            |
| `trevrpc-rust/`   | Rust crate, `protoc-gen-trevrpc-rust`, `trevrpc-opentelemetry`, `trevrpc-protovalidate`, examples                                                                       |
| `trevrpc-js/`     | Browser client, `protoc-gen-trevrpc-js`, `@trevrpc/effect`, `@trevrpc/protovalidate`, `@trevrpc/qmux`, browser interop runner                                           |
| `trevrpc-kotlin/` | Android client, Cronet transport, `protoc-gen-trevrpc-kotlin`                                                                                                           |
| `trevrpc-erlang/` | Erlang runtime and Gleam binding, `qmux`, `trevrpc_opentelemetry`, `trevrpc_protovalidate`, the Erlang, Gleam, and Elixir protoc plugins, the Erlang interop executable |
| `trevrpc-py/`     | Python client, `protoc-gen-trevrpc-py`, the Python interop client                                                                                                       |
| `trevrpc-swift/`  | Swift client for iOS, its QUIC and QMux transports, `protoc-gen-trevrpc-swift`, the Swift interop client                                                                |
| `interop/`        | Cross-runtime test suite                                                                                                                                                |
| `bench/`          | Load benchmarks and the gRPC and Connect baselines; see [Benchmarks](Benchmarks.md)                                                                                     |
| `testdata/`       | `wire-`, `qmux-`, and `zstd-golden-vectors.txt`, shared by runtime tests                                                                                                |

## Run the Examples

Start the Rust server from the repository root:

```sh
cargo run --manifest-path trevrpc-rust/Cargo.toml --features dev-certificate --example greeter_server
cargo run --manifest-path trevrpc-rust/Cargo.toml --example greeter_client -- TrevRPC   # another shell
```

or the Go server from `trevrpc-go/`:

```sh
cd trevrpc-go
go run ./examples/greeter_server
go run ./examples/greeter_client TrevRPC                                              # another shell
```

The Rust server listens on `127.0.0.1:5000` and the Go server on `127.0.0.1:50051`. Both serve native QUIC, HTTP/3, and WebTransport (the Go server also serves the TCP fallbacks on the same port number; the Rust example is QUIC only), require the example bearer token, and write a self-signed certificate to `~/.config/trevrpc/trevrpc-example-cert.pem` (override with `TREVRPC_EXAMPLE_CERT`) for the client to trust. The Rust client takes an optional second argument with the server address.

Both servers use a development certificate (`DevelopmentCertificate`) and publish its hashes at `/trevrpc/certificate-hashes`, so a browser app can trust it through `fetchServerCertificateHashes: true` without any route or proxy of its own; see [Development certificates](WebTransport.md#development-certificates).

The examples show all four RPC shapes, bearer-token authorization, call deadlines, the reconnecting channel, server limits, and graceful shutdown.

## Interop Tests

`interop/` holds the cross-runtime suite. It defines the `Echo`, `UnreliableEcho`, `CompressedEcho`, `RefusingEcho`, and `ValidatedEcho` services (`interop/proto/`) and the scenarios (unary, metadata, errors, a 1 MiB message, each streaming shape, response headers, datagrams, compression, connection metadata, request validation, and which transport the call arrived over), implemented by the Go, Rust and Erlang interop executables (`trevrpc-interop-go`, `trevrpc-interop-rust`, `trevrpc-interop-erlang`), the Python and Swift clients (`trevrpc-interop-python`, `trevrpc-interop-swift`), and the browser and Android clients. Every client runs against every server over every transport it speaks, including the TCP fallbacks. [`interop/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md) is the contract: the exact server behavior, the scenarios, and the command-line interface.

| Client                   | Transports                                            | Servers          | Where it runs                                                                                  |
| ------------------------ | ----------------------------------------------------- | ---------------- | ---------------------------------------------------------------------------------------------- |
| Go, Rust, Erlang, Python | Native QUIC, QMux over TLS, and QUIC-to-QMux fallback | Go, Rust, Erlang | `nix flake check`, `interop/run.py`                                                            |
| Swift                    | Native QUIC, QMux over TLS, and QUIC-to-QMux fallback | Go, Rust, Erlang | `nix flake check`, `interop/run.py`                                                            |
| JavaScript on Chromium   | WebTransport, QMux over WebSocket, and fallback       | Go, Rust, Erlang | `nix flake check` on Linux, `interop/run.py`                                                   |
| JavaScript on Firefox    | WebTransport, QMux over WebSocket, and fallback       | Go, Rust, Erlang | `nix flake check` on Linux, `interop/run.py`                                                   |
| Kotlin (Cronet, Android) | HTTP/3 and HTTP/2                                     | Go, Rust, Erlang | Forgejo `android` workflow (emulator with KVM; one job, every server in turn, both transports) |
| JavaScript on Safari     | WebTransport, QMux over WebSocket, and fallback       | Go, Rust, Erlang | Forgejo `safari` workflow (macOS 27; one job, every server in turn)                            |
| Swift on iOS             | Native QUIC, QMux over TLS, and QUIC-to-QMux fallback | Go, Rust, Erlang | Forgejo `ios` workflow (iOS Simulator on macOS 27; one job, every server in turn)              |

### `interop/run.py`

`run.py` generates a throwaway ECDSA certificate, starts each server, runs every client against it, and prints `ok <name>` or `fail <name>: <reason>` per scenario. It exits non-zero if any cell failed.

```sh
nix run .#trevrpc-interop -- --out /tmp/interop
```

The `trevrpc-interop` package runs the Go, Rust and Erlang servers and the Go, Rust, Erlang, Python and Swift clients, and (on Linux) Chromium and Firefox. Every runtime runs every cell, so none may skip: a skip fails the run unless `--may-skip` names the runtime, which a runtime that implements only part of the suite takes part with, or the skip is one of the few named exemptions in `interop/harness.py` (`SCENARIO_EXEMPTIONS`; today only Erlang's skip of the `editions` scenario, [#1111](https://trev.zip/llc/TrevRPC/issues/1111)), which the run's summary lists (see [`interop/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md#partial-runtimes)). Naming any `--server`, `--client`, or `--browser` replaces that whole default matrix, so `interop/run.py` from the checkout takes the same flags:

- `--server NAME=CMD` and `--client NAME=CMD` name interop executables that take `server` / `client` subcommands. At least one server and one client or browser are required.
- `--browser NAME` (`chromium`, `firefox`, or `safari`) runs `trevrpc-interop-browser` from the `trevrpc-js` package. Chromium and Firefox come from `PLAYWRIGHT_BROWSERS_PATH`, which `nix develop` sets. Safari runs on macOS through `safaridriver` (enable it once with `sudo safaridriver --enable`); because Safari cannot ignore certificate errors, `run.py` trusts its generated certificate in the System keychain through `sudo` for the run.
- `--browser-lanes webtransport,websocket,fallback,app-webtransport,app-websocket` selects which browser lanes run (default: all).
- `--out DIR` keeps per-cell logs (`<client>-to-<server>.log`) and server logs; otherwise a temporary directory is used.

Each native client runs three cells per server: `X-to-S` (QUIC), `X-qmux-to-S` (QMux over TLS), and `X-fallback-to-S` (the QUIC address points at UDP port 24999, which nothing answers, so it must fall back to QMux). Each browser runs `B-webtransport-to-S` (WebTransport), `B-websocket-to-S` (WebSocket), `B-fallback-to-S`, and the app cells `B-app-webtransport-to-S` and `B-app-websocket-to-S`, which load the page from the server's own [HTTP fallback](HTTP3.md#serving-other-http-content), as a web app would, and run the scenarios from that origin over WebTransport and WebSocket. Chromium loads the app-webtransport page over HTTP/3; the other app cells load it over HTTP/2. See [`interop/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md) for the contract.

### `nix flake check`

```sh
nix flake check -L
```

This runs every package's tests (Go, Rust, JavaScript, Kotlin, Erlang, Gleam, Python, Swift) and the `interop` check, which runs `run.py` with every server and native client, and (on Linux) Chromium and Firefox, over every transport lane. On `x86_64-linux` it also builds the Android interop app and test APKs (`trevrpc-kotlin-interop-android`), but not the emulator SDK or its system image, and does not run the emulator. CI runs the emulator in the `android` workflow, Safari in the `safari` workflow, and the Swift client in the iOS Simulator in the `ios` workflow.

`nix flake check` is slow, so use focused checks while iterating (`cargo test --workspace`, `go test ./...` in `trevrpc-go`, `npm run check` in `trevrpc-js`, `./gradlew check` in `trevrpc-kotlin`, `rebar3 eunit` in `trevrpc-erlang`, `uv run pytest` in `trevrpc-py`, or a single check such as `nix build .#checks.x86_64-linux.trevrpc-go-test` or `nix build .#checks.x86_64-linux.trevrpc-go-lint`; each runtime's checks are in its `checks.nix`) and run the full check once before finishing.

To run the Android interop locally you need KVM; add `--transport http2` to run with QUIC disabled and exercise Cronet's HTTP/2 fallback:

```sh
nix shell .#trevrpc-kotlin.interopAndroid .#trevrpc-go-interop --command \
  trevrpc-interop-android --server-command trevrpc-interop-go \
    --output out/interop --work-dir /var/tmp/interop
```

The Go interop executable is a module of its own, `trevrpc-go/cmd/trevrpc-interop` (the `trevrpc-go-interop` package), so that the TrevRPC module does not depend on protovalidate. Its generated bindings in `interoppb` must match `interop/proto/*.proto`: `go test ./interoppb` in its directory fails on drift and `-update` rewrites them.

## Install Local Generators

```sh
cargo install --path trevrpc-rust/crates/protoc-gen-trevrpc-rust
(cd trevrpc-go && go install ./cmd/protoc-gen-trevrpc-go)
(cd trevrpc-js && npm ci && npm link)
(cd trevrpc-kotlin && ./gradlew :protoc-gen-trevrpc-kotlin:installDist)
(cd trevrpc-erlang/protoc-gen-trevrpc-erlang && rebar3 escriptize)
(cd trevrpc-erlang/protoc-gen-trevrpc-gleam && rebar3 escriptize)
(cd trevrpc-erlang/protoc-gen-trevrpc-elixir && rebar3 escriptize)
(cd trevrpc-py/protoc-gen-trevrpc-py && uv sync)
```

The Erlang escripts are under each plugin's `_build/default/bin/`. The Python plugin is `trevrpc-py/protoc-gen-trevrpc-py/.venv/bin/protoc-gen-trevrpc-py`; after changing it or `interop/proto`, `trevrpc-py/interop/generate.sh` regenerates the Python interop bindings, and the bindings of the protovalidate tests from `trevrpc-py/tests/proto`, which the `trevrpc-py-generated` check compares. The Kotlin executable is under `trevrpc-kotlin/protoc-gen-trevrpc-kotlin/build/install/protoc-gen-trevrpc-kotlin/bin/`.

## Format, Check, and Build

```sh
nix fmt                         # treefmt: rustfmt, golangci-lint fmt, nixfmt, ktlint, buf, ruff, oxfmt, erlfmt, gleam format
nix flake check                 # all checks
nix build .#trevrpc-rust        # also .#trevrpc-go, .#trevrpc-js, .#trevrpc-kotlin, .#trevrpc-erlang, .#trevrpc-py
nix build .#checks.x86_64-linux.trevrpc-rust-test  # the Go, Rust and rebar3 packages' tests, which their builds don't run
```

The flake defines no default package. Documentation in this wiki is formatted with `oxfmt`. Its pages live in the repository's `wiki/` directory, so pull requests change them alongside the code they describe; the `wiki` workflow publishes them here when they reach `main`. Edit them there rather than in the wiki's web editor: the workflow stops publishing, rather than overwrite a page, until such an edit is brought into `wiki/`.

Each runtime has a linter that `nix flake check` enforces with zero warnings, in a `<package>-lint` check of its own (`trevrpc-rust-lint`, `trevrpc-go-lint`, `trevrpc-js-lint`, `trevrpc-kotlin-lint`, `trevrpc-erlang-lint`), apart from the package's build and tests. The Go, Rust and rebar3 packages only build; their tests are `<package>-test` checks (`trevrpc-rust-test`, `trevrpc-go-test`, `trevrpc-erlang-test`), so that the interop and bench checks don't wait for them. Python's lint is the repository-wide `python-lint` check, which also covers the interop and bench harnesses, and `trevrpc-py-typecheck` runs strict pyrefly with the client's locked dependencies:

| Runtime    | Linter                                                            | Configuration                                                                                                 | Run locally                                                                                               |
| ---------- | ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| Rust       | Clippy                                                            | `[workspace.lints.clippy]` in `trevrpc-rust/Cargo.toml` (pedantic, some nursery, no panics) and `clippy.toml` | `cargo clippy --workspace --all-targets -- -D warnings`                                                   |
| Go         | golangci-lint (also formats: gofmt, goimports)                    | `trevrpc-go/.golangci.yaml`                                                                                   | `golangci-lint run ./...` in `trevrpc-go`                                                                 |
| JavaScript | oxlint (type-aware)                                               | `.oxlintrc.json`, `trevrpc-js/.oxlintrc.json`                                                                 | `npm run lint` in `trevrpc-js`                                                                            |
| Kotlin     | ktlint                                                            | ktlint defaults (`kotlin.code.style=official`)                                                                | `ktlint "**/src/**/*.kt" "**/*.gradle.kts"` in `trevrpc-kotlin`                                           |
| Erlang     | erlfmt (format check); xref and dialyzer run in the package build | erlfmt defaults; `rebar.config`                                                                               | `rebar3 xref && rebar3 dialyzer` in `trevrpc-erlang`                                                      |
| Python     | ruff (lint and format), pyrefly (strict)                          | `pyproject.toml` (root and `trevrpc-py/`), `pyrefly.toml` in `bench/` and `trevrpc-kotlin/interop-android/`   | `uv sync && pyrefly check --min-severity warn --python-interpreter-path .venv/bin/python` in `trevrpc-py` |

The Rust library code avoids panicking operations: use checked or saturating arithmetic, `get` instead of indexing, `TryFrom` instead of `as`, and `?` instead of `unwrap`/`expect`. `clippy.toml` relaxes this inside tests.

## Release Helper

Prepare release changes with `bumper`. Releases are created automatically for significant conventional-commit changes, per runtime, by tag (see [Current Limitations](Current-Limitations.md#releases)).
