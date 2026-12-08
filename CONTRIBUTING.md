# contributing

## requirements

- [nix](https://nixos.org/)

## getting started

```sh
nix develop
```

with [direnv](https://direnv.net/):

```sh
direnv allow
```

| directory         | contents                                                                                                                                                                                                                                                                                   |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `trevrpc-go/`     | Go runtime and its [packages](trevrpc-go#packages): `qmux/`, `ratelimit/`, `oteltrevrpc/`, `protovalidatetrevrpc/`, `cmd/protoc-gen-trevrpc-go/`; the interop executable (`cmd/trevrpc-interop/`) and examples                                                                             |
| `trevrpc-rust/`   | Rust crate and its [packages](trevrpc-rust#packages) in `crates/`: `protoc-gen-trevrpc-rust`, `trevrpc-opentelemetry`, `trevrpc-protovalidate`; the interop executable (`crates/trevrpc-interop/`), examples and benchmarks                                                                |
| `trevrpc-js/`     | browser client and its [packages](trevrpc-js#packages): `qmux/`, `zstd/` (with its WebAssembly crate in `zstd/wasm/`), `effect/`, `protovalidate/`, `protoc-gen-trevrpc-js/`; the browser interop runner (`interop-browser/`)                                                              |
| `trevrpc-kotlin/` | Android client and its [packages](trevrpc-kotlin#packages): `core/`, `transport-cronet/`, `protovalidate/`, `protoc-gen-trevrpc-kotlin/`; the Android interop app (`interop-android/`)                                                                                                     |
| `trevrpc-erlang/` | Erlang runtime with its Gleam binding (`src/trevrpc/`) and its [packages](trevrpc-erlang#packages): `qmux/`, `opentelemetry/`, `autocert/`, `protovalidate/`, `protoc-gen-trevrpc-erlang/`, `protoc-gen-trevrpc-gleam/`, `protoc-gen-trevrpc-elixir/`; the interop executable (`interop/`) |
| `trevrpc-py/`     | Python client and its [packages](trevrpc-py#installing): `protoc-gen-trevrpc-py/`; the interop client (`interop/`)                                                                                                                                                                         |
| `cli/`            | `trevrpc`, the code generator: compiles protos without protoc and runs every language's generators, the Rust ones and TrevRPC's Go, JavaScript, Kotlin, Python and Swift generators built in                                                                                               |
| `interop/`        | cross-runtime test suite                                                                                                                                                                                                                                                                   |
| `bench/`          | load benchmarks and the grpc-go and connect-go baselines                                                                                                                                                                                                                                   |
| `testdata/`       | wire, QMux, and zstd golden vectors shared by the runtimes                                                                                                                                                                                                                                 |

### run

with [go](https://go.dev/):

```sh
cd trevrpc-go
go run ./examples/greeter_server
go run ./examples/greeter_client TrevRPC
```

with [cargo](https://doc.rust-lang.org/cargo/):

```sh
cd trevrpc-rust
cargo run --features dev-certificate --example greeter_server
cargo run --example greeter_client -- TrevRPC
```

### format

```sh
nix fmt
```

### check

`nix flake check` builds every package as the check `package_<name>`, and runs the repository-wide checks in `flake.nix` and each runtime's checks in its `checks.nix`, which are named after its directory: `lint` in `trevrpc-go/checks.nix` is `trevrpc-go-lint`.

```sh
nix flake check
```

The Go, Rust and rebar3 packages only build; their tests run in `test` checks of their own, such as `trevrpc-go-test`, `trevrpc-rust-test` and `trevrpc-erlang-test`, so that the interop and bench checks, which need only the executables, start without waiting for them. To run one:

```sh
nix build .#checks.x86_64-linux.trevrpc-rust-test
```

with [go](https://go.dev/) and [golangci-lint](https://golangci-lint.run/), in `trevrpc-go/`:

```sh
go test ./...
golangci-lint run ./...
```

with [cargo](https://doc.rust-lang.org/cargo/), in `trevrpc-rust/`:

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

and in `cli/`, whose tests compare it with the dev shell's `protoc`:

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```

with [npm](https://docs.npmjs.com/) and [oxlint](https://oxc.rs/), in `trevrpc-js/`, then in `trevrpc-js/effect/` and `trevrpc-js/protovalidate/`:

```sh
npm ci
npm run check
```

and in `trevrpc-js/protoc-gen-trevrpc-js/`, which has no dependencies (its tests run the generator module, see below; the
tests of `trevrpc-js/` generate codecs with it too):

```sh
npm run check
```

with [gradle](https://gradle.org/) and [ktlint](https://pinterest.github.io/ktlint/), in `trevrpc-kotlin/`:

```sh
./gradlew check
ktlint "**/src/**/*.kt" "**/*.gradle.kts"
```

with [rebar3](https://rebar3.org/) and [erlfmt](https://github.com/WhatsApp/erlfmt), in `trevrpc-erlang/`:

```sh
rebar3 eunit
rebar3 xref
rebar3 dialyzer
elp lint --no-connect --severity warning --path src   # and --path test; the Nix check fails on any diagnostic it prints
erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
```

the same in `trevrpc-erlang/protoc-gen-trevrpc-erlang/`, `trevrpc-erlang/protoc-gen-trevrpc-gleam/` and
`trevrpc-erlang/protoc-gen-trevrpc-elixir/`, whose tests also need `protoc`. The Gleam plugin's fixture,
`test/gleam/test.sh`, generates Gleam code from its protos and runs it, and needs `gleam` too
(`nix shell nixpkgs#gleam`); the `trevrpc-erlang-protoc-gen-gleam` check runs it. The Elixir plugin's fixture,
`test/elixir/test.sh`, generates Elixir code and runs an Elixir server and client through it with `mix test`, and
needs Elixir too (`nix shell nixpkgs#beam29Packages.elixir`); the `trevrpc-erlang-protoc-gen-elixir` check runs it.
`trevrpc-erlang/gleam-test.sh` generates the Gleam binding's test service and runs its tests, a Gleam server and
client on loopback; `nix build .#trevrpc-erlang.gleam` runs it, and `nix fmt` formats Gleam with `gleam format`. The Erlang interop
executable runs on bindings generated from `interop/proto`, kept in `trevrpc-erlang/interop/src/generated`;
after changing the plugin or those protos, regenerate them with `protoc` on the PATH:

```sh
trevrpc-erlang/interop/generate.sh
```

the Erlang runtime's Hex dependencies are declared in `trevrpc-erlang/gleam.toml` and locked in its `manifest.toml`,
which Renovate updates. Renovate then runs `nix run .#sync-erlang-deps`, which copies them into rebar3's files:
`rebar.config`, `rebar.lock`, the interop executable's `rebar.lock`, and `protoc-gen-trevrpc-gleam`'s and
`protoc-gen-trevrpc-elixir`'s `gpb`, which follows `protoc-gen-trevrpc-erlang`'s. Run it after changing those by hand; the `trevrpc-erlang-deps` check fails
when they drift

with [ruff](https://docs.astral.sh/ruff/) and [pyrefly](https://pyrefly.org/), from the repository root, over the interop and bench
harnesses and the other Python scripts. `bench/` and `trevrpc-kotlin/interop-android/` import `interop/`'s harness, so they have
their own `pyrefly.toml`, which pyrefly uses only for the files it is given: a bare `pyrefly check` skips them, and the
`python-lint` check runs both:

```sh
ruff check
ruff format --check
pyrefly check --min-severity warn
pyrefly check --min-severity warn bench trevrpc-kotlin/interop-android
```

with [uv](https://docs.astral.sh/uv/) and [pyrefly](https://pyrefly.org/), in `trevrpc-py/`, where
pyrefly is strict over the runtime, its tests, the interop client and `protoc-gen-trevrpc-py`:

```sh
uv sync
uv run pytest
pyrefly check --min-severity warn --python-interpreter-path .venv/bin/python
```

the Python interop client runs on bindings generated from `interop/proto` with `protoc-gen-py` and
`protoc-gen-trevrpc-py`, kept in `trevrpc-py/interop/gen`; after changing the plugin or those protos, run `uv sync` in
`trevrpc-py/protoc-gen-trevrpc-py/` and regenerate them with `protoc` on the PATH:

```sh
trevrpc-py/interop/generate.sh
```

it also refreshes the plugin's `_options_pb.py`, and leaves the plugins' versions out of the headers so that a
release or a `protoc-gen-py` update doesn't make the bindings stale; the `trevrpc-py-generated` check compares both

the release builds the PyPI distributions from each Python package's Nix source, not from its build output. The
`trevrpc-py-release` check builds them the same way and checks what PyPI gets: `twine check --strict`, the shared
version, `py.typed` in the `trevrpc` wheel, the plugin's entry point, and no tests. Run it after changing a package's
files or metadata:

```sh
nix build .#checks.x86_64-linux.trevrpc-py-release
```

with the cross-runtime [interop](interop) suite:

```sh
nix run .#trevrpc-interop
```

The code generator in `cli/` links libprotoc through the `libprotoc` crate in `cli/libprotoc/`, whose build finds it with pkg-config (both are in the dev shell), and carries the well-known types of that same protobuf, so updating nixpkgs' protobuf updates both.

The Go, JavaScript and Kotlin generators live in `cli/generators/` and are built into the CLI; their plugins run them
as WebAssembly, built from `cli/generators/wasm/` with one module per language, so that the plugins run the same code.
`trevrpc-go/cmd/protoc-gen-trevrpc-go/` embeds `trevrpc-go.wasm`, which is committed, as Go modules fetch the plugin's
source, and runs it with [wazero](https://wazero.io/). `trevrpc-js/protoc-gen-trevrpc-js/` runs `src/trevrpc-js.wasm`
with Node, which the npm package carries and a checkout doesn't: `npm run build` (or `npm test`) writes it there from
`TREVRPC_JS_WASM`, which the dev shell sets. `trevrpc-kotlin/protoc-gen-trevrpc-kotlin/` runs `trevrpc-kotlin.wasm`
with [Chicory](https://chicory.dev/), whose build-time compiler turns it into JVM classes in the plugin's jar: Gradle's
`compileGeneratorModule` reads it from `TREVRPC_KOTLIN_WASM`, which the dev shell sets. After changing a generator,
write the changed output it generates for the protos of `cli/tests/<language>` into `cli/tests/<language>/expected`
and rebuild the committed module:

```sh
(cd cli && TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test go_generator)
nix run .#sync-wasm
```

The `trevrpc-cli-wasm` check fails until the committed module matches its generator, and the `trevrpc-cli-test` check
runs each plugin against its built-in generator on those protos. A committed module is always the x86_64-linux build,
which comes out byte for byte the same on every machine, so on macOS `sync-wasm` needs a Linux builder or the binary
cache. With the dev shell reloaded after a change to the JavaScript or Kotlin generator, `npm run build` or Gradle
embeds the new module.

The CLI also carries ports of the Python and Swift plugins (`trevrpc-py/protoc-gen-trevrpc-py/` and
`trevrpc-swift/Sources/protoc-gen-trevrpc-swift/`), in
`cli/generators/src/<language>/`, which generate the same files byte for byte. A change to a plugin needs the same
change to its port, and its changed output for the protos of `cli/tests/<language>` written into
`cli/tests/<language>/expected`. The `trevrpc-cli-test` check runs each plugin against its port; to do it locally, for
the Python plugin for example:

```sh
plugin=$(nix build --no-link --print-out-paths .#trevrpc-py.protocGen)/bin/protoc-gen-trevrpc-py
(cd cli && TREVRPC_PY_PLUGIN=$plugin cargo test -p trevrpc-cli --test py_generator -- --ignored)
(cd cli && TREVRPC_BLESS=1 cargo test -p trevrpc-cli --test py_generator)
```

The other plugins are `.#trevrpc-js.protocGen`, `.#trevrpc-kotlin` and `.#trevrpc-swift` (on Linux), with
`TREVRPC_JS_PLUGIN`, `TREVRPC_KOTLIN_PLUGIN` and `TREVRPC_SWIFT_PLUGIN`.

It carries a port of the services' half of the Erlang plugin (`trevrpc-erlang/protoc-gen-trevrpc-erlang/`) too, in
`cli/generators/src/erlang/`, whose modules the Gleam and Elixir ports build on, as their plugins build on the
Erlang plugin's. The plugin still writes gpb's message modules, which `--erlang` runs it for with `messages_only`, so
`cli/tests/erlang/expected` holds its output but those modules, and the check runs it through `--erlang`: the port with
the plugin's messages beside it, against the whole plugin. A change to the plugin's options, checks or service modules
needs the same change to the port. The plugin is `.#trevrpc-erlang.protocGen`, with `TREVRPC_ERLANG_PLUGIN`.

The Gleam plugin (`trevrpc-erlang/protoc-gen-trevrpc-gleam/`) is ported the same way, in `cli/generators/src/gleam/`, on
the Erlang port's modules: the port writes the Gleam modules, shims and service modules, and `--gleam` runs the plugin
with `messages_only` for gpb's modules. What the Gleam types need of gpb's representation, the port computes from the
descriptors as gpb does (`cli/generators/src/erlang/gpb.rs`). A change to the plugin's checks, types, shims or service
modules needs the same change to the port. The plugin is `.#trevrpc-erlang.protocGenGleam`, with `TREVRPC_GLEAM_PLUGIN`.

The Elixir plugin's services (`trevrpc-erlang/protoc-gen-trevrpc-elixir/`) are ported the same way, in
`cli/generators/src/elixir/` on the Erlang port's modules: `--elixir` runs the plugin with `messages_only` for gpb's
message modules, `cli/tests/elixir/expected` holds its output but those, and the check runs it through `--elixir`. A
change to the plugin's options, checks or service modules needs the same change to the port. The plugin is
`.#trevrpc-erlang.protocGenElixir`, with `TREVRPC_ELIXIR_PLUGIN`.

### build

```sh
nix build .#trevrpc-go
nix build .#trevrpc-rust
nix build .#trevrpc-js
nix build .#trevrpc-js-effect
nix build .#trevrpc-js-protovalidate
nix build .#trevrpc-kotlin
nix build .#trevrpc-erlang
nix build .#trevrpc-erlang-interop
nix build .#trevrpc-erlang.gleam
nix build .#trevrpc-py
nix build .#trevrpc-py-interop
```

### release

with [bumper](https://trev.zip/llc/bumper):

```sh
bumper
```

releases are automatically created per runtime for [significant](https://www.conventionalcommits.org/en/v1.0.0/#summary) changes
