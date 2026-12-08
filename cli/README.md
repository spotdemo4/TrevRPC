# trevrpc

`trevrpc` generates TrevRPC services and protobuf messages for every TrevRPC language from `.proto` files, without protoc or buf. It compiles the files in-process with libprotoc, the library protoc is built on, carries `trevrpc/options.proto`, `buf/validate/validate.proto` and the well-known types so schemas import them without an include path, and runs each language's generators with the files that language's protobuf runtime needs.

```sh
trevrpc generate --go gen proto
trevrpc generate --rust src/gen --js web/src/gen --js-opt target=ts proto
trevrpc generate -I vendor --python gen proto/greeter.proto
```

Each input is a `.proto` file or a directory. Every `.proto` file under a directory is generated, and the directory is an import root, as a buf module is. `-I DIR` adds an import root whose files are imported but not generated. Without a directory or `-I`, the current directory is the import root, as it is for protoc.

## trevrpc.toml

A project can keep its settings in a `trevrpc.toml`, so that `trevrpc generate` alone regenerates everything. It holds what the command line does, and relative paths in it are relative to it:

```toml
inputs = ["proto"]
includes = ["vendor"]
descriptor_set_out = "gen/schema.binpb" # optional

[go]
out = "gen/go"
opt = ["module=example.com/app/gen"]

[rust]
out = "src/gen"

[[plugin]] # --plugin NAME=DIR
name = "connect-go"
out = "gen/go"
opt = ["simple"]

[generators.trevrpc-go] # --plugin-opt and --plugin-path for one generator
opt = ["service_prefix=Api"]
path = "bin/protoc-gen-trevrpc-go"
```

`trevrpc generate` reads the nearest `trevrpc.toml` in the current directory or a directory above it up to the root of its Git repository; `--config FILE` names another, and `--no-config` ignores it. The command line adds to the file: its options come after the file's, and its inputs, output directories and generator paths replace the file's. A `--plugin` naming a `[[plugin]]` of the file sends that plugin, with its options, to the command line's directory instead. Unknown keys are errors.

## Dependencies

### buf Schema Registry modules

`deps` in `trevrpc.toml` names modules of the buf Schema Registry whose files the inputs import, as `deps` in `buf.yaml` does: `registry/owner/module`, with a label or commit after a `:`.

```toml
deps = ["buf.build/googleapis/googleapis", "buf.build/bufbuild/protovalidate:v1.1.0"]
```

`trevrpc dep update` resolves them and every module they depend on to one commit per module, and writes `trevrpc.lock` beside `trevrpc.toml`, which pins each module's commit and its b5 digest, as `buf.lock` does, and records the `deps` it was written for: when they change, a reference included, `trevrpc generate` asks for `trevrpc dep update` again. `trevrpc generate` imports the locked modules' files without generating them, after the `includes`, so a schema's own copy of a file wins. It takes them from the cache (`TREVRPC_CACHE_DIR`, or `trevrpc` in the platform's cache directory), and needs the network only for commits the cache lacks.

Every module's files are checked against the locked digest when they are downloaded and whenever they are read from the cache, so a changed module is refused, and a changed cache entry is downloaded again. The lock also records the digests of the commits each module was pushed with, which its digest covers, so the check needs no registry.

`BUF_TOKEN` authenticates the requests, as it does buf's: `token@registry` entries separated by commas, or a token alone, which is `buf.build`'s. A token goes only to the registry it names, as a change to `trevrpc.toml` can name any registry. A module that federation puts on another registry is named, locked and downloaded there.

When moving from buf, copy `deps` from `buf.yaml` and run `trevrpc dep update --buf-lock`: it keeps the commits that `buf.lock` beside `trevrpc.toml` pins (or the one `--buf-lock FILE` names), those of the modules the deps depend on included, rather than resolving them to their latest, and checks `buf.lock`'s b5 digests against the registry's. A reference in `deps` wins over a pin, and every pin must hold: one the resolved modules differ from, or that names a module the deps don't reach, is an error. A module that federation brings in from another registry can't be pinned.

### Git repositories

`deps` also takes git repositories, for schemas that aren't on the buf Schema Registry:

```toml
deps = [
  "buf.build/googleapis/googleapis",
  { git = "https://github.com/open-telemetry/opentelemetry-proto", ref = "v1.5.0" },
  { git = "git@github.com:acme/schemas.git", ref = "main", path = "proto" },
]
```

`ref` is a tag, a branch, or a full commit SHA; a tag wins over a branch of the same name, as it does in git. `path` is the directory of the repository that becomes an import root, the repository's root by default; it can't leave the repository. A relative local path in `git` is relative to `trevrpc.toml`.

`trevrpc dep update` resolves `ref` to a commit, fetches that commit alone, shallowly, and keeps only the `.proto` files under `path`, which it reads from the commit rather than checking it out. `trevrpc.lock` pins the commit and a digest of the kept files, which the cache is checked against on every read, as a module's is. A branch moves only with `trevrpc dep update`: `trevrpc generate` keeps the locked commit, fetching that exact commit when the cache lacks it, and runs offline once it has it. A changed `ref` or `path` makes the lock stale.

The system `git` fetches the repositories, so SSH keys, credential helpers and `insteadOf` rules apply as they do to other git commands; without `git` on `PATH`, git dependencies are an error. URLs and refs follow `--` on git's command line and can't start with `-`, and unless `GIT_ALLOW_PROTOCOL` is set, git may use only the file, git, http, https and ssh transports. A git command that runs longer than ten minutes is stopped, as is an HTTP transfer slower than 1 kB/s for a minute (unless `GIT_HTTP_LOW_SPEED_LIMIT` or `GIT_HTTP_LOW_SPEED_TIME` is set), and a repository's kept files may hold at most 64 MiB each and 512 MiB in all.

A git repository has no manifest, so its own dependencies aren't followed: `deps` names every repository and module the inputs import, those that the repositories' files import included.

## Install

From a checkout, or with Nix:

```sh
nix build git+https://trev.zip/llc/TrevRPC.git#trevrpc-cli                            # result/bin/trevrpc
nix build git+https://trev.zip/llc/TrevRPC.git#trevrpc-cli.x86_64-unknown-linux-musl  # a static executable
cargo install --path cli
```

Building it needs protobuf 36 or later, found with pkg-config (`protobuf.pc`), with its headers, libprotoc and a C++20 compiler; static targets link them statically. The Nix builds and the repository's dev shell have them.

## Languages

| Flag       | Generators                                                                      | Files generated                                                                                                          |
| ---------- | ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `--go`     | `protoc-gen-go`, and `trevrpc-go`, built in                                     | the given files                                                                                                          |
| `--rust`   | prost (or buffa with `codec=buffa`) and `protoc-gen-trevrpc-rust`, all built in | the services of the given files; the messages of those and of the files whose messages they use                          |
| `--js`     | `protoc-gen-es`, and `trevrpc-js`, built in, with `codecs`                      | the given files and every file they import, but the well-known types                                                     |
| `--kotlin` | protoc's built-in Java generator, and `trevrpc-kotlin`, built in                | the Java messages of the given files and every file they import, but the well-known types; the client of the given files |
| `--python` | `protoc-gen-py`, and `trevrpc-py`, built in                                     | the messages of the given files and of the files whose messages they use; the client of the given files                  |
| `--swift`  | `protoc-gen-swift`, and `trevrpc-swift`, built in                               | the messages of the given files and of the files whose messages they use; the client of the given files                  |
| `--erlang` | `trevrpc-erlang`, built in, and `protoc-gen-trevrpc-erlang`'s messages          | the given files                                                                                                          |
| `--gleam`  | `trevrpc-gleam`, built in, and `protoc-gen-trevrpc-gleam`'s gpb modules         | the given files and every file they import, the well-known types included                                                |
| `--elixir` | `trevrpc-elixir`, built in, and `protoc-gen-trevrpc-elixir`'s messages          | the given files                                                                                                          |

The files each language generates are the ones buf's `include_imports` would need in that language's `buf.gen.yaml` (see [Getting Started](https://trev.zip/llc/TrevRPC/wiki/Getting-Started#with-buf)): files imported only for their options, such as `trevrpc/options.proto`, are generated only where the generated code imports them.

### Options

`--<language>-opt KEY[=VALUE]` passes an option to the language's generators; it can be repeated or take a comma-separated list. Most generators refuse options they don't know, so each option goes only to the generators that take it:

| Language | Both generators                                        | The TrevRPC generator only                            | The messages generator only                    |
| -------- | ------------------------------------------------------ | ----------------------------------------------------- | ---------------------------------------------- |
| Go       | `paths`, `module`, `M<file>`                           | `runtime_import`, `file_suffix`, `service_prefix`     | the others                                     |
| Rust     | `extern_path`                                          | the others (`codec` also picks the messages' library) |                                                |
| JS       | the others (they must match)                           |                                                       | `json_types`, `valid_types`, `erasable_syntax` |
| Kotlin   |                                                        | `runtime_package`, `file_suffix`, `paths`             | the others, such as `lite`                     |
| Python   | `no_fmt_off`, `escape_module_with_hash`, `map_imports` |                                                       | the others, such as `init_files`               |
| Swift    | `Visibility`, `ProtoPathModuleMappings`                |                                                       | the others                                     |
| Erlang   | all of them                                            |                                                       |                                                |
| Elixir   | all of them                                            |                                                       |                                                |

Without `paths` or `module`, both Go generators get `paths=source_relative`, trevrpc-go's default, so the messages and services land beside their protos rather than protoc-gen-go's default, under their import paths. Both Python generators build on protobuf-py's plugin framework, whose options they share: `escape_module_with_hash` and `map_imports` name the messages' modules, which the client imports, and `trevrpc-py` takes no others. `--js-opt codecs` also runs `trevrpc-js`, the message codecs, which gets every JavaScript option but protoc-gen-es's own: `json_types`, `valid_types` and `erasable_syntax`. Both Swift generators take `ProtoPathModuleMappings`, which names the modules of the messages the client imports. Erlang's services are built in as `trevrpc-erlang`, and `protoc-gen-trevrpc-erlang` writes gpb's message modules beside them, as the generator `trevrpc-erlang-messages` with the option `messages_only`: both take every Erlang option, such as `msg_format` and the modules' names, and run the same checks, so an error both give is reported once, as the built-in generator's. `--plugin trevrpc-erlang=DIR` runs both halves too, as `--erlang` does; `--plugin-path trevrpc-erlang=PATH` runs the plugin whole instead. Gleam's types, shims and services are built in as `trevrpc-gleam` the same way, beside `protoc-gen-trevrpc-gleam` as `trevrpc-gleam-messages`, which writes gpb's modules and takes no option, and Elixir's services as `trevrpc-elixir`, beside `protoc-gen-trevrpc-elixir`'s messages, the generator `trevrpc-elixir-messages`. `--plugin-opt NAME:KEY[=VALUE]` passes an option to the generator `NAME` alone, such as `--plugin-opt go:annotate_code`, and to the half of a plugin beside it, such as `trevrpc-erlang-messages` beside `trevrpc-erlang`.

### Other generators

`--plugin NAME=DIR` also runs `protoc-gen-NAME` on the given files into `DIR` (repeat it for each generator: its value is one `NAME=DIR`, commas and all), or protoc's built-in generator `NAME` (such as `cpp` or `python`) when there is no such executable. protoc's built-in generators, which Kotlin's messages also come from, need protoc on `PATH`; they read the compiled descriptors, not the `.proto` files.

### Finding generators

The Rust generators and TrevRPC's generators of Elixir, Erlang, Gleam, Go, JavaScript, Kotlin, Python and Swift (`trevrpc-elixir`, `trevrpc-erlang`, `trevrpc-gleam`, `trevrpc-go`, `trevrpc-js`, `trevrpc-kotlin`, `trevrpc-py` and `trevrpc-swift`) are built in. Erlang's messages come from `protoc-gen-trevrpc-erlang`, the generator `trevrpc-erlang-messages`, Gleam's gpb modules from `protoc-gen-trevrpc-gleam`, the generator `trevrpc-gleam-messages`, and Elixir's from `protoc-gen-trevrpc-elixir`, the generator `trevrpc-elixir-messages`. Others are found in this order:

1. `--plugin-path NAME=PATH`, which also replaces a built-in generator, and `--plugin-path protoc=PATH` for protoc. `--plugin-path trevrpc-erlang=PATH` runs the whole `protoc-gen-trevrpc-erlang` in place of the built-in generator, which writes the messages too, so `trevrpc-erlang-messages` doesn't run; `--plugin-path trevrpc-erlang-messages=PATH` names the plugin for the messages alone, and the same goes for `trevrpc-gleam` and `trevrpc-gleam-messages`, and `trevrpc-elixir` and `trevrpc-elixir-messages`;
2. a tool that the `go.mod` of the module the files are generated into pins (the nearest `go.mod` in the output directory or above it, or else in the current directory or above it), which runs with `go tool` in that module, so Go projects pin `protoc-gen-go` with `go get -tool` as they pin their other tools. A pinned `protoc-gen-trevrpc-go` also replaces the built-in `trevrpc-go`, so a project that pins it keeps the version it pins: the plugin runs the same generator, which it carries as WebAssembly;
3. `node_modules/.bin` and `.venv/bin` in the current directory or a directory above it up to the root of its Git repository, where npm and uv install them. Outside a repository only the current directory's are searched: a directory above it, such as `/tmp`, may be anyone's;
4. `PATH`.

A missing generator's error says how to install it. Every generator runs, all at once, before anything is written: if one fails, nothing is. The files are then written to temporary files beside them, which replace them once all are written, so a failure to write one, such as a full disk, leaves them all as they were. A file whose content is unchanged is not rewritten, so build tools that compare modification times don't rebuild.

## As a protoc plugin

Run under the name `protoc-gen-trevrpc-rust`, `protoc-gen-trevrpc-go`, `protoc-gen-trevrpc-js`, `protoc-gen-trevrpc-kotlin`, `protoc-gen-trevrpc-py` or `protoc-gen-trevrpc-swift` (a symbolic link or a copy), the binary is that plugin, so protoc and buf can run it too. It is no `protoc-gen-trevrpc-erlang`, `protoc-gen-trevrpc-gleam` or `protoc-gen-trevrpc-elixir`, which write gpb's modules that the built-in `trevrpc-erlang`, `trevrpc-gleam` and `trevrpc-elixir` leave to them.

## Compared with protoc

libprotoc compiles the files as protoc does, through the [`libprotoc` crate](libprotoc) beside the binary, which sets up the compiler and makes the checks after parsing as protoc's command line does. The binary sends generators the requests protoc sends, and writes `--descriptor-set-out` as protoc writes `--descriptor_set_out`. The tests compare both byte for byte with protoc's, for the interop protos and an editions schema, and the Rust services with those of protoc running the same generator. The built-in `trevrpc-go` was ported from `protoc-gen-trevrpc-go`'s Go implementation, `trevrpc-js` from `protoc-gen-trevrpc-js`'s Node implementation, with the parts of protobuf-es it relied on, and `trevrpc-kotlin` from `protoc-gen-trevrpc-kotlin`'s Kotlin implementation, with the parts of protobuf-java it relied on: `tests/go/expected`, `tests/js/expected` and `tests/kotlin/expected` hold those implementations' output for the protos of `tests/go`, `tests/js` and `tests/kotlin` with each set of options `tests/go_generator.rs`, `tests/js_generator.rs` and `tests/kotlin_generator.rs` list, which the tests compare the generators' with, and the Nix checks compare each plugin, which now runs its generator as WebAssembly (`generators/wasm`), with the built-in generator. The built-in `trevrpc-py` and `trevrpc-swift` were ported the same way from their languages' plugins, which those languages still use, with the parts of protobuf-py and swift-protobuf the plugins rely on: `tests/<language>/expected` holds each plugin's output for the protos of `tests/<language>` with each set of options `tests/<language>_generator.rs` lists, and the Nix checks compare each plugin with its built-in generator (the Python plugin's errors without the traceback before them, which the built-in generator doesn't print). The built-in `trevrpc-erlang` was ported from the services' half of `protoc-gen-trevrpc-erlang`, whose gpb message modules the plugin still writes, with `messages_only`: `tests/erlang/expected` holds the plugin's output but those modules, and the Nix checks compare the plugin whole with `--erlang`, which runs the built-in generator with the plugin's messages beside it. The built-in `trevrpc-gleam` and `trevrpc-elixir` were ported the same way from `protoc-gen-trevrpc-gleam` and `protoc-gen-trevrpc-elixir`, checked in `tests/gleam` and `tests/elixir` through `--gleam` and `--elixir`. Errors and warnings are printed as protoc prints them, with the path each file was read from.

Editions files go only to the generators that declare their edition, as protoc checks: of the built-in generators, buffa and `trevrpc-go` do up to 2024 (as protoc-gen-go does), `trevrpc-js` and `trevrpc-py` up to 2026 (as protobuf-es and protobuf-py do), and `trevrpc-swift` up to 2023, as their plugins do, and prost, `protoc-gen-trevrpc-rust`, `trevrpc-kotlin`, `trevrpc-erlang`, `trevrpc-gleam` and `trevrpc-elixir` don't (nor do the plugins' messages' halves, which aren't run on a file their built-in generators refuse). protoc-gen-go's header gives libprotoc's version, as it gives protoc's.

A generator can insert into a file that one before it generated in the same directory, at an `@@protoc_insertion_point(NAME)`, as protoc lets it: the languages' generators run first, in the order of the table above, then each `--plugin` in order.

The well-known types (`google/protobuf/**/*.proto`) are those of the protobuf whose libprotoc the binary links, carried as their sources, so they always match the compiler.

The binary links libprotoc and libprotobuf (BSD-3-Clause) and Abseil (Apache-2.0).

`--descriptor-set-out FILE` writes the compiled files and every file they import, as protoc's `--descriptor_set_out` with `--include_imports` and `--include_source_info` does.
