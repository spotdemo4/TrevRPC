# trevrpc

`trevrpc` generates TrevRPC services and protobuf messages for every TrevRPC language from `.proto` files, without protoc or buf. It compiles the files in-process with [protox](https://github.com/andrewhickman/protox), carries `trevrpc/options.proto`, `buf/validate/validate.proto` and the well-known types so schemas import them without an include path, and runs each language's generators with the files that language's protobuf runtime needs.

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

## Languages

| Flag       | Generators                                                                      | Files generated                                                                                                          |
| ---------- | ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `--go`     | `protoc-gen-go`, `protoc-gen-trevrpc-go`                                        | the given files                                                                                                          |
| `--rust`   | prost (or buffa with `codec=buffa`) and `protoc-gen-trevrpc-rust`, all built in | the services of the given files; the messages of those and of the files whose messages they use                          |
| `--js`     | `protoc-gen-es`, and `protoc-gen-trevrpc-js` with `codecs`                      | the given files and every file they import, but the well-known types                                                     |
| `--kotlin` | protoc's built-in Java generator, `protoc-gen-trevrpc-kotlin`                   | the Java messages of the given files and every file they import, but the well-known types; the client of the given files |
| `--python` | `protoc-gen-py`, `protoc-gen-trevrpc-py`                                        | the messages of the given files and of the files whose messages they use; the client of the given files                  |
| `--swift`  | `protoc-gen-swift`, `protoc-gen-trevrpc-swift`                                  | the messages of the given files and of the files whose messages they use; the client of the given files                  |
| `--erlang` | `protoc-gen-trevrpc-erlang`                                                     | the given files                                                                                                          |
| `--gleam`  | `protoc-gen-trevrpc-gleam`                                                      | the given files and every file they import, the well-known types included                                                |
| `--elixir` | `protoc-gen-trevrpc-elixir`                                                     | the given files                                                                                                          |

The files each language generates are the ones buf's `include_imports` would need in that language's `buf.gen.yaml` (see [Getting Started](https://trev.zip/llc/TrevRPC/wiki/Getting-Started#with-buf)): files imported only for their options, such as `trevrpc/options.proto`, are generated only where the generated code imports them.

### Options

`--<language>-opt KEY[=VALUE]` passes an option to the language's generators; it can be repeated or take a comma-separated list. Most generators refuse options they don't know, so each option goes only to the generators that take it:

| Language | Both generators                             | The TrevRPC generator only                            | The messages generator only |
| -------- | ------------------------------------------- | ----------------------------------------------------- | --------------------------- |
| Go       | `paths`, `module`, `import_path`, `M<file>` | `runtime_import`, `file_suffix`, `service_prefix`     | the others                  |
| Rust     | `extern_path`                               | the others (`codec` also picks the messages' library) |                             |
| JS       | all (they must match)                       |                                                       |                             |
| Kotlin   |                                             | `runtime_package`, `file_suffix`, `paths`             | the others, such as `lite`  |
| Python   |                                             |                                                       | all                         |
| Swift    | `Visibility`                                |                                                       | the others                  |

Without `paths` or `module`, both Go generators get `paths=source_relative`, protoc-gen-trevrpc-go's default, so the messages and services land beside their protos rather than protoc-gen-go's default, under their import paths. `--js-opt codecs` also runs `protoc-gen-trevrpc-js`. `--plugin-opt NAME:KEY[=VALUE]` passes an option to the generator `NAME` alone, such as `--plugin-opt go:annotate_code`.

### Other generators

`--plugin NAME=DIR` also runs `protoc-gen-NAME` on the given files into `DIR` (repeat it for each generator: its value is one `NAME=DIR`, commas and all), or protoc's built-in generator `NAME` (such as `cpp` or `python`) when there is no such executable. protoc's built-in generators, which Kotlin's messages also come from, need protoc on `PATH`; they read the compiled descriptors, not the `.proto` files.

### Finding generators

The Rust generators are built in. Others are found in this order:

1. `--plugin-path NAME=PATH`, which also replaces a built-in generator, and `--plugin-path protoc=PATH` for protoc;
2. a tool that the `go.mod` of the module the files are generated into pins (the nearest `go.mod` in the output directory or above it, or else in the current directory or above it), which runs with `go tool` in that module, so Go projects pin `protoc-gen-go` and `protoc-gen-trevrpc-go` with `go get -tool` as they pin their other tools;
3. `node_modules/.bin` and `.venv/bin` in the current directory or a directory above it up to the root of its Git repository, where npm and uv install them. Outside a repository only the current directory's are searched: a directory above it, such as `/tmp`, may be anyone's;
4. `PATH`.

A missing generator's error says how to install it. Every generator runs, all at once, before anything is written: if one fails, nothing is. The files are then written to temporary files beside them, which replace them once all are written, so a failure to write one, such as a full disk, leaves them all as they were. A file whose content is unchanged is not rewritten, so build tools that compare modification times don't rebuild.

## As a protoc plugin

Run under the name `protoc-gen-trevrpc-rust` (a symbolic link or a copy), the binary is that plugin, so protoc and buf can run it too.

## Compared with protoc

protox compiles files as protoc does: the tests compare the descriptors of the interop protos with protoc's, extension options and the well-known types included, and the Rust services with those of protoc running the same generator. The Go, JavaScript and Python code of the interop protos was compared by hand with protoc's runs of the same generators. The differences:

- Source locations come in a different order. Generators look comments up by path, so the code is the same.
- Imported files lack their source-retention options, such as `descriptor.proto`'s extension declarations, which protoc strips from `--descriptor_set_out` but keeps in what it gives generators. Code generators ignore them, but code that embeds descriptors, such as the Rust services' validator, embeds them without.
- An option set twice, such as two `(buf.validate.message).cel` rules, is encoded once with both values, as protoc encodes `proto_file`. protoc's `source_file_descriptors` keep the two, which Python's serialized descriptors show.
- protoc-gen-go's header says `protoc (unknown)`, as it does with buf.
- Editions are not supported.

A generator can insert into a file that one before it generated in the same directory, at an `@@protoc_insertion_point(NAME)`, as protoc lets it: the languages' generators run first, in the order of the table above, then each `--plugin` in order.

The well-known types are protoc's: protox can't parse current protobuf releases' `descriptor.proto`, so the binary carries the descriptors protoc compiles from them (`proto/wkt.binpb`, which `wkt.nix` builds with the flake's protoc and `nix run .#sync-wkt` updates), comments included.

`--descriptor-set-out FILE` writes the compiled files and every file they import, as protoc's `--descriptor_set_out` with `--include_imports` and `--include_source_info` does.
