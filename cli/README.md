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
#:schema https://trev.zip/llc/TrevRPC/raw/branch/main/cli/trevrpc.schema.json
version = "1.14.1" # optional: the TrevRPC release, see Versions
inputs = ["proto"]
includes = ["vendor"]
descriptor_set_out = "gen/schema.binpb" # optional
protoc = "bin/protoc" # optional: --protoc, for protoc's built-in generators

[go] # --go DIR and --go-opt
out = "gen/go"
module = "example.com/app/gen" # a key of the language, see Options
service_prefix = "Api"
opt = ["annotate_code"] # the language's other options

[go.import_paths] # a key that takes a table: M<file>=<import path>
"vendor/foo.proto" = "example.com/foo"

[go.trevrpc-go] # --plugin-opt and --plugin-path for one of the language's generators
path = "bin/protoc-gen-trevrpc-go"

[rust]
out = "src/gen"
codec = "buffa"

[[plugin]] # --plugin NAME=DIR, with --plugin-opt, --plugin-path and --plugin-scope
name = "connect-go"
out = "gen/go"
opt = ["simple"]
path = "bin/protoc-gen-connect-go" # optional
scope = "own" # optional: the files it generates, see Other generators
```

There are two kinds of tables that generate code:

- **A language**, such as `[go]`, runs that language's generators: `[go]` runs protoc-gen-go and protoc-gen-trevrpc-go (see [Languages](#languages)). `trevrpc` knows them: it gives each the options it takes, picks the files each generates, installs those it doesn't find, and pins TrevRPC's to `version`. The options that `trevrpc` reads or sends to particular generators, and those of TrevRPC's generators, have keys of their own, which [Options](#options) lists and checks the values of; `opt` holds the others, and none of those. A table under it, named after one of its generators, such as `[go.trevrpc-go]` or `[go.go]` for protoc-gen-go, gives that generator alone options, after the language's, and a `path` to its executable.
- **A plugin**, `[[plugin]]`, runs any other generator, such as protoc-gen-connect-go or protoc's built-in `cpp`, on the inputs into its `out`, with exactly its `opt`, and with its `scope`, the imported files too. `trevrpc` knows nothing else of it, and finds it by its `path` or as it finds the others.

`trevrpc generate` reads the nearest `trevrpc.toml` in the current directory or a directory above it up to the root of its Git repository; `--config FILE` names another, and `--no-config` ignores it. The command line adds to the file: its options come after the file's, and its inputs, output directories and generator paths replace the file's. A `--plugin` naming a `[[plugin]]` of the file sends that plugin, with its options, to the command line's directory instead. Unknown keys are errors.

[`trevrpc.schema.json`](trevrpc.schema.json) is the file's JSON Schema, which editors check it against and complete it from. Editors that read a `#:schema` comment at the top of the file, such as those with Taplo (Even Better TOML) or Tombi, find it from the line `trevrpc init` writes there, which names the schema on the main branch; `trevrpc schema` prints the schema of the `trevrpc` you run, for other editors, or offline.

### trevrpc init

`trevrpc init` writes a `trevrpc.toml` for the current directory (or `DIR`), from what it holds, with a comment on each setting that says where it comes from, and a `#:schema` line at the top that points editors at its [schema](#trevrpctoml). It doesn't replace a `trevrpc.toml` that is there without `--force`, and `--print` prints the file rather than writing it. In a Git repository, it reads the files Git lists, whatever their directories are called: those Git tracks, and the untracked ones that `.gitignore` doesn't ignore, so a repository that doesn't ignore `node_modules` or `build` has the protos under them read. Outside a repository, or when Git can't list the files, which it warns of, it walks the directory, passing over hidden directories and the languages' build and dependency directories by name (`node_modules`, `target`, `_build`, `build`, `dist`, `deps` and the like).

```sh
trevrpc init
trevrpc init --print services/api
```

- **Inputs.** The modules of `buf.yaml` (v1beta1, v1 or v2) or the directories of `buf.work.yaml`. Without buf, the directories of the `.proto` files from which their paths spell their packages, as buf lays them out (`proto` for `proto/acme/weather/v1/weather.proto` of package `acme.weather.v1`), or else their own directories; a directory inside another is merged into it. Those under `vendor`, `third_party` or `external` are `includes`, and copies of the files `trevrpc` carries alone are left out.
- **Deps.** The `deps` of `buf.yaml`, but `buf.build/trevrpc/trevrpc` and `buf.build/bufbuild/protovalidate`, whose files `trevrpc` carries.
- **Languages.** Those whose TrevRPC generators `buf.gen.yaml` runs, whose TrevRPC generators wrote code that is there (by the header each writes), or whose projects depend on the language's TrevRPC runtime, by their manifests: `go.mod`, `Cargo.toml`, `package.json`, `pyproject.toml`, `build.gradle(.kts)`, `Package.swift`, `rebar.config`, `gleam.toml` and `mix.exs`. When there are none of those, every language with a project, or with code its messages' generator wrote, is generated.
- **Output directories and options.** A language's plugins in the `buf.gen*.yaml` files beside `buf.yaml`, or in the directory, give its `out` and options. An option goes in the language's key that gives it, or else its `opt`, when the language gives it to the same generators buf did, and in the table of its generator, `[<language>.<generator>]`, otherwise, as a local plugin's executable does; a plugin of no language gets its executable in its `[[plugin]]`; options that `protoc-gen-prost` takes and the built-in prost doesn't are left out, with a comment. Plugins of no language become `[[plugin]]` tables, whose `scope` is `imports` with `include_imports`, and `all` with `include_wkt` too, and a remote plugin runs as its local executable, such as `protoc-gen-go-grpc` for `buf.build/grpc/go`. Managed mode's `go_package_prefix`, `java_package_prefix` and `java_multiple_files` become the Go and Kotlin options of the same names (see [File options](#file-options)), with managed mode's Java defaults, `com` and `true`, unless it changes them, when every input proto they reach gets the same value, whatever paths without inputs, such as vendored protos, get. When the inputs get different values, a `go_package_prefix` becomes an entry of `import_paths` for each proto without a `go_package` instead, with the import path and package name buf would give it, and a Java option is left out, with a comment. Its other file options have no counterpart, and the protos keep the options they declare, which managed mode would have replaced. Without buf, a language generates into the directory its generators already wrote code into, the one with the most files generated from the inputs, or else where its project keeps sources: `gen` beside `go.mod` or `pyproject.toml`, `src/gen` beside `Cargo.toml` or `package.json` (with `target=ts` beside a `tsconfig.json`), `src/main/java` beside a Gradle build, `Sources/<target>/gen` in a Swift package, `src/generated` and `lib/generated` in Erlang and Elixir projects, and `src` in a Gleam project. A language generates into one directory: the comments name the other projects of the language. Rust gets `codec = "buffa"` when an input is an editions file.
- **Version.** The release the runtimes are locked at, when they agree; with none locked yet, the version of the built-in Rust generator; and none when they disagree, with a comment listing them.

## Watching

`trevrpc watch` takes the same options as `trevrpc generate`, generates once, then generates again each time the protos change, until stopped with Ctrl-C:

```sh
trevrpc watch --go gen --go-opt module=example.com/app/gen proto
trevrpc watch # with a trevrpc.toml
```

It watches with the operating system's file events (inotify on Linux, FSEvents on macOS): the input directories and `-I` directories with everything in them, the directories of the input files and of every file they import, and the run's `trevrpc.toml` and `trevrpc.lock`, whose changes load the settings again. A `trevrpc.toml` created after it starts isn't picked up. The files of [deps](#dependencies) aren't watched, as `trevrpc.lock` pins them. Changes that come together, such as an editor's save or a checkout, start one run once they pause for 100 ms, and the generators' own files, other than `.proto` files, start none. A run that fails, such as on a proto that doesn't compile, prints its errors and writes nothing, as `trevrpc generate` does, and the next change runs again. Each run prints how long it took and how many files it changed.

## Versions

TrevRPC's runtimes and its generators (`protoc-gen-trevrpc-<language>`) release together, at one version, and the code a generator writes is for the runtime of the same version. `version` in `trevrpc.toml`, or `--trevrpc-version`, pins that version:

- TrevRPC's generators are installed at it (see [Installing generators](#installing-generators)), and the Kotlin JAR and Swift build of that version are the ones that run from the cache;
- a TrevRPC generator found at another version, or at one that can't be told, is installed at the pinned one, as a missing one is: on a terminal after asking, with `--install` without asking, and otherwise not, with a warning;
- the Rust services' generator is built into `trevrpc`, at the version of the trevrpc-rust it is built with. A pin of another version builds that version of the `protoc-gen-trevrpc-rust` crate with `cargo install --locked` into the cache (`cargo/protoc-gen-trevrpc-rust/<version>`), where it runs from, as other installs do; the messages, from prost or buffa, are still built in.

The other generators, such as `protoc-gen-go` and `protoc-gen-es`, release with their own protobuf runtimes, at versions of their own, and aren't pinned.

`trevrpc validate` checks that TrevRPC's generators and runtimes are at one version. For each language that `trevrpc generate` would generate, with the same `trevrpc.toml` and options, it lists the version of TrevRPC's generator that would run and the version of the TrevRPC runtime that the project the code goes into depends on, and fails when any is at another version than the pinned one, or without a pin, than most of them:

```console
$ trevrpc validate
TrevRPC 1.14.1, as pinned
  go    protoc-gen-trevrpc-go            1.14.1    ok  go tool in /app
  go    trev.zip/llc/trevrpc/trevrpc-go  1.14.0    expected 1.14.1  /app/go.mod
  rust  protoc-gen-trevrpc-rust          1.14.1    ok  built in
  rust  trevrpc                          1.14.1    ok  /app/Cargo.lock
trevrpc: 1 generator or runtime is out of sync
```

A generator's version is the one its `--version` prints, or for a release from before it took `--version`, the one its package's metadata gives: the version `go.mod` requires of a Go tool's module, the `package.json` of an npm package, the `.dist-info` of a Python package in its virtual environment, the Gleam project's `manifest.toml`, or the cache's directory of a JAR or a build. Mix's escripts from before `--version` have none, and are listed as unknown.

A runtime's version comes from the lockfile, or else the manifest, of the project the code is generated into, the nearest in the output directory or above it, or else in the current directory or above it, up to the root of its Git repository:

| Language              | Runtime                           | Read from                                                                    |
| --------------------- | --------------------------------- | ---------------------------------------------------------------------------- |
| Go                    | `trev.zip/llc/trevrpc/trevrpc-go` | `go.mod`                                                                     |
| Rust                  | `trevrpc`                         | `Cargo.lock`                                                                 |
| JavaScript            | `@trevrpc/trevrpc-js`             | `node_modules`, or else `package-lock.json`                                  |
| Kotlin                | `zip.trev.trevrpc:core`           | `gradle.lockfile`, or else `gradle/libs.versions.toml`, `build.gradle(.kts)` |
| Python                | `trevrpc`                         | `uv.lock`, or else `.venv`                                                   |
| Swift                 | `trevrpc-swift`                   | `Package.resolved`                                                           |
| Erlang, Gleam, Elixir | `trevrpc`                         | Gleam's `manifest.toml`, or else `mix.lock`, `rebar.lock`                    |

It also fails when a runtime is at a version no release is at, such as a prerelease (`1.15.0-rc.1`) or a Go pseudo-version, which it shows as written, and, with a pin, when a generator's version can't be told. Generators that aren't installed, and runtimes that aren't found, are listed, but don't fail it. `trevrpc generate` makes the same check before it runs the generators, and warns of each one out of sync.

A pin of a release from before `--version` reinstalls Mix's escripts on each run with `--install`, as their version can't be told: pin a later release.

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

Each release of the CLI, tagged `cli/v<version>`, has static Linux executables for x86_64 and aarch64 on the [releases page](https://trev.zip/llc/TrevRPC/releases), as `trevrpc-cli_<version>_linux_amd64.tar.xz` and `trevrpc-cli_<version>_linux_arm64.tar.xz`. They link libprotoc statically, so they need neither it nor protoc installed, and `--rust`, whose generators are built in, needs nothing else; the other languages' generators are found or installed as [Finding generators](#finding-generators) says:

```sh
version=0.1.0 # the latest cli/v* release
curl -fsSL "https://trev.zip/llc/TrevRPC/releases/download/cli%2Fv$version/trevrpc-cli_${version}_linux_amd64.tar.xz" | tar -xJ
"./trevrpc-cli_${version}_linux_amd64/bin/trevrpc" --version
```

There are no macOS or Windows executables yet. The `trevrpc-cli` crate isn't on crates.io either: it builds against the system's libprotoc. Build it from a checkout, or with Nix:

```sh
nix build git+https://trev.zip/llc/TrevRPC.git#trevrpc-cli                            # result/bin/trevrpc
nix build git+https://trev.zip/llc/TrevRPC.git#trevrpc-cli.x86_64-unknown-linux-musl  # a static executable
cargo install --path cli
```

Building it needs protobuf 36 or later, found with pkg-config (`protobuf.pc`), with its headers, libprotoc and a C++20 compiler; static targets link them statically. The Nix builds and the repository's dev shell have them.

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

`--<language>-opt KEY[=VALUE]` passes an option to the language's generators; it can be repeated or take a comma-separated list. Most generators refuse options they don't know, so each option goes only to the generators that take it. In `trevrpc.toml`, each of the options below is a key of the language's table, which takes the value shown and gives the option, and `opt` holds the others, which go to the generator that takes the rest:

| Language | Key                          | Value                                               | Option                           | Goes to                                       |
| -------- | ---------------------------- | --------------------------------------------------- | -------------------------------- | --------------------------------------------- |
| Go       | `module`                     | string                                              | `module`                         | both generators                               |
| Go       | `paths`                      | `"source_relative"` or `"import"`                   | `paths`                          | both generators                               |
| Go       | `import_paths`               | table of proto file to Go import path               | `M<file>`                        | both generators                               |
| Go       | `go_package_prefix`          | string                                              |                                  | `trevrpc` (see [File options](#file-options)) |
| Go       | `runtime_import`             | string                                              | `runtime_import`                 | protoc-gen-trevrpc-go                         |
| Go       | `file_suffix`                | string                                              | `file_suffix`                    | protoc-gen-trevrpc-go                         |
| Go       | `service_prefix`             | string                                              | `service_prefix`                 | protoc-gen-trevrpc-go                         |
| Go       | `opt`                        |                                                     | the others                       | protoc-gen-go                                 |
| Rust     | `codec`                      | `"prost"` or `"buffa"`                              | `codec`                          | the services, and picks the messages' library |
| Rust     | `extern_paths`               | table of protobuf package to Rust path              | `extern_path=<pkg>=<path>`       | both generators                               |
| Rust     | `runtime_path`               | string                                              | `runtime_path`                   | the services                                  |
| Rust     | `file_suffix`                | string                                              | `file_suffix`                    | the services                                  |
| Rust     | `package_root`               | string                                              | `package_root`                   | the services                                  |
| Rust     | `validate`                   | boolean                                             | `validate`                       | the services                                  |
| Rust     | `views`                      | boolean                                             | `views`                          | the services                                  |
| Rust     | `opt`                        |                                                     | the others                       | the services                                  |
| JS       | `codecs`                     | boolean                                             |                                  | `trevrpc`: also runs protoc-gen-trevrpc-js    |
| JS       | `json_types`                 | boolean                                             | `json_types`                     | protoc-gen-es                                 |
| JS       | `valid_types`                | string                                              | `valid_types`                    | protoc-gen-es                                 |
| JS       | `erasable_syntax`            | boolean                                             | `erasable_syntax`                | protoc-gen-es                                 |
| JS       | `opt`                        |                                                     | the others, such as `target`     | both generators, which must agree             |
| Kotlin   | `java_package_prefix`        | string                                              |                                  | `trevrpc` (see [File options](#file-options)) |
| Kotlin   | `java_multiple_files`        | boolean                                             |                                  | `trevrpc` (see [File options](#file-options)) |
| Kotlin   | `runtime_package`            | string                                              | `runtime_package`                | protoc-gen-trevrpc-kotlin                     |
| Kotlin   | `file_suffix`                | string                                              | `file_suffix`                    | protoc-gen-trevrpc-kotlin                     |
| Kotlin   | `paths`                      | `"source_relative"` or `"import"`                   | `paths`                          | protoc-gen-trevrpc-kotlin                     |
| Kotlin   | `opt`                        |                                                     | the others, such as `lite`       | protoc's Java generator                       |
| Python   | `no_fmt_off`                 | boolean                                             | `no_fmt_off`                     | both generators                               |
| Python   | `escape_module_with_hash`    | boolean                                             | `escape_module_with_hash`        | both generators                               |
| Python   | `map_imports`                | strings, `<glob>:<module>`, the first match wins    | `map_imports`                    | both generators                               |
| Python   | `opt`                        |                                                     | the others, such as `init_files` | protoc-gen-py                                 |
| Swift    | `visibility`                 | `"Internal"`, `"Public"` or `"Package"`             | `Visibility`                     | both generators                               |
| Swift    | `proto_path_module_mappings` | path                                                | `ProtoPathModuleMappings`        | both generators                               |
| Swift    | `file_naming`                | `"FullPath"`, `"PathToUnderscores"` or `"DropPath"` | `FileNaming`                     | both generators                               |
| Swift    | `empty_files`                | boolean                                             | `EmptyFiles`                     | protoc-gen-trevrpc-swift                      |
| Swift    | `opt`                        |                                                     | the others                       | protoc-gen-swift                              |
| Erlang   | `msg_format`                 | `"maps"` or `"records"`                             | `msg_format`                     | protoc-gen-trevrpc-erlang                     |
| Erlang   | `module_prefix`              | string                                              | `module_prefix`                  | protoc-gen-trevrpc-erlang                     |
| Erlang   | `pb_suffix`                  | string                                              | `pb_suffix`                      | protoc-gen-trevrpc-erlang                     |
| Erlang   | `service_suffix`             | string                                              | `service_suffix`                 | protoc-gen-trevrpc-erlang                     |
| Elixir   | `module_prefix`              | string                                              | `module_prefix`                  | protoc-gen-trevrpc-elixir                     |
| Elixir   | `pb_prefix`                  | string                                              | `pb_prefix`                      | protoc-gen-trevrpc-elixir                     |
| Elixir   | `pb_suffix`                  | string                                              | `pb_suffix`                      | protoc-gen-trevrpc-elixir                     |

An option of `opt` that a key gives, such as `opt = ["paths=import"]`, is an error, as is a value of the wrong type, one that isn't among those listed, or one with a comma, which separates options. A path is relative to `trevrpc.toml`. A table key, such as `import_paths`, is written as its own table, `[go.import_paths]`, or inline. Without `paths` or `module`, both Go generators get `paths=source_relative`, protoc-gen-trevrpc-go's default, so the messages and services land beside their protos rather than protoc-gen-go's default, under their import paths. Both Python generators build on protobuf-py's plugin framework, whose options they share: `escape_module_with_hash` and `map_imports` name the messages' modules, which the client imports. `codecs` also runs `protoc-gen-trevrpc-js`, the message codecs. Both Swift generators take `ProtoPathModuleMappings`, which names the modules of the messages the client imports, and `FileNaming`, so that each client lands beside its messages; `empty_files` gives a proto without services a client file too, with no code, for build systems that name their outputs before they run. `--plugin-opt NAME:KEY[=VALUE]` passes an option to the generator `NAME` alone, such as `--plugin-opt go:annotate_code`, which `[go.go] opt = ["annotate_code"]` is in `trevrpc.toml`.

### File options

Some options of Go and Kotlin are `trevrpc`'s own: rather than passing them to the generators, it gives the protos that don't declare a file option that option, in the requests of every generator of the language, as buf's managed mode does. Unlike managed mode, an option a proto declares always wins, so a dep that declares its packages keeps them, and the well-known types are left alone. Deps get them too, which matters most for Kotlin, whose Java messages are generated for every import. `--descriptor-set-out` writes the protos as they are.

| Language | Option                           | A proto without the file option gets                                                                                                                                                                             |
| -------- | -------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Go       | `go_package_prefix = "PREFIX"`   | `go_package = "PREFIX/<its directory>;<name>"`, where the name is the proto package's last part, or its last two joined when the last is a version (`weatherv1` for `acme.weather.v1`), as managed mode names it |
| Kotlin   | `java_package_prefix = "PREFIX"` | `java_package = "PREFIX.<its package>"`, or `PREFIX` without a package                                                                                                                                           |
| Kotlin   | `java_multiple_files = true`     | `java_multiple_files`, but in edition 2024, which has no such option                                                                                                                                             |

```toml
[go]
out = "gen/go"
go_package_prefix = "example.com/app/gen/go"
```

On the command line they are options of the language, such as `--go-opt go_package_prefix=example.com/app/gen/go`. `import_paths` (`M<file>`) still win over a `go_package`, whichever gave it.

### Other generators

`--plugin NAME=DIR` also runs `protoc-gen-NAME` on the given files into `DIR` (repeat it for each generator: its value is one `NAME=DIR`, commas and all), or protoc's built-in generator `NAME` (such as `cpp` or `python`) when there is no such executable.

A plugin gets every file the given files import, as every generator does, but generates only the given files, unless `--plugin-scope NAME=SCOPE` (`scope` in its `[[plugin]]`) says otherwise, as buf's `include_imports` does. Code that includes or imports the code of the files its protos import, such as protoc's `cpp` and `python`, needs those files generated too, unless they ship elsewhere:

| `scope`   | The files it generates                                                                                                         |
| --------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `own`     | the given files (the default)                                                                                                  |
| `used`    | those, and the imported files whose messages and enums they use, directly or through other files, but not the well-known types |
| `imports` | those, and every file they import, but not the well-known types, as `include_imports` does                                     |
| `all`     | those, and every file they import, the well-known types included, as `include_imports` with `include_wkt` does                 |

Files imported with `import option`, only for their options, are generated by none: generated code doesn't import them. The languages pick their generators' scopes themselves (see [Languages](#languages)). protoc's built-in generators, which Kotlin's messages also come from, need protoc on `PATH`, or `--protoc PATH`; they read the compiled descriptors, not the `.proto` files.

### Finding generators

The Rust generators are built in. Others are found in this order:

1. `--plugin-path NAME=PATH`, or `path` in its `[<language>.<generator>]` or `[[plugin]]` table, which also replaces a built-in generator, and `--protoc PATH` (`protoc` in `trevrpc.toml`) for protoc;
2. for `protoc-gen-trevrpc-gleam`, the `protoc_gen_trevrpc_gleam` dependency (or dev dependency) of the Gleam project the files are generated into (the nearest `gleam.toml` in the output directory or above it, or else in the current directory or above it), which runs as `gleam run -m protoc_gen_trevrpc_gleam/run` in that project and writes its response to a file, as `gleam run` prints what rebar3 says while it builds the generator's dependencies;
3. a tool that the `go.mod` of the module the files are generated into pins (the nearest `go.mod` in the output directory or above it, or else in the current directory or above it), which runs with `go tool` in that module, so Go projects pin `protoc-gen-go` and `protoc-gen-trevrpc-go` with `go get -tool` as they pin their other tools;
4. `node_modules/.bin` and `.venv/bin` in the current directory or a directory above it up to the root of its Git repository, where npm and uv install them. Outside a repository only the current directory's are searched: a directory above it, such as `/tmp`, may be anyone's;
5. `PATH`;
6. the escripts `mix escript.install` installed, in `escripts` of Mix's home: `MIX_HOME`, or with `MIX_XDG` set, `mix` in `XDG_DATA_HOME` (or `~/.local/share`), or else `~/.mix`;
7. for `protoc-gen-trevrpc-kotlin`, the JAR of the pinned version (see [Versions](#versions)), or else the newest, of `zip.trev.trevrpc:protoc-gen-trevrpc-kotlin` in the cache (`TREVRPC_CACHE_DIR`, or `trevrpc` in the platform's cache directory), which runs with `java -jar`, with `JAVA_HOME`'s java or else the one on `PATH`. A JAR whose checksum no longer matches the one written beside it is passed over;
8. for `protoc-gen-trevrpc-swift`, the build of the pinned version, or else the newest, in the cache, in `swift/protoc-gen-trevrpc-swift/<version>`;
9. for `protoc-gen-trevrpc-rust` at a pinned version other than the built-in one's, its build in the cache, in `cargo/protoc-gen-trevrpc-rust/<version>`.

Every generator runs, all at once, before anything is written: if one fails, nothing is. The files are then written to temporary files beside them, which replace them once all are written, so a failure to write one, such as a full disk, leaves them all as they were. A file whose content is unchanged is not rewritten, so build tools that compare modification times don't rebuild.

### Installing generators

A generator that isn't found can be installed for the run:

- a Go generator with `go get -tool` into the module the files are generated into (or else that of the current directory), at the version that module already requires of the generator's module, such as the runtime it generates for, or else the latest, so that the next run finds it with `go tool`; outside a module, with `go install`;
- a JavaScript generator as a dev dependency of the nearest `package.json` in the current directory or above it, up to the root of its Git repository, with the package manager its lockfile names (npm, pnpm, yarn or bun), into `node_modules/.bin`; outside a project, with `npm install --global`;
- a Python generator with `uv add --dev` into the uv project of the current directory (the nearest `uv.lock`, found as `package.json` is), into `.venv/bin`; outside one, with `uv tool install`, or `pipx install` without uv;
- the Erlang and Elixir generators with `mix escript.install hex protoc_gen_trevrpc_erlang` (or `_elixir`), which builds the escript from its Hex package and puts it in Mix's escripts, so it needs Elixir on Erlang/OTP 29 or later. Mix resolves gpb within the generator's requirement without a lock, so it may build a newer gpb release than the repository's builds lock;
- the Gleam generator with `gleam add --dev protoc_gen_trevrpc_gleam` into the Gleam project the files are generated into, or else that of the current directory; outside one, it isn't installed;
- the Kotlin generator by downloading the newest release of its JAR from Maven Central into the cache, checked against the SHA-1 checksum Maven Central publishes beside it, if java is found to run it. The checksum comes from the same server as the JAR, so it guards against a corrupted download, not a changed one: HTTPS is what vouches for the server. `TREVRPC_MAVEN_URL` replaces `https://repo1.maven.org/maven2`, for a mirror, and trevrpc warns when it isn't `https://`;
- the Swift generator, which no package manager installs, by building it from source into the cache, if git and swift are found: trevrpc clones the newest release tag of trevrpc-swift's mirror, `https://github.com/trev-zip/trevrpc-swift`, and builds its `protoc-gen-trevrpc-swift` product with `swift build -c release`, which fetches its dependencies with SwiftPM. On a Mac that needs macOS 27, as trevrpc-swift does. `TREVRPC_SWIFT_GIT_URL` replaces the mirror's URL. A build runs in a `.trevrpc-*` directory beside the versions, and one that an interrupted build left there is removed by the next build once it is a day old. A Swift package or Xcode project needs neither: trevrpc-swift's `TrevRPCGenerator` build plugin generates its client as it builds.

With a version pinned (see [Versions](#versions)), TrevRPC's generators are installed at it: `go get -tool <package>@v<version>`, `npm install --save-dev <package>@<version>` (or the project's package manager's), `uv add --dev <package>==<version>`, `mix escript.install hex <package> <version>`, `gleam add --dev <package>@<version>`, the JAR of that release, and the Swift build of its tag, `v<version>` or `<version>`. Without a pin, only the Go generators are installed at the version the project already uses: the others are installed at their latest release, which may be newer than the runtime the project depends on, such as an older `@trevrpc/trevrpc-js`, `trevrpc` (Python) or `trevrpc` (Hex), which `trevrpc validate` shows. A Kotlin JAR, or a Swift or Cargo build, stays in the cache until it is removed from it, and the one of the pinned version, or else the newest, runs.

On a terminal, `trevrpc generate` asks before it installs each one, naming the command and the directory it runs in; `--install` installs them without asking, for scripts and CI. Without a terminal or `--install`, nothing is installed, and the error says how to install the generator.

## As a protoc plugin

Run under the name `protoc-gen-trevrpc-rust` (a symbolic link or a copy), the binary is that plugin, so protoc and buf can run it too. As the other TrevRPC generators do, it prints its version with `--version`: that of the trevrpc-rust it is built with.

## Compared with protoc

libprotoc compiles the files as protoc does, through the [`libprotoc` crate](libprotoc) beside the binary, also on [crates.io](https://crates.io/crates/libprotoc), which sets up the compiler and makes the checks after parsing as protoc's command line does. The binary sends generators the requests protoc sends, and writes `--descriptor-set-out` as protoc writes `--descriptor_set_out`. The tests compare both byte for byte with protoc's, for the interop protos and an editions schema, and the Rust services with those of protoc running the same generator. TrevRPC's own plugins are tested through the binary on the protos of `tests/<language>`, with each set of options `tests/<language>_generator.rs` lists, against the files and errors of `tests/<language>/expected` (see [CONTRIBUTING](../CONTRIBUTING.md#check)). Errors and warnings are printed as protoc prints them, with the path each file was read from.

Editions files go only to the generators that declare their edition, as protoc checks: of the built-in generators, buffa and `protoc-gen-trevrpc-rust` do (up to 2024), and prost doesn't. `protoc-gen-trevrpc-rust` supports the editions as the messages it carries do: with `codec=prost`, the default, it refuses an editions file itself, saying to use `codec=buffa`, which `--rust-opt codec=buffa` passes to it and chooses buffa for the messages. protoc-gen-go's header gives libprotoc's version, as it gives protoc's.

A generator can insert into a file that one before it generated in the same directory, at an `@@protoc_insertion_point(NAME)`, as protoc lets it: the languages' generators run first, in the order of the table above, then each `--plugin` in order.

The well-known types (`google/protobuf/**/*.proto`) are those of the protobuf whose libprotoc the binary links, carried as their sources, so they always match the compiler.

The binary links libprotoc and libprotobuf (BSD-3-Clause) and Abseil (Apache-2.0).

`--descriptor-set-out FILE` writes the compiled files and every file they import, as protoc's `--descriptor_set_out` with `--include_imports` and `--include_source_info` does.
