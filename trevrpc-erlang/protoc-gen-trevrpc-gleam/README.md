# protoc_gen_trevrpc_gleam

`protoc-gen-trevrpc-gleam`, the protoc plugin of [TrevRPC](https://trev.zip/llc/TrevRPC)'s Gleam binding, part of [`trevrpc`](https://hex.pm/packages/trevrpc): for each proto file, Gleam types for its messages, which gpb encodes and decodes, and a module per service. It builds on [`protoc_gen_trevrpc_erlang`](https://hex.pm/packages/protoc_gen_trevrpc_erlang).

Add it to a Gleam project as a dev dependency; it runs on Erlang/OTP 29 or later:

```sh
gleam add --dev protoc_gen_trevrpc_gleam
```

[`trevrpc generate --gleam`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) then runs it as a module of the Gleam project the files are generated into, with `gleam run -m protoc_gen_trevrpc_gleam/run`, and adds it when it isn't there. protoc needs an executable: a script in the project, passed with `--plugin=protoc-gen-trevrpc-gleam=path/to/script`, that has the plugin write its response to a file and prints it, since `gleam run` prints what rebar3 says while it builds the plugin's dependencies to standard output:

```sh
#!/bin/sh
set -e
response=$(mktemp)
trap 'rm -f "$response"' EXIT
cd "$(dirname "$0")"
gleam run --target erlang --no-print-progress -m protoc_gen_trevrpc_gleam/run -- "$response" >&2
cat "$response"
```

The plugin and the runtime share one version: generate with the version of `trevrpc` you depend on. `gleam run -m protoc_gen_trevrpc_gleam/run -- --version` prints it, as `protoc-gen-trevrpc-gleam <version>`, after what rebar3 prints while it builds; the `--` keeps `gleam run` from taking `--version` for its own. The generated code is described in the [Erlang guide](https://trev.zip/llc/TrevRPC/wiki/Erlang-Guide#generated-gleam-code).
