# protoc_gen_trevrpc_elixir

`protoc-gen-trevrpc-elixir`, the protoc plugin that generates Elixir code over [TrevRPC](https://trev.zip/llc/TrevRPC)'s BEAM runtime, [`trevrpc`](https://hex.pm/packages/trevrpc): for each proto file, gpb message modules, and for each service, an Elixir module over the runtime. It is an escript that carries gpb and [`protoc_gen_trevrpc_erlang`](https://hex.pm/packages/protoc_gen_trevrpc_erlang), which it builds on.

Install it with Mix, on Erlang/OTP 29 or later, which puts it in `~/.mix/escripts`:

```sh
mix escript.install hex protoc_gen_trevrpc_elixir
```

[`trevrpc generate --elixir`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) finds it there, and installs it so when it isn't found. protoc runs it with `--plugin`:

```sh
protoc --plugin=protoc-gen-trevrpc-elixir=$HOME/.mix/escripts/protoc-gen-trevrpc-elixir \
    -I proto -I path/to/TrevRPC/proto --trevrpc-elixir_out=lib/generated example/greeter/v1/greeter.proto
```

The plugin and the runtime share one version: generate with the version of `trevrpc` you depend on, which `mix escript.install hex protoc_gen_trevrpc_elixir <version>` installs, and which `protoc-gen-trevrpc-elixir --version` prints, as `protoc-gen-trevrpc-elixir <version>`. Mix builds the escript without a lock, with the newest gpb its requirement allows. The generated code is described in the [Erlang guide](https://trev.zip/llc/TrevRPC/wiki/Erlang-Guide#elixir). The escript carries gpb, which is LGPL-2.1-or-later.
