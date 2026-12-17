# protoc_gen_trevrpc_erlang

`protoc-gen-trevrpc-erlang`, the protoc plugin of [TrevRPC](https://trev.zip/llc/TrevRPC)'s Erlang runtime, [`trevrpc`](https://hex.pm/packages/trevrpc): for each proto file, gpb message modules, and for each service, a behaviour to implement, its routes and a client. It is an escript that carries gpb.

Install it with Mix, on Erlang/OTP 29 or later, which puts it in `~/.mix/escripts`:

```sh
mix escript.install hex protoc_gen_trevrpc_erlang
```

[`trevrpc generate --erlang`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) finds it there, and installs it so when it isn't found. protoc runs it with `--plugin`:

```sh
protoc --plugin=protoc-gen-trevrpc-erlang=$HOME/.mix/escripts/protoc-gen-trevrpc-erlang \
    -I proto -I path/to/TrevRPC/proto --trevrpc-erlang_out=src/generated example/greeter/v1/greeter.proto
```

The plugin and the runtime share one version: generate with the version of `trevrpc` you depend on, which `mix escript.install hex protoc_gen_trevrpc_erlang <version>` installs, and which `protoc-gen-trevrpc-erlang --version` prints, as `protoc-gen-trevrpc-erlang <version>`. Mix builds the escript without a lock, with the newest gpb its requirement allows. The generated code is described in the [Erlang guide](https://trev.zip/llc/TrevRPC/wiki/Erlang-Guide#generated-code). The escript carries gpb, which is LGPL-2.1-or-later.
