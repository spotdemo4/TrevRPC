# protoc-gen-trevrpc-rust

The Rust code generator of [TrevRPC](https://trev.zip/llc/TrevRPC), an RPC framework like gRPC built on QUIC instead of HTTP/2: a `protoc` and `buf` plugin that generates, for each service, a trait to implement, a `register_*` function that serves it with [`trevrpc`](https://crates.io/crates/trevrpc), and a typed client. Generate the messages with `prost` (or `buffa`, with `codec=buffa`), and `include!` both into one module.

```sh
cargo install protoc-gen-trevrpc-rust
protoc --trevrpc-rust_out=. greeter.proto
```

[`trevrpc generate --rust`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) has this generator and the message generators built in, so it needs neither installed.

It supports proto2, proto3 and editions files up to edition 2024, with `codec=buffa`; with `codec=prost`, the default, it refuses an editions file, because `prost` cannot read them.

Its options (`--trevrpc-rust_opt=KEY=VALUE`), the generated code, and the runtime are in the [Rust guide](https://trev.zip/llc/TrevRPC/wiki/Rust-Guide) and the [runtime's README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust). The generator and the runtime share one version: generate with the version of `trevrpc` you depend on. `protoc-gen-trevrpc-rust --version` prints it, as `protoc-gen-trevrpc-rust <version>`.

The crate is also a library, whose `run_plugin` reads a `CodeGeneratorRequest` and writes the `CodeGeneratorResponse`, for build scripts and tools that run the generator in-process.
