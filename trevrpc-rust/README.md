# trevrpc-rust

The Rust runtime for [TrevRPC](https://trev.zip/llc/TrevRPC), an RPC framework like gRPC built on QUIC instead of HTTP/2: servers that serve native QUIC, HTTP/3 and WebTransport from one Quinn endpoint and every TCP fallback on one TCP port, and native QUIC clients that reconnect automatically and fall back to QMux over TLS when UDP is blocked. It is built on [Quinn](https://github.com/quinn-rs/quinn), with its own QMux implementation, `h2`, `tokio-rustls` and `tokio-tungstenite` for the TCP fallbacks. Rust has no HTTP/3 or WebTransport client.

> **Compatibility:** the TrevRPC runtimes and code generators share one version, and runtimes of the same version are
> compatible with each other: `trevrpc-rust` 1.14.1 works with `trevrpc-go` 1.14.1, `trevrpc-js` 1.14.1,
> `trevrpc-kotlin` 1.14.1, `trevrpc-erlang` 1.14.1, `trevrpc-py` 1.14.1, and `trevrpc-swift` 1.14.1. Compatibility
> across different versions isn't guaranteed yet; that's a milestone for 2.0. The QMux packages and the integrations
> have versions of their own.

## Packages

| Package                                                                                                               | Install                                                                        | Purpose                                                                                             |
| --------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------- |
| [`trevrpc`](https://crates.io/crates/trevrpc)                                                                         | `cargo add trevrpc`                                                            | Client and server runtime                                                                           |
| [`protoc-gen-trevrpc-rust`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/crates/protoc-gen-trevrpc-rust) | `cargo install --git https://trev.zip/llc/TrevRPC.git protoc-gen-trevrpc-rust` | `protoc` plugin: service traits, `register_*` functions and typed clients                           |
| [`trevrpc-opentelemetry`](https://crates.io/crates/trevrpc-opentelemetry)                                             | `cargo add trevrpc-opentelemetry`                                              | [OpenTelemetry](https://trev.zip/llc/TrevRPC/wiki/Rust-Guide#observability) metrics and tracing     |
| [`trevrpc-protovalidate`](https://crates.io/crates/trevrpc-protovalidate)                                             | `cargo add trevrpc-protovalidate`                                              | [protovalidate](https://trev.zip/llc/TrevRPC/wiki/Rust-Guide#request-validation) request validation |

The `trevrpc-rust` Nix package provides the plugin: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-rust`.

## Example

Generate the service code with `protoc-gen-trevrpc-rust`, and the messages with `prost`:

```sh
protoc --trevrpc-rust_out=. greeter.proto
```

To carry [`buffa`](https://github.com/anthropics/buffa) messages instead, generate the messages with `buffa`, pass the plugin `codec=buffa` (`--trevrpc-rust_opt=codec=buffa`), and enable the runtime's `buffa` feature. The generated code then uses `trevrpc::codec::Buffa` in place of the default `trevrpc::codec::Prost`. Both encode the same protobuf, so their clients and servers talk to each other and to every other TrevRPC runtime, and one server can host services of both. With `views=true` as well, handlers receive requests, and clients responses, as buffa's zero-copy view handles (`trevrpc::codec::BuffaViewHandle<M>`), which read strings, bytes and nested messages from the received message in place instead of copying them out.

Serve it:

```rust
struct GreeterService;

#[trevrpc::async_trait]
impl greeter::Greeter for GreeterService {
    async fn say_hello(&self, _ctx: trevrpc::server::RequestContext, request: greeter::HelloRequest)
        -> Result<greeter::HelloReply, trevrpc::Status> {
        Ok(greeter::HelloReply { message: format!("hello, {}", request.name) })
    }
}

let mut server = trevrpc::server::Server::new();
greeter::register_greeter(&mut server, GreeterService);

// rustls on the crypto provider trevrpc's features pick, rind by default; see trevrpc::crypto.
let tls = trevrpc::crypto::server_config_builder()
    .with_no_client_auth()
    .with_single_cert(certs, key)?;
let endpoint = trevrpc::udp::QuicEndpoint::server(server.quic_config(tls)?, "[::]:50051".parse()?, [])?;
server.serve(endpoint).await?;
```

And call it:

```rust
let channel = trevrpc::client::Channel::builder("https://localhost:50051")?
    .connect_timeout(std::time::Duration::from_secs(5))
    .connect()
    .await?;
let client = greeter::GreeterClient::new(channel.clone());
let reply = client.say_hello(&greeter::HelloRequest { name: "TrevRPC".into() }).await?;
channel.close();
```

Code can tell native QUIC from a TCP fallback. A client's `channel.transport()` is `Some(TransportKind::Quic)` or, over the fallback, `Some(TransportKind::Qmux)`. On the server, handlers and interceptors read `RequestContext::transport()`, and authorizers `AuthorizationRequest::transport`, which is `Some` of one of `TransportKind::{Quic, Qmux, Http3, Http2, WebTransport, WebSocket}` for every call that arrives over a connection:

```rust
let ctx_transport = ctx.transport();
let on_fallback = ctx_transport.is_some_and(trevrpc::TransportKind::is_tcp_fallback);
tracing::info!(transport = ?ctx_transport.map(trevrpc::TransportKind::as_str), on_fallback);
```

`TransportKind::as_str` (and `Display`) give the names every TrevRPC runtime uses: `quic`, `qmux`, `http3`, `http2`, `webtransport` and `websocket`. The TCP fallbacks are `qmux`, `http2` and `websocket`.

Runnable servers and clients are in [`examples`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/examples).

## Documentation

The [Rust guide](https://trev.zip/llc/TrevRPC/wiki/Rust-Guide) covers generated code, servers, clients, streams, statuses, rate limiting, request validation, and observability. The rest of the [wiki](https://trev.zip/llc/TrevRPC/wiki) covers the transports, the protocol, compression, and operations.

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run --features dev-certificate --example greeter_server   # then, in another shell:
cargo run --example greeter_client
```

`crates/trevrpc-interop` (installed as `trevrpc-interop-rust`, not published) implements the `server` and `client` subcommands of the cross-runtime [interop suite](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md), and the `bench` load client of the [benchmarks](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md). Its `Echo`, `UnreliableEcho`, `CompressedEcho` and `RefusingEcho` services are generated from `interop/proto/interop.proto`, `interop/proto/unreliable.proto` and `interop/proto/compressed.proto`, the single copy of the contract.

See [Local Development](https://trev.zip/llc/TrevRPC/wiki/Local-Development) for the repository-wide checks.
