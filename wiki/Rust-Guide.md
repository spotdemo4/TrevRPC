# Rust Guide

The Rust crate is [`trevrpc`](https://crates.io/crates/trevrpc), built on [Quinn](https://github.com/quinn-rs/quinn). For the TCP fallbacks it uses its own QMux implementation, the crate's `qmux` module (see [TCP Fallback](TCP-Fallback.md#qmux)), with `tokio-rustls` under QMux over TLS and `tokio-tungstenite` under QMux over WebSocket, and `h2` for HTTP/2.

- **Client:** `trevrpc::client::Channel` speaks native QUIC (ALPN `trevrpc/1`) and reconnects automatically. It can fall back to QMux over TLS (ALPN `qmux-02.trevrpc-1`) when UDP is blocked. Rust has no HTTP/3 or WebTransport client.
- **Server:** `trevrpc::server::Server` serves native QUIC, ordinary HTTP/3 (`POST /trevrpc`), and WebTransport (`/trevrpc`) from one Quinn endpoint, dispatching on the negotiated ALPN. With a TCP listener it also serves QMux over TLS, HTTP/2, and QMux over WebSocket; see [TCP fallback](#tcp-fallback).
- **Codegen:** `protoc-gen-trevrpc-rust` generates a service trait, a `register_*` function, and a typed client.

No transport needs a Cargo feature: the HTTP/3, WebTransport, and TCP fallback servers are a handful of small crates next to Quinn (`h3`, `h2`, `tokio-rustls` and `tokio-tungstenite`), so a feature matrix would buy almost no compile time. Besides the [crypto provider](#tls-crypto-provider) features (`rind`, the default, `aws-lc-rs` and `ring`), the crate has three optional Cargo features: `webpki-roots`, on by default, gives `Channel::builder` the Mozilla roots (the `webpki-roots` crate) to verify servers with, `dev-certificate` adds `server::DevelopmentCertificate` (and the `rcgen` dependency), and `buffa` adds the codecs of [`buffa` messages](#message-codecs) (and the `buffa` dependency). Code generated with `codec=buffa` also needs the application to depend on `buffa`, and on `buffa-types` when its methods use well-known types. Applications depend on `quinn` (for `Endpoint` and `rustls`) and, for `.next()` on streams, `futures-util`'s `StreamExt`.

The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other; see [Releases](Current-Limitations.md#releases).

## Packages

| Package                                                                       | Install                                 | Purpose                                                                   |
| ----------------------------------------------------------------------------- | --------------------------------------- | ------------------------------------------------------------------------- |
| [`trevrpc`](https://docs.rs/trevrpc)                                          | `cargo add trevrpc`                     | Client and server runtime                                                 |
| [`protoc-gen-trevrpc-rust`](https://crates.io/crates/protoc-gen-trevrpc-rust) | `cargo install protoc-gen-trevrpc-rust` | `protoc` plugin: service traits, `register_*` functions and typed clients |
| [`trevrpc-opentelemetry`](https://docs.rs/trevrpc-opentelemetry)              | `cargo add trevrpc-opentelemetry`       | [OpenTelemetry](#observability) metrics and tracing                       |
| [`trevrpc-protovalidate`](https://docs.rs/trevrpc-protovalidate)              | `cargo add trevrpc-protovalidate`       | [protovalidate](#request-validation) request validation                   |

The plugin is not on crates.io, so install it from the repository. The `trevrpc-rust` Nix package provides it too: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-rust`. Complete examples live in [`trevrpc-rust/examples`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/examples) (`greeter_server.rs` and `greeter_client.rs`).

## Generated Code

Generate the service code with `protoc --trevrpc-rust_out=. greeter.proto`, and the messages with `prost`; [Getting Started](Getting-Started.md#2-generate-bindings) shows how to `include!` both into one module. To use [`buffa`](https://github.com/anthropics/buffa) messages instead, see [Message codecs](#message-codecs). For each service the plugin generates:

- A trait `Greeter` whose methods take a `trevrpc::server::RequestContext` and the request, and return `Result<_, trevrpc::Status>` with the response message, or a `BoxStream` of them for server-streaming and bidirectional methods.
- `GreeterClient<T>`, created with `GreeterClient::new(transport)` or `GreeterClient::with_default_call_options(transport, options)`. It has one method per RPC, which returns a `trevrpc::client::Call`: awaiting it makes the call, and its builder methods change the call first (see [Calls](#calls)).
- `register_greeter(&mut Server, impl)`, which installs the routes.
- A `greeter_paths` module with a constant per method, holding its full path `/package.Service/Method`.

Streams are `trevrpc::BoxStream<T>`, a boxed `futures` `Stream` of `Result<T>`. `trevrpc::stream::from_iter` builds one from an iterator.

### Method paths

A call names its method by one path, `/package.Service/Method`. The generator emits the paths of each service as constants in a `<service>_paths` module (`greeter::greeter_paths::SAY_HELLO` is `"/example.greeter.Greeter/SayHello"`), and the generated clients and `register_*` functions use them. The lower-level API takes the path directly:

```rust
let reply: greeter::HelloReply = trevrpc::client::unary(
    &channel,
    greeter::greeter_paths::SAY_HELLO,
    &request,
    options,
    trevrpc::codec::Prost,
)
.await?;
server.route(greeter::greeter_paths::SAY_HELLO, |body| async move { Ok(body.to_vec()) });
```

A hand-written route receives each request message as the `trevrpc::Bytes` it arrived in, without a copy, and returns the encoded response.

`Server::route*` panic when the path is not exactly `/<service>/<method>` with both parts non-empty. The server answers a request whose path is malformed with `InvalidArgument`, and a well-formed path without a handler with `Unimplemented`.

## Server

```rust
use futures_util::StreamExt;

struct GreeterService;

#[trevrpc::async_trait]
impl greeter::Greeter for GreeterService {
    async fn say_hello(
        &self,
        ctx: trevrpc::server::RequestContext,
        request: greeter::HelloRequest,
    ) -> Result<greeter::HelloReply, trevrpc::Status> {
        // Optional trailing metadata, sent with the final status.
        ctx.set_response_metadata("greeting-language", "en")?;
        Ok(greeter::HelloReply {
            message: format!("hello, {}", request.name),
        })
    }

    async fn lots_of_replies(
        &self,
        _ctx: trevrpc::server::RequestContext,
        request: greeter::HelloRequest,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, trevrpc::Status> {
        Ok(trevrpc::stream::from_iter([
            greeter::HelloReply { message: format!("hello, {}", request.name) },
            greeter::HelloReply { message: format!("goodbye, {}", request.name) },
        ]))
    }

    async fn lots_of_greetings(
        &self,
        _ctx: trevrpc::server::RequestContext,
        mut requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<greeter::HelloReply, trevrpc::Status> {
        let mut names = Vec::new();
        while let Some(request) = requests.next().await {
            names.push(request?.name);
        }
        Ok(greeter::HelloReply { message: names.join(", ") })
    }

    async fn bidi_hello(
        &self,
        _ctx: trevrpc::server::RequestContext,
        requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, trevrpc::Status> {
        Ok(Box::pin(requests.map(|request| {
            request.map(|request| greeter::HelloReply { message: format!("hello, {}", request.name) })
        })))
    }
}
```

Handlers set response metadata through their `RequestContext`. `context.set_response_header(key, value)` adds a response header, sent before the first response message as soon as the handler returns. `context.set_response_metadata(key, value)` adds trailing metadata, sent with the final `OK` status: when a unary or client-streaming handler returns, or when a streaming handler's response stream ends, so a clone of the context moved into the stream may still set it until then. Keys are lowercased and validated like request metadata; an invalid entry, a header set after the handler has returned, or metadata set after the final status, is an `Internal` status, ready for `?`. A failed call sends the metadata of its `Status` instead. On the client, `ResponseEnvelope::headers()` and `metadata()` return them, and `ResponseStream::headers().await` (also on `BidirectionalCall` and `ClientStreamingCall`) waits for the HEADERS frame or the first message, or for the clean end of a call that sent only a status, and returns the headers, empty when the server sent none, without consuming a message. If the call fails before its headers arrive, `headers()` returns that error every time, with its original variant, and the stream returns it once; a call that fails after its headers keeps returning them. Errors are `trevrpc::Status` values such as `Status::not_found("...")`; every code has a constructor named after it. See [Statuses and Errors](#statuses-and-errors) for what a caller is told of an `Internal` status.

Configure and serve:

```rust
let mut server = trevrpc::server::Server::new();
server.set_options(trevrpc::server::ServerOptions::new().with_http_enabled(true));
server.set_authorizer(trevrpc::server::MetadataValueAuthorizer::bearer(token));
greeter::register_greeter(&mut server, GreeterService);

let tls = trevrpc::crypto::server_config_builder()
    .with_no_client_auth()
    .with_single_cert(certs, key)?;
// Advertises both ALPNs and sizes the QUIC limits from the server options,
// so call it after the options are final.
let endpoint = trevrpc::udp::QuicEndpoint::server(server.quic_config(tls)?, "[::]:50051".parse()?, [])?;

server.serve_with_shutdown(endpoint, shutdown_signal()).await?;
```

`QuicEndpoint::server` binds the UDP socket with 7 MiB receive and send buffers, as quic-go does. `quinn::Endpoint::server` keeps the system's defaults, about 208 KiB on Linux, which drop the bursts that Wi-Fi and cellular links deliver, and every drop slows the connection as congestion would. Linux caps the buffers at `net.core.rmem_max` and `net.core.wmem_max`, so raise those when the server logs that its receive buffer is smaller than QUIC needs. Every `serve` method also takes a bare `quinn::Endpoint`.

- `Server::serve(endpoint)` serves until the endpoint stops accepting. `serve_with_shutdown(endpoint, fut)` stops when `fut` completes and cancels in-flight RPCs, then waits for their tasks for up to `ServerOptions::graceful_shutdown_timeout`. Interceptor finish functions and metrics see every call end once, including calls a reset, a stop or the shutdown cut off (`Cancelled` for the peer, `Unavailable` for shutdown or a lost connection). A response message over the frame limit fails the call with `ResourceExhausted`, and a client that stops reading cannot hold a call past its deadline or the shutdown: the server resets the stream.
- Native QUIC is always served; **ordinary HTTP (HTTP/3, and HTTP/2 on TCP) and WebTransport are opt-in** with `with_http_enabled(true)` and `with_webtransport_enabled(true)`. Both use `http_path` (default `/trevrpc`), and the `h3` ALPN is negotiated only when at least one is enabled or an HTTP fallback is set.
- The set of options is described below and in [Operations, Limits, and Security](Operations-Limits-and-Security.md#server-defaults).
- For local development, `DevelopmentCertificate::new()` (feature `dev-certificate`) generates a rotating self-signed certificate that browsers trust by hash: set it with `ServerOptions::with_development_certificate`: `quic_config` and `tcp_tls_config` replace their TLS configuration's certificate resolver with it, and the server publishes its hashes at the HTTP path followed by `/certificate-hashes` over every HTTP version it serves, which the browser client fetches with `fetchServerCertificateHashes: true`. Without one, that path answers 404 rather than reaching the HTTP fallback. As a `tower_service::Service`, the certificate answers the same hashes elsewhere. See [Development certificates](WebTransport.md#development-certificates).

### Server options

`ServerOptions::new()` holds the defaults. Builder methods take `Option<_>` for limits, where `None` disables them.

| Method group                                                                                                                             | Purpose                                                                                                                                                                                                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `with_max_frame_size`, `with_max_stream_messages`, `with_max_stream_body_size`                                                           | Frame and stream size limits (the stream limits are off by default)                                                                                                                                                                                                                      |
| `with_max_concurrent_connections`, `with_max_concurrent_streams_per_connection`, `with_max_concurrent_requests`                          | Concurrency limits                                                                                                                                                                                                                                                                       |
| `with_address_validation(AddressValidation::AboveRate(n))`                                                                               | Retry connection attempts from unvalidated addresses above `n` per second (`Always`, or `Off` by default) ([details](Operations-Limits-and-Security.md#client-addresses))                                                                                                                |
| `with_early_data`                                                                                                                        | Accept 0-RTT early data on resumed QUIC connections, running at once only the calls of routes with `RouteOptions::with_early_data`, which generated code gives methods with the `early_data` method option; off by default ([details](Connection-Lifecycle.md#tls-resumption-and-0-rtt)) |
| `with_graceful_shutdown_timeout`, `with_initial_request_timeout`, `with_connection_idle_timeout`, `with_stream_idle_timeout`             | Timeouts (the stream idle timeout is off by default)                                                                                                                                                                                                                                     |
| `with_tcp_user_timeout`                                                                                                                  | How long data sent on a TCP connection may stay unacknowledged before the kernel drops it (`TCP_USER_TIMEOUT`, Linux and Android), so that a client that vanishes is let go; defaults to the connection idle timeout, `None` leaves it to the kernel                                     |
| `with_http_enabled`, `with_http_path`, `with_http_admission`                                                                             | Ordinary HTTP over HTTP/3 and HTTP/2; the path (default `/trevrpc`) is shared with WebTransport                                                                                                                                                                                          |
| `with_webtransport_enabled`, `with_webtransport_allowed_authorities`, `with_webtransport_allowed_origins`, `with_webtransport_admission` | Browser session policy, for WebTransport and QMux over WebSocket                                                                                                                                                                                                                         |
| `with_http_fallback`                                                                                                                     | A tower service for every other HTTP request ([details](HTTP3.md#serving-other-http-content))                                                                                                                                                                                            |
| `with_misdirected_request_check`                                                                                                         | Answer `421` to HTTP requests for another name than their connection's SNI (on by default; [details](HTTP3.md#misdirected-requests))                                                                                                                                                     |
| `with_connection_threads`                                                                                                                | Run QUIC connections on threads of their own (off by default; [below](#connection-threads))                                                                                                                                                                                              |

Admission callbacks are `HttpAdmission` and `WebTransportAdmission` values: `::new(f)` wraps any `Fn(&HttpAdmissionRequest) -> bool` or `Fn(&WebTransportAdmissionRequest) -> bool` that is `Send + Sync`, so it can capture configuration such as an allowlist, and both requests carry the client's `remote_addr`. `WebTransportAdmission::same_origin(allowed_origins)?` admits the server's own pages and the listed origins. `http3_enabled`, `http3_path`, and `http3_admission` (with their `with_*` builders and the `Http3Admission*` types) were renamed to `http_*` and `HttpAdmission*` because the HTTP mapping is also served over HTTP/2. `with_webtransport_admission` replaces the allow lists, but the session path is still checked first. See [WebTransport](WebTransport.md#admission) for how the allow lists and callback interact.

#### Connection threads

Every operation on a Quinn stream takes its connection's lock. On the multi-threaded Tokio runtime, the streams of one busy connection run on many threads and spend much of their time handing that lock, and the connection's driver, between them: on the earlier 8-thread bench host (before the [current one](Benchmarks.md#the-bench-host)), a QUIC connection carrying 64 busy `bidi` streams did 146k round trips per second when the server ran on one thread and 110k on eight, where QMux did 145k and 232k ([quinn#1433](https://github.com/quinn-rs/quinn/issues/1433) describes the same).

`ServerOptions::with_connection_threads(n)` starts `n` threads, each running a single-threaded runtime, and runs each QUIC connection (native and HTTP/3) wholly on one of them: its driver, its streams, and the handlers of its calls, with whatever they spawn. New connections go to the thread with the fewest. QMux, HTTP/2, and WebSocket connections stay on the serving runtime. Against a Go client, which uses one connection, four threads changed throughput like this (64 workers, 64-byte messages):

| Scenario        | Off        | 4 threads  |
| --------------- | ---------- | ---------- |
| `unary`         | 43k        | 76-78k     |
| `bidi`          | 115-117k   | 185-188k   |
| `server-stream` | 2.25-2.27M | 1.90-1.94M |
| `client-stream` | 1.21-1.22M | 1.04-1.06M |

Small calls and round trips gain, since nothing hands the lock around. Bulk streaming on one connection loses about 15%: most of the connection's thread goes to Quinn's driver sending packets, the kernel's UDP send path (which over loopback also does the receiving side's work), and the calls' own encoding now shares that thread instead of running beside it. Against the Rust client, which already spreads its calls over several connections, it changed little. So it is off by default; turn it on for servers whose clients make many small calls or round trips over few connections, and give it about as many threads as cores.

A handler then shares its thread with every other connection on it: one that blocks or computes for long stalls them all, and `tokio::task::block_in_place` panics. Move such work to `tokio::task::spawn_blocking` or another runtime. When serving ends, the threads stop and cancel what handlers spawned on them.

### TCP fallback

TCP is opt-in. Bind a `tokio::net::TcpListener` (its port may differ from the UDP port), build the TLS configuration with `Server::tcp_tls_config`, and serve both with `Server::serve_with_tcp`:

```rust
let tcp = trevrpc::tcp::TcpFallback::new(
    tokio::net::TcpListener::bind("[::]:50051").await?,
    server.tcp_tls_config(tls), // the same rustls config (clone it for `quic_config`)
);
server.serve_with_tcp(endpoint, tcp, shutdown_signal()).await?;
```

- `tcp_tls_config` sets the ALPN list from the options, so call it after they are final: `qmux-02.trevrpc-1` (`trevrpc::QMUX_ALPN`) always, `h2` when HTTP is enabled, and `http/1.1` for the WebSocket upgrade when WebTransport is enabled. An HTTP fallback adds both. It keeps `acme-tls/1` when the configuration lists it ([Certificates from ACME](#certificates-from-acme)).
- The TCP listener shares the connection limit, request limit, and graceful shutdown with the QUIC endpoint. The TLS handshake is bounded to 10 seconds.
- Behind a TCP load balancer, `with_trusted_proxies([prefix])` takes the `trevrpc::tcp::IpPrefix` networks (`"10.0.0.0/8".parse()?`) whose connections start with a PROXY header naming the client ([details](Operations-Limits-and-Security.md#client-addresses)). Behind a UDP load balancer that puts a PROXY v2 header on every datagram, pass its networks as the last argument of `trevrpc::udp::QuicEndpoint::server(config, addr, [prefix])`.
- HTTP/2 responses carry `Alt-Svc: h3=":<udp port>"; ma=86400` (`with_alt_svc_port(NonZeroU16::new(port))` advertises another port, for clients that reach the endpoint through a reverse proxy, load balancer or NAT), and the connection stream limit is `with_max_concurrent_streams_per_connection` plus one spare (extra RPCs get `503`).
- WebSocket sessions pass the WebTransport allowed origins and authorities, or the WebTransport admission callback.
- HTTP/2 reports a peer `RST_STREAM` as response cancellation immediately, as HTTP/3 and WebTransport do a peer `STOP_SENDING`.

See [TCP Fallback](TCP-Fallback.md), `crates/trevrpc-interop/src/server.rs`, and `tests/tcp_integration.rs` for complete usage.

### Certificates from ACME

[`rustls-acme`](https://crates.io/crates/rustls-acme) gets certificates from Let's Encrypt and answers the TLS-ALPN-01 challenge on the TCP listener. Its `challenge_rustls_config()` lists `acme-tls/1`, which `tcp_tls_config` keeps and `quic_config` drops. Give it the crypto backend of TrevRPC's [crypto provider](#tls-crypto-provider) feature, so that the build has one library: its default `aws-lc-rs` with TrevRPC's `aws-lc-rs`, and its `ring` with TrevRPC's `ring` or `rind` (`default-features = false, features = ["ring", "webpki-roots"]`), whose Quinn integration already needs ring:

```rust
use futures_util::StreamExt as _;

let mut acme = rustls_acme::AcmeConfig::new(["api.example.com"])
    .contact_push("mailto:ops@example.com")
    .cache(rustls_acme::caches::DirCache::new("/var/lib/trevrpc/acme"))
    .directory_lets_encrypt(true)
    .state();
// Presents the challenge certificate to acme-tls/1 handshakes, and the certificate it got to the rest.
let tls = std::sync::Arc::unwrap_or_clone(acme.challenge_rustls_config());
// Orders the certificate, and renews it, while polled.
tokio::spawn(async move {
    while let Some(event) = acme.next().await {
        if let Err(error) = event {
            tracing::warn!(?error, "ACME");
        }
    }
});

let endpoint = trevrpc::udp::QuicEndpoint::server(server.quic_config(tls.clone())?, "[::]:443".parse()?, [])?;
// The certificate authority validates over TCP on port 443.
let tcp = trevrpc::tcp::TcpFallback::new(
    tokio::net::TcpListener::bind("[::]:443").await?,
    server.tcp_tls_config(tls),
);
server.serve_with_tcp(endpoint, tcp, shutdown_signal()).await?;
```

Until the first certificate arrives (or loads from the cache), handshakes other than the challenge fail. See [Certificates from ACME](Operations-Limits-and-Security.md#certificates-from-acme) for what the deployment needs, and `tests/acme.rs` for a test against [Pebble](https://github.com/letsencrypt/pebble).

### TLS crypto provider

Every rustls configuration TrevRPC builds itself, the `Channel::builder` client's and `DevelopmentCertificate`'s, uses one crypto provider, `trevrpc::crypto::provider()`, which a Cargo feature picks:

| Feature          | Provider                                                  | Key exchange offered first |
| ---------------- | --------------------------------------------------------- | -------------------------- |
| `rind` (default) | [rind](https://github.com/kixel-ai/rind)'s, `rind-rustls` | `X25519MLKEM768`           |
| `aws-lc-rs`      | rustls's on aws-lc-rs, FIPS with rustls's `fips` feature  | `X25519MLKEM768`           |
| `ring`           | rustls's on ring                                          | rustls's, no post-quantum  |

At least one is required, and the build fails with a message naming them otherwise. With several, which Cargo's feature unification can give, the first in the table wins. To pick another, turn the default off: `trevrpc = { version = "1", default-features = false, features = ["aws-lc-rs", "webpki-roots"] }`. The provider is fixed at compile time and never taken from rustls's process-wide default, which a bare `ServerConfig::builder()` elsewhere in the process may install. For a FIPS provider, pick `aws-lc-rs` and enable rustls's `fips` feature in the application: TrevRPC keeps the key exchange groups that build approves (`X25519MLKEM768`, `P-256` and `P-384`, not `X25519`) and only moves the hybrid group first, so `provider().fips()` stays true. TrevRPC's CI does not build rustls's `fips` feature, which needs AWS-LC's FIPS module; that was checked by hand.

With peers that lack the hybrid group, `rind` and `aws-lc-rs` fall back to `X25519` and then `P-256` and `P-384`. The hybrid group `X25519MLKEM768` comes with an `X25519` key share alongside, so a peer without it settles on `X25519` without another round trip. TrevRPC puts `X25519` right after the hybrid group for `aws-lc-rs` itself: rustls 0.23.48 moved `P-384` ahead of it, and a rustls peer without the hybrid group, which picks in the client's order, would then ask for a `P-384` key share with a `HelloRetryRequest`. `ring` offers rustls's classical groups in rustls's order, `P-384` first since 0.23.48. rind prefers AES-GCM on CPUs with AES instructions and `ChaCha20-Poly1305` on the rest. On the bench host (Ryzen 7 5800X), rind and ring moved data at the same rate and aws-lc-rs about 6 to 9% slower with 4 KiB messages, and rind finished its post-quantum handshakes about 11% sooner than ring its classical ones (on `X25519`, before rustls 0.23.48 put `P-384` first). `trevrpc::crypto::sha256` hashes with the provider's SHA-256, for example a certificate's DER for `serverCertificateHashes`, and `DevelopmentCertificate` generates its keys with rcgen on the matching backend (ring's for `rind`).

Build your own configurations from `trevrpc::crypto::server_config_builder()` and `client_config_builder()`, as the examples here do. They are rustls's builders on that provider with the default protocol versions. `ServerConfig::builder()`, `ClientConfig::builder()` and `WebPkiClientVerifier::builder()` take the process-wide default provider instead, which is rustls's ring or aws-lc-rs provider when the build has exactly one of them and a panic when it has both. Give verifiers the provider too, as in `WebPkiClientVerifier::builder_with_provider(roots, trevrpc::crypto::provider())`. TrevRPC accepts a configuration on any provider that supports QUIC.

Each feature also picks Quinn's rustls integration, which needs ring or aws-lc-rs and keys stateless resets and retry tokens with it; `rind` takes ring's. TrevRPC's own builds, its tests and interop executable, patch ring with `rind-ring` under ring's name, so nothing in them runs ring itself. An application on `rind` can do the same in its root `Cargo.toml`, with a crate named `ring` at version `0.17.999` that re-exports `rind-ring` (TrevRPC's is [`trevrpc-rust/crates/ring-rind`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/crates/ring-rind)):

```toml
[patch.crates-io]
ring = { path = "ring-rind" }
```

That patch covers every build in TrevRPC's workspace, CI's `ring` builds included, so CI runs the `ring` feature on rind-ring's version of ring's API, not on ring itself.

### Request context, authorization, metrics

- `RequestContext` exposes `full_method()` (such as `/example.greeter.Greeter/SayHello`), its `service()` and `method()` parts, `kind()`, `method_options()` (below), `metadata()`, `remote_addr()` (the client's address, [see below](Operations-Limits-and-Security.md#client-addresses)), `transport()` (the `TransportKind` the call arrived over, also on `AuthorizationRequest::transport`; see [TCP Fallback](TCP-Fallback.md#which-transport-is-in-use)), `early_data()` (whether the call runs from [0-RTT early data](Connection-Lifecycle.md#tls-resumption-and-0-rtt), before the handshake of its connection completed, so anyone on the path could have replayed it from any source address: true only for a route with `RouteOptions::with_early_data` on a server with `ServerOptions::with_early_data`, whose call arrived before the handshake completed, and false after it, on a server that rejected 0-RTT, and over every other transport; `RequestContext::with_early_data(bool)` sets it for tests of handlers), `connection_stats()` (a snapshot of the round-trip time, congestion window, and bytes and packets sent and lost of the call's connection, each field an `Option`; see [Connection Stats](Connection-Lifecycle.md#connection-stats)), `deadline()`, `time_remaining()`, and a `CancellationToken` (`cancellation()`; `cancelled()` and `cancelled_signal().await` check and wait for it) that fires on deadline, peer reset, connection loss, or server shutdown.
- To call a handler directly, as a unit test does, `RequestContext::new(&RpcRequest::new("/example.auth.Auth/Logout").with_metadata(metadata), deadline)` builds the context of that call, and `with_remote_addr(addr)` and `with_method_options(bytes)` give it a client address and method options. `context.response_headers()` and `context.response_metadata()` return copies of the response metadata the handler set (through the context or a clone of it) that the server has not sent yet, which is all of it on such a context.
- `server.set_authorizer(a)` takes any `trevrpc::server::Authorizer`; `MetadataValueAuthorizer::bearer(token)` and `::new(key, value)` accept one fixed value, and `AuthorizerChain::new().with(a).with(b)` runs several in order, stopping at the first error. For tokens that vary, such as per-user sessions, `trevrpc::server::bearer_token(&request.request.metadata)` parses `authorization: Bearer <token>` (RFC 6750: a case-insensitive scheme, then one or more spaces) and returns an `Unauthenticated` status, "missing bearer token" or "malformed bearer token", otherwise. A client builds that metadata with `trevrpc::bearer_metadata(token)` (see [Connection metadata](#connection-metadata)). It runs after metadata validation and before route lookup, and receives an `AuthorizationRequest` with the REQUEST frame (`request`), the client's `remote_addr` and the method's `method_options`. It runs again when a client replays a call the server refused for [optimistic stream compression](Protocol-and-Wire-Format.md#optimistic-stream-compression), so it must have no side effects.
- An authorizer can pass on what it verified, such as the user a session lookup found, to interceptors and the handler without a second lookup: the server calls `authorize_with_extensions(&request, &mut extensions)`, which by default calls `authorize`, and the values an override puts in `extensions` become the call's `context.extensions()`. `AuthorizerChain` passes the same extensions to each authorizer. A replayed call is authorized again with empty extensions, and its handler gets those of the second authorization:

```rust
#[derive(Clone)]
struct User(String);

struct SessionAuthorizer;

#[trevrpc::async_trait]
impl Authorizer for SessionAuthorizer {
    async fn authorize(&self, request: &AuthorizationRequest<'_>) -> Result<(), Status> {
        self.authorize_with_extensions(request, &mut http::Extensions::new()).await
    }

    async fn authorize_with_extensions(
        &self,
        request: &AuthorizationRequest<'_>,
        extensions: &mut http::Extensions,
    ) -> Result<(), Status> {
        let token = trevrpc::server::bearer_token(&request.request.metadata)?;
        let user = lookup_session(token).await?; // a Status, such as Status::unauthenticated
        extensions.insert(User(user));
        Ok(())
    }
}
// In a handler: let user = context.extensions().get::<User>();
```

- `AuthorizationRequest::method_options` and `RequestContext::method_options()` are the encoded `google.protobuf.MethodOptions` of the method (an `Option<&'static [u8]>`), exactly as they appear in the descriptor of its `.proto` file, extensions included. They let authorizers, interceptors and handlers read per-method policy from options the application defines on its methods, instead of keeping lists of full method names that the server and the clients must agree on. Generated registration passes them with `RouteOptions::with_method_options`, empty for a method without options. They are `None` for a route registered by hand without that option and for a method the server does not have. An authorizer runs before the route lookup, which keeps callers from probing which methods exist, and gets the options when the method exists and `None` otherwise, so it treats an unknown method like any other call that needs a session and the caller's answer does not change. Decode an option of your own with a prost message that mirrors `MethodOptions` with the option's field number as an ordinary field; fields the message does not declare are skipped. A "public method" option replaces a list of methods that need no session:

```proto
extend google.protobuf.MethodOptions { bool public = 50001; }

service AuthService {
  rpc Login(LoginRequest) returns (LoginResponse) { option (auth.v1.public) = true; }
  rpc Logout(LogoutRequest) returns (LogoutResponse);
}
```

```rust
/// The options of a method, with the `public` option of auth.proto as an ordinary field.
#[derive(Clone, PartialEq, prost::Message)]
struct AppMethodOptions {
    #[prost(bool, tag = "50001")]
    public: bool,
}

fn is_public(method_options: Option<&'static [u8]>) -> bool {
    method_options
        .and_then(|options| <AppMethodOptions as prost::Message>::decode(options).ok())
        .is_some_and(|options| options.public)
}

// In an authorizer: if is_public(request.method_options) { return Ok(()); }
// In an interceptor or a handler: is_public(context.method_options())
```

- `server.add_interceptor(i)` adds a `trevrpc::server::Interceptor` that runs around every handler, after authorization, route lookup and stream compression negotiation, so once per handler invocation; `clear_interceptors()` removes them. `intercept(&mut context)` may put values for the handler in `context.extensions_mut()` (an `http::Extensions`, read with `context.extensions()`), may run the rest of the call in a `tracing` span with `context.set_span(span)` (later interceptors, the handler and its response stream; a span a later interceptor sets is created inside it), returns an optional `Finish` the server calls once with the call's `RpcFinished` when it ends (a streaming call when its response stream ends), or a `Status` that ends the call instead of the handler. Interceptors run in the order added and their finish functions innermost first. `RpcFinished::error` is the `Status` the call failed with, `None` when it succeeded, before redaction (see [Statuses and Errors](#statuses-and-errors)): log it, or record it on the span, from the finish function. It stays on the server and is never sent. They suit per-call tracing spans, logging, and [rate limits](#rate-limiting); they do not see messages, and the call's deadline applies to them as to the handler.
- `server.set_metrics(m)` takes a `trevrpc::server::Metrics` with `rpc_started` and `rpc_finished`. Callbacks run inline and must not block. Their events also cover calls rejected before a handler runs, such as by the authorizer, which runs before route lookup; `registered` is false when `service` and `method` do not name a registered method, and are only what the client sent, so metrics should not use them as labels then.

### Observability

The server logs each call and its failures as `tracing` events; configure a `tracing` subscriber to see them. The event that ends a call has the status it failed with as its `error` field, and a call that failed with an `Internal` status also logs an `ERROR` event with it, "RPC failed with an internal error". The handler's span (see `Interceptor` above) is the current span of both when an interceptor set one, so a subscriber that adds trace IDs ties them to the call. The TCP listener also logs each failed or timed-out TLS handshake (target `trevrpc::tcp`) and each WebSocket upgrade it accepts, rejects or loses (target `trevrpc::websocket`) at `DEBUG`, one event per connection. Target `trevrpc::connections` logs, at `DEBUG`, each QUIC and TCP connection opening, what it negotiated (ALPN, and the client a proxy named), and its close, plus the start and end of a shutdown's drain. A connection that holds up a shutdown shows as one that never closed. No module path starts with that target, so enabling it does not enable the per-call events. The separate crate `trevrpc-opentelemetry` instruments servers and clients with OpenTelemetry, following its semantic conventions for RPC with `rpc.system.name` `trevrpc`:

- `trevrpc_opentelemetry::Metrics` (`Metrics::global()`, or `Metrics::new(&meter)`) is a `Metrics` that records `rpc.server.call.duration` and the `rpc.server.request.size` and `rpc.server.response.size` histograms of body sizes for every call with the OpenTelemetry metrics API, by `rpc.method` (`_OTHER` for unregistered methods), `rpc.response.status_code` (such as `NOT_FOUND`), and the call's transport (`RpcFinished::transport`): `network.transport` (`quic` over QUIC, HTTP/3 and WebTransport, `tcp` over the [TCP fallbacks](TCP-Fallback.md)) and `trevrpc.transport` (such as `http2`).
- `trevrpc_opentelemetry::Interceptor::new()` traces each call a handler serves in a `tracing` span at the `INFO` level, in which the handler and its response stream run, so their events and spans belong to it. With a `tracing-opentelemetry` layer the span is exported as a server span named after the method, with the same transport attributes. It extracts the client's trace context from request metadata, but only continues it with `with_trust_remote(true)`; otherwise, as suits a public API, the span links to the client's span and keeps its local parent, if any. Calls with `UNKNOWN`, `DEADLINE_EXCEEDED`, `UNIMPLEMENTED`, `INTERNAL`, `UNAVAILABLE` or `DATA_LOSS` get an error status, and the status the call failed with (`RpcFinished::error`, before redaction) is recorded on the span as an `exception` event, so the trace says why a call failed that the caller only saw as `internal server error`.
- `trevrpc_opentelemetry::propagate` adds the trace context and baggage of the current `tracing` span to a call's metadata: `.options(trevrpc_opentelemetry::propagate)`.

```rust
server.set_metrics(trevrpc_opentelemetry::Metrics::global());
server.add_interceptor(trevrpc_opentelemetry::Interceptor::new());

let reply = client
    .say_hello(&request)
    .options(trevrpc_opentelemetry::propagate)
    .await?;
```

The interceptor and `propagate` use the global propagator unless `with_propagator` or `propagate_with` sets one. It propagates nothing until `opentelemetry::global::set_text_map_propagator` sets one, such as `TextMapCompositePropagator::new(vec![Box::new(TraceContextPropagator::new()), Box::new(BaggagePropagator::new())])`.

## Client

```rust
use futures_util::StreamExt;

// Resolves the host, tries each of its addresses, and verifies the server with the webpki roots.
let channel = trevrpc::client::Channel::builder("https://example.com:50051")?
    .connect_timeout(std::time::Duration::from_secs(5))
    .connect()
    .await?;
let client = greeter::GreeterClient::new(channel.clone());

// Unary
let reply = client.say_hello(&greeter::HelloRequest { name: "TrevRPC".into() }).await?;

// Server streaming
let mut replies = client.lots_of_replies(&greeter::HelloRequest { name: "TrevRPC".into() }).await?;
while let Some(reply) = replies.next().await {
    println!("{}", reply?.message);
}

// Client streaming
let call = client.lots_of_greetings().await?;
call.send(greeter::HelloRequest { name: "Alice".into() }).await?;
call.send(greeter::HelloRequest { name: "Bob".into() }).await?;
let reply = call.close_and_recv().await?;

// Bidirectional streaming
let call = client.bidi_hello().await?;
let (sender, mut replies) = call.split();
sender.send(greeter::HelloRequest { name: "Alice".into() }).await?;
sender.finish()?;
while let Some(reply) = replies.next().await {
    println!("{}", reply?.message);
}

channel.close();
```

If the server ends a client-streaming or bidirectional call while the client is still uploading, `send` fails promptly with the server's status when it is not `OK`, or with `Cancelled` when the server finished successfully before the request stream did; `close_and_recv` and the response stream report the same outcome.

`connect` waits for the first handshake. `ChannelConfig::with_connect_timeout` (or the builder's `connect_timeout`) bounds it and every reconnect attempt, including resolution and every address and transport tried; it fails with `Unavailable`. `Channel` is cheap to clone. Other methods: `state()`, `is_ready()`, `wait_until_ready()`, `subscribe_state()`, `subscribe_events()` (a `ChannelEvent` stream for metrics), `transport()`, `connection_stats()` (a snapshot of the [stats of the current connection](Connection-Lifecycle.md#connection-stats) as the client sees them, every field `None` while not ready), `quic_connection()`, `quic_connections()`, `remote_addr()`, `local_addr()`, `rebind(socket)`, `close()`, and `wait_idle()` (waits for the channel's endpoints to finish closing, before a process exits). See [Connection Lifecycle](Connection-Lifecycle.md).

### Connecting

`Channel::builder(url)` takes `https://host`, `https://host:port` or `host:port`, where the host is a name or an IP address (`[::1]` for IPv6) and the port defaults to 443. The channel:

- **Resolves** the host before every dial, the initial one and each reconnect, so a changed DNS record takes effect on the next reconnect.
- **Tries every address** Happy Eyeballs style ([RFC 8305](https://www.rfc-editor.org/rfc/rfc8305)): alternating address families, starting with the resolver's preferred one. Each attempt gets 250 ms before the next starts alongside it, or the next starts as soon as it fails, and the first to connect wins. The extra QUIC connections a generation dials (see [Several QUIC connections](#several-quic-connections)) go to the address that won.
- **Binds an endpoint for each address family** it dials (`0.0.0.0:0` or `[::]:0`) when it first needs one, so a host without IPv6 still connects over IPv4. `remote_addr()` is the address that answered; `local_addr()` and `rebind()` concern the endpoint of the most recent QUIC connection.
- **Verifies the server** with the `webpki-roots` roots, or the store given to `roots`, plus any `add_root_certificates`. `tls` replaces the whole TLS configuration, for example to present a client certificate. `server_name` overrides the name verified, which defaults to the URL's host.
- **Falls back to QMux over TLS** at the same host and port (or `ChannelConfig::with_tcp_addr`), with the same TLS configuration, unless `tcp_fallback(false)`.

```rust
use quinn::rustls::pki_types::{CertificateDer, pem::PemObject as _};

let channel = trevrpc::client::Channel::builder("https://localhost:50051")?
    .add_root_certificates(CertificateDer::pem_file_iter("cert.pem")?.collect::<Result<Vec<_>, _>>()?)
    .config(trevrpc::client::ChannelConfig::new().with_max_frame_size(1 << 20))
    .connect_timeout(std::time::Duration::from_secs(5))
    .connect()
    .await?;
```

`Channel::connect_with_config(endpoint, addr, server_name, config)` keeps full control: it dials one address through your endpoint, whose client configuration comes from `ChannelConfig::quic_config(tls)`, which sets the ALPN and sizes the QUIC windows. `ChannelConfig` also holds `with_max_frame_size`, `with_reconnect_backoff` and [`with_connection_metadata`](#connection-metadata).

```rust
let tls = trevrpc::crypto::client_config_builder()
    .with_root_certificates(roots)
    .with_no_client_auth();
// Binds the socket with the larger buffers of QuicEndpoint::server.
let mut endpoint = trevrpc::udp::client_endpoint("[::]:0".parse()?)?;
let config = trevrpc::client::ChannelConfig::new();
endpoint.set_default_client_config(config.quic_config(tls)?);
let channel = trevrpc::client::Channel::connect_with_config(endpoint, "127.0.0.1:50051".parse()?, "localhost", config).await?;
```

### Several QUIC connections

Quinn guards each connection with one lock, which every stream operation takes, so calls sharing a connection from many threads wait for each other. On the earlier bench host's 8 threads, 64 concurrent unary calls over one connection ran at 41k per second, fewer than with 2 threads (86k).

Large messages hit a second limit: one connection's packet processing runs on one core, which carried about 500 MB/s on the earlier bench host.

A channel therefore spreads its QUIC calls over several connections to the same server when it works them hard enough for either limit to matter:

- **Rates.** The channel measures how fast it starts calls and how many bytes its connections move, over windows of 100 ms. Contention follows those rates, not how many calls are in flight: on a slow link many calls each wait a round trip without touching the lock.
- **Placement.** While the channel starts calls faster than `with_quic_connection_call_rate` (5,000 per second) or moves bytes faster than `with_quic_connection_byte_rate` (100 MB/s), each call goes to the connection with the fewest calls in flight and stays on it. Below both, every call goes to the generation's own connection.
- **Growth.** A new call dials another connection in the background, one at a time, when every connection carries one of those rates and at least two calls, or is crowded by streams.
- **Long-lived streams.** A call never moves, and streams that stay open start no further calls, so the rates miss them. A connection therefore also counts as crowded when its streaming calls in flight could each make a round trip faster than the call rate allows, at its measured round trip time: over loopback a few streams crowd a connection, while over a 20 ms round trip even 64 make at most 3,200 round trips a second and do not. A streaming call that finds every connection crowded dials another and waits up to 100 ms for it instead of joining a crowded one, so streams opened all at once spread too; `ChannelConfig::with_quic_crowded_dial_wait` changes that bound, and zero never waits. On the bench host, 64 `bidi` streams opened together went from 129k to 243k round trips per second against a Rust server, and from 62k to 145k with 4 KiB messages. Unary calls end, so the call rate measures them as they are and they never wait. `ChannelConfig::with_min_quic_connections(n)` keeps `n` connections open from the start: the channel dials them in parallel when it connects, spreads every call over them, never closes them for being idle, and dials again when one is lost. It is off by default because every connection brings its own congestion controller, which takes a larger share of a slow or lossy link than one connection would.
- **Idle connections.** A connection the channel added closes after `with_quic_connection_idle_timeout` unused (30 s), which happens soon after the rate drops. The generation's own connection never closes for being idle.
- **Limit.** `ChannelConfig::with_max_quic_connections` sets the limit: half the available parallelism, from one to four, by default; one turns spreading off. QMux over TLS always uses one connection, and Go's QUIC client gains nothing from more.

Each connection negotiates compression and datagrams on its own. Servers count each one against their connection limits. A high-latency or lossy link rarely reaches either rate (100 MB/s is eight times a 100 Mbit/s link), so the channel keeps one connection and one congestion controller there, like any other single-connection client.

### TCP fallback

`Channel::builder` enables the fallback by default. With `connect_with_config`, give the channel a rustls client configuration for QMux over TLS to enable it. QUIC starts first; QMux starts after the fallback delay or immediately if QUIC fails, and the first to connect wins. After QMux wins, reconnects use it until the reprobe interval has passed since QUIC was lost, then race again.

```rust
use std::time::Duration;
use trevrpc::client::{ChannelConfig, TransportPolicy};

let config = ChannelConfig::new()
    .with_tcp_fallback(tls.clone())               // QMux over TLS; ALPN is replaced with qmux-02.trevrpc-1
    .with_tcp_addr("127.0.0.1:50051".parse()?)    // default: the remote address, or the host's addresses
    .with_transport_policy(TransportPolicy::Auto) // or QuicOnly, TcpOnly
    .with_fallback_delay(Duration::from_millis(300))
    .with_reprobe_interval(Duration::from_secs(300));
endpoint.set_default_client_config(config.quic_config(tls)?);
let channel = trevrpc::client::Channel::connect_with_config(endpoint, addr, "localhost", config).await?;
```

- Defaults: fallback delay 300 ms, reprobe interval 5 minutes. `Auto` without `with_tcp_fallback` is QUIC only; `TcpOnly` requires it.
- `with_tcp_user_timeout` bounds how long data sent on the QMux connection may stay unacknowledged before the kernel drops it (`TCP_USER_TIMEOUT`, Linux and Android), so that a server that vanishes is noticed: QMux restarts its idle timeout on every record sent, keep-alives included. It defaults to 30 seconds; `None` leaves it to the kernel.
- `with_early_data(true)` lets a connection that resumes a session send the unary and server-streaming calls of methods with the `early_data` method option as 0-RTT early data, before its handshake completes, when the server accepts it; generated clients mark them with `Call::early_data()`. Calls with datagram messages, message streams or priority updates, and every other call, wait for the handshake. A call the server rejected early is sent again once the handshake completes. See [TLS Resumption and 0-RTT](Connection-Lifecycle.md#tls-resumption-and-0-rtt).
- `Channel::transport()` returns `Option<TransportKind>` (`Quic` or `Qmux`, `None` while not ready; `is_tcp_fallback()` is true on `Qmux`), and `ChannelEvent::Ready { generation, transport }` reports it for each generation.
- `remote_addr` is the address of the current or most recent connection, the TCP address for QMux; `local_addr` and `rebind` concern the QUIC endpoint only.
- `trevrpc::client::QmuxTransport::connect(addr, server_name, tls)` opens a single QMux connection without reconnection.

### Calls

A client method returns a `Call`. Awaiting it makes the call; before that, these methods change it:

| Method                      | Effect                                                                                                                                                               |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `.timeout(d)`               | Sets the call deadline, also sent to the server                                                                                                                      |
| `.metadata(key, value)`     | Adds request metadata                                                                                                                                                |
| `.options(\|options\| ...)` | Changes any `CallOptions`, starting from the options so far                                                                                                          |
| `.message_timing()`         | Server streaming and bidirectional: records when each response message arrives; see [Message arrival timing](#message-arrival-timing)                                |
| `.with_response()`          | Unary and client streaming (after `send_all`): returns a `ResponseEnvelope` with headers and trailing metadata; see [below](#response-headers-and-trailing-metadata) |
| `.send_all(requests)`       | Client streaming and bidirectional: sends a stream of requests and finishes it                                                                                       |

```rust
let reply = client.say_hello(&request).timeout(Duration::from_secs(5)).await?;
let envelope = client.say_hello(&request).with_response().await?;
let reply = client.lots_of_greetings().send_all(trevrpc::stream::from_iter(requests)).await?;
let replies = client.bidi_hello().send_all(requests).await?;
```

A call's options start from the client's default call options (`GreeterClient::with_default_call_options`), so per-call changes add to them. Each call copies them, metadata included, so metadata that every call carries, such as a bearer token, is cheaper as [connection metadata](#connection-metadata): a connection sends it once, and calls refer to it without copying it. The lower-level functions `trevrpc::client::unary`, `server_streaming`, `client_streaming` and `bidirectional_streaming` take the transport, the method path, the starting options and the [codec](#message-codecs), and return the same `Call`.

### Response headers and trailing metadata

A response carries two metadata maps: headers, sent before the first response message, and trailing metadata, sent with the final status (a handler sets both through its `RequestContext`, as described under [Server](#server)). A streaming call reads the headers without waiting for a message with `ResponseStream::headers().await`, and the trailing metadata with `ResponseStream::terminal_metadata()` once the stream has ended cleanly (it is `None` before that).

`.with_response()` applies to unary calls and to client-streaming calls that use `send_all`. A client-streaming call that sends its requests itself ends with `ClientStreamingCall::close_and_recv_with_response` instead of `close_and_recv`. Each returns a `ResponseEnvelope`, whose `headers()` and `metadata()` (the trailing metadata) are filled once the call completes, and whose `into_parts()` returns `(reply, headers, trailers)`:

```rust
let mut replies = client.lots_of_replies(&greeter::HelloRequest { name: "Alice".into() }).await?;
let headers = replies.headers().await?;           // before the first message
while let Some(reply) = replies.next().await { reply?; }
let trailers = replies.terminal_metadata();       // after a clean end

let envelope = client.say_hello(&greeter::HelloRequest { name: "Alice".into() }).with_response().await?;
let (reply, headers, trailers) = envelope.into_parts();
```

### Call options

`CallOptions::new()` holds the defaults: no deadline, no metadata, and no limit on response streams beyond the unary and per-message size limit.

| Method                                                 | Meaning                                                                                           |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------- |
| `with_timeout(d)` / `without_timeout()`                | Call deadline, also sent to the server                                                            |
| `with_metadata(key, value)` / `with_metadata_map(map)` | Request metadata                                                                                  |
| `with_max_response_body_size(n)`                       | Maximum response message (default 4 MiB)                                                          |
| `with_max_response_messages(Option<n>)`                | Maximum messages on a response stream (default none)                                              |
| `with_max_response_stream_body_size(Option<n>)`        | Maximum cumulative response stream body (default none)                                            |
| `with_stream_idle_timeout(Option<d>)`                  | Maximum idle time between response messages (default none)                                        |
| `with_delivery(d)`                                     | Overrides the schema's [message delivery](#message-delivery)                                      |
| `with_priority(p)`                                     | The call's [priority](#call-priority), over the schema's                                          |
| `with_priority_updates()`                              | Lets a server-streaming call change its priority; see [Call priority](#call-priority)             |
| `with_message_timing()`                                | Records when each response message arrives; see [Message arrival timing](#message-arrival-timing) |

Dropping a response stream cancels the call. Local writer errors on an upload task are observable only while polling the stream.

### Connection metadata

Metadata that every call carries, such as a bearer token, can be set once on the channel as [connection metadata](Protocol-and-Wire-Format.md#connection-metadata). Each connection sends it in full in its first calls, until the server confirms that it stored it, and refers to it by ID after that. The server merges it into each call's metadata before validation and authorization; a call's own metadata wins for a key both have.

```rust
let config = ChannelConfig::new()
    .with_connection_metadata(trevrpc::Metadata::from([trevrpc::bearer_metadata(&token)?]));
let channel = Channel::connect_with_config(endpoint, addr, "localhost", config).await?;
// Later, for the calls that start from now on; empty metadata removes it.
channel.set_connection_metadata(trevrpc::Metadata::from([trevrpc::bearer_metadata(&refreshed)?]))?;
```

`trevrpc::bearer_metadata(token)` returns the `authorization` entry of a bearer token, matching what `trevrpc::server::bearer_token` parses on the server. It returns an `InvalidArgument` status for a token that is not an RFC 6750 `b64token` (ASCII letters, digits and `-._~+/`, then any number of `=`), such as an empty one or one with whitespace, so that a client bug is not mistaken for an expired session, which a server reports as `Unauthenticated`. A call takes the entry as `.metadata(key, value)`:

```rust
let (key, value) = trevrpc::bearer_metadata(&token)?;
let reply = client.say_hello(&request).metadata(key, value).await?;
```

Calls in flight keep the set they started with, also when a refused call is [replayed](Protocol-and-Wire-Format.md#optimistic-stream-compression). Keys are normalized and validated like call metadata, and invalid metadata fails `connect_with_config` or `set_connection_metadata` with `InvalidArgument`. A changed set starts by being sent in full again, and so does every new connection: after a reconnect, and each of the [several QUIC connections](#several-quic-connections) a channel spreads its calls over.

### Message delivery

A method sets how the messages of each streamed direction travel with the `request_delivery` and `response_delivery` fields of `option (trevrpc.method)`: `DELIVERY_UNSPECIFIED` (the default), `DELIVERY_DROPPABLE` or `DELIVERY_UNRELIABLE`. See [Delivery](Protocol-and-Wire-Format.md#delivery). Get [`trevrpc/options.proto`](Getting-Started.md#schema-options) from `buf.build/trevrpc/trevrpc` or put TrevRPC's `proto/` directory on the include path when compiling the schema.

```proto
rpc Track(stream Position) returns (stream Position) {
  option (trevrpc.method) = {request_delivery: DELIVERY_UNRELIABLE, response_delivery: DELIVERY_UNRELIABLE};
}
```

The generator rejects a direction that is not reliable on a method that does not stream it, and treats a value it does not know as `DELIVERY_UNSPECIFIED`.

- `DELIVERY_UNRELIABLE` messages may travel as QUIC or WebTransport datagrams, which can be lost or reordered (see [Datagram Messages](Protocol-and-Wire-Format.md#datagram-messages)).
- `DELIVERY_DROPPABLE` messages travel each on a [message stream](Protocol-and-Wire-Format.md#message-streams) of its own: reliable alone, independent of the other messages, and abandoned by the sender once it has gone stale (see [Message streams](#message-streams)). Like an unreliable direction, a droppable one is never stream-compressed: the client does not offer stream compression for it and the server does not answer it. Its messages can still be compressed one by one.

Generated clients and `register_*` apply the schema's delivery. A call can override it with `CallOptions::with_delivery` (`MethodDelivery::RELIABLE` keeps every message on the stream), and hand-written code uses `trevrpc::Delivery` for one direction and `trevrpc::MethodDelivery` for both:

```rust
use trevrpc::{Delivery, MethodDelivery};

let replies = client.track().options(|options| options.with_delivery(MethodDelivery::RELIABLE)).await?;
let call = trevrpc::client::bidirectional_streaming::<_, Req, Res, _>(
    &channel,
    path,
    CallOptions::new(),
    trevrpc::codec::Prost,
)
    .default_delivery(MethodDelivery::UNRELIABLE);
server.route_streaming_with_options(
    path,
    RpcKind::BidirectionalStreaming,
    RouteOptions::new().with_delivery(MethodDelivery::new(Delivery::Reliable, Delivery::Unreliable)),
    handler,
);
```

`MethodDelivery` has the constants `RELIABLE`, `DROPPABLE`, `UNRELIABLE`, `UNRELIABLE_REQUESTS` and `UNRELIABLE_RESPONSES`. On a route, `with_delivery` keeps the less reliable delivery of each direction of the route's earlier setting and the new one. The delivery of a direction the method does not stream is ignored.

The client opens a flow, the ID that ties a call's datagrams and message streams to it, only for a call with an unreliable or droppable direction, on native QUIC connections whose peer supports datagrams or accepts message streams; over QMux everything stays reliable on the stream. Servers always accept request datagrams, so routes only need an unreliable `responses` direction for datagrams. Messages that do not fit a datagram travel on a message stream where the call has them, and otherwise on the call's stream. A direction that sent datagrams ends with a count of them, and the receiving call waits up to 10 ms for any still on their way before it ends (see [Datagram Count](Protocol-and-Wire-Format.md#datagram-count)). `RequestContext::datagram_requests_received()` reports how many request messages arrived as datagrams. `ServerOptions` and `ChannelConfig` QUIC configs size the per-connection datagram receive buffer at 128 KiB.

#### Message streams

A call with a droppable direction, on native QUIC or WebTransport, sends each message of that direction on a unidirectional stream of its own, and so does a call with an unreliable direction for each message that does not fit a datagram. A message on its own stream is not held back by a lost packet of the messages before it, arrives in any order relative to them and to the messages on the call's stream, and can be abandoned while it is on its way.

- **Negotiation.** A client that has a flow sets `message_streams` in its REQUEST, which lets the server send response message streams on the call (if its route marks its responses droppable or unreliable). A server whose request direction streams answers at dispatch, in an ANSWER before any other frame, that it accepts request message streams. A client sends request message streams only after that ANSWER, and until then its request messages go on the call's stream. Peers that predate message streams, and the QMux, HTTP/3 request stream and HTTP/2 transports, keep every message on the call's stream, reliable and in order.
- **Sending.** Each message goes on its own stream, in one write with its FIN. A direction keeps at most 16 streams open (being written, or finished and not yet fully acknowledged) at once, and waits for the peer's stream credit (QUIC `MAX_STREAMS`) for the next, honouring the call's cancellation and deadline; it never falls back to the call's stream. A server writes HEADERS before its first message stream and opens none after its STATUS, a client opens none after it finishes the requests. The streams take the call's [priority](#call-priority); quinn schedules the streams of one priority in turns, so a call's older streams do not go first among themselves: the transport priorities of calls are consecutive integers (and incremental calls share one), so there is no room between them for successive priorities of one call's streams without changing how other calls are scheduled. A direction that ended streams with FIN ends with a `STREAM_COUNT` of them, right before the request FIN or the STATUS, and the receiving call waits, with no time limit, until it has read that many.
- **Receiving.** The runtime accepts the connection's unidirectional streams (a WebTransport session's, from its HTTP/3 connection), and reads each stream on a task of its own, so a slow stream never holds up another. Streams of unknown types, of flow 0, or of flows no call has, or past the end of their direction, are stopped with code 1 and ignored. The messages of a call's streams are merged with its other messages as they arrive, through the call's bounded receive queue: a call that cannot take more stops reading its streams, which flow control and `MAX_STREAMS` then pass on to the sender. They are charged to the call's message and body limits (`ServerOptions::with_max_stream_messages`, `with_max_stream_body_size`, and the client's `CallOptions::with_max_response_messages`, `with_max_response_stream_body_size`) like the messages on its stream, together with them. A stream that breaks the format fails the call with `InvalidArgument` on the server and `Internal` on the client. A client delivers response message stream messages only after it has read HEADERS. A call reads up to 16 of its streams at once, as many as a sender keeps unfinished, so every stream of a conforming peer is read; the streams past them wait unread. A stream that fails the call after the request FIN, while the end of the requests waits for the streams its `STREAM_COUNT` announced, ends the requests with its error. `ServerOptions` and `ChannelConfig` QUIC configs allow the peer 100 unidirectional streams at once.
- **Abandoning.** `RequestContext::supersede_responses()` in a handler, and `supersede_requests()` on a client's `RequestSender`, `ClientStreamingCall` and `BidirectionalCall`, abandon the messages that the runtime took and has not finished a message stream for. The runtime holds a message back while the call's streams that are finished and not yet acknowledged add up to about two congestion windows, because quinn would take it into its buffer at once and its stream could not be abandoned any more. A message that is held back, or waits for stream credit, is dropped, and the stream of one being written, which flow control may hold up, is reset with the cancelled code. A stream that was finished is never reset: it arrives, however long it takes, and stays in the direction's `STREAM_COUNT`, because the receiver may have read and counted it already, so the receiver never ends the direction before the newest message. Abandoned messages are not counted. Messages the runtime has not taken yet (still in a handler's stream, or queued in a client call) are sent afterwards, as is every message sent after the call, and datagrams cannot be taken back. Messages that wait, the one being written and finished streams that the peer has not read yet share 16 slots. Call it before the message that makes the earlier ones stale:

```rust
// A handler that streams frames and wants only the latest to arrive.
context.supersede_responses();
// A client with a call whose requests are droppable.
sender.supersede_requests();
```

- **Abandoning by tag.** A message can carry `MessageOptions`, a group and a layer, which stay with the sender and let a supersede abandon only some of the unfinished messages: `SupersedeFilter::before_group(g)` selects the messages of the groups below `g`, and `SupersedeFilter::from_layer(l)` those of layer `l` and above, in every group. `supersede_responses_matching` and `supersede_requests_matching` take a slice of filters and abandon what any of them selects; an empty slice abandons everything, as `supersede_responses()` and `supersede_requests()` do. `before_group`, unlike `from_layer`, lasts: the sender also drops every message of a group below `g` that it takes for a message stream afterwards, whether the runtime had already taken it from the application before the supersede or it is sent later, so a call that supersedes by group should tag every message (an untagged one is group 0). A later supersede before a lower group does not lower it. Messages are group 0 and layer 0 unless they are given others: a client sends one with `send_with(request, options)`, and a handler sets the options of the responses its stream yields from then on with `RequestContext::set_message_options`. The runtime reads them right after the stream yields a message, on the task that polls it, so a stream that sets them right before it yields tags exactly that message; one fed from another task, through a channel, has no such order. `MessageOptions::with_urgency(u)` gives a message an urgency of its own, from 0 to 7 (larger values count as 7), which its message stream takes instead of the call's, mapped as the call's stream is, with the call's incremental flag (incremental for a call without a priority). A message without one follows the call's priority, and one with it keeps it when the call's priority changes.

```rust
sender.send_with(frame, MessageOptions::new().with_group(gop).with_layer(1)).await?;
sender.supersede_requests_matching(&[SupersedeFilter::before_group(gop)]);
// A keyframe ahead of the delta frames the call queued before it.
sender.send_with(keyframe, MessageOptions::new().with_group(gop + 1).with_urgency(2)).await?;

context.set_message_options(MessageOptions::new().with_group(gop));
context.supersede_responses_matching(&[SupersedeFilter::from_layer(1)]);
```

`RequestContext::message_stream_requests_received()` reports how many request messages arrived on message streams.

Those QUIC configs also set the congestion controller: Quinn's Cubic, except that a connection counts as limited by its window while the most it had in flight in the last two round trips reaches half the window, or comes within three packets of it (RFC 7661 does the same for TCP). Quinn on its own grows the window only after the window blocked a packet, which a paced sender, such as one sending datagrams on a schedule, almost never runs into: its window stays at what it sends per round trip, every loss cuts it below that, and the next messages wait a round trip. On the earlier bench host, with 1% loss on a 20 ms round trip, that delayed one datagram in ten by a round trip. A Quinn config you build yourself keeps Quinn's own controller.

### Message arrival timing

A server-streaming or bidirectional call started with `CallOptions::with_message_timing()` (or `Call::message_timing()`) records how its response messages arrive. `ResponseStream::recv_timed()`, the `ResponseStream::timed()` stream and `BidirectionalCall::recv_timed()` return each message with an `Option<MessageTiming>`: `first_byte_at` and `last_byte_at` (`std::time::Instant`s from tokio's clock, so a test with paused time sees exact pauses), `wire_size` and `later_bytes`. The timing is `None` on a call without the option, and the plain `recv()` and `Stream` drop it. Unary and client-streaming calls ignore the option. A transport hands an opted-in call's messages over as `ResponseFrame::TimedMessage`, on native QUIC and QMux. See [Message Arrival Timing](Connection-Lifecycle.md#message-arrival-timing) for what the fields mean and when they follow the network closely.

```rust
let mut replies = client.lots_of_replies(&request).message_timing().await?;
while let Some((reply, timing)) = replies.recv_timed().await? {
    if let Some(timing) = timing.filter(|timing| timing.later_bytes > 0) {
        let took = timing.last_byte_at - timing.first_byte_at;
        report_rate(timing.later_bytes as f64 / took.as_secs_f64()); // bytes per second
    }
}
```

### Call priority

A call's [priority](Protocol-and-Wire-Format.md#priority), a `trevrpc::Priority`, ranks it against the other calls on its connection, with the meaning of RFC 9218's urgency (0, most urgent, to 7; `Priority::new` clamps larger values) and incremental flag. At one urgency, calls that are not incremental go one at a time ahead of the incremental ones, which share what is left in turns. A call without one ranks as `Priority::DEFAULT`, urgency 3, incremental, so a bulk call at a lower urgency stops taking bandwidth from the interactive calls beside it:

```proto
rpc Upload(stream Chunk) returns (UploadResult) {
  option (trevrpc.method) = {priority: {urgency: 6}};
}
```

Generated clients pass the schema's default with `Call::default_priority` and routes with `RouteOptions::with_priority`; a call overrides it with `.priority(p)` or `CallOptions::with_priority`. The client schedules its request stream by it, and the server its response stream, falling back to the route's default when the request carries none. In a handler, `RequestContext::request_priority()` returns the client's, and `RequestContext::set_priority(p)` changes the response's for the data written after it. The client may change the priority of a streaming call while it runs with [priority updates](Protocol-and-Wire-Format.md#priority-updates): `request_priority()` then returns the latest one the server read, and the response's priority takes it from its next write, unless the handler changes it later, as the latest change wins. A unary call's updates are ignored, since its response is a single message:

```rust
let reply = client.upload().priority(trevrpc::Priority::new(6, false)).send_all(chunks).await?;
context.set_priority(trevrpc::Priority::new(0, true));
```

A client changes a running streaming call's priority with `set_priority(p)` on its handle: `ResponseStream` for a server-streaming call, `ClientStreamingCall`, `BidirectionalCall`, and both halves of a split call. Unary calls have none. It never waits: the call's writer sends the change as a priority update on the call's stream, in order with the request messages, and gives the request stream and the request message streams opened after it the new priority as it does. Changes made while that stream is blocked go out as one, the latest, once it is free. A client-streaming or bidirectional call takes changes until `close_send` or `finish`, and ignores later ones. A server-streaming call normally finishes its request stream with its message, so its `set_priority` does nothing. To change its priority, make the call with `.priority_updates()` or `CallOptions::with_priority_updates()`: the call then keeps its request stream open after its message, finishes it when the response ends cleanly, and resets it if the call fails or is dropped. That costs an open request stream for the whole call, and a reader of it on the server. Servers of TrevRPC 1.14 and earlier wait for the end of the request stream before they run a server-streaming call, so don't use the option against them. Only native QUIC and QMux send updates; over other transports `set_priority` does nothing.

Native QUIC, HTTP/3 and WebTransport map priorities onto Quinn's stream priorities, and QMux onto its own, which, like Quinn's, sends the highest first and lets streams of one priority take turns; HTTP/1.1 and HTTP/2 ignore them.

### Message codecs

A codec turns the messages of a call into bytes and back. `trevrpc::codec::Prost`, for `prost` messages, is the default. `trevrpc::codec::Buffa`, behind the `trevrpc` crate's `buffa` feature, carries [`buffa`](https://github.com/anthropics/buffa) messages: generate the messages with `buffa` and the services with `protoc-gen-trevrpc-rust`'s `codec=buffa`, which also maps the well-known types to `buffa-types`. The generated code passes its codec to every call and route, and the types that take one (`ResponseStream<T, C>`, `RequestSender<T, C>`, the call shapes) default it to `Prost`. Both libraries encode the same protobuf, so their clients and servers talk to each other and to every other runtime, and one server can host services of both.

Editions files (editions 2023 and 2024) need `codec=buffa`: `buffa` reads them, with proto2 and proto3 files, up to edition 2024, but `prost` (`prost-build`) reads files only as proto2 or proto3. `protoc-gen-trevrpc-rust` declares to `protoc` and `buf` that it supports the editions from proto2 to 2024, and itself refuses an editions file it is asked to generate with `codec=prost`, the default, naming the file and saying to use `codec=buffa`, instead of generating services for messages that cannot exist. Delimited (group-encoded) fields, explicit and implicit presence, open and closed enums, and edition 2024's `import option`, `export` and `local` change nothing in the services, which name the messages and read the `(trevrpc.method)` and `buf.validate` options only. `trevrpc generate --rust --rust-opt codec=buffa` generates both the messages and the services of editions files.

With `views=true` as well, the generated code decodes messages as buffa's zero-copy view handles: handlers receive `trevrpc::codec::BuffaViewHandle<Req>` (`ReqOwnedView`) and clients `BuffaViewHandle<Res>`, through `trevrpc::codec::BuffaView<M>`. A view reads strings, bytes and nested messages from the received message in place, through accessors such as `request.message()`, and keeps the buffer it arrived in alive while it lives. Messages are still sent owned.

A route receives each request message as a `trevrpc::Bytes` slice of the buffer it was read into, without a copy, and so do views and owned messages whose `bytes` fields are `Bytes`. Keeping one alive after the call keeps that whole buffer alive, which can be larger than the message: copy what you keep, such as with `to_owned_message()` on a view or `Bytes::copy_from_slice`.

Another protobuf library plugs in by implementing `codec::Encode<M>` and `codec::Decode<M>` (and `codec::Name<M>` for status details) for its messages on a codec type of its own.

### Compressed messages

`ChannelConfig::with_compression` and `ServerOptions::with_compression` let messages travel compressed with zstd dictionaries trained on them; see [Compression](Compression.md). Generated code passes each method's message types (`Call::message_types`, `RouteOptions::with_message_types`), which pick the dictionaries.

Methods marked `COMPRESSION_STREAM` in the schema also use [stream compression](Compression.md#stream-compression), which needs no configuration: the generated code passes `Call::compress_stream` and `RouteOptions::with_compress_stream` with a `CompressStream` value. `ServerOptions::with_stream_compression_memory` and `ChannelConfig::with_stream_compression_memory` bound the memory its contexts hold (0 turns it off), and `RequestContext::stream_compressed_requests_received()` counts a call's requests that arrived stream-compressed. Clients compress requests [optimistically](Protocol-and-Wire-Format.md#optimistic-stream-compression); a server without the memory refuses the call after its authorizer but before its handler runs, and the client replays it transparently (authorizers run again for the replay, so they must be free of side effects), keeping up to 1 MiB of each call's requests from the channel's budget until the server answers.

Methods marked `COMPRESSION_MESSAGE` (or `COMPRESSION_STREAM`) also [compress messages without a dictionary](Compression.md#compression-without-a-dictionary), with nothing to configure: the generated code passes `Call::compress` and `RouteOptions::with_compress` with a `CompressMessages` value, and `RequestContext::plain_compressed_requests_received()` counts a call's requests that arrived that way. Every connection, each pooled QUIC connection included, offers it until the server answers, which adds about 4 bytes in each direction to its first call; servers accept it on every route.

## Statuses and Errors

Failures are `trevrpc::Error`: `Error::Status(Status)` for RPC statuses, plus encode, decode, frame-size, and transport variants. Decode failures are reported as `InvalidArgument`, unknown methods as `Unimplemented`, and oversized frames as `ResourceExhausted`.

A caller never gets the message of an `Internal` status: the server answers every call that ends with one, whether the handler returned it or the server made it of an error, a panic or a protocol failure, with `Internal` and the message `trevrpc::server::INTERNAL_SERVER_ERROR` (`internal server error`), as the Go server does, and keeps the original in `RpcFinished::error` and the `ERROR` event it logs. So `Status::internal("could not load user")` tells the caller nothing, and the logs no more than it says. Put the cause in the message of a status whose code fits what the caller may do about it, such as `Status::unavailable(format!("load user: {error}"))` when it may retry, knowing that message reaches the caller; an `Internal` status's message reaches only the server's logs, so it may hold the details. Statuses of other codes reach the caller as they are.

A status can carry [details](Protocol-and-Wire-Format.md#status-message): protobuf messages that describe the failure in more depth. `Detail::new(type_name, bytes)` or `Detail::from_message(&trevrpc::codec::Prost, &message)` (for messages that implement `prost::Name`, or `buffa::MessageName` with `codec::Buffa`) makes one, `Status::with_details` attaches them, and `status.find_detail("buf.validate.Violations")` returns the first detail of a type, which `detail.decode::<Violations>(&trevrpc::codec::Prost)` decodes.

The standard `google.rpc.RetryInfo` detail, which tells a client when to retry, needs no googleapis dependency: `status.with_retry_delay(duration)` attaches it (replacing any `RetryInfo` the status had and keeping its other details), and `status.retry_delay()` returns the delay of the first well-formed one, or `None`; `Error::retry_delay()` does the same for a client's error. The [rate-limit interceptor](#rate-limiting) sends it.

```rust
return Err(Status::unavailable("busy").with_retry_delay(Duration::from_secs(5)));

// On the client:
if let Some(delay) = error.retry_delay() {
    tokio::time::sleep(delay).await; // or show "try again in 5 s"
}
```

## Rate Limiting

`trevrpc::server::RateLimit` is an `Interceptor` that limits calls with a token bucket for each method and client; [Operations, Limits, and Security](Operations-Limits-and-Security.md#rate-limiting) explains what it limits and why it is an interceptor. `RatePolicy::new(requests, window)` is a bucket of `requests` tokens that refills at `requests` per `window`:

```rust
use std::time::Duration;
use trevrpc::server::{RateLimit, RateLimitOptions, RatePolicy};

server.add_interceptor(RateLimit::new(
    RateLimitOptions::new()
        // Policies are by full method name.
        .with_policy("/example.auth.Auth/Login", RatePolicy::new(5, Duration::from_secs(60)))
        // Every other method; without a default they are unlimited.
        .with_default(RatePolicy::new(100, Duration::from_secs(1))),
));
```

- Each method has a bucket of its own for every client, even when methods share a policy. A client starts with a full bucket, so it may burst `requests` calls.
- The client is `RequestContext::remote_addr()`: IPv4 addresses (and IPv4-mapped IPv6 addresses) singly, IPv6 addresses grouped by their first `with_ipv6_prefix` bits (default 64). It is the real client behind a proxy only once `TcpFallback::with_trusted_proxies` or the trusted prefixes of `QuicEndpoint::server` are set up; otherwise every client behind the proxy shares one bucket. Calls whose address is not known share one bucket per method. `with_key(|context| ...)` replaces the address with your own key, such as the user an authorizer put in `context.extensions()` or an API key from the metadata, and the IPv6 prefix is then unused.
- At most `with_max_buckets` buckets (default 10,000) are kept; when they are used up, the one used longest ago is replaced. The table is split into shards with a lock each, and there is no background task to run.
- A call that finds its bucket empty fails with `ResourceExhausted`, without running the handler or later interceptors, and a `google.rpc.RetryInfo` detail holding the time until one token is available, rounded up to a millisecond. Clients read it with `retry_delay()`. Add the interceptor before ones whose work a rejected call should not cost, or after a tracing interceptor that should see the rejection.
- `with_clock` injects a clock for tests. `RatePolicy::new` and `RateLimit::new` panic on invalid settings, such as a policy with no requests or a method name that is not `/<service>/<method>`.

## Request Validation

The `validate=true` option of `protoc-gen-trevrpc-rust` checks request messages against their [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules with the separate crate `trevrpc-protovalidate`, so `trevrpc` itself does not depend on protovalidate or CEL. Generate with `buf/validate/validate.proto` on the include path, from descriptors that keep extension options (`protoc`, `buf`, or `code_generator_request` with `protox`), and depend on `trevrpc-protovalidate`.

- Methods whose request type carries rules, directly or in a message it holds, check each request message; the others are generated as without the option and cost nothing.
- A request that breaks its rules fails with `InvalidArgument` and a `buf.validate.Violations` detail, which lists at most `MAX_DETAIL_VIOLATIONS` (100) violations; the message names the first and counts the rest. On a streaming route, the request message that breaks them fails the stream's item, as a message that does not decode does.
- Validation runs on the request's encoded bytes with prost-protovalidate's runtime engine, which enforces CEL rules like protovalidate in every language, so a Go and a Rust server reject the same requests. Each generated file embeds the descriptors of the request types it validates and the files they import, so the request types need no `prost-reflect` support. Validation runs inline on the task serving the call, as decoding does, so keep rules cheap to evaluate.
- The generated registration compiles the rules, and panics on a rule that cannot compile. A rule that only fails to evaluate for some values, such as a division by a field that is 0 by default, fails only the requests it cannot evaluate, with `Internal`. A rule that names a field the message lacks does not compile, since prost-protovalidate type-checks rules, unless it names the field through an operand whose type it does not check, such as `dyn(this)`: prost-protovalidate reports that rule only when it evaluates it, so it fails every request of its type. To make it visible at startup, registration logs a `tracing` warning once for each request type whose rules cannot be evaluated for an empty message; for a rule that only fails on default values, the warning is expected.
- A check decodes the request a second time and costs several times what decoding it does: about 2 µs per message for a typical request with standard rules, and 11 µs with CEL rules too, which can take most of the throughput of streams of small messages. See [Request validation](Benchmarks.md#request-validation) in the benchmarks.

### Checking requests before sending them

A generated client also checks its requests, when it opts in with `with_validation()`:

```rust
let client = NumberServiceClient::new(channel).with_validation();
```

- Each request message of the methods whose request type carries rules is checked, with the same engine and the same rules as the server, before it is sent, so a request that breaks them fails with `InvalidArgument` and the `buf.validate.Violations` detail without a round trip. That covers the request of a unary or server-streaming call, and each message passed to `send()` of a client-streaming or bidirectional call: the send returns the error without sending the message, and the call stays open for the next one. The messages of `send_all(stream)` are checked as they are taken from the stream, and one that breaks the rules fails the stream, which cancels the call.
- `with_validation()` compiles the rules and panics on one that cannot compile. Clones of the client share the checks. Methods whose request type has no rules are not checked and cost nothing, and a client without `with_validation()` pays nothing at all.
- The check runs on the encoded request, inline on the task that makes the call or sends the message. `Call::request_check` and `trevrpc::client::RequestCheck` are the runtime half, for checks that are not protovalidate's.
- Checking on the client saves a round trip, but servers should still check requests: other clients can skip it. The [Go](Go-Guide.md#request-validation), [JavaScript](JavaScript-Guide.md#request-validation), [Python](Python-Guide.md#request-validation) and [Kotlin](Kotlin-Guide.md#request-validation) clients can check requests too.

### Checking a message in tests

`MessageValidator::validate_message(&message)` checks one message as the server checks a request of its type, and returns the `Status` the call would fail with, or `Ok(())`. Build the `MessageValidator` from the descriptors of your protos, as the generated code does:

```rust
let validator = trevrpc_protovalidate::Validator::from_descriptor_set(DESCRIPTOR_SET);
let status = validator
    .message("acme.v1.AddRequest")
    .validate_message(&AddRequest::default())
    .unwrap_err();
assert_eq!(status.code(), Code::InvalidArgument);
```

## Development

See [Development](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/README.md#development) in `trevrpc-rust/README.md` and [Local Development](Local-Development.md).
