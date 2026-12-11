# TrevRPC

[![check](https://trev.zip/llc/TrevRPC/actions/workflows/check.yaml/badge.svg?branch=main&logo=forgejo&logoColor=%23bac2de&label=check&labelColor=%23313244)](https://trev.zip/llc/TrevRPC/actions?workflow=check.yaml)
[![vulnerable](https://trev.zip/llc/TrevRPC/actions/workflows/vulnerable.yaml/badge.svg?branch=main&logo=forgejo&logoColor=%23bac2de&label=vulnerable&labelColor=%23313244)](https://trev.zip/llc/TrevRPC/actions?workflow=vulnerable.yaml)
[![android](https://trev.zip/llc/TrevRPC/actions/workflows/android.yaml/badge.svg?branch=main&logo=android&logoColor=%23bac2de&label=android&labelColor=%23313244)](https://trev.zip/llc/TrevRPC/actions?workflow=android.yaml)
[![safari](https://trev.zip/llc/TrevRPC/actions/workflows/safari.yaml/badge.svg?branch=main&logo=safari&logoColor=%23bac2de&label=safari&labelColor=%23313244)](https://trev.zip/llc/TrevRPC/actions?workflow=safari.yaml)
[![ios](https://trev.zip/llc/TrevRPC/actions/workflows/ios.yaml/badge.svg?branch=main&logo=apple&logoColor=%23bac2de&label=ios&labelColor=%23313244)](https://trev.zip/llc/TrevRPC/actions?workflow=ios.yaml)
[![nixpkgs](https://nix-shield.trev.zip/?url=https://trev.zip/llc/TrevRPC/raw/branch/main/flake.lock&input=nixpkgs&logoColor=%23bac2de&labelColor=%23313244&color=%235277C3)](https://nixos.org/)

[![erlang](<https://shields.trev.zip/badge/dynamic/regex?url=https://trev.zip/llc/TrevRPC/raw/branch/main/trevrpc-erlang/rebar.config&search=minimum_otp_vsn,%20%22(.*)%22&replace=%3E%3D%241&logo=erlang&logoColor=%23bac2de&label=version&labelColor=%23313244&color=%23A90533>)](https://www.erlang.org/downloads)
[![go](<https://shields.trev.zip/badge/dynamic/regex?url=https://trev.zip/llc/TrevRPC/raw/branch/main/trevrpc-go/go.mod&search=go%20(.*)&replace=%3E%3D%241&logo=go&logoColor=%23bac2de&label=version&labelColor=%23313244&color=%2300ADD8>)](https://go.dev/doc/devel/release)
[![javascript](https://shields.trev.zip/badge/dynamic/json?url=https://trev.zip/llc/TrevRPC/raw/branch/main/trevrpc-js/package.json&query=%24.engines.node&logo=javascript&logoColor=%23bac2de&label=version&labelColor=%23313244&color=%23F7DF1E)](https://nodejs.org/en/about/previous-releases)
[![kotlin](https://shields.trev.zip/badge/dynamic/toml?url=https%3A%2F%2Ftrev.zip%2Fllc%2FTrevRPC%2Fraw%2Fbranch%2Fmain%2Ftrevrpc-kotlin%2Fgradle%2Flibs.versions.toml&query=%24.versions.minimum-kotlin&prefix=%3E%3D&logo=kotlin&logoColor=%23bac2de&label=version&labelColor=%23313244&color=%237F52FF)](https://kotlinlang.org/docs/releases.html)
[![python](https://shields.trev.zip/badge/dynamic/toml?url=https%3A%2F%2Ftrev.zip%2Fllc%2FTrevRPC%2Fraw%2Fbranch%2Fmain%2Ftrevrpc-py%2Fpyproject.toml&query=%24.project.requires-python&logo=python&logoColor=%23bac2de&label=version&labelColor=%23313244&color=%233776AB)](https://devguide.python.org/versions/)
[![rust](https://shields.trev.zip/badge/dynamic/toml?url=https%3A%2F%2Ftrev.zip%2Fllc%2FTrevRPC%2Fraw%2Fbranch%2Fmain%2Ftrevrpc-rust%2FCargo.toml&query=%24.package.rust-version&prefix=%3E%3D&logo=rust&logoColor=%23bac2de&label=version&labelColor=%23313244&color=%23D34516)](https://releases.rs/)

[![hex.pm](https://shields.trev.zip/hexpm/v/trevrpc?logo=erlang&logoColor=%23bac2de&labelColor=%23313244&color=%23A90533)](https://hex.pm/packages/trevrpc)
[![pkg.go.dev](https://shields.trev.zip/badge/dynamic/json?url=https%3A%2F%2Fpkg.go.dev%2Fv1beta%2Fpackage%2Ftrev.zip%2Fllc%2Ftrevrpc%2Ftrevrpc-go&query=%24.version&logo=go&logoColor=%23bac2de&label=pkg.go.dev&labelColor=%23313244&color=%2300ADD8)](https://pkg.go.dev/trev.zip/llc/trevrpc/trevrpc-go)
[![npm](https://shields.trev.zip/npm/v/%40trevrpc%2Ftrevrpc-js?logo=npm&logoColor=%23bac2de&labelColor=%23313244&color=%23F7DF1E)](https://www.npmjs.com/package/@trevrpc/trevrpc-js)
[![maven-central](https://shields.trev.zip/maven-central/v/zip.trev.trevrpc/core?strategy=highestVersion&logo=apachemaven&logoColor=%23bac2de&labelColor=%23313244&color=%237F52FF)](https://central.sonatype.com/search?namespace=zip.trev.trevrpc)
[![pypi](https://shields.trev.zip/pypi/v/trevrpc?logo=pypi&logoColor=%23bac2de&labelColor=%23313244&color=%233776AB)](https://pypi.org/project/trevrpc/)
[![crates.io](https://shields.trev.zip/crates/v/trevrpc?labelColor=%23313244&color=%23D34516)](https://crates.io/crates/trevrpc)

Protobuf RPC over QUIC, HTTP/3 & WebTransport, with TCP fallbacks, for Go, Rust, JavaScript, Kotlin, Erlang, and Python

TrevRPC is an RPC framework like gRPC, but built on QUIC instead of HTTP/2. Write a protobuf service, generate
typed clients and servers, and call it from native apps, browsers, and Android. Each RPC gets its own QUIC
stream, so a lost packet stalls only the call it belongs to, and methods marked unreliable can send their
messages as QUIC datagrams.

> [!NOTE]
> The TrevRPC runtimes and code generators share one version, and runtimes of the same version are compatible with each
> other: `trevrpc-rust` 1.14.1 works with `trevrpc-go` 1.14.1, `trevrpc-js` 1.14.1, `trevrpc-kotlin` 1.14.1,
> `trevrpc-erlang` 1.14.1, `trevrpc-py` 1.14.1, and `trevrpc-swift` 1.14.1. Compatibility across different versions
> isn't guaranteed yet; that's a milestone for 2.0. The QMux packages and the integrations (OpenTelemetry,
> protovalidate, Effect) have versions of their own. TrevRPC speaks its own protocol and is not wire-compatible with
> gRPC, gRPC-Web, or Connect. See [current limitations](https://trev.zip/llc/TrevRPC/wiki/Current-Limitations).

## features

- unary, client-streaming, server-streaming, and bidirectional-streaming RPCs
- per-call deadlines and cancellation, request metadata, response headers and trailing metadata, and canonical
  status codes
- [connection metadata](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#connection-metadata):
  metadata such as a bearer token is set once on a channel, then sent in full once per connection and by ID
  after that
- [unreliable methods](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#datagram-messages)
  that send messages as QUIC datagrams, and fall back to the stream wherever datagrams are unavailable
- [zstd compression](https://trev.zip/llc/TrevRPC/wiki/Compression) with dictionaries trained on your own
  messages, and stream compression that compresses each message of a stream against the ones before it, both
  negotiated per connection
- one UDP port for native QUIC, HTTP/3, and WebTransport, and one TCP port for every fallback
- reconnecting client channels that race QUIC against TCP and fall back when UDP is blocked; RPCs are never
  retried, and a handler never runs twice for one call
- server limits, authorization hooks, interceptors, metrics, diagnostics, and graceful shutdown
- a [rate-limit interceptor](https://trev.zip/llc/TrevRPC/wiki/Operations-Limits-and-Security#rate-limiting)
  for every server, with IPv6 clients grouped by prefix, whose rejections carry a `google.rpc.RetryInfo` delay
  that every client reads
- [OpenTelemetry](https://opentelemetry.io/) metrics and tracing for every server
- [protovalidate](https://github.com/bufbuild/protovalidate) request validation with CEL rules for every server,
  whose violations every client reads from the status's details, and for every client but Swift's
  ([#987](https://trev.zip/llc/TrevRPC/issues/987)), which check requests before sending them; Kotlin's checks
  protobuf-java messages, and protobuf-javalite ones are [#999](https://trev.zip/llc/TrevRPC/issues/999)
- built for deployment: certificates from ACME (TLS-ALPN-01 on the TCP port), PROXY protocol from TCP and UDP
  load balancers, QUIC address validation with Retry, and other HTTP content served from the same ports
- development certificates that browsers trust by hash, so local WebTransport needs no trusted CA
- a shared wire format pinned by golden vectors, and an [interop](interop) suite that tests every client
  against every server over every transport it speaks

## support

Servers are written in Go, Rust, or Erlang. Clients prefer QUIC and fall back to TCP for networks that block UDP
and browsers without WebTransport.

| runtime                                         | server                                                    | client       | client fallback                     |
| ----------------------------------------------- | --------------------------------------------------------- | ------------ | ----------------------------------- |
| [Go](trevrpc-go)                                | native QUIC, HTTP/3, WebTransport, and every TCP fallback | native QUIC  | QMux over TLS                       |
| [Rust](trevrpc-rust)                            | native QUIC, HTTP/3, WebTransport, and every TCP fallback | native QUIC  | QMux over TLS                       |
| [JavaScript](trevrpc-js) (browser)              | —                                                         | WebTransport | QMux over WebSocket                 |
| [Kotlin](trevrpc-kotlin) (Android)              | —                                                         | HTTP/3       | HTTP/2 (Cronet's built-in fallback) |
| [Erlang](trevrpc-erlang), with Gleam and Elixir | native QUIC, HTTP/3, WebTransport, and every TCP fallback | native QUIC  | QMux over TLS                       |
| [Python](trevrpc-py) (asyncio)                  | —                                                         | native QUIC  | QMux over TLS                       |
| [Swift](trevrpc-swift) (iOS, early)             | —                                                         | native QUIC  | QMux over TLS                       |

The browser client is supported on Chromium, Firefox, and Safari with every server. See
[TCP fallback](https://trev.zip/llc/TrevRPC/wiki/TCP-Fallback) for how the fallbacks are served and chosen.

## example

Define a service:

```proto
syntax = "proto3";

package example.greeter;

service Greeter {
  rpc SayHello(HelloRequest) returns (HelloReply);
}

message HelloRequest { string name = 1; }
message HelloReply { string message = 1; }
```

Serve it over native QUIC, HTTP/3, and WebTransport on UDP port 50051, and every fallback on TCP port 50051:

<details open>
<summary>Go</summary>

```go
type greeterService struct{}

func (greeterService) SayHello(_ context.Context, r *greeter.HelloRequest) (*greeter.HelloReply, error) {
	return &greeter.HelloReply{Message: "hello, " + r.Name}, nil
}

server := trevrpc.NewServer()
options := server.Options()
options.EnableHTTP = true         // HTTP/3 and HTTP/2, for Android
options.EnableWebTransport = true // WebTransport and QMux over WebSocket, for browsers
options.WebTransportAdmission = trevrpc.SameOriginAdmission("https://example.com")
server.SetOptions(options)
greeter.RegisterGreeterServer(server, greeterService{})

// Binds the UDP port and, by default, the TCP port of the same number.
listener, err := trevrpc.Listen("0.0.0.0:50051", server, trevrpc.ListenOptions{
	TLSConfig: &tls.Config{Certificates: []tls.Certificate{certificate}},
})
if err != nil {
	return err
}
defer listener.Close()
return listener.Serve(ctx)
```

</details>

<details>
<summary>Rust</summary>

```rust
struct GreeterService;

#[trevrpc::async_trait]
impl greeter::Greeter for GreeterService {
    async fn say_hello(
        &self,
        _ctx: trevrpc::server::RequestContext,
        request: greeter::HelloRequest,
    ) -> Result<greeter::HelloReply, trevrpc::Status> {
        Ok(greeter::HelloReply { message: format!("hello, {}", request.name) })
    }
}

let mut server = trevrpc::server::Server::new();
server.set_options(
    trevrpc::server::ServerOptions::new()
        .with_http_enabled(true) // HTTP/3 and HTTP/2, for Android
        .with_webtransport_enabled(true) // WebTransport and QMux over WebSocket, for browsers
        .with_webtransport_allowed_origins(["https://example.com"]),
);
greeter::register_greeter(&mut server, GreeterService);

// rustls on the crypto provider trevrpc's features pick, rind by default; see trevrpc::crypto.
let tls = trevrpc::crypto::server_config_builder()
    .with_no_client_auth()
    .with_single_cert(certs, key)?;
let addr = "[::]:50051".parse()?;
let endpoint = trevrpc::udp::QuicEndpoint::server(server.quic_config(tls.clone())?, addr, [])?;
// TCP is opt-in in Rust.
let tcp = trevrpc::tcp::TcpFallback::new(
    tokio::net::TcpListener::bind(addr).await?,
    server.tcp_tls_config(tls),
);
let shutdown = async {
    let _ = tokio::signal::ctrl_c().await;
};
server.serve_with_tcp(endpoint, tcp, shutdown).await?;
```

</details>

<details>
<summary>Erlang</summary>

```erlang
-module(greeter_service).
-behaviour(example_greeter_greeter).
-export([say_hello/2]).

say_hello(#{name := Name}, _Call) ->
    {ok, #{message => <<"hello, ", Name/binary>>}}.
```

```erlang
%% Binds the UDP port and, by default, the TCP port of the same number.
{ok, Server} = trevrpc_server:start_link(#{
    port => 50051,
    certfile => "cert.pem",
    keyfile => "key.pem",
    % HTTP/3 and HTTP/2, for Android
    http => true,
    % WebTransport and QMux over WebSocket, for browsers
    webtransport => true,
    webtransport_admission => trevrpc_admission:same_origin([<<"https://example.com">>]),
    routes => example_greeter_greeter:routes(greeter_service)
}).
```

</details>

<details>
<summary>Gleam</summary>

```gleam
let routes =
  greeter_trevrpc.routes(
    greeter_trevrpc.Handlers(say_hello: fn(request, _call) {
      Ok(HelloReply(message: "hello, " <> request.name))
    }),
  )

// Binds the UDP port and, by default, the TCP port of the same number.
let config =
  server.Config(
    ..server.config(50_051, "cert.pem", "key.pem", routes),
    // HTTP/3 and HTTP/2, for Android
    http: True,
    // WebTransport and QMux over WebSocket, for browsers
    webtransport: True,
    webtransport_origins: ["https://example.com"],
  )
let assert Ok(server) = server.start(config)
```

</details>

<details>
<summary>Elixir</summary>

```elixir
defmodule GreeterService do
  @behaviour Example.Greeter.Greeter

  @impl true
  def say_hello(%{name: name}, _call), do: {:ok, %{message: "hello, " <> name}}
end

# Binds the UDP port and, by default, the TCP port of the same number.
{:ok, server} =
  :trevrpc_server.start_link(%{
    port: 50051,
    certfile: ~c"cert.pem",
    keyfile: ~c"key.pem",
    # HTTP/3 and HTTP/2, for Android
    http: true,
    # WebTransport and QMux over WebSocket, for browsers
    webtransport: true,
    webtransport_admission: :trevrpc_admission.same_origin(["https://example.com"]),
    routes: Example.Greeter.Greeter.routes(GreeterService)
  })
```

</details>

And call it from any client:

<details open>
<summary>Go</summary>

```go
// Native QUIC, falling back to QMux over TLS.
channel, err := trevrpc.Dial(ctx, "example.com:50051", trevrpc.DialOptions{TLSConfig: tlsConfig})
if err != nil {
	return err
}
defer channel.Close()

client := greeter.NewGreeterClient(channel, trevrpc.WithTimeout(5*time.Second))
reply, err := client.SayHello(ctx, &greeter.HelloRequest{Name: "TrevRPC"})
```

</details>

<details>
<summary>Rust</summary>

```rust
// Native QUIC, falling back to QMux over TLS.
let channel = trevrpc::client::Channel::builder("https://example.com:50051")?
    .connect()
    .await?;

let client = greeter::GreeterClient::with_default_call_options(
    channel.clone(),
    trevrpc::client::CallOptions::new().with_timeout(Duration::from_secs(5)),
);
let reply = client
    .say_hello(&greeter::HelloRequest { name: "TrevRPC".into() })
    .await?;
```

</details>

<details>
<summary>JavaScript (browser)</summary>

```ts
import { connect, createClient } from "@trevrpc/trevrpc-js";
import { Greeter } from "./gen/greeter_pb.js";

// WebTransport, falling back to QMux over WebSocket.
const channel = await connect("https://example.com:50051/trevrpc");

const client = createClient(Greeter, channel, { timeoutMs: 5_000 });
const reply = await client.sayHello({ name: "TrevRPC" });
```

</details>

<details>
<summary>Kotlin (Android)</summary>

```kotlin
// HTTP/3 through Cronet, falling back to HTTP/2.
val origin = "https://example.com:50051"
val engine = CronetEngine.Builder(context).enableQuic(true).addTrevRpcQuicHint(origin).build()
val channel = CronetRpcChannel.create(engine, origin, Executors.newSingleThreadExecutor())

val client = GreeterClient(channel, CallOptions(timeout = 5.seconds))
val reply = client.sayHello(HelloRequest.newBuilder().setName("TrevRPC").build())
```

</details>

<details>
<summary>Erlang</summary>

```erlang
%% Native QUIC, falling back to QMux over TLS.
{ok, Channel} = trevrpc_channel:connect(#{host => "example.com", port => 50051}, 5000),

{ok, #{message := Message}, _Trailers} =
    example_greeter_greeter:say_hello(Channel, #{name => <<"TrevRPC">>}, #{timeout => 5000}).
```

</details>

<details>
<summary>Gleam</summary>

```gleam
// Native QUIC, falling back to QMux over TLS.
let assert Ok(channel) =
  channel.connect(channel.config("example.com", 50_051), 5000)

let options = client.Options(..client.options(), timeout: Some(5000))
let request = HelloRequest(name: "TrevRPC")
let assert Ok(reply) = greeter_trevrpc.say_hello(channel, request, options)
```

</details>

<details>
<summary>Elixir</summary>

```elixir
# Native QUIC, falling back to QMux over TLS.
{:ok, channel} = :trevrpc_channel.connect(%{host: ~c"example.com", port: 50051}, 5000)

{:ok, %{message: message}, _trailers} =
  Example.Greeter.Greeter.say_hello(channel, %{name: "TrevRPC"}, %{timeout: 5000})
```

</details>

<details>
<summary>Python</summary>

```python
# Native QUIC, falling back to QMux over TLS.
async with trevrpc.Channel("example.com:50051") as channel:
    client = GreeterClient(channel)
    reply = await client.say_hello(HelloRequest(name="TrevRPC"), timeout=5)
```

</details>

Runnable greeter servers and clients are in [`trevrpc-go/examples`](trevrpc-go/examples) and
[`trevrpc-rust/examples`](trevrpc-rust/examples). [Getting started](https://trev.zip/llc/TrevRPC/wiki/Getting-Started)
covers code generation, and the runtime guides cover streaming calls and the rest of each API.

## using

Each runtime has a library and a `protoc` plugin that generates code from your services. JavaScript uses the
service descriptors that protobuf-es generates instead, and an optional plugin that generates faster message
codecs.

| runtime                                          | library                                                         | code generation                                                                      |
| ------------------------------------------------ | --------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| [Go](trevrpc-go#packages)                        | `go get trev.zip/llc/trevrpc/trevrpc-go`                        | `protoc-gen-trevrpc-go`                                                              |
| [Rust](trevrpc-rust#packages)                    | `cargo add trevrpc`                                             | `protoc-gen-trevrpc-rust`                                                            |
| [JavaScript](trevrpc-js#packages)                | `npm install @trevrpc/trevrpc-js @bufbuild/protobuf`            | protobuf-es's `protoc-gen-es`, and optionally `@trevrpc/protoc-gen-trevrpc-js`       |
| [Kotlin](trevrpc-kotlin#packages)                | `zip.trev.trevrpc:core` and `zip.trev.trevrpc:transport-cronet` | `protoc-gen-trevrpc-kotlin`                                                          |
| [Erlang, Gleam, Elixir](trevrpc-erlang#packages) | `trevrpc` on Hex                                                | `protoc-gen-trevrpc-erlang`, `protoc-gen-trevrpc-gleam`, `protoc-gen-trevrpc-elixir` |
| [Python](trevrpc-py#installing)                  | `pip install trevrpc`                                           | protobuf-py's `protoc-gen-py`, and `protoc-gen-trevrpc-py`                           |
| [Swift](trevrpc-swift#installing)                | `trevrpc-swift` from `github.com/trev-zip/trevrpc-swift`        | the `TrevRPCGenerator` build plugin, or `protoc-gen-trevrpc-swift`                   |

Each runtime's README lists every package it publishes, with how to install it, including the add-ons for
OpenTelemetry, request validation, and Effect.

### nix

each language's package provides its `protoc` plugin:

```sh
nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-go
nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-rust
nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-js
nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-kotlin
nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-erlang   # protoc-gen-trevrpc-erlang, -gleam and -elixir
nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-py
nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-swift   # Linux; protoc-gen-trevrpc-swift and protoc-gen-swift
```

### download

https://trev.zip/llc/TrevRPC/releases

[`trevrpc`](cli), which generates every language's code without protoc or buf, has static Linux executables on its
`cli/v*` releases.

## documentation

the [wiki](https://trev.zip/llc/TrevRPC/wiki) has the full documentation:

- [getting started](https://trev.zip/llc/TrevRPC/wiki/Getting-Started): define a service, generate code, and run
  a server and client
- runtime guides: [Go](https://trev.zip/llc/TrevRPC/wiki/Go-Guide),
  [Rust](https://trev.zip/llc/TrevRPC/wiki/Rust-Guide),
  [JavaScript](https://trev.zip/llc/TrevRPC/wiki/JavaScript-Guide),
  [Kotlin](https://trev.zip/llc/TrevRPC/wiki/Kotlin-Guide),
  [Erlang, Gleam, and Elixir](https://trev.zip/llc/TrevRPC/wiki/Erlang-Guide), and
  [Python](https://trev.zip/llc/TrevRPC/wiki/Python-Guide)
- transports: [HTTP/3 and HTTP/2](https://trev.zip/llc/TrevRPC/wiki/HTTP3),
  [WebTransport](https://trev.zip/llc/TrevRPC/wiki/WebTransport), and
  [TCP fallback](https://trev.zip/llc/TrevRPC/wiki/TCP-Fallback)
- [protocol and wire format](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format)
- [operations, limits, and security](https://trev.zip/llc/TrevRPC/wiki/Operations-Limits-and-Security)
- [benchmarks](https://trev.zip/llc/TrevRPC/wiki/Benchmarks)

## contributing

see [CONTRIBUTING.md](CONTRIBUTING.md) for requirements and getting started
