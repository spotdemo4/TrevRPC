# WebTransport

WebTransport is the transport for browsers: `@trevrpc/trevrpc-js` carries the same TrevRPC frames over the browser WebTransport API. Go, Rust and Erlang servers accept it on the same UDP port as native QUIC. Generated services, call options, metadata, deadlines, statuses, and server limits behave the same at the TrevRPC layer.

Where WebTransport is missing or UDP is blocked, the same client falls back to QMux over WebSocket on the server's TCP listener; see [TCP Fallback](TCP-Fallback.md). Both browser transports share the server's admission policy.

WebTransport support is transport support only; it does not make TrevRPC compatible with gRPC-Web or Connect.

## Support

| Side                                     | Support                                                                                                                                                    |
| ---------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Browser client (JS)                      | Chromium, Firefox, and Safari with the Go, Rust, and Erlang servers, over WebTransport with QMux over WebSocket as the fallback                            |
| Safari                                   | WebTransport and the WebSocket fallback with the Go, Rust, and Erlang servers, tested by the `safari` CI workflow.                                         |
| Go server                                | Opt-in: `ServerOptions.EnableWebTransport` (WebTransport over HTTP/3, and QMux over WebSocket on the TCP listener)                                         |
| Rust server                              | Opt-in: `ServerOptions::with_webtransport_enabled(true)`; admission is checked on every CONNECT and WebSocket upgrade                                      |
| Erlang server                            | Opt-in: `webtransport => true`, with `webtransport_admission`; see the [Erlang Guide](Erlang-Guide.md#browsers). Tested with Chromium, Firefox, and Safari |
| Go, Rust, Erlang, Kotlin, Python clients | None; they use native QUIC or HTTP/3                                                                                                                       |

## Wire Model

WebTransport runs over HTTP/3 and opens one bidirectional WebTransport stream per RPC. The bytes inside are the TrevRPC frames from [Protocol and Wire Format](Protocol-and-Wire-Format.md). The URL path (`/trevrpc` by default) is not a TrevRPC route: services and methods are routed from the `RpcRequest` frame.

WebTransport negotiates `h3`, not `trevrpc/1`, and carries the TrevRPC version as the WebTransport protocol `trevrpc-1`: the browser client offers it through the `protocols` option, every server selects it in `WT-Protocol`, and a CONNECT that offers protocols but not `trevrpc-1` gets `400`. Browsers without the `protocols` option (Chrome before 143, Firefox before 155) send no offer and are treated as version 1. See [Wire Version](Protocol-and-Wire-Format.md#wire-version).

Directions marked unreliable send their streamed messages as WebTransport session datagrams, each tagged with the call's flow ID; see [Datagram Messages](Protocol-and-Wire-Format.md#datagram-messages). The browser client uses `datagrams.maxDatagramSize` to decide which messages fit and sends the rest on the stream. Directions marked droppable will send each message on a unidirectional WebTransport stream of its own; see [Message Streams](Protocol-and-Wire-Format.md#message-streams).

A server that accepts both native QUIC and WebTransport advertises both ALPN values and dispatches on the negotiated protocol; `trevrpc.Listen` (Go) and `Server::quic_config` (Rust) do this for you.

The WebSocket fallback instead carries QMux (`qmux-02.trevrpc-1`, which is also the WebSocket subprotocol) over a WebSocket on the TCP listener, at the same path; see [TCP Fallback](TCP-Fallback.md).

## Go Server

```go
options := server.Options()
options.EnableWebTransport = true
options.WebTransportAdmission = trevrpc.SameOriginAdmission("https://app.example.com")
server.SetOptions(options)
```

`trevrpc.SameOriginAdmission(allowedOrigins...)` admits requests without an `Origin`, pages from the server's own origin (`https://` plus the request's `Authority`), and the listed origins. Origins compare as browsers serialize them (case-insensitively, a default port equal to none), and `null` is never admitted. Any `func(trevrpc.AdmissionRequest) bool` can replace it.

`AdmissionRequest` carries `Path`, `Authority`, `Origin`, `Secure`, `Method` (`CONNECT`, or `GET` for a WebSocket upgrade), `Proto`, and a copy of the headers. `WebTransportAdmission` also decides QMux over WebSocket sessions. **A nil `WebTransportAdmission` rejects every session**, and there is no origin fallback. The session path is `ServerOptions.HTTPPath` (default `/trevrpc`); other paths go to `HTTPFallback` when it is set, and get `404` otherwise.

## Rust Server

WebTransport is **opt-in** with `ServerOptions::with_webtransport_enabled(true)`, independently of ordinary HTTP/3 POST (`with_http_enabled`). The endpoint offers `h3` only when one of them or `with_http_fallback` is enabled; with WebTransport disabled every CONNECT gets `404`. See the [Rust Guide](Rust-Guide.md#server) for the serve calls.

### Admission

With no policy configured, a request that carries an `Origin` header (every browser) is rejected, while a request without one is accepted. Configure a policy before serving browsers:

```rust
let options = trevrpc::server::ServerOptions::new()
    .with_webtransport_enabled(true)
    .with_webtransport_allowed_authorities(["rpc.example.com"])
    .with_webtransport_allowed_origins(["https://app.example.com"]);
```

- The request path must equal `http_path` (default `/trevrpc`, shared with HTTP POST), else `404`.
- WebSocket upgrades on the TCP listener pass the same allowed origins and authorities, or the same admission callback, as WebTransport CONNECT requests.
- `with_webtransport_admission(Some(admission))` installs a `WebTransportAdmission`. When set, it alone decides and the allow lists are not consulted. `WebTransportAdmission::new(f)` wraps any `Fn(&WebTransportAdmissionRequest) -> bool + Send + Sync` (the request has `remote_addr`, `path`, `authority`, `origin`, `secure`, `headers`), which may capture configuration. `WebTransportAdmission::same_origin(allowed_origins)?` admits like Go's `SameOriginAdmission`: requests without an `Origin`, the server's own origin, and the listed origins.
- Otherwise, when authorities are configured the authority (or its host) must match, and a present `Origin` must be in the allowed origins (else `403`). Origins compare case-insensitively, with a default port equal to none, and `null` never matches.

The server's own origin is derived from the request's authority, which the browser checks against the certificate. A page that trusts the certificate through `serverCertificateHashes` skips that check, so a same-origin admission also admits a page on another host that resolves to the server and knows the certificate's hash. That hash is not secret, but it changes with each generated development certificate.

### Rust specifics

- Each HTTP/3 connection carries at most one WebTransport session. WebSocket sessions are one per TCP connection.
- The server negotiates WebTransport drafts 02 to 16 through the `trev-h3` fork of h3, which covers Chrome, Firefox and Safari.
- At shutdown the server sends `WT_DRAIN_SESSION`, cancels in-flight RPCs, then closes the session with code 0 and the reason `server shutdown` (or `server WebTransport stream drain timed out`), like the Go server, before closing the connection.

## Erlang Server

```erlang
{ok, Server} = trevrpc_server:start_link(#{
    ...,
    webtransport => true,
    webtransport_admission => trevrpc_admission:same_origin([<<"https://app.example.com">>])
}).
```

`webtransport => true` serves WebTransport over HTTP/3, through TrevRPC's fork of [erlang-webtransport](https://trev.zip/forks/erlang-webtransport), and QMux over WebSocket on the TCP listener, both at `http_path` (default `/trevrpc`); other paths go to the [HTTP fallback](HTTP3.md#serving-other-http-content), or get `404` without one. `webtransport_admission` decides both, as in Go: the default, `trevrpc_admission:no_origin/1`, refuses every request with an `Origin`, and `trevrpc_admission:same_origin/1` admits like Go's `SameOriginAdmission`. In Gleam, `webtransport` and `webtransport_origins` in `server.Config` do the same.

- Each HTTP/3 connection carries at most one WebTransport session; a second CONNECT gets `503`.
- The server accepts Chrome's and Firefox's draft, Safari's, and the latest drafts.
- At shutdown it sends `WT_DRAIN_SESSION`, gives in-flight RPCs the graceful shutdown timeout, then closes the session.
- erlang-webtransport 0.5.13 hands every chunk of a session's streams to one process and credits it once that process is done with it. To hold each stream to about a window ahead of its RPC, a session waits while one of its RPCs is that far behind on reading, which holds up the session's other RPCs meanwhile ([#609](https://trev.zip/llc/TrevRPC/issues/609)). A stream that still gets four windows ahead of its RPC, as when the RPCs keep sending, fails its RPC with `RESOURCE_EXHAUSTED`, where the Go and Rust servers hold the client back instead.

## Browser Client

```js
import { connect } from "@trevrpc/trevrpc-js";

const channel = await connect("https://rpc.example.com/trevrpc");
```

See the [JavaScript Guide](JavaScript-Guide.md) for options, channel states, and errors.

### Development certificates

Browsers can trust a self-signed certificate for WebTransport by hash, through `serverCertificateHashes`. The certificate must use ECDSA and be valid for at most 14 days, so a development server has to rotate it. Production deployments use a normal certificate chain instead.

The Go, Rust and Erlang servers ship a development certificate that does this: an ECDSA P-256 certificate for `localhost`, `127.0.0.1` and `::1` by default, valid for 13 days and presented for 6 before the next one replaces it. The next certificate is generated a period ahead, and the published hashes list both, so a page that fetched them before a rotation still trusts the certificate presented after it. A server with a development certificate publishes the hashes itself, at its endpoint path followed by `/certificate-hashes` (`/trevrpc/certificate-hashes` by default), as JSON:

```json
[
  { "algorithm": "sha-256", "value": "9bd7…21fa" },
  { "algorithm": "sha-256", "value": "1076…8652" }
]
```

The path is answered over HTTP/3, HTTP/2 and HTTP/1.1, with `Access-Control-Allow-Origin: *` because the page that fetches it is usually served from another origin than the TrevRPC server (a development web server such as Vite on port 3000). Like the endpoint path, TrevRPC claims it while HTTP RPCs or WebTransport are enabled: a server without a development certificate answers it with 404, instead of passing it to the HTTP fallback, whose catch-all handler would answer a web app's `index.html`. A web app mounts nothing, and its service worker's navigation fallback needs no entry beyond the denylist entry for the endpoint path (`/^\/trevrpc/`) that the app has already.

Go:

```go
certificate, err := trevrpc.NewDevelopmentCertificate() // or (hosts...)
if err != nil {
	return err
}
options.DevelopmentCertificate = certificate
// ...
listener, err := trevrpc.Listen(addr, server, trevrpc.ListenOptions{}) // presents the certificate
```

`Listen` presents the certificate, so `ListenOptions.TLSConfig` must stay nil; setting both fails with `InvalidArgument`, because the published hashes would not match another certificate.

Rust, with the `dev-certificate` feature:

```rust
use trevrpc::server::DevelopmentCertificate;

let certificate = DevelopmentCertificate::new()?; // or for_hosts([...])
let options = options.with_development_certificate(Some(certificate.clone()));
server.set_options(options);
let endpoint = trevrpc::udp::QuicEndpoint::server(server.quic_config(certificate.server_config())?, addr, [])?;
let tcp = TcpFallback::new(listener, server.tcp_tls_config(certificate.server_config()));
```

The Rust option publishes the hashes and makes `quic_config` and `tcp_tls_config` replace the certificate resolver of their TLS configuration with it, leaving its other TLS settings in place.

Erlang, where the certificate is a process (in Gleam, `dev_certificate.start()` and `server.development_config`):

```erlang
{ok, Certificate} = trevrpc_dev_certificate:start_link(), % or (#{hosts => [...]})
{ok, Server} = trevrpc_server:start_link(#{
    port => 50051, development_certificate => Certificate, webtransport => true, ...
}).
```

The server presents the certificate over QUIC and TCP, so it takes no `cert` or `certfile`; setting both fails with `{invalid_option, development_certificate}`. See [Development certificates](Erlang-Guide.md#development-certificates) in the Erlang guide.

The browser client fetches the hashes from the server itself with `fetchServerCertificateHashes: true`, which derives the URL from the channel URL (`https://127.0.0.1:50051/trevrpc` becomes `https://127.0.0.1:50051/trevrpc/certificate-hashes`). It does so before each WebTransport attempt, so reconnects follow a rotated certificate. A 404 adds no hashes, so the same build works against a server whose certificate the browser trusts. The option is off by default, so that production builds make no extra request; enable it for development builds only:

```js
const channel = await connect("https://127.0.0.1:50051/trevrpc", {
  fetchServerCertificateHashes: import.meta.env.DEV,
});
```

`serverCertificateHashesUrl` names another location instead, and the two options are mutually exclusive. The development certificate is also an `http.Handler` in Go, a `tower_service::Service` in Rust and an HTTP fallback handler in Erlang (`trevrpc_dev_certificate:handler/1`), with the same response, for publishing the hashes elsewhere, such as on the web server of the app. `fetchServerCertificateHashes(url)` returns the same hashes for code that builds its own options.

The fetch is an ordinary HTTPS request, and a page cannot fetch from an origin whose certificate the browser does not accept, which a self-signed development certificate is not (`serverCertificateHashes` applies to WebTransport only). Open `https://127.0.0.1:50051/trevrpc/certificate-hashes` once and proceed past the browser's warning: browsers remember that exception for the host and port, and the page's fetch then succeeds. To avoid the click, point `serverCertificateHashesUrl` at a path that the development web server proxies to the endpoint with TLS verification off (Vite's `server.proxy` with `secure: false`), or inject the hashes at build time, as long as the page is rebuilt when the certificate rotates. Publishing the hashes leaks nothing secret: they only let a page that can already reach the server trust its current certificate.

Native clients trust the development certificate as a root: `PEM()` in Go and `pem()` in Rust and Erlang return the current and the next certificate, so a client that loads them keeps working across one rotation. The examples write it to `~/.config/trevrpc/trevrpc-example-cert.pem`.

`serverCertificateHashes` applies to WebTransport only. The WebSocket fallback needs a certificate the browser trusts, so a hash-pinned development server works over WebTransport but not over the fallback.

## Limits and Shutdown

WebTransport uses the same server options as native QUIC: concurrent connections count sessions (WebSocket sessions included), concurrent streams count bidirectional WebTransport (or QMux) streams per session, and frame, stream, idle, and shutdown limits apply unchanged. See [Operations, Limits, and Security](Operations-Limits-and-Security.md).

- Go: cancelling the context passed to `Serve` (or calling `Close`) cancels sessions and drains handlers.
- Rust: `serve_with_shutdown` cancels in-flight RPCs, waits up to the graceful shutdown timeout for their tasks, then closes the connection as described above.
- Browser QUIC flow control, ACK behavior, and send buffering are not exposed to JavaScript.
