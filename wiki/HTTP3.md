# HTTP/3 and HTTP/2

Go, Rust, and Erlang servers can accept ordinary HTTP requests in addition to native QUIC and WebTransport, over HTTP/3 on the UDP socket and over HTTP/2 on the TCP listener. This is the transport for Android: Cronet exposes HTTP request streams but neither raw QUIC streams nor WebTransport. It uses HTTP/3 when it can and HTTP/2 when UDP is blocked. The only HTTP client is the [Kotlin Cronet client](Kotlin-Guide.md).

HTTP is **opt-in** on the server (`EnableHTTP` in Go, `with_http_enabled(true)` in Rust, `http => true` in Erlang). When disabled, requests get `404`. The mapping is identical on both HTTP versions. Requests for other paths can be served by an [HTTP fallback](#serving-other-http-content), such as a web application's static content on the same port.

## Wire Mapping

Each RPC uses one full-duplex HTTP/3 or HTTP/2 request stream:

| HTTP field    | Value                  |
| ------------- | ---------------------- |
| Method        | `POST`                 |
| Default path  | `/trevrpc`             |
| Content-Type  | `application/trevrpc`  |
| Response code | `200` after acceptance |
| Response type | `application/trevrpc`  |

The request body is the usual TrevRPC frame stream: a REQUEST frame followed by MESSAGE frames. The response body is the response frame stream: an optional ANSWER, optional HEADERS, MESSAGE frames, and a terminal STATUS. TrevRPC headers and statuses travel in the body, not as HTTP headers or trailers. See [Protocol and Wire Format](Protocol-and-Wire-Format.md).

HTTP DATA frame boundaries have no TrevRPC meaning: frames may be split across DATA frames or coalesced into one. The media type is ASCII case-insensitive; parameters, duplicate values, and comma-combined values are rejected. HTTP trailers are not used.

## Status Handling

HTTP status codes are used only before an RPC is accepted:

| Condition                                                         | HTTP status |
| ----------------------------------------------------------------- | ----------- |
| Unknown path, or HTTP disabled, without an HTTP fallback          | `404`       |
| Method other than `POST`                                          | `405`       |
| Invalid Content-Type                                              | `415`       |
| Admission callback rejection                                      | `403`       |
| Per-connection stream limit reached                               | `503`       |
| HTTP/1.1 request to the HTTP path that is not a WebSocket upgrade | `505`       |

After `200`, normal TrevRPC status rules apply: every call ends with a TrevRPC STATUS frame.

## Go Server

```go
options := server.Options()
options.EnableHTTP = true
options.HTTPPath = "/trevrpc" // the default
options.HTTPAdmission = func(r trevrpc.AdmissionRequest) bool {
	return r.Secure && r.Authority == "rpc.example.com:443"
}
server.SetOptions(options)
```

`HTTPAdmission` is optional; when nil, valid requests are admitted. It runs after method, path, and media-type validation and before any TrevRPC framing is read. `AdmissionRequest.Proto` is `HTTP/3.0` or `HTTP/2.0` (`Method` is `POST`), so one callback can treat the versions differently. The `trevrpc.Listen` listener serves ordinary POSTs and WebTransport CONNECT requests on the UDP socket and, unless `DisableTCP` is set, HTTP/2 POSTs on the TCP socket.

## Rust Server

```rust
let options = trevrpc::server::ServerOptions::new()
    .with_http_enabled(true)
    .with_http_path("/trevrpc");
server.set_options(options);
```

Serve with `Server::quic_config` and `Server::serve` as usual (see the [Rust Guide](Rust-Guide.md#server)); it advertises both `trevrpc/1` and `h3`. HTTP/2 needs a TCP listener: build its TLS config with `Server::tcp_tls_config` and serve with `Server::serve_with_tcp` (see [TCP fallback](Rust-Guide.md#tcp-fallback)); it then also offers `h2`. `with_http_admission` takes a `fn(&HttpAdmissionRequest) -> bool` that exposes the request, the client's `remote_addr`, path, authority, whether the request is secure, and the headers.

## HTTP/2

On the TCP listener (ALPN `h2`), the same mapping runs over HTTP/2. The HTTP path, content type, status handling, and admission are the same as for HTTP/3.

- HTTP/2 responses carry `Alt-Svc: h3=":<udp port>"; ma=86400`, so clients that connected over TCP can move to HTTP/3.
- Extended CONNECT (RFC 8441) is never advertised; browsers use WebSocket over HTTP/1.1 instead (see [TCP Fallback](TCP-Fallback.md)).
- The per-connection stream limit is `MaxConcurrentStreamsPerConnection` plus one spare stream at the protocol level; RPCs past the limit get `503`. Flow-control windows mirror the QUIC windows.
- HTTP/2 detects a peer `RST_STREAM` as cancellation, as HTTP/3 does a peer `STOP_SENDING` of the response or `RESET_STREAM` of the request. The Rust server notices a request reset even while the handler is not reading the body.
- HTTP/1.1 requests to the HTTP path other than WebSocket upgrades get `505`.

## Serving Other HTTP Content

A server can serve every HTTP request that TrevRPC does not claim with an **HTTP fallback**, so that one port carries both TrevRPC and, for example, the HTML and JavaScript of the web application that calls it. Go takes an `http.Handler`; Rust takes any `tower_service::Service` over `http::Request<FallbackBody>`, such as an `axum` router or `tower_http::services::ServeDir`; Erlang takes a fun that answers through `trevrpc_http_request`, in the manner of Cowboy's `cowboy_req`, and Gleam a function over `trevrpc/http_request` (see the [Erlang Guide](Erlang-Guide.md#http-fallback)):

```go
options.HTTPFallback = http.FileServerFS(dist)
```

```rust
let options = trevrpc::server::ServerOptions::new()
    .with_http_enabled(true)
    .with_webtransport_enabled(true)
    .with_http_fallback(Some(trevrpc::fallback::HttpFallback::new(ServeDir::new("dist"))));
```

```erlang
trevrpc_server:start_link(#{..., http => true, webtransport => true, http_fallback => fun my_app:serve/1}).
```

```gleam
server.start(server.Config(..config, http: True, webtransport: True, http_fallback: Some(my_app.serve)))
```

- **Routing.** TrevRPC claims the HTTP path while HTTP or WebTransport is enabled: `POST` RPCs, WebTransport `CONNECT` and WebSocket upgrades. Invalid requests to that path still get TrevRPC's status above. Every other path goes to the fallback, over HTTP/3, HTTP/2 and HTTP/1.1.
- **Protocols.** A fallback turns on `h3` on the UDP socket and `h2` and `http/1.1` on the TCP listener, even with HTTP and WebTransport disabled; then TrevRPC claims no path and the fallback receives every HTTP request. Native QUIC and QMux over TLS are unchanged.
- **`Alt-Svc`.** HTTP/1.1 and HTTP/2 fallback responses advertise HTTP/3 with `Alt-Svc: h3=":<udp port>"; ma=86400`, so browsers move to HTTP/3 after their first page load. The advertised port can be overridden for servers behind a proxy (see [TCP Fallback](TCP-Fallback.md)). A fallback may set its own `Alt-Svc`.
- **Limits.** A fallback request takes a stream slot of its HTTP/2 or HTTP/3 connection like an RPC, so a connection at `MaxConcurrentStreamsPerConnection` answers it with `503`. It does not count toward `MaxConcurrentRequests`, admission does not apply to it, and it shares the connection limit and timeouts of its connection. Rust and Erlang close HTTP/1.1 connections that stay idle for 10 seconds (Erlang: `tls_handshake_timeout`).
- **Shutdown.** Fallback requests get the same graceful shutdown timeout as RPCs; Go cancels their contexts when shutdown begins, and Erlang answers new ones with `503`.

## Misdirected Requests

When a server's certificate covers several names served from the same IP address, browsers reuse its HTTP/2 and HTTP/3 connections for all of them (connection coalescing, RFC 9113 §9.1.1 and RFC 9114 §3.3). Behind a proxy that routes TLS and QUIC by SNI, a request for another name would then reach the wrong server. So every server answers `421 Misdirected Request` (RFC 9110 §15.5.20) to an HTTP request whose host (`:authority`, or `Host`) is another name than the SNI its client sent for the connection. Browsers retry such a request on a new connection, which the proxy routes by its SNI.

- **Coverage.** The check runs first, before admission, RPCs, WebTransport `CONNECT`, WebSocket upgrades, the certificate hashes and the fallback, over HTTP/3, HTTP/2 and HTTP/1.1. Native QUIC and QMux over TLS carry no HTTP host and are not checked.
- **Matching.** The port, a trailing dot and case do not count.
- **What is always served.** A connection without SNI is never checked: clients send none when they connect to an IP address, as local development at `https://127.0.0.1:<port>` and the browser and Android interop clients do. A request for an IP address is always served too, since browsers coalesce connections between names only and a client that reaches the server by address and names it in TLS is not misdirected. An SNI that is an IP address, which RFC 6066 forbids but Erlang's `ssl` sends, counts as none.
- **Turning it off.** It is on by default. A server whose clients reach it through a proxy that terminates TLS and sends a server name of its own turns it off: `ServerOptions.DisableMisdirectedRequestCheck` (Go), `with_misdirected_request_check(false)` (Rust), `misdirected_request_check => false` (Erlang), and `misdirected_request_check: False` (Gleam).
- **Logs.** Go reports each `421` as a `misdirected_request` diagnostic, and Rust and Erlang log it at debug level, naming the host and the SNI.

## Kotlin (Cronet) Client

```kotlin
val channel = CronetRpcChannel.create(engine, "https://api.example.com", executor)
val client = GreeterClient(channel)
```

The application owns the Cronet engine, executor, and trust policy. Build the engine with `addTrevRpcQuicHint(origin)`, or Cronet uses HTTP/2 until a response's `Alt-Svc` advertises HTTP/3. See the [Kotlin Guide](Kotlin-Guide.md#cronet-notes).

## Limits, Cancellation, and TLS

- HTTP RPCs use the same frame, message, body, request, connection, deadline, idle-timeout, metrics, and graceful-shutdown controls as native QUIC. See [Operations, Limits, and Security](Operations-Limits-and-Security.md).
- Resetting an HTTP request cancels request-side work and leaves the connection reusable.
- Stopping a response (`STOP_SENDING`) cancels the server's handler right away, even while it is not writing.
- Production endpoints need normal HTTPS certificate and hostname validation. Unlike browser WebTransport certificate hashes, ordinary HTTP clients expect a publicly trusted, device-trusted, or explicitly configured private CA.
