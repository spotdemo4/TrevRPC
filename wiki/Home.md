# TrevRPC

TrevRPC is an early-stage RPC framework for protobuf services over QUIC. You write a protobuf service, generate typed glue, and run it over native QUIC, ordinary HTTP/3, or WebTransport, with TCP fallbacks (QMux over TLS, HTTP/2, and QMux over WebSocket) for networks that block UDP.

It is not a Connect or gRPC compatibility layer: it speaks its own small protobuf protocol (see [Protocol and Wire Format](Protocol-and-Wire-Format.md)). The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other, whatever their language; compatibility across different versions is a milestone for 2.0. The QMux packages and the integrations have versions of their own. Each runtime guide lists the packages it publishes, under Packages.

## Support Matrix

| Runtime                                      | Server                                                                                   | Client                                      | Notes                                                            |
| -------------------------------------------- | ---------------------------------------------------------------------------------------- | ------------------------------------------- | ---------------------------------------------------------------- |
| [Go](Go-Guide.md)                            | native QUIC, HTTP/3, WebTransport; fallbacks: QMux over TLS, HTTP/2, QMux over WebSocket | native QUIC; fallback: QMux over TLS        | quic-go, webtransport-go, and an in-tree QMux                    |
| [Rust](Rust-Guide.md)                        | native QUIC, HTTP/3, WebTransport; fallbacks: QMux over TLS, HTTP/2, QMux over WebSocket | native QUIC; fallback: QMux over TLS        | Quinn, `trev-h3` (an h3 fork), h2, and its own QMux              |
| [JavaScript](JavaScript-Guide.md)            | none                                                                                     | WebTransport; fallback: QMux over WebSocket | Browser only; Chromium, Firefox, and Safari                      |
| [Kotlin](Kotlin-Guide.md)                    | none                                                                                     | HTTP/3; fallback: HTTP/2                    | Android only, through Cronet                                     |
| [Python](Python-Guide.md)                    | none                                                                                     | native QUIC; fallback: QMux over TLS        | asyncio, Python 3.14+; aioquic and an in-tree QMux               |
| [Erlang, Gleam, and Elixir](Erlang-Guide.md) | native QUIC, HTTP/3, WebTransport; fallbacks: QMux over TLS, HTTP/2, QMux over WebSocket | native QUIC; fallback: QMux over TLS        | erlang_quic, erlang-webtransport, erlang_h2, and an in-tree QMux |

- Servers serve QUIC on **one UDP port** and dispatch on the negotiated ALPN: `trevrpc/1` for native QUIC, `h3` for HTTP/3 and WebTransport.
- They also serve the TCP fallbacks on **one TCP port** (the same number as the UDP port in Go and Erlang), dispatching on the TLS ALPN: `qmux-02.trevrpc-1` for native QMux over TLS, `h2` for HTTP/2, and `http/1.1` for QMux over WebSocket. See [TCP Fallback](TCP-Fallback.md).
- Each client prefers QUIC and falls back to TCP when UDP is blocked or WebTransport is unavailable. See [HTTP/3 and HTTP/2](HTTP3.md) for Android and [WebTransport](WebTransport.md) for browsers.
- Every client is tested against every server over every transport it speaks by the [interop suite](Local-Development.md#interop-tests).
- Servers can be written in Go, Rust, or Erlang (and Gleam or Elixir on top of it); JavaScript, Kotlin and Python are client runtimes.

## Documentation

Start here:

- [Getting Started](Getting-Started.md): define a service, generate code, run a server and client.

Runtimes:

- [Go Guide](Go-Guide.md)
- [Rust Guide](Rust-Guide.md)
- [JavaScript Guide](JavaScript-Guide.md)
- [Kotlin Guide](Kotlin-Guide.md)
- [Python Guide](Python-Guide.md)
- [Erlang, Gleam, and Elixir Guide](Erlang-Guide.md)

Transports and behavior:

- [HTTP/3 and HTTP/2](HTTP3.md)
- [WebTransport](WebTransport.md)
- [TCP Fallback](TCP-Fallback.md)
- [Connection Lifecycle](Connection-Lifecycle.md)
- [Compression](Compression.md)
- [Streaming Media](Streaming-Media.md): carry live audio and video, and hand it to each platform's decoder
- [Protocol and Wire Format](Protocol-and-Wire-Format.md)

Production and project:

- [Operations, Limits, and Security](Operations-Limits-and-Security.md)
- [Current Limitations](Current-Limitations.md)
- [Local Development](Local-Development.md)
- [Benchmarks](Benchmarks.md)

## Features

- Unary, client-streaming, server-streaming, and bidirectional-streaming RPCs.
- Per-call deadlines, request and response metadata, and canonical status codes.
- Optional message compression with zstd and trained dictionaries, negotiated per connection.
- Reconnecting client channels that fall back to TCP when UDP is blocked. Each RPC is pinned to one connection, is never retried, and never runs its handler twice.
- Server limits, authorization hooks, metrics, and graceful shutdown.
