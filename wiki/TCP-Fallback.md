# TCP Fallback

QUIC runs over UDP. Some networks block or throttle UDP, and some browsers have no WebTransport. TrevRPC therefore gives every client a TCP fallback. QUIC stays the primary transport; the fallback is tried automatically and costs nothing when QUIC works.

## The Three Fallbacks

| Client                          | Primary                   | Fallback                                    | Server side                                                    |
| ------------------------------- | ------------------------- | ------------------------------------------- | -------------------------------------------------------------- |
| Go, Rust, Erlang, Python, Swift | Native QUIC (`trevrpc/1`) | QMux over TLS (ALPN `qmux-02.trevrpc-1`)    | TLS on the TCP listener, always served                         |
| Browser (JS)                    | WebTransport (`h3`)       | QMux over WebSocket (`qmux-02.trevrpc-1`)   | WebSocket upgrade on the HTTP path, needs WebTransport enabled |
| Android (Kotlin)                | HTTP/3 through Cronet     | HTTP/2 through Cronet (Cronet's own choice) | HTTP/2 on the TCP listener, needs HTTP enabled                 |

The TrevRPC wire format is identical on every transport: the same frames, one RPC per bidirectional stream, the same FIN and reset semantics, and cancel code `1`. See [Protocol and Wire Format](Protocol-and-Wire-Format.md). Only the transport underneath changes, so services, call options, statuses, and limits behave the same.

## QMux

QMux carries QUIC's stream and flow-control frames over a reliable byte stream, so a TCP connection (or a WebSocket) gets the same multiplexed bidirectional streams as QUIC without a QUIC stack.

- **Native** uses [draft-ietf-quic-qmux-02](https://datatracker.ietf.org/doc/draft-ietf-quic-qmux/): records with a `Size` prefix over TLS.
- **WebSocket** uses [draft-lcurley-qmux-websocket-00](https://datatracker.ietf.org/doc/draft-lcurley-qmux-websocket/): one record per binary message, no `Size`, and text messages are forbidden.

One identifier names both: **`qmux-02.trevrpc-1`**. It is the TLS ALPN of QMux over TLS and the WebSocket subprotocol of QMux over WebSocket. The identifier and the codepoints are keyed on the draft version, so a future `-03` draft is one new identifier. Every implementation is in-tree (`trevrpc-go/qmux`, `trevrpc-js/qmux`, `trevrpc-erlang/qmux`, the Rust crate's `trevrpc-rust/src/qmux`, the Python client's `trevrpc-py/src/trevrpc/_qmux.py`, and the Swift client's `TrevRPCQMux` product in `trevrpc-swift/Sources/TrevRPCQMux`). The Go, JavaScript and Erlang ones are also published on their own, as the Go module `trev.zip/llc/trevrpc/trevrpc-go/qmux`, the npm package [`@trevrpc/qmux`](https://www.npmjs.com/package/@trevrpc/qmux) and the Hex package [`qmux`](https://hex.pm/packages/qmux), with unidirectional streams and datagrams that TrevRPC itself leaves off. All of them are checked against the shared [`testdata/qmux-golden-vectors.txt`](https://trev.zip/llc/TrevRPC/src/branch/main/testdata/qmux-golden-vectors.txt) (Go, JavaScript, Erlang, Rust, Python and Swift tests).

## Ports and ALPN Dispatch

A server has one UDP socket for QUIC and, for the fallbacks, **one TCP listener**. Connections on the TCP listener are dispatched on the TLS ALPN:

| ALPN                | Served as                                                                                                              | When                                |
| ------------------- | ---------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| `qmux-02.trevrpc-1` | Native TrevRPC over QMux over TLS                                                                                      | Always                              |
| `h2`                | The [HTTP mapping](HTTP3.md) (`POST` to the HTTP path, `application/trevrpc`) over HTTP/2                              | HTTP enabled, or an HTTP fallback   |
| `http/1.1` or none  | WebSocket upgrade on the HTTP path, carrying QMux. The upgrade must offer subprotocol `qmux-02.trevrpc-1` (else `400`) | WebTransport enabled, or a fallback |
| `acme-tls/1`        | An ACME TLS-ALPN-01 challenge: closed after the handshake, which presented the resolver's challenge certificate        | Your TLS configuration lists it     |

With an [HTTP fallback](HTTP3.md#serving-other-http-content), HTTP/2 and HTTP/1.1 also serve every request for another path. See [Certificates from ACME](Operations-Limits-and-Security.md#certificates-from-acme) for `acme-tls/1`.

- HTTP/2 responses carry `Alt-Svc: h3=":<udp port>"; ma=86400`, so Cronet and other HTTP clients can move to HTTP/3. When clients reach the UDP socket on another port, such as through a reverse proxy, load balancer or NAT, set the advertised port (Go: `ListenOptions.AltSvcPort`; Rust: `TcpFallback::with_alt_svc_port`).
- Extended CONNECT (RFC 8441) is never advertised, so browsers open WebSocket sessions over HTTP/1.1.
- HTTP/1.1 requests to the HTTP path that are not WebSocket upgrades get `505`.
- **Go** binds TCP by default on the same host and the **same port number** as the UDP socket. With port `0` it retries until a port is free for both. Override with `ListenOptions.TCPAddr` or turn TCP off with `ListenOptions.DisableTCP`. `Listener.TCPAddr()` returns the TCP address (nil when disabled).
- **Rust** TCP is opt-in: bind a `tokio::net::TcpListener` and pass it to `Server::serve_with_tcp`. Its port may differ from the UDP port. See the [Rust Guide](Rust-Guide.md#tcp-fallback).
- **Erlang** binds TCP by default on the same port number as the UDP socket, or on any free port if that one is taken. Override with `tcp_port` or turn TCP off with `tcp => false`; `trevrpc_server:tcp_port/1` returns the port. It has no Alt-Svc port override yet. See the [Erlang Guide](Erlang-Guide.md#tcp-fallback).

## Racing and Memory

Go, Rust, Erlang, Python, Swift, and JavaScript channels use the same policy:

1. Start the primary transport (QUIC or WebTransport).
2. Start the fallback after the **fallback delay** (300 ms), or immediately if the primary fails or is missing (for example no `WebTransport` API).
3. The first transport to become ready wins and the loser is closed.
4. If the fallback won, later reconnects use it directly until the **reprobe interval** (5 minutes) has passed since the primary was lost, then race again.

| Runtime    | Fallback delay                       | Reprobe interval                       | Transport policy                                                                                            | Which transport won                                         |
| ---------- | ------------------------------------ | -------------------------------------- | ----------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| Go         | `DialOptions.FallbackDelay`          | `DialOptions.ReprobeInterval`          | `DialOptions.Transport`: `TransportAuto`, `TransportQUICOnly`, `TransportTCPOnly`                           | `Channel.Transport()`, `ChannelEvent.Transport`             |
| Rust       | `ChannelConfig::with_fallback_delay` | `ChannelConfig::with_reprobe_interval` | `with_transport_policy(TransportPolicy::{Auto, QuicOnly, TcpOnly})`; the fallback needs `with_tcp_fallback` | `Channel::transport()`, `ChannelEvent::Ready { transport }` |
| JavaScript | `fallbackDelayMs`                    | `reprobeIntervalMs`                    | `transports`                                                                                                | `channel.transport`, `ChannelStateChange.transport`         |
| Erlang     | `fallback_delay`                     | `reprobe_interval`                     | `transport`: `auto`, `quic`, `tcp`                                                                          | `trevrpc_channel:transport/1`                               |
| Python     | `fallback_delay` (seconds)           | `reprobe_interval` (seconds)           | `transport`: `"auto"`, `"quic"`, `"tcp"`; `tcp_address` names the TCP listener                              | `channel.transport` (`"quic"` or `"qmux"`)                  |
| Swift      | `FallbackDialer(fallbackDelay:)`     | `FallbackDialer(reprobeInterval:)`     | the dialer: `FallbackDialer`, `QUICDialer` or `QMuxDialer`; `QMuxDialer(address:)` names the TCP listener   | `channel.transport` (`.quic` or `.qmux`)                    |

A call never moves between transports: like any other generation change, it fails and is not replayed. See [Connection Lifecycle](Connection-Lifecycle.md).

Kotlin has no racing logic of its own: Cronet decides between HTTP/3 and HTTP/2.

## Which Transport Is in Use

Clients and server handlers can both tell whether a call is on QUIC or a TCP fallback. Every runtime uses the same six names for a transport: `quic` (native QUIC), `qmux` (QMux over TLS), `http3` and `http2` (the HTTP mapping), `webtransport`, and `websocket` (QMux over WebSocket). The TCP fallbacks are `qmux`, `http2`, and `websocket`.

| Runtime    | Client                                                                                                                | Server: the call's transport                                                                 |
| ---------- | --------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| Go         | `Channel.Transport()`, `ChannelEvent.Transport`                                                                       | `HandlerContext.Transport`, which authorizers get too                                        |
| Rust       | `Channel::transport()`, `ChannelEvent::Ready { transport }`                                                           | `RequestContext::transport()`, `AuthorizationRequest::transport`                             |
| Erlang     | `trevrpc_channel:transport/1`                                                                                         | `trevrpc_call:transport/1`, and `transport` in the call info of authorizers and interceptors |
| Gleam      | `channel.transport`                                                                                                   | `handler.transport`, and `transport` in `server.CallInfo`                                    |
| Elixir     | `:trevrpc_channel.transport/1`                                                                                        | `:trevrpc_call.transport/1`                                                                  |
| Python     | `channel.transport`                                                                                                   |                                                                                              |
| Swift      | `channel.transport`                                                                                                   |                                                                                              |
| JavaScript | `channel.transport`, `ChannelStateChange.transport`                                                                   |                                                                                              |
| Kotlin     | per call: `CallOptions.onProtocol` and the call objects' `protocol`; `CronetChannel.protocol` for the latest response |                                                                                              |

A channel reports the transport of its current connection, which every call on it uses, since calls never move between connections. Cronet has no channel-wide connection: each Kotlin call is its own stream, and Cronet can keep one on HTTP/3 while it opens the next on HTTP/2, so the protocol belongs to the call. Go's `TransportKind.TCPFallback()` and Rust's `TransportKind::is_tcp_fallback()` tell a fallback apart directly.

## Limits Mapping

QMux sessions use the same server options as QUIC, so the limits in [Operations, Limits, and Security](Operations-Limits-and-Security.md) apply unchanged.

| Limit                      | QMux value                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Stream receive window      | Max frame size + 16                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Connection receive window  | Computed as for QUIC                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Max bidirectional streams  | Four times the per-connection stream limit, as for QUIC (see [Load Shedding](Operations-Limits-and-Security.md#load-shedding))                                                                                                                                                                                                                                                                                                                                |
| Unidirectional streams     | None                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Idle timeout               | The connection idle timeout, with keep-alive pings                                                                                                                                                                                                                                                                                                                                                                                                            |
| Unacknowledged data on TCP | As `TCP_USER_TIMEOUT` on Linux: on servers the connection idle timeout (Go: `ListenOptions.TCPUserTimeout`; Rust: `ServerOptions::with_tcp_user_timeout`; Erlang: `tcp_user_timeout`), on clients 30 s (Go: `DialOptions.TCPUserTimeout`; Rust: `ChannelConfig::with_tcp_user_timeout`) or the channel's idle timeout (Erlang and Python: `tcp_user_timeout`; Swift: `QMuxDialer.tcpUserTimeout`). Python and Swift also set `TCP_RXT_CONNDROPTIME` on Darwin |
| Unsent data on TCP         | 16 KiB, as `TCP_NOTSENT_LOWAT` on both ends, on Linux (Go and Erlang: also macOS; Rust: also Android)                                                                                                                                                                                                                                                                                                                                                         |
| Data queued for the socket | Erlang: what the socket drains in 2 ms, 16 to 256 KiB, in records of stream data no larger                                                                                                                                                                                                                                                                                                                                                                    |
| Max record size            | 64 KiB                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Datagrams                  | None: messages of droppable and unreliable directions travel as MESSAGE frames, reliably and in order                                                                                                                                                                                                                                                                                                                                                         |
| TLS handshake on TCP       | 10 seconds (Go: `ListenOptions.TLSHandshakeTimeout`; Erlang: `tls_handshake_timeout`)                                                                                                                                                                                                                                                                                                                                                                         |

For HTTP/2 the per-connection stream limit is `MaxConcurrentStreamsPerConnection` plus one spare stream at the protocol level, and extra RPCs get HTTP `503`. Its flow-control windows mirror the QUIC windows.

The TCP listener shares the connection limit, the request limit, and graceful shutdown with the QUIC endpoint, so a server cannot be overcommitted by splitting clients across transports.

## Admission and Security

- **WebSocket sessions pass the same admission as WebTransport sessions.** In Go that is `WebTransportAdmission` (a nil callback rejects everything; `SameOriginAdmission` suits a server that serves its own web app); in Rust it is the WebTransport allowed origins and authorities, or the WebTransport admission callback; in Erlang it is `webtransport_admission`. `AdmissionRequest.Method` is `GET` for a WebSocket upgrade. See [WebTransport](WebTransport.md#admission).
- The `Origin` check is the defence against cross-site WebSocket hijacking. Always configure it before serving browsers.
- **Certificates.** `serverCertificateHashes` applies to WebTransport only. The WebSocket fallback needs a certificate the browser already trusts. Native QMux over TLS verifies certificates like native QUIC (`DialOptions.TLSConfig`, a rustls `ClientConfig`, the Python channel's `ca`, `cadata` and `verify` options, Swift's `QMuxDialer(serverName:trustRootsPath:)`).
- HTTP requests (HTTP/2) pass the same `HTTPAdmission` as HTTP/3; `AdmissionRequest.Proto` tells them apart (`HTTP/3.0`, `HTTP/2.0`, `HTTP/1.1`).
- Go reports `tls_handshake_failed`, `proxy_header_failed`, and the `session_*` [diagnostic phases](Operations-Limits-and-Security.md#metrics-and-diagnostics) for TCP connections.

## Operations

- **Open the TCP port** in firewalls and security groups alongside the UDP port. Go and Erlang use the same number for both unless you override it.
- **Load balancers must pass TLS through**, or terminate TLS and forward WebSocket or HTTP/2 to the listener. Terminating TLS in front of the server breaks QMux over TLS: the `qmux-02.trevrpc-1` ALPN has to reach TrevRPC. Browser WebSocket and Cronet HTTP/2 traffic can be terminated and forwarded if the load balancer supports WebSocket upgrades (HTTP/1.1) or HTTP/2 to the backend.
- **A pass-through load balancer can name the client with a PROXY protocol header.** List its networks as trusted proxies (Go: `ListenOptions.TrustedTCPProxies`; Rust: `TcpFallback::with_trusted_proxies`; Erlang: `trusted_tcp_proxies`); see [Client Addresses](Operations-Limits-and-Security.md#client-addresses).
- Balance QUIC and TCP independently: a client may use either, and a long-lived channel that fell back stays on TCP until it reconnects after the reprobe interval.
- Test the fallback by blocking UDP to the server (or pointing the QUIC address at a port that nothing answers, as the [interop suite](Local-Development.md#interop-tests) does) and checking `Channel.Transport()`.

## Limitations

- **Head-of-line blocking.** QMux runs over one TCP connection, so a lost packet stalls every RPC on that connection. QUIC streams are independent. Expect higher tail latency on lossy networks.
- **No upgrade on a live connection.** A channel that fell back to TCP returns to QUIC only when it reconnects after the reprobe interval; a healthy QMux connection is never migrated.
- **JavaScript backpressure.** The browser WebSocket API has no send-side flow control, so the client polls `bufferedAmount` against a 1 MiB limit.
- **No WebTransport features.** There are no datagrams and no unidirectional streams on QMux, so [droppable and unreliable directions](Protocol-and-Wire-Format.md#delivery) are delivered reliably and in order there.
- **Drafts may change.** Both QMux drafts are young and the identifier encodes the version, so a future draft will be a new identifier and may require upgrading clients and servers together.

See also [Current Limitations](Current-Limitations.md).
