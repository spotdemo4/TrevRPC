# Current Limitations

TrevRPC is early-stage and has no external users yet. This page lists the current boundaries.

## Scope

- **Servers:** Go, Rust, and Erlang, with Gleam and Elixir on top of Erlang. The Erlang runtime lacks a few server features that wait on its QUIC and WebTransport libraries ([Not yet in Erlang](Erlang-Guide.md#not-yet-in-erlang)).
- **Clients:** Go, Rust, Erlang, and Python (native QUIC, with QMux over TLS as the TCP fallback), browser JavaScript (WebTransport, with QMux over WebSocket as the fallback), and Android Kotlin (HTTP/3 through Cronet, with Cronet's HTTP/2 fallback). Each client speaks one primary transport and its own fallback; none speaks all of them.
- **Not provided:** servers in other languages, and client transports beyond those listed (for example, the native QUIC clients have no HTTP/3, HTTP/2, or WebTransport transport).
- **Generators:** Go, Rust, Erlang, Gleam, and Elixir have plugins that generate both servers and clients (the Erlang, Gleam, and Elixir ones generate messages through gpb as well); the Kotlin and Python plugins generate clients only, Python's for the messages protobuf-py generates. JavaScript's client takes the service descriptors protobuf-es generates; its TrevRPC plugin generates only message codecs, which make messages encode and decode faster. Its generated code covers proto3, proto2 and editions messages; messages with wrapper or `Struct` fields are left to protobuf-es.

## Protocol Compatibility

TrevRPC is not wire-compatible with Connect, gRPC, or gRPC-Web. Existing gRPC or Connect clients cannot call TrevRPC servers without a gateway, and TrevRPC clients cannot call gRPC or Connect servers. Protobuf service definitions are portable; the generated transport bindings are TrevRPC-specific. See [Protocol and Wire Format](Protocol-and-Wire-Format.md).

The wire version is `1`, negotiated per connection (see [Wire Version](Protocol-and-Wire-Format.md#wire-version)). The project is pre-stable, so generated API shapes and non-wire runtime APIs may change.

## Channels and Retries

- Reconnection restores availability for future calls only. Every RPC is pinned to one connection and fails if it dies; TrevRPC never retries or resumes an RPC, and replays one only when a server refused it before running any application code (see [Optimistic Stream Compression](Protocol-and-Wire-Format.md#optimistic-stream-compression)) or rejected the 0-RTT early data that carried it. See [Connection Lifecycle](Connection-Lifecycle.md).
- 0-RTT early data is opt-in on native QUIC, for methods with the `early_data` method option, in the Go, Rust and Erlang servers and the Go, Rust, Erlang and Python clients. The Swift, JavaScript and Kotlin clients never send it; erlang_quic always accepts it, so an Erlang server without the option holds every call until the handshake completes. See [TLS Resumption and 0-RTT](Connection-Lifecycle.md#tls-resumption-and-0-rtt).
- Kotlin relies on Cronet for connection reuse and recovery, and Cronet decides when to use QUIC or fall back to HTTP/2.
- The Python channel opens a new connection when a call needs one, not in the background, and has no readiness events.

## Transport Notes

- Servers serve WebTransport only when enabled (Go `EnableWebTransport`, Rust `with_webtransport_enabled`, Erlang `webtransport => true`). They differ when no admission policy is configured: Go rejects every session, Rust and Erlang reject requests that carry an `Origin`. See [WebTransport](WebTransport.md#admission).
- The Rust and Erlang servers allow one WebTransport session per HTTP/3 connection. An Erlang WebTransport session holds up its other calls while one of them is a window behind on reading ([Erlang Server](WebTransport.md#erlang-server)).
- No client limits response streams by message count, cumulative body, or idle time by default. Rust, Erlang, and Kotlin can set those limits per call; the browser, Go and Python clients cannot, and enforce only deadlines and frame size.
- Browser certificate-hash trust requires an ECDSA certificate valid for at most 14 days, and applies to WebTransport only. The WebSocket fallback needs a certificate the browser trusts.

## TCP Fallback

See [TCP Fallback](TCP-Fallback.md) for the design.

- **Head-of-line blocking:** QMux and HTTP/2 run over one TCP connection, so packet loss stalls every RPC on it. QUIC streams are independent.
- **No upgrade on a live connection:** a channel that fell back returns to QUIC only when it reconnects after the reprobe interval (5 minutes by default).
- **Drafts may change:** QMux follows draft-ietf-quic-qmux-02 and draft-lcurley-qmux-websocket-00. The identifier `qmux-02.trevrpc-1` encodes the version, so a new draft is a new identifier.
- **Rust TCP is opt-in** (`serve_with_tcp`, `with_tcp_fallback`); Go and Erlang bind TCP by default. The Rust `QmuxTransport` is a single connection without reconnection.
- **JavaScript backpressure** polls `WebSocket.bufferedAmount` against a 1 MiB limit.
- **No datagrams or unidirectional streams** on QMux. Unreliable methods are delivered reliably over QMux and HTTP/2.
- **Kotlin** leaves HTTP/3 versus HTTP/2 to Cronet and has no TrevRPC-level transport control. Without a QUIC hint, Cronet uses HTTP/2 until a response's `Alt-Svc` advertises HTTP/3; build the engine with `addTrevRpcQuicHint` (see [QUIC discovery](Kotlin-Guide.md#cronet-notes)).

## Python

The Python client ([Python Guide](Python-Guide.md)) is a client only, for asyncio, on Python 3.14 or newer:

- **Throughput:** aioquic processes every packet in Python, so the Python client trails the other native clients in throughput and latency. It is not in the load benchmarks.
- **aioquic internals:** the receive backpressure that holds a slow reader's peer at its stream window relies on aioquic 1.9's private flow-control state, and the client ranks its streams by priority in a packet builder of its own that replaces aioquic's, which has no stream priorities, so the client requires `aioquic>=1.9,<1.10` until aioquic offers an API for them ([aiortc/aioquic#875](https://github.com/aiortc/aioquic/issues/875), [aiortc/aioquic#897](https://github.com/aiortc/aioquic/issues/897)).
- **Leaving a stream early:** breaking out of an `async for` over responses does not cancel the call, since Python gives the iterator no signal; use the call as an `async with` block or call `aclose()`. A call that is dropped is cancelled when it is garbage-collected.

## Message Delivery

[Message streams](Protocol-and-Wire-Format.md#message-streams) carry droppable directions, and the messages of unreliable directions that do not fit a datagram, between Go, Rust and Erlang (Gleam, Elixir) peers and the JavaScript, Python and Swift clients, on native QUIC and WebTransport. Every runtime reads `request_delivery` and `response_delivery`, and calls work between all of them, reliably and in order on the call's stream wherever message streams are not used:

- **JavaScript's Effect adapter** takes a call's requests as a `Stream` and has no `supersedeRequests`, so its calls cannot supersede their requests.
- **Erlang over WebTransport** reads request message streams but sends its responses on the call's stream: erlang-webtransport's `{open_stream, uni}` action does not tell the handler the ID of the stream it opened, and `webtransport:open_stream/2` calls into a session that TrevRPC's flow control may be blocking (#609).
- **Kotlin:** Cronet has no unidirectional streams, so Android clients keep every message on the call's stream.
- **Supersede under loss in Erlang:** a sender abandons only the message streams it has not ended with FIN, and Erlang's sender hands erlang_quic each message with its FIN as soon as the connection's send queue, which holds up to 16 MiB, takes it, so superseding finds little to abandon and the stale messages queued behind a loss still share the link with the newest one. Go keeps a message abandonable until QUIC sends it, and Rust until the congestion window can take it, which needs to know when the peer has acknowledged a stream: erlang_quic does not tell its owner yet ([benoitc/erlang_quic#646](https://github.com/benoitc/erlang_quic/issues/646), [#951](https://trev.zip/llc/TrevRPC/issues/951)). Over a link losing about 3% in bursts, droppable live frames from the Erlang server still arrive far fresher than on the call's stream, but staler than from the Go and Rust servers: 156 ms at the median for 16 KiB frames, against 30-49 ms, and 1,389 ms for 100 KiB frames, against 170-270 ms, with half of those frames never arriving and a worse p99 than on the call's stream ([Benchmarks](Benchmarks.md#live-frames)).
- **Order among a call's streams:** quinn and quic-go schedule the message streams of one priority in turns (quic-go sends a non-incremental call's oldest first), erlang_quic cannot order them, a browser sends the streams of one `sendOrder` in an order of its choosing, and swift-nio-quic has no stream priorities at all, so Swift's message streams do not take the call's priority either: a call's older message streams do not always go first.

[Datagram messages](Protocol-and-Wire-Format.md#datagram-messages) for unreliable directions are used only on native QUIC and WebTransport. Everywhere else the same calls work, reliably, over the stream:

- **Kotlin:** Cronet exposes no datagram API, so Android clients never open a datagram flow.
- **Python** sends one message per datagram, and a message that finds the connection's queue of unsent datagrams full (32) goes on the stream instead of waiting, since aioquic's queue cannot be waited on.
- **HTTP/3 request streams:** RFC 9297 HTTP datagrams are not used, because no TrevRPC client speaks HTTP/3 with datagram support.
- **Extension number:** `trevrpc.method` uses extension field `58247` from the in-house range and is not yet in protobuf's global extension registry.
- **[Arrival timing](Connection-Lifecycle.md#message-arrival-timing):** JavaScript's Effect adapter, Kotlin's response flows (and so its generated clients), and the batch receives (`recvAvailable()` and `batches()` in JavaScript) return messages without their timing; only the timed receives of call objects and streams have it.
- Runtimes expose how many request messages arrived as datagrams per call. Handlers and channels can also read the [stats of their connection](Connection-Lifecycle.md#connection-stats), but Kotlin's Cronet channel has only its transport (Cronet keeps no per-connection stats), Python's and Swift's QUIC channels have no counts of what they sent or lost (aioquic keeps none, and swift-nio-quic exposes none), browsers have no congestion window, Erlang's QUIC calls have no loss or bytes sent (erlang_quic counts neither), and no runtime counts the datagrams it dropped.

## Call Priority

[Call priority](Protocol-and-Wire-Format.md#priority) is advisory, and some transports cannot honour it:

- **Go WebTransport** ignores it: webtransport-go has no stream priorities and hides the QUIC stream.
- **Go HTTP/3** applies the client's RFC 9218 `Priority` header, not `RpcRequest.priority`, and a handler's `SetResponsePriority` has no effect there, since quic-go's HTTP/3 server reaches the stream only by hijacking it.
- **Erlang** over native QUIC, HTTP/3 and WebTransport orders streams by urgency only: erlang_quic stores `incremental` but ignores it, so the calls of one urgency share the connection in the order their data was queued, and data queued before a priority change keeps the urgency it was queued with. Erlang's QMux honours both parameters. That order starves the other calls of a bulk call's urgency: next to a bulk response at the default priority, no paced echo arrived at all, so give bulk calls a lower urgency ([#893](https://trev.zip/llc/TrevRPC/issues/893)).
- **JavaScript** gives a call's WebTransport stream its priority as the stream's `sendOrder`, which a browser may not honour. QMux over WebSocket does.
- **Swift** over native QUIC only sends the priority, and its [priority updates](Protocol-and-Wire-Format.md#priority-updates), to the server: swift-nio-quic has no stream priorities, so its request streams take turns whatever their calls' priorities. Its QMux honours both parameters, and reschedules a call's stream when its priority changes.
- **Kotlin** cannot schedule its request streams, which Cronet hides: the priority reaches the server in the REQUEST and as RFC 9218's `priority` request header, which Erlang's HTTP/3 server and Go's apply to the response stream as soon as the request arrives.
- **HTTP/1.1 and HTTP/2** ignore it.
- **A message's own urgency** (message options, for message streams) follows the same rules: it reorders message streams on native QUIC from Go, Rust and Erlang (by urgency only), and on WebTransport from Rust and from browsers that honour `sendOrder`, and does nothing from the Go server over WebTransport, nor from the Swift client, whose QUIC stack has no stream priorities. Datagrams have no priority anywhere.
- The Kotlin client cannot change a call's priority while it runs: Cronet speaks the ordinary HTTP mapping, where the server's HTTP stack schedules the response, so it sends no [priority updates](Protocol-and-Wire-Format.md#priority-updates).
- **Priority only reorders what a sender still holds.** A call that sends as fast as it can fills the link's own queue, which no sender can reorder, so it still delays the calls beside it at any urgency, and small messages already get the next turn without one: over a 20 ms round trip at 50 Mbit/s, a bulk server stream raises 64-byte paced echoes from 20 ms at p99 to 33 ms on Go's QUIC, at urgency 7 or not. Priority shows for larger messages, which a bulk call of the same priority shares the link with ([Benchmarks](Benchmarks.md#call-priority)).
- **QMux over TLS** queues what TCP has accepted ahead of every call. Each runtime caps the unsent part at 16 KiB, but the data in flight still counts, so a bulk call adds about 30 ms at 50 Mbit/s whatever the priorities, against 9 ms on QUIC.
- **Rust over native QUIC** lets a bulk call add 20-45 ms at the median and about 100 ms at p99 to the calls beside it at 50 Mbit/s, whatever the priorities: quinn admits writes against the connection's flow-control credit and send window before it schedules them ([#892](https://trev.zip/llc/TrevRPC/issues/892)).

## Compressed Messages

[Compressed messages](Compression.md) work in every runtime, with these limits:

- **Go** without cgo compresses with the pure-Go `klauspost/compress`, which on 64 B to 4 KiB records is 3-6x slower than libzstd to compress with a dictionary, 2-4x slower to decompress with one from 256 B up, and 1.5-3.7x slower for stream compression, with dictionary frames up to 20% larger. Build with cgo where compression matters.
- **Kotlin** queries the server on every call, because Cronet hides connections, and never compresses unary or server-streaming request messages, whose call has no answer yet when they go out. The application supplies zstd-jni, whose AAR needs `compileSdk` 37.
- **Python** compresses with the standard library's `compression.zstd`; on a Python built without it, the client compresses and offers nothing.
- **Swift** learns which message types contain a field marked `debug_redact` from the generated method descriptors, since SwiftProtobuf keeps no field options at run time: a hand-written `MethodDescriptor` compresses such types unless it sets `requestRedacted` or `responseRedacted`.
- **JavaScript** ships libzstd as WebAssembly, `@trevrpc/zstd`, with only the strategies of levels 1 to 4, which only the separate `@trevrpc/trevrpc-js/zstd` entry point loads (about 130 KB gzipped).
- Messages without a protobuf type name (Go messages that are not generated protobuf-go types, Rust routes and calls without message types, Kotlin codecs without `messageType`) are sent uncompressed. Erlang routes and calls without message types get no dictionary, but still compress without one where the method allows it.
- **Gleam** has no compression settings: methods compress as their schema allows without a dictionary, but dictionaries and the stream compression budget cannot be configured from the binding.
- **[Stream compression](Compression.md#stream-compression)** starts at each direction's third message and never applies to unary calls or directions marked droppable or unreliable. JavaScript and Kotlin clients need compression settings (no dictionaries) to use it, since their codec is optional.

## Response Metadata

Response headers (sent before the first message) and trailing metadata (sent with the final status) are exposed everywhere, but not uniformly:

- Go: `trevrpc.CaptureResponseHeaders` and `trevrpc.CaptureResponseMetadata` for unary and client-streaming calls, `Headers()` and `TerminalStatus()` on streams, and `trevrpc.SetResponseHeader` / `trevrpc.SetResponseMetadata` on the handler's context.
- Rust: `.with_response()` on calls, `headers()` on streams, and `RequestContext::set_response_header` / `set_response_metadata` in handlers.
- JavaScript: the `onResponseHeaders` and `onResponseMetadata` call options, and `stream.headers` and `stream.status` for streams.
- Kotlin: the `onResponseHeaders` and `onResponseMetadata` fields of `CallOptions`, and `headers()` on `Client`'s call objects.
- Python: the `on_response_headers` and `on_response_metadata` call options, and `headers()` and `status()` on streaming calls.
- Erlang: the `headers` and `trailers` of a unary call's result, `trevrpc_client:headers/1` and `{eof, Trailers}` on streams, and `trevrpc_call:send_headers/2` / `set_trailers/2` in handlers.

## Generator Limitations

- Rust emits one file per protobuf package.
- Editions files are supported up to edition 2024 by the Go, Rust, Python, Swift, Kotlin, and JavaScript plugins, and refused by the Erlang, Gleam, and Elixir ones (see below).
- The Rust plugin generates services for editions files only with `codec=buffa`: `prost` cannot read editions, so with `codec=prost`, the default, it refuses them.
- JavaScript reads the `trevrpc.method` option when a client is created, so an option a method's kind cannot use fails `createClient()` rather than code generation.
- Kotlin generates against protobuf Java message classes, and an unresolved type is a generator error.
- Python generates against protobuf-py, which is pre-1.0: generated code and the runtime require the same protobuf-py minor version (`>=0.7,<0.8`).
- The Erlang, Gleam, and Elixir plugins refuse editions files, which gpb cannot represent ([#1111](https://trev.zip/llc/TrevRPC/issues/1111)), so the Erlang runtime skips the interop `editions` scenario; the Gleam one also refuses groups and names Gleam cannot take or tell apart.

## Platform Evidence

`nix flake check` runs in CI on Ubuntu 26.04 (Forgejo), with no macOS run. The desktop browser interop in it runs for Chromium and Firefox only on Linux, where the Playwright browsers are available. The Android emulator interop runs in a separate Forgejo workflow on Ubuntu 26.04 with KVM, Safari in another on macOS 27, and the Swift client in the iOS Simulator in a third on macOS 27. There is no Windows CI.

## Releases

The runtimes, their code generators, and the root share one version, set by the version group in `bumper.toml`. The QMux packages (`trevrpc-go/qmux`, `@trevrpc/qmux`, and the Hex `qmux`) and the integrations (`oteltrevrpc`, `protovalidatetrevrpc`, `trevrpc-opentelemetry`, `trevrpc-protovalidate`, `@trevrpc/effect`, `@trevrpc/protovalidate`, the Kotlin `zip.trev.trevrpc:protovalidate` and `zip.trev.trevrpc:protovalidate-javalite`, and the Hex `trevrpc_opentelemetry` and `trevrpc_protovalidate`) have versions of their own: a QMux package is released only when it changes, and an integration whenever it or its runtime changes, depending on the runtime release it was built with. A change to a QMux package or an integration also releases the runtimes with a patch, since each sits inside its runtime's directory. Bumper tags each released package directory (`trevrpc-go/v1.14.0`, `trevrpc-go/qmux/v1.13.2`, …) along with a bare `v*` tag carrying the shared version, and pushing the bare tag releases every package tagged with it: the Go modules (`trevrpc-go`, `qmux`, `oteltrevrpc`, and `protovalidatetrevrpc`) are seeded on `proxy.golang.org`/pkg.go.dev, the Rust crates `trevrpc`, `trevrpc-opentelemetry`, and `trevrpc-protovalidate` go to crates.io, the JavaScript packages `@trevrpc/trevrpc-js`, `@trevrpc/qmux`, `@trevrpc/effect`, `@trevrpc/protovalidate`, and `@trevrpc/protoc-gen-trevrpc-js` to npm, the Kotlin modules `core`, `transport-cronet`, `protoc-gen-trevrpc-kotlin`, `protovalidate`, and `protovalidate-javalite` to Maven Central under `zip.trev.trevrpc`, the Python packages `trevrpc` and `protoc-gen-trevrpc-py` to PyPI, and the Erlang, Gleam, and Elixir packages `trevrpc`, `qmux`, `trevrpc_opentelemetry`, and `trevrpc_protovalidate` to Hex. Each runtime guide lists its packages under Packages ([Go](Go-Guide.md#packages), [Rust](Rust-Guide.md#packages), [JavaScript](JavaScript-Guide.md#packages), [Kotlin](Kotlin-Guide.md#packages), [Python](Python-Guide.md#packages), [Erlang](Erlang-Guide.md#packages)). Runtimes of the same version are compatible with each other, but compatibility across different versions isn't guaranteed yet: a release may change the protocol or APIs incompatibly despite the 1.x numbers, so deploy every client and server on the same runtime version. Cross-version compatibility is a milestone for 2.0.
