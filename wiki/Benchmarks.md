# Benchmarks

## At a glance

TrevRPC, gRPC, and Connect all carry protobuf messages over streams, and all three are fast on a quiet network. They differ in what carries the streams, and that shows most on the networks phones and browsers actually use:

```mermaid
flowchart TB
    subgraph trevrpc["TrevRPC"]
        direction TB
        t1["Protobuf messages"] --> t2["QUIC streams and datagrams, TLS built in"] --> t3["UDP"]
        t2 -. "UDP blocked" .-> t4["QMux, HTTP/2, or WebSocket over TCP"]
    end
    subgraph connect["Connect"]
        direction TB
        c1["Protobuf or JSON messages"] --> c2["HTTP/1.1 or HTTP/2"] --> c3["TLS"] --> c4["TCP: one byte stream"]
    end
    subgraph grpc["gRPC"]
        direction TB
        g1["Protobuf messages"] --> g2["HTTP/2 streams"] --> g3["TLS"] --> g4["TCP: one byte stream"]
    end
```

|                              | gRPC                         | Connect                      | TrevRPC                                                        |
| ---------------------------- | ---------------------------- | ---------------------------- | -------------------------------------------------------------- |
| A lost packet delays         | every call on the connection | every call on the connection | only the stream it belonged to (QUIC)                          |
| Compression                  | each message on its own      | each message on its own      | zstd against a trained dictionary or the stream's earlier data |
| Messages that may be dropped | no                           | no                           | datagrams (QUIC)                                               |
| Metadata repeated every call | compressed by HPACK          | compressed by HPACK (HTTP/2) | sent once per connection as connection metadata                |
| Browsers                     | gRPC-Web, usually via proxy  | `fetch`                      | WebTransport, or QMux over WebSocket                           |

Three typical uses, from the tables further down this page. TrevRPC's bars are each runtime's client against its own server, and the Python client, which has no server, against the Go server; gRPC is grpc-go and Connect is connect-go, both over HTTP/2 with TLS.

### Out of the box: calls over a poor connection

At the edge of coverage, or on a congested link, a phone loses packets in bursts. With 64 calls in flight over a 20 ms round trip and about 3% loss in bursts, gRPC and Connect stall whenever TCP waits out a burst, while QUIC recovers each call on its own ([Lossy links](#lossy-links)):

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Unary calls per second, 20 ms round trip, ~3% loss in bursts"
    x-axis ["Connect: 364", "gRPC: 456", "TrevRPC Python: 546", "TrevRPC Rust: 624", "TrevRPC Erlang: 705", "TrevRPC Go: 782"]
    y-axis "calls per second" 0 --> 900
    bar [364, 456, 546, 624, 705, 782]
```

On a quiet network the advantage moves to streaming. Over loopback, 64 streams of 64-byte messages, such as a feed of events ([Comparison with gRPC and Connect](#comparison-with-grpc-and-connect)):

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Thousands of streamed messages per second, loopback, 64 streams"
    x-axis ["TrevRPC Python: 113k", "Connect: 379k", "TrevRPC Erlang: 427k", "gRPC: 1,117k", "TrevRPC Go: 2,147k", "TrevRPC Rust: 5,678k"]
    y-axis "thousands of messages per second" 0 --> 6000
    bar [113, 379, 427, 1117, 2147, 5678]
```

- On a typical Wi-Fi, LTE or 5G link, which hides radio loss as delay, every transport carries calls at about the same rate: the round trip and the bottleneck set it. QUIC's lead there is in the tail on LTE, whose rare losses hold every stream of a TCP connection: unary calls take 152-163 ms at p99 over Go's, Rust's and Erlang's QUIC, against 217-241 ms over TCP ([Access networks](#access-networks)).
- On both lossy links measured, Go's QUIC carries 1.5-2.2 times what the faster of gRPC and Connect does, in every scenario, Erlang's 1.3-1.9 times, Rust's 1.2-1.6 times, and Python's, on aioquic, 1.0-2.1 times. QMux, the TCP fallback, runs from 15% below to 9% above the baselines with less loss.
- grpc-go still leads round trips on an open stream (`bidi`) with 64 workers, and Go's QUIC trails it on concurrent unary calls and on 4 KiB messages. The Erlang runtime, on pure-Erlang QUIC, runs behind the others on loopback except with 4 KiB messages ([Erlang](#erlang)), and the Python client, on one asyncio thread, runs at 5-38% of Go's client ([Python](#python)).

### With compression: shipping logs over a constrained link

Log records, metrics, and other structured messages repeat their keys and much of their values. gRPC and Connect compress each message on its own, which finds little in a small one; TrevRPC compresses against a dictionary trained on similar messages, or against the stream's earlier messages ([Compression](#compression)). Bytes on the wire for one 256-byte log record:

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Wire bytes per 256-byte log record"
    x-axis ["gRPC, uncompressed: 555", "Connect, zstd: 498", "gRPC, zstd: 438", "TrevRPC Go, stream: 219", "TrevRPC Go, dictionary: 185"]
    y-axis "bytes" 0 --> 600
    bar [555, 498, 438, 219, 185]
```

Over a 100 Mbit/s link with a 20 ms round trip, where bandwidth is the limit, smaller messages are more messages. Uploading 1 KiB records on 64 streams:

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Thousands of 1 KiB records uploaded per second, 100 Mbit/s"
    x-axis ["Uncompressed: 5.6k", "Connect, gzip: 13.9k", "gRPC, gzip: 17.4k", "TrevRPC Rust, stream: 22.6k", "TrevRPC Rust, dictionary: 25.0k"]
    y-axis "thousands of messages per second" 0 --> 26
    bar [5.6, 13.9, 17.4, 22.6, 25.0]
```

- Stream compression needs nothing trained or deployed and comes within 2-18% of a dictionary's size.
- Compression costs CPU: over loopback, where CPU rather than bandwidth is the limit, it costs Go and Rust 9-48% of their 1 KiB round trips and gRPC 61-73%.

### With datagrams: real-time state over a lossy link

Game state, voice, and telemetry are sent at a fixed rate, and a message that arrives late is worth no more than one that never arrives. Datagram messages are never retransmitted, so none waits for a lost packet; gRPC and Connect have nothing like them ([Datagram messages](#datagram-messages)). 64 Go streams each sending 25 messages a second over a 20 ms round trip with about 3% loss in bursts:

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "99th-percentile round trip, 20 ms link, ~3% loss in bursts"
    x-axis ["Stream over TCP: 447 ms", "Stream over QUIC: 48 ms", "Datagrams over QUIC: 21 ms"]
    y-axis "milliseconds" 0 --> 500
    bar [447, 48, 21]
```

- The stream over TCP is TrevRPC's QMux transport, standing in for gRPC and Connect, which also share one TCP connection but have no fixed-rate benchmark: one lost segment stalls every stream on it, and 23% of its echoes took longer than 500 ms.
- The datagrams drop the 5% of messages the link loses instead of waiting for them. A QUIC stream of its own loses nothing and answers 90% of messages as fast; at p99 Go's stream is a round trip or so behind its datagrams (48 ms against 21), and Rust's close to level with them (44 ms against 39), so datagrams pay off when a late message is worthless.

### In the browser: TrevRPC against JSON, connect-web and gRPC-Web

Most web apps get data from their server as JSON through `fetch`, with no RPC framework; one that uses Connect calls through `fetch` too, as connect-web or gRPC-Web. TrevRPC's browser client opens a WebTransport session, or a WebSocket where it has none. 64 streams of 64-byte messages over loopback, in Chromium ([Browsers](#browsers)):

```mermaid
---
config:
  themeVariables:
    xyChart:
      plotColorPalette: "#2a7de1"
---
xychart-beta horizontal
    title "Streamed messages per second in Chromium, 64 streams"
    x-axis ["connect-web: 79k", "gRPC-Web: 80k", "connect-web, HTTP/3: 84k", "JSON: 135k", "JSON, HTTP/3: 147k", "TrevRPC, WebSocket: 210k", "TrevRPC, WebTransport: 255k"]
    y-axis "thousands of messages per second" 0 --> 300
    bar [79, 80, 84, 135, 147, 210, 255]
```

- Plain JSON runs ahead of connect-web and gRPC-Web in Chromium: 2.0-2.1k unary calls per second with 64 workers against 1.6-1.8k, and 135-147k small streamed messages, as newline-delimited JSON, against 79-84k. TrevRPC runs 2.4-3.2 times JSON's unary calls and 1.4-1.9 times its small streamed messages, and is the only one of them that streams requests: `fetch` cannot, so the others have no client-streaming or bidirectional calls in a browser.
- With 4 KiB messages, JSON over HTTP/2 streams the most of any browser lane: 51k messages per second with 64 streams, against 36k for connect-web and gRPC-Web and 32-35k for TrevRPC.
- On a lossy link the transport decides: TrevRPC over WebTransport, and JSON and connect-web over HTTP/3, carry about twice what the lanes over TCP do, and WebTransport about as much as a native client over QUIC.
- Chromium is far slower than a native client for every protocol: at most about 5-7k unary calls per second over TrevRPC's lanes, whichever TrevRPC server answers, against 74k from TrevRPC's Go client.

## About these benchmarks

TrevRPC has two layers of benchmarks: microbenchmarks inside the Go and Rust runtimes, and a load tool that runs the native clients against the servers over QUIC and QMux, next to each language's stock gRPC and Connect libraries as baselines. The Go, Rust and Erlang runtimes and the Python and Swift clients take part in the load tool; the JavaScript client runs in Chromium, next to plain JSON, connect-web and gRPC-Web ([Browsers](#browsers)); and the Kotlin client runs on Cronet in an Android emulator, over HTTP/3 and HTTP/2 ([Android](#android)).

Timings depend on the machine and on whatever else runs on it, so compare results from the same machine only. CI never gates on timings: `nix flake check` runs each benchmark once, and the load tool with a very short matrix, only to keep them working.

## Microbenchmarks

```sh
nix run .#trevrpc-bench-micro
```

This runs [`bench/micro.py`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/micro.py), which runs `go test -run '^$' -bench . -count 5 ./...` in `trevrpc-go` and in its interop module `trevrpc-go/cmd/trevrpc-interop`, and `cargo bench --workspace --bench '*'` in `trevrpc-rust`, from the checkout, and saves their output as `go.txt` and `rust.txt` in a new directory under `$TMPDIR` (`--out DIR` picks it). `--runtime go` or `--runtime rust` runs one runtime, `--bench REGEX` picks the Go benchmarks, and `--count N` sets how often each runs. To run one directly:

```sh
go -C trevrpc-go test -run '^$' -bench 'BenchmarkUnary/quic' -benchmem ./
(cd trevrpc-rust && cargo bench --bench loopback -- quic::raw)
```

| Go benchmark                                                                    | Measures                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `BenchmarkFrameWriteMessage`, `FrameAppendMessage`                              | Encoding a MESSAGE frame, at 16 B, 1 KiB, and 64 KiB                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BenchmarkFrameReadMessage`, `FrameDecodeMessage`                               | Reading and decoding a MESSAGE frame                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BenchmarkFrameDecodeStatus`, `FrameDecodeHeaders`                              | Decoding STATUS and HEADERS payloads                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BenchmarkUnary`                                                                | One unary round trip, per transport and size                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `BenchmarkServerStream`, `BenchmarkClientStream`                                | Time per streamed message (with a `msgs/s` metric), per transport and size                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `BenchmarkDroppableServerStream`                                                | Time per streamed message (with a `msgs/s` metric) of a server stream whose responses are droppable, each on a message stream of its own, over native QUIC, at 1, 4, 16 and 60 KiB                                                                                                                                                                                                                                                                                                                                        |
| `BenchmarkBidiPingPong`                                                         | One round trip on an open bidirectional stream, per transport and size                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `BenchmarkUnaryParallel`, `BenchmarkBidiPingPongParallel`                       | Unary calls, and round trips on open bidirectional streams, with 64 calls in flight on one connection: throughput under concurrency, not one call's latency                                                                                                                                                                                                                                                                                                                                                               |
| `BenchmarkUnaryValidator`                                                       | 16 B unary calls over QUIC to a route without rules, with and without a validator on the server                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `BenchmarkValidateBenchRequest`                                                 | `protovalidatetrevrpc`'s check of the [validation](#request-validation) scenarios' request, with standard rules and with CEL, at 64 B and 4 KiB (interop module)                                                                                                                                                                                                                                                                                                                                                          |
| `BenchmarkDecodeBenchRequest`                                                   | Decoding that request, for scale (interop module)                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `BenchmarkIntercept*` (`ratelimit`)                                             | The rate limiter's `Intercept` from every CPU at once, as a busy server's connections call it, with a policy generous enough that no call is rejected: `UnlimitedMethod` (a method without a policy, a map lookup), `IPv4`, `IPv6` (grouped into its prefix), `OneClient` (every call contends for one bucket), `Key` (a key function picks the bucket), and `Evicting` (more clients than buckets, so each call replaces the oldest bucket); `Rejecting` times a call that finds its bucket empty, which builds a status |
| `BenchmarkCompress`, `BenchmarkDecompress` (`internal/zstd`)                    | One small message with a dictionary                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `BenchmarkCorpusCompress`, `CorpusDecompress`, `CorpusStream` (`internal/zstd`) | The load benchmark's `records` payload at 64 B to 4 KiB, per message and over one stream, with and without the dictionary; skipped unless `$TREVRPC_ZSTD_CORPUS` points at the payload corpus                                                                                                                                                                                                                                                                                                                             |

The end-to-end Go benchmarks run in-process over loopback as `/{transport}/{size}`, with transports `quic`, `qmux`, `h3`, `h2`, `webtransport`, and `websocket`. They report allocations, which count client and server together.

| Rust bench   | Measures                                                                                                                                                                                                                                                          |
| ------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `frames`     | `encode_message_frame`, `encode_protobuf_frame`, `decode_payload` at 16 B, 1 KiB, and 64 KiB; QUIC varint encode and decode                                                                                                                                       |
| `loopback`   | `{quic,qmux}::{raw,greeter}::{unary,server_stream,client_stream,bidi}` at 16 B, 1 KiB, and 64 KiB; `raw` uses byte routes, `greeter` the generated protobuf code                                                                                                  |
| `validation` | In `trevrpc-interop`: `trevrpc-protovalidate`'s `validate_standard` and `validate_cel` of the [validation](#request-validation) scenarios' request at 64 B and 4 KiB, and for scale its `decode` into the prost type and `decode_dynamic` into a `DynamicMessage` |

Rust benches use [divan](https://docs.rs/divan) with its allocation profiler, which counts allocations on the benchmarking thread only (the client side). HTTP/3, HTTP/2, and WebTransport have no Rust client, so only the Go benchmarks cover them.

The JavaScript client has one benchmark, [`trevrpc-js/effect/bench/stream-batches.js`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-js/effect/bench/stream-batches.js), which `npm run bench` runs in `trevrpc-js/effect`; `micro.py` does not run it. It times what a server-streamed message costs through `@trevrpc/effect` and through the plain client, over the in-memory server of trevrpc-js's tests, which writes the response in transport-sized chunks that carry many frames each: `for await` and `batches()` of the plain client, and the Effect stream consumed one effect per message (`runForEach`) or one per chunk (`runForEachArray`). It prints the median and best time per message of each lane and how many chunks the consumer saw (`--messages`, `--size`, `--chunk` and `--runs` set the load).

### Comparing commits

Go output is standard `go test -bench` output, so [benchstat](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat) compares two runs. `--baseline DIR` compares an earlier run's `go.txt` with this run's and saves the comparison as `benchstat.txt`:

```sh
git checkout main && nix run .#trevrpc-bench-micro -- --runtime go --count 10 --out /tmp/old
git checkout my-branch && nix run .#trevrpc-bench-micro -- --runtime go --count 10 --out /tmp/new --baseline /tmp/old
```

`nix develop` puts the same benchstat on `PATH`, so `benchstat /tmp/old/go.txt /tmp/new/go.txt` compares two saved runs directly. Use at least `--count 10` and keep the machine idle. divan prints its own table of medians; compare two runs side by side.

## Load benchmarks

```sh
nix run .#trevrpc-bench
nix run .#trevrpc-bench -- --scenarios unary,bidi --sizes 64,4096 --concurrency 1,16,256 --duration 10
nix run .#trevrpc-bench -- --table comparison --repeat 3 --tolerance 3
```

The load tool uses the interop servers and adds a `bench` subcommand to the Go, Rust, Erlang, Python and Swift interop executables, plus a baseline for each language: its stock gRPC and Connect libraries, over HTTP/2 with TLS and their default settings except where a README says otherwise ([`bench/baseline/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/baseline/README.md)). Those are grpc-go and connect-go (`trevrpc-bench-baseline-go`), tonic and connect-rust (`-rust`), grpcbox (`-erlang`), grpcio and connect-py (`-python`), and grpc-swift (`-swift`); Erlang has no Connect library, and connect-swift does not build on Linux. Every client runs against every server over QUIC and QMux over TLS, and each baseline's clients against its own servers, or Python's and Swift's, which have none, against Go's, for every combination of scenario, message size, and concurrency. The baselines' clients and servers are named after the protocol and the language, as `grpc-go` or `connect-rust`. [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md) is the contract: flags, scenarios, and the JSON output.

The packaged `trevrpc-bench` runs the Go and Rust servers and clients, the Python and Swift clients, and the Go, Rust, Python and Swift baselines. The Erlang interop executable and the Erlang baseline are not packaged in, so name every runtime to include them:

```sh
nix shell .#trevrpc-bench .#trevrpc-erlang-interop .#trevrpc-go-interop .#trevrpc-rust .#trevrpc-py-interop .#trevrpc-swift \
  .#trevrpc-bench-baseline-{go,rust,erlang,python,swift} --command \
  trevrpc-bench --table comparison --repeat 3 --tolerance 3 \
  --server go=trevrpc-interop-go --server rust=trevrpc-interop-rust --server erlang=trevrpc-interop-erlang \
  --client go=trevrpc-interop-go --client rust=trevrpc-interop-rust --client erlang=trevrpc-interop-erlang \
  --client python=trevrpc-interop-python --client swift=trevrpc-interop-swift \
  --baseline go=trevrpc-bench-baseline-go --baseline rust=trevrpc-bench-baseline-rust \
  --baseline erlang=trevrpc-bench-baseline-erlang --baseline python=trevrpc-bench-baseline-python \
  --baseline swift=trevrpc-bench-baseline-swift --browser chromium
```

The Android client runs on an emulator that the runner boots inside the emulated network, against the Go server ([Android](#android)):

```sh
EMULATOR=$(nix build --no-link --print-out-paths .#trevrpc-kotlin.benchAndroidEmulator)/bin/trevrpc-bench-android
nix run .#trevrpc-bench -- --table comparison --repeat 3 --tolerance 3 \
  --server go=trevrpc-interop-go --client android=$EMULATOR --android-emulator
```

The Erlang, Swift and Android clients report no wire bytes.

| Scenario                   | One operation                                                       |
| -------------------------- | ------------------------------------------------------------------- |
| `unary`                    | A unary echo                                                        |
| `server-stream`            | A call streaming `--messages` responses (100)                       |
| `client-stream`            | A call uploading `--messages` requests (100)                        |
| `bidi`                     | One round trip on a stream each worker keeps open                   |
| `unreliable-server-stream` | `server-stream` on a method whose responses may travel as datagrams |
| `unreliable-client-stream` | `client-stream` on a method whose requests may travel as datagrams  |
| `paced`                    | One echo of a message sent at a fixed rate on a stream              |
| `unreliable-paced`         | `paced` on a method whose messages may travel as datagrams          |
| `burst-stream`             | A burst of `--messages` echoes on a stream, then `--pause` idle     |
| `validation-unary`         | `unary` with a request whose rules `--validation` picks             |
| `validation-client-stream` | `client-stream` with requests whose rules `--validation` picks      |

`--concurrency` is the number of workers sharing one channel, each with one call or stream in flight. The channel uses one connection, except that the Rust and Erlang clients spread QUIC calls over several once they work them hard enough ([Rust](Rust-Guide.md#several-quic-connections), [Erlang](Erlang-Guide.md#several-quic-connections)). The defaults (64-byte messages, concurrency 1 and 64, 5 s runs after 1 s of warmup) take a few minutes.

- **Repeats.** `--repeat N` runs each cell up to N times and reports the run with the median messages per second. With `--tolerance PERCENT`, a cell stops repeating once two of its runs agree within that share.
- **Tables.** `--table NAME` runs only the cells one table on this page reads, with its options: `comparison`, `compression`, `link`, `lossy`, `metadata`, `datagrams`, `validation`, `burst`, `priority`, `live`, `video`, `browser`, `browser-compression`, `browser-lossy`, `access`, or `coverage` (see [`bench/tables.py`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/tables.py)).
- **Run length.** The loopback tables run 3 s per cell after 0.5 s of warmup, which measured the same as 5 s after 1 s within the runs' spread; the tables of impaired links, [Lossy links](#lossy-links), [Access networks](#access-networks), [Poor coverage](#poor-coverage) and the browsers' lossy link, run 20 s after 3 s, since deep queues take seconds to settle and outages and TCP's backoffs need several per window. An operation counts, with its latency, when it finishes inside the window, whenever it started. A streaming message counts when it moves inside the window, provided its call succeeds: a server-stream response when it arrives, a client-stream request when it is sent. So a call that straddles either end of the window still counts the messages it moved inside it, and cells whose calls take a sizeable part of the window, or run longer than it, read their real rate.
- **Total time.** The twelve tables of the 2026-12-03 session ([The bench host](#the-bench-host)), all but `priority`, `live` and `burst`, took 10 hours 52 minutes with `--repeat 3 --tolerance 3` on the [bench host](#the-bench-host), with the Erlang runtime named: 2 hours 35 minutes for the lossy links, 4 hours 14 minutes for the access networks, 58 minutes for poor coverage, 1 hour 58 minutes for the three browser tables, and 1 hour 7 minutes for the other six. The Android client's pass over the same tables took another 1 hour 55 minutes. The `burst` table took 33 minutes for the native clients and about 14 minutes for one Android pass of three rounds.

The summary table has one row per cell. Its columns:

- `ops/s` and `msgs/s`: operations and application messages per second. A streaming operation carries `--messages` messages.
- `MB/s`: payload throughput, `msgs/s * size`.
- `p50us` and `p99us`: whole-operation latency percentiles in microseconds, of the operations that finished inside the window. For `bidi` that is one ping-pong; for streaming scenarios it is a whole call. A cell in which no call finished inside the window, but messages moved there, shows `-`.
- `wire_B/msg`: bytes the client's connections sent and received per message, including framing, acknowledgements, flow control, and encryption overhead. QUIC counts packet bytes, and gRPC and Connect count bytes on the TCP connection under TLS; the QMux clients and the Erlang and Android clients do not report it.
- `lost%`: for the `unreliable-*` scenarios, the share of messages sent but not delivered.
- `key_p99us`: for the [video scenarios](#video-frames), the p99 of how long after it was due each keyframe arrived, in microseconds, counting one that never arrived until its call ended.
- `key_lost%`: for the video scenarios, the share of the keyframes due in the window that never arrived.
- `late%`: over a link with a delay, the share of `unary`, `bidi` and paced operations that took longer than twice the link's round trip, or for the paced scenarios the share of messages that did or never arrived in time.
- `recov_ms`: over a link with outages or pauses, the median over the outages of how long the client took to get back to 90% of its throughput before the outage.
- `spread%`: with `--repeat`, the range of the runs' messages per second as a share of the median.

The JSON results (`results.jsonl` in the output directory) carry the same fields plus `p90` and `p999`, and with `--repeat`, `repeats` and every run's `msgs_per_sec_runs`.

### The bench host

The results on this page come from one machine, the bench host: a dedicated Ryzen 7 5800X (8 cores, 16 threads) with 27 GB of memory, running NixOS with Linux 6.18. Benchmarks run through `bench-run`, which pins them to 7 of the 8 cores (both threads of each, 14 in all) and keeps the host's CI jobs off those cores while a benchmark runs. The cores run at their base clock, 3.8 GHz, with boost turned off and the `performance` governor, so that runs repeat. The benchmark's client and server share the 14 threads.

Every table is the median of up to three runs (`--table NAME --repeat 3 --tolerance 3`) of TrevRPC at `d7e97047` (`main` after [#833](https://trev.zip/llc/TrevRPC/pulls/833), version 1.14.1), from one session on 2026-12-03 and 2026-12-04, before each language had a baseline of its own: their gRPC and Connect columns are grpc-go's and connect-go's. It ran every table first with the Go, Rust and Erlang servers and clients, the Python client, the baselines and Chromium, then every table again with only the Android client and the Go server, so that the emulator never ran next to another client's cells. Most loopback cells spread under 3% across their runs, Erlang's and Android's more; lossy links, where a run can hit a burst at the wrong moment, spread far more, over TCP most.

Earlier revisions of this page ran on the same machine with boost on and the benchmark free to use all 16 threads, and before 2026-11-06 on a shared container; and until this one, they counted only operations that started and ended inside the window ([#817](https://trev.zip/llc/TrevRPC/issues/817)), which read cells whose calls take a sizeable part of the window low. So do not compare numbers with older revisions; compare a change by alternating old and new binaries in one session.

## Comparison with gRPC and Connect

`--table comparison`: loopback on the [bench host](#the-bench-host), in thousands of messages per second. TrevRPC columns are each runtime's client against its own server, and the Python client against the Go server. The Android client's columns are under [Android](#android).

| Scenario, size, workers    | gRPC  | Connect | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Go QMux | Rust QMux | Erlang QMux | Python QMux |
| -------------------------- | ----- | ------- | ------- | --------- | ----------- | ----------- | ------- | --------- | ----------- | ----------- |
| `unary`, 64 B, 1           | 10.0  | 6.5     | 7.7     | 13.6      | 4.6         | 2.9         | 11.8    | 10.4      | 5.5         | 4.6         |
| `unary`, 64 B, 64          | 90    | 23      | 73      | 132       | 56          | 11.6        | 93      | 135       | 55          | 15.5        |
| `unary`, 4 KiB, 64         | 73    | 14.3    | 31      | 90        | 28          | 3.1         | 44      | 39        | 48          | 11.3        |
| `server-stream`, 64 B, 1   | 421   | 58      | 358     | 595       | 58          | 69          | 479     | 619       | 225         | 105         |
| `server-stream`, 64 B, 64  | 1,117 | 379     | 2,147   | 5,678     | 427         | 113         | 1,940   | 3,584     | 969         | 157         |
| `server-stream`, 4 KiB, 64 | 172   | 49      | 119     | 390       | 113         | 8.5         | 189     | 131       | 122         | 51          |
| `client-stream`, 64 B, 1   | 358   | 44      | 207     | 444       | 30          | 61          | 361     | 516       | 216         | 111         |
| `client-stream`, 64 B, 64  | 903   | 47      | 1,204   | 3,175     | 349         | 81          | 1,237   | 2,713     | 1,012       | 160         |
| `client-stream`, 4 KiB, 64 | 112   | 35      | 54      | 150       | 62          | 3.3         | 82      | 79        | 92          | 33          |
| `bidi`, 64 B, 1            | 16.6  | 13.8    | 10.4    | 16.2      | 6.8         | 3.3         | 19.4    | 14.3      | 8.3         | 6.6         |
| `bidi`, 64 B, 64           | 316   | 41      | 208     | 194       | 120         | 21          | 294     | 232       | 135         | 33          |
| `bidi`, 4 KiB, 64          | 144   | 24      | 47      | 115       | 40          | 3.5         | 93      | 47        | 83          | 19.9        |

- **Small streamed messages.** TrevRPC leads here: with 64 workers, Rust over QUIC streams 5.1 times as many 64-byte `server-stream` messages as grpc-go and 3.5 times as many `client-stream` ones, and Go 1.3-1.9 times as many over either transport.
- **Concurrent unary calls.** Rust leads with 64 workers, at 135k calls per second over QMux and 132k over QUIC against grpc-go's 90k; Go over QMux runs level with grpc-go (93k), and Go over QUIC reaches 73k. With 4 KiB messages Rust over QUIC leads every scenario but `bidi`, where grpc-go is ahead (144k round trips against 115k). Its channel [spreads calls over several connections](Rust-Guide.md#several-quic-connections) once it starts 5,000 calls per second, moves 100 MB/s, or opens streams that crowd a connection.
- **`bidi` round trips.** grpc-go leads with 64 workers (316k), ahead of Go over QMux (294k), Rust over QMux (232k), Go over QUIC (208k) and Rust over QUIC (194k).
- **Latency.** Rust over QUIC has the lowest single-worker median unary latency, 69 µs, against 83 µs for Go over QMux, 98 µs for gRPC and 151 µs for Connect.
- **Connect.** It runs on `net/http`'s HTTP/2 and is the slowest client with 64 workers in every cell but the Python client's. It flushes each streamed message separately, so `client-stream` stays near 44-47k messages per second whatever the concurrency.
- **Wire bytes.** Wire bytes per message are within 3% across the three for 4 KiB messages. At 64 bytes, a `server-stream` message costs 74 bytes over QUIC, 83 over gRPC, and 86 over Connect.

### Erlang

The Erlang runtime runs on erlang_quic, which is pure Erlang, and a connection's packets all go through one process. Since [#634](https://trev.zip/llc/TrevRPC/pulls/634) it runs its connections and listeners on OTP's `socket` module wherever erlang_quic finds it (Linux), which sends packets in GSO batches and receives them with GRO ([Performance](Erlang-Guide.md#performance)); this is the first revision of this page that measures it. Over QUIC one Erlang stream carries 58k 64-byte messages per second, against Go's 358k, so streaming one worker's small messages runs at 14-16% of Go over QUIC, and with 64 workers at 20-29%; small unary calls and round trips run at 58-77%. With 4 KiB messages and 64 workers it runs level with Go over QUIC, at 85-115% (`client-stream` 62k messages per second against Go's 54k), where the previous revision, before #634 and before the counting change of [#817](https://trev.zip/llc/TrevRPC/issues/817), measured 16-37%. Its channel spreads busy calls over up to four connections ([Several QUIC connections](Erlang-Guide.md#several-quic-connections)), and the server runs one process for each.

Over QMux, which is in-tree and runs on OTP's `ssl`, Erlang runs from level with its QUIC throughput to 7 times it, ahead of Go and Rust over QMux on 4 KiB `unary` (48k calls per second against 44k and 39k) and `client-stream` (92k against 82k and 79k), and ahead of Rust over QMux on 4 KiB `bidi` (83k against 47k). With small messages it runs at 27-58% of Rust over QMux. One call at a time, an Erlang unary call takes 179 µs at the median over QMux and 212 µs over QUIC.

Erlang's cells spread more across runs than the others' (38% for 64-byte `server-stream` over QUIC with 64 workers, whose runs carried 268k to 430k messages per second), so read single Erlang cells as rough. One busy Erlang QUIC connection runs in one process, which caps what it carries ([#798](https://trev.zip/llc/TrevRPC/issues/798)); TrevRPC's fork of erlang_quic has cut its per-packet costs ([#797](https://trev.zip/llc/TrevRPC/issues/797)).

### Python

The Python client (`trevrpc-py`, on aioquic and protobuf-py) runs every worker as a task on one asyncio event loop, which also runs its connections, and has no server, so its cells run against the Go server. aioquic processes every QUIC packet in Python, which caps one event loop at about 30,000 packets per second ([#816](https://trev.zip/llc/TrevRPC/issues/816)), so the Python client runs at 5-38% of Go's client over QUIC: 19-38% with one worker and 5-16% with 64. 4 KiB messages, which take three packets each, suffer most: 3.1-8.5k messages per second with 64 workers.

Over QMux, which runs on asyncio's TLS streams, the kernel and OpenSSL carry the bytes, and the Python client runs 1.3-10 times its QUIC throughput: 15.5k unary calls per second with 64 workers against 11.6k, and 51k 4 KiB `server-stream` messages against 8.5k. One call at a time, a unary call takes 215 µs at the median over QMux and 328 µs over QUIC, against 83 µs and 126 µs for Go's client.

On a link, where the link rather than the client is the limit, the Python client keeps up: on the [lossy links](#lossy-links) its QUIC carries 1.0-2.1 times what the faster of gRPC and Connect does, and on the [access networks](#access-networks) it runs within about 10% of the other clients. Without loss, it streams 19.4k 1 KiB `server-stream` messages per second over QUIC against the others' 28-32k, since 64 workers' messages are more packets than one event loop handles.

### Swift

The Swift client (`trevrpc-swift`, on swift-nio-quic, swift-nio-ssl and swift-protobuf) runs every worker as a task on Swift's global concurrent executor, and its connections on swift-nio's event loops, and has no server, so its cells run against the Go server, as the Python client's do. It runs every scenario and compression mode, and reports no wire bytes, since its connection stats count no bytes received. It is not in the tables on this page yet: they come from a session before it took part.

In a small run on the bench host (4 cores; unary and `bidi` at 64 B and 4 KiB, with one worker and 64, against the Go server), the Swift client carried 61-78% of what Go's client does over QUIC with one worker, but only 18-25% with 64 over one connection: swift-nio-quic runs all of a connection's work on one swift-nio event loop thread, which 64 workers keep busy (opening each stream and attaching its protocol stack, a packet for each write, delivering its events). The client hands the event loop each connection's reads and writes in batches and reads what arrives without waiting to be asked, which carried 31% more `bidi` round trips, and, like the Rust and Erlang channels, a Swift channel spreads its QUIC calls over several connections once it starts more than 5,000 calls a second per connection, or its streams crowd one. With both, 64 workers carried 43.8k unary 64 B calls a second (2.9 times as many as before, 72% of Go's client), 88.1k `bidi` round trips (3.1 times, 56%) and 19.0k unary 4 KiB calls (3.1 times, 74%); one worker carries what it did. Over QMux, where the kernel and BoringSSL carry the bytes, it carried 70-98% of what Go's client does. Most of what is left is swift-nio-quic's and SwiftNetwork's own work, which pays for Swift's runtime exclusivity checks and unspecialized generics: building the client with `-enforce-exclusivity=unchecked` and `-cross-module-optimization` carried 29% more over one connection.

### Android

The Android client (`trevrpc-kotlin`, on Cronet) runs in an Android emulator on the bench host: an x86_64 guest under KVM, with a software GPU and QEMU's user-mode networking, which carries the guest's packets over sockets on the host. It calls the Go server over HTTP/3, in the QUIC columns, and over HTTP/2 with QUIC off, in the QMux columns, and runs `unary`, `server-stream`, `client-stream`, `bidi` and `paced` over one connection, without compression, as well as the [validation scenarios](#checking-on-the-client). So its numbers measure the emulator as much as Cronet, and they spread widely between runs over loopback: its three single-worker `unary` runs over HTTP/3 carried 90 to 598 calls per second.

`--table comparison` for the Android client, in thousands of messages per second, next to Go's client against the same server:

| Scenario, size, workers    | Android HTTP/3 | Android HTTP/2 | Go QUIC | Go QMux |
| -------------------------- | -------------- | -------------- | ------- | ------- |
| `unary`, 64 B, 1           | 0.4            | 1.7            | 7.7     | 11.8    |
| `unary`, 64 B, 64          | 1.8            | 4.4            | 73      | 93      |
| `unary`, 4 KiB, 64         | 1.6            | 3.7            | 31      | 44      |
| `server-stream`, 64 B, 1   | 38             | 59             | 358     | 479     |
| `server-stream`, 64 B, 64  | 146            | 160            | 2,147   | 1,940   |
| `server-stream`, 4 KiB, 64 | 17.4           | 23             | 119     | 189     |
| `client-stream`, 64 B, 1   | 5.5            | 6.2            | 207     | 361     |
| `client-stream`, 64 B, 64  | 19.3           | 27             | 1,204   | 1,237   |
| `client-stream`, 4 KiB, 64 | 7.9            | 10.3           | 54      | 82      |
| `bidi`, 64 B, 1            | 2.3            | 0.6            | 10.4    | 19.4    |
| `bidi`, 64 B, 64           | 6.2            | 6.2            | 208     | 294     |
| `bidi`, 4 KiB, 64          | 4.3            | 5.0            | 47      | 93      |

- **Over loopback the emulator is the limit.** Every Android cell runs at 2-22% of Go's client, below even Chromium's TrevRPC lanes for unary calls (2.8-6.3k calls per second). A single unary call takes 1.7 ms at the median over HTTP/3 and 0.56 ms over HTTP/2, and an upload of 100 64-byte messages 16-18 ms, about 170 µs per message. HTTP/2 runs ahead of HTTP/3 in most cells; a single `bidi` stream over HTTP/2 waits about 1.6 ms per round trip, against 0.4 ms over HTTP/3.
- **On a link the emulator stops mattering.** On the [lossy links](#lossy-links) Cronet's HTTP/3 carries 1.4-2.1 times what the faster of gRPC and Connect does, as much as Go's QUIC or more, and has the shortest tail of any lane: at about 1% loss in bursts, 24% of its `bidi` round trips take longer than 40 ms, against 66% over Go's QUIC and 98-100% over TCP. Its HTTP/2 runs level with the baselines. On the [access networks](#access-networks) it runs within a few percent of the native clients, except for downloads on Wi-Fi (4.9k messages per second over HTTP/3 against 7.0-7.6k) and a slower median call on LTE (137 ms against 118-123 ms).

## Browsers

`--browser chromium` runs the browser client in Chromium, next to connect-web and gRPC-Web, which call a connect-go server through `fetch`, and plain JSON, which calls a `net/http` handler with `encoding/json` on the same server (see [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#browsers)). Each cell opens a page in headless Chromium whose workers share one channel, or one connect-web transport; every run first checks that it runs over its lane: the channel's transport, or the HTTP version of a first call. `fetch` cannot stream a request, so connect-web, gRPC-Web and JSON run `unary` and `server-stream` only.

The JSON lanes are what most web apps do: the page posts `JSON.stringify` of the request and reads `response.json()`, and `server-stream` answers with newline-delimited JSON, one line per message, which the page parses as the body arrives. They carry Echo's fields, `{"message": ...}`, and compress nothing, as connect-web and gRPC-Web here do not.

The numbers measure the browser as much as the protocol: Chromium's network service runs in a process of its own, every message crosses into the page, and the client runs on the page's one JavaScript thread. Browsers expose no byte counts, so there are no wire bytes here, and the page is cross-origin isolated so that its timers resolve to 5 µs. The browser client encodes and decodes with the message codecs that [`protoc-gen-trevrpc-js`](JavaScript-Guide.md#message-codecs) generates.

`--table browser` on the [bench host](#the-bench-host), in thousands of messages per second: the native clients over QUIC and connect-go's client for reference, each against its own server (Python and Android against the Go server), then Chromium's lanes, TrevRPC's against the Go server:

| Scenario, size, workers    | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Android HTTP/3 | connect-go | WebTransport | WebSocket | connect-web | connect-web, HTTP/3 | gRPC-Web | JSON | JSON, HTTP/3 |
| -------------------------- | ------- | --------- | ----------- | ----------- | -------------- | ---------- | ------------ | --------- | ----------- | ------------------- | -------- | ---- | ------------ |
| `unary`, 64 B, 1           | 7.8     | 13.2      | 4.7         | 3.0         | 0.3            | 6.6        | 2.8          | 4.7       | 1.0         | 1.0                 | 1.0      | 1.1  | 1.2          |
| `unary`, 64 B, 64          | 74      | 132       | 56          | 11.6        | 2.4            | 23         | 5.1          | 6.3       | 1.8         | 1.8                 | 1.6      | 2.1  | 2.0          |
| `unary`, 4 KiB, 1          | 5.5     | 10.2      | 3.3         | 1.7         | 0.7            | 5.2        | 2.4          | 3.8       | 0.9         | 0.9                 | 0.9      | 1.0  | 1.0          |
| `unary`, 4 KiB, 64         | 30      | 91        | 28          | 3.1         | 2.6            | 14.6       | 4.5          | 4.8       | 1.5         | 1.5                 | 1.4      | 1.8  | 1.8          |
| `server-stream`, 64 B, 1   | 356     | 597       | 57          | 71          | 53             | 58         | 169          | 179       | 36          | 63                  | 35       | 43   | 93           |
| `server-stream`, 64 B, 64  | 2,164   | 5,686     | 428         | 114         | 140            | 367        | 255          | 210       | 79          | 84                  | 80       | 135  | 147          |
| `server-stream`, 4 KiB, 1  | 71      | 124       | 26          | 9.2         | 11.3           | 25         | 42           | 32        | 18.8        | 22                  | 19.5     | 24   | 22           |
| `server-stream`, 4 KiB, 64 | 118     | 391       | 94          | 8.7         | 18.0           | 49         | 32           | 35        | 36          | 15.4                | 36       | 51   | 16.9         |
| `client-stream`, 64 B, 1   | 207     | 446       | 31          | 61          | 5.6            | 44         | 54           | 39        |             |                     |          |      |              |
| `client-stream`, 64 B, 64  | 1,206   | 3,186     | 354         | 81          | 20             | 47         | 90           | 44        |             |                     |          |      |              |
| `client-stream`, 4 KiB, 1  | 28      | 63        | 13.7        | 3.8         | 3.0            | 27         | 12.7         | 13.3      |             |                     |          |      |              |
| `client-stream`, 4 KiB, 64 | 55      | 147       | 61          | 3.4         | 7.7            | 35         | 15.9         | 14.2      |             |                     |          |      |              |
| `bidi`, 64 B, 1            | 10.2    | 15.3      | 6.9         | 3.4         | 2.3            | 13.7       | 8.2          | 7.6       |             |                     |          |      |              |
| `bidi`, 64 B, 64           | 209     | 195       | 119         | 21          | 6.3            | 41         | 31           | 15.4      |             |                     |          |      |              |
| `bidi`, 4 KiB, 1           | 6.5     | 11.2      | 4.5         | 2.0         | 1.5            | 8.0        | 5.8          | 5.4       |             |                     |          |      |              |
| `bidi`, 4 KiB, 64          | 47      | 115       | 41          | 3.5         | 4.2            | 23         | 15.3         | 10.1      |             |                     |          |      |              |

TrevRPC's browser lanes against each server, WebTransport then WebSocket, in thousands of messages per second:

| Scenario, size, workers    | WebTransport, Go | WebTransport, Rust | WebTransport, Erlang | WebSocket, Go | WebSocket, Rust | WebSocket, Erlang |
| -------------------------- | ---------------- | ------------------ | -------------------- | ------------- | --------------- | ----------------- |
| `unary`, 64 B, 1           | 2.8              | 3.2                | 1.7                  | 4.7           | 4.9             | 3.2               |
| `unary`, 64 B, 64          | 5.1              | 5.5                | 3.6                  | 6.3           | 6.0             | 7.2               |
| `unary`, 4 KiB, 1          | 2.4              | 2.5                | 1.4                  | 3.8           | 4.2             | 2.9               |
| `unary`, 4 KiB, 64         | 4.5              | 4.8                | 3.2                  | 4.8           | 5.3             | 5.6               |
| `server-stream`, 64 B, 1   | 169              | 184                | 24                   | 179           | 195             | 135               |
| `server-stream`, 64 B, 64  | 255              | 277                | 27                   | 210           | 230             | 153               |
| `server-stream`, 4 KiB, 1  | 42               | 48                 | 18.0                 | 32            | 31              | 28                |
| `server-stream`, 4 KiB, 64 | 32               | 33                 | 21                   | 35            | 31              | 30                |
| `client-stream`, 64 B, 1   | 54               | 59                 | 52                   | 39            | 43              | 45                |
| `client-stream`, 64 B, 64  | 90               | 97                 | 73                   | 44            | 49              | 55                |
| `client-stream`, 4 KiB, 1  | 12.7             | 14.6               | 11.8                 | 13.3          | 14.9            | 14.8              |
| `client-stream`, 4 KiB, 64 | 15.9             | 17.1               | 4.6                  | 14.2          | 14.0            | 14.0              |
| `bidi`, 64 B, 1            | 8.2              | 8.3                | 4.9                  | 7.6           | 7.2             | 5.6               |
| `bidi`, 64 B, 64           | 31               | 32                 | 21                   | 15.4          | 17.5            | 19.0              |
| `bidi`, 4 KiB, 1           | 5.8              | 6.0                | 3.2                  | 5.4           | 5.5             | 4.3               |
| `bidi`, 4 KiB, 64          | 15.3             | 15.5               | 9.9                  | 10.1          | 11.0            | 11.5              |

`--table browser-lossy`: 64 workers, 1 KiB messages, 10 per streaming call, over a 20 ms round trip with about 3% loss in bursts ([Lossy links](#lossy-links)), in 20 s windows, in messages per second. TrevRPC's browser lanes show the Go, Rust and Erlang servers:

| Scenario        | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Android HTTP/3 | connect-go | WebTransport    | WebSocket       | connect-web | connect-web, HTTP/3 | gRPC-Web | JSON | JSON, HTTP/3 |
| --------------- | ------- | --------- | ----------- | ----------- | -------------- | ---------- | --------------- | --------------- | ----------- | ------------------- | -------- | ---- | ------------ |
| `unary`         | 808     | 642       | 718         | 532         | 795            | 463        | 825 / 686 / 753 | 451 / 408 / 443 | 468         | 794                 | 414      | 447  | 766          |
| `server-stream` | 1,007   | 720       | 754\*       | 880         | 953            | 496        | 902 / 704 / 755 | 202 / 316 / 376 | 387         | 982                 | 72       | 273  | 887          |
| `client-stream` | 871     | 612       | 770         | 518         | 963            | 503        | 854 / 666 / 940 | 502 / 356 / 354 |             |                     |          |      |              |
| `bidi`          | 891     | 619       | 714         | 600         | 862            | 319        | 935 / 690 / 758 | 444 / 426 / 399 |             |                     |          |      |              |

Cells over TCP spread widely under this loss: gRPC-Web's three `server-stream` runs carried 65 to 458 messages per second, and WebSocket's against the Go server 60 to 597.

\* From its two runs without failures. In the third the Erlang channel, finding its QUIC connection failed, connected over QMux instead, and 64,576 of its calls failed in the window ([#837](https://trev.zip/llc/TrevRPC/issues/837)); ten more runs of the cell right after the session stayed on QUIC without failures..

- **Small messages.** TrevRPC runs 2.5-3.9 times connect-web and gRPC-Web: with 64 workers, 5.1-6.3k unary calls per second against 1.6-1.8k, and 210-255k streamed 64-byte messages against 79-84k. One call at a time, a unary call takes 200 µs at the median over WebSocket and 340 µs over WebTransport, against 940-1,000 µs.
- **Plain JSON.** JSON through `fetch` runs ahead of connect-web and gRPC-Web in nearly every cell, over the same HTTP version: 2.0-2.1k unary calls per second with 64 workers against 1.6-1.8k, 835-885 µs for one call against 940-1,000 µs, and 135-147k streamed 64-byte messages against 79-84k. TrevRPC still runs 2.4-3.2 times its unary calls and 1.4-1.9 times its small streamed messages.
- **Large messages.** With 4 KiB messages and 64 streams, JSON over HTTP/2 streams 51k messages per second, connect-web over HTTP/2 and gRPC-Web 36k, and TrevRPC 32-35k; over HTTP/3, JSON and connect-web fall to 15-17k.
- **Streaming requests.** Only TrevRPC streams requests from a browser: connect-web, gRPC-Web and JSON reach the server through `fetch`, which sends a request body whole.
- **WebSocket and WebTransport.** WebSocket leads unary calls (6.3k per second against 5.1k with 64 workers, 200 µs against 340 µs for one), and WebTransport leads with many small streamed messages: `server-stream` at 255k messages per second against 210k, `client-stream` at 90k against 44k, and `bidi` at 31k round trips against 15k. Opening a WebTransport stream, writing to it and closing it each cross into Chromium's network service, where a QMux stream lives in the page.
- **The server.** Against the Rust server the WebTransport lanes run level to 15% faster than against the Go server, and the WebSocket lanes from 11% slower to 14% faster. Against the Erlang server WebSocket runs close: with 64 workers it is the fastest of the three on `unary` (7.2k calls per second), `client-stream` and `bidi`, and the slowest on `server-stream` (153k messages per second against 210-230k). WebTransport against it runs slower: 3.6k unary calls, 73k uploaded 64-byte messages against 90-97k, and 27k downloaded ones against 255-277k, since, when this was measured, an Erlang WebTransport session returned each stream's credit only when its one process was done with the stream's data (the session has returned it as each call reads since [#609](https://trev.zip/llc/TrevRPC/issues/609), and these cells have not been measured again); 64 uploads of 400 KiB at once now complete, at 4.6k messages per second against 16-17k.
- **The browser is the limit.** Every lane runs far below a native client: Chromium tops out at about 5-7k unary calls per second over TrevRPC's lanes, where TrevRPC's Go client runs 74k and connect-go's 23k over loopback.
- **Lossy links.** On the lossy link the transport decides, not the RPC protocol. TrevRPC over WebTransport carries 1.6-4.5 times what it does over WebSocket against the same server, and 0.9-1.2 times what that server's native client does over QUIC, since the link is now the limit. JSON and connect-web over HTTP/3 keep up on the calls they can make (766-794 unary calls per second against 825 over WebTransport to the Go server, and 887-982 `server-stream` messages against 902), while connect-web, gRPC-Web and JSON over HTTP/2 carry 72-468, about what TrevRPC over WebSocket does (202-502).

### Compression in the browser

The browser client runs the same [compression modes](#compression) as the native clients, on the `records` payload, with the zstd codec trevrpc-js runs as WebAssembly on the page's thread; connect-web and gRPC-Web have no compression of their own, and the JSON API sends its JSON as it is, so only the TrevRPC lanes run here. `--table browser-compression` on the [bench host](#the-bench-host), in thousands of messages per second with 64 workers: Chromium's lanes against the Go, Rust and Erlang servers, and the native clients over QUIC against their own server, or the Python client against the Go server, for reference. The Android client compresses nothing, so it has no row.

| Client, scenario, size               | `none`             | `dictionary`       | `stream`           | `stream-dictionary` |
| ------------------------------------ | ------------------ | ------------------ | ------------------ | ------------------- |
| WebTransport, `bidi`, 256 B          | 28 / 31 / 20       | 22 / 24 / 18.1     | 18.6 / 20 / 18.6   | 18.4 / 19.5 / 18.7  |
| Go QUIC, `bidi`, 256 B               | 187                | 142                | 131                | 128                 |
| Rust QUIC, `bidi`, 256 B             | 184                | 139                | 135                | 121                 |
| Erlang QUIC, `bidi`, 256 B           | 79                 | 65                 | 64                 | 63                  |
| Python QUIC, `bidi`, 256 B           | 10.4               | 9.8                | 9.6                | 9.3                 |
| WebTransport, `bidi`, 1 KiB          | 21 / 23 / 18.4     | 15.1 / 16.4 / 15.2 | 11.6 / 12.3 / 11.9 | 11.5 / 12.1 / 12.6  |
| WebSocket, `bidi`, 1 KiB             | 10.9 / 11.9 / 12.3 | 8.5 / 9.3 / 9.3    | 7.3 / 7.8 / 7.7    | 7.4 / 7.7 / 7.9     |
| Go QUIC, `bidi`, 1 KiB               | 117                | 104                | 78                 | 79                  |
| Rust QUIC, `bidi`, 1 KiB             | 157                | 115                | 93                 | 82                  |
| Erlang QUIC, `bidi`, 1 KiB           | 50                 | 41                 | 37                 | 38                  |
| Python QUIC, `bidi`, 1 KiB           | 4.8                | 5.3                | 4.9                | 4.8                 |
| WebTransport, `bidi`, 4 KiB          | 10.2 / 11.8 / 9.0  | 7.4 / 8.2 / 7.7    | 5.9 / 6.2 / 6.3    | 5.5 / 5.7 / 5.8     |
| Go QUIC, `bidi`, 4 KiB               | 45                 | 54                 | 39                 | 35                  |
| Rust QUIC, `bidi`, 4 KiB             | 105                | 80                 | 59                 | 41                  |
| Erlang QUIC, `bidi`, 4 KiB           | 18.9               | 17.5               | 16.8               | 16.0                |
| Python QUIC, `bidi`, 4 KiB           | 1.5                | 1.9                | 1.8                | 1.8                 |
| WebTransport, `client-stream`, 1 KiB | 34 / 39 / 39       | 25 / 29 / 29       | 22 / 26 / 25       | 22 / 25 / 26        |
| WebSocket, `client-stream`, 1 KiB    | 27 / 21 / 25       | 18.0 / 19.7 / 20   | 16.2 / 17.7 / 18.5 | 16.3 / 17.7 / 18.5  |
| Go QUIC, `client-stream`, 1 KiB      | 156                | 245                | 199                | 194                 |
| Rust QUIC, `client-stream`, 1 KiB    | 605                | 600                | 551                | 505                 |
| Erlang QUIC, `client-stream`, 1 KiB  | 80                 | 78                 | 73                 | 73                  |
| Python QUIC, `client-stream`, 1 KiB  | 5.5                | 6.7                | 6.8                | 6.7                 |
| WebTransport, `unary`, 1 KiB         | 4.4 / 4.8 / 3.7    | 3.8 / 4.0 / 3.5    | 3.7 / 3.9 / 3.5    | 3.7 / 3.8 / 3.5     |
| WebSocket, `unary`, 1 KiB            | 5.2 / 5.1 / 5.6    | 4.4 / 4.3 / 4.7    | 4.3 / 4.3 / 4.6    | 4.4 / 4.2 / 4.7     |
| Go QUIC, `unary`, 1 KiB              | 57                 | 47                 | 45                 | 47                  |
| Rust QUIC, `unary`, 1 KiB            | 114                | 91                 | 86                 | 90                  |
| Erlang QUIC, `unary`, 1 KiB          | 33                 | 26                 | 26                 | 26                  |
| Python QUIC, `unary`, 1 KiB          | 4.0                | 4.1                | 3.9                | 4.1                 |

Browsers count no bytes, but the codec and its level are the native clients', so messages shrink as much as in the [wire-byte table](#compression): a 1 KiB message takes about 520-560 bytes on the wire compressed, against 2,120 uncompressed. Most cells spread under 5% across their runs, and none more than about 9%.

- **About the same share as natively.** Over WebTransport against the Go and Rust servers, the dictionary mode costs 21-31% of `bidi` round trips at 256 B to 4 KiB, and the stream modes 34-52%, against 11-27% and 27-48% for the Go and Rust clients at 256 B to 1 KiB. At 4 KiB Go's dictionary mode pays for itself on loopback (20% more round trips), where the browser's costs 27-31%.
- **Unary calls and WebSocket** lose less, since more of their time goes to each call or to the WebSocket itself: 5-21% of unary calls in any mode, and over WebSocket 22% of `bidi` round trips with the dictionary and 32-35% with stream compression.
- **Where it pays.** Compressed, 1 KiB `bidi` over WebTransport runs out of CPU at 11-16k round trips per second; uncompressed messages need about 190-280 Mbit/s each way to carry as many. Below that, compression carries more from the browser; on a [100 Mbit/s link](#compression) the native clients carried 2-5 times as many messages compressed.
- **The Erlang server.** Against it the WebTransport lanes now lose to compression too, though less at 256 B: 7-10% of its round trips there, and 14-36% at 1 and 4 KiB. The Erlang client over QUIC loses 7-15% of its 4 KiB round trips, where it gained from the dictionary when erlang_quic still sent every packet on its own.
- **Fewer bytes help Python.** aioquic's cost goes with packets, not bytes of protobuf, so the dictionary takes the Python client's 1 KiB `bidi` from 4.8k to 5.3k round trips, its 4 KiB `bidi` from 1.5k to 1.9k, and its 1 KiB `client-stream` from 5.5k to 6.7k messages per second.

## Compression

The [compression modes](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#compression) of the load benchmark compare TrevRPC's [dictionary and stream compression](Compression.md) with gRPC's and Connect's gzip and zstd, which compress each message on its own. Messages are the `records` payload: log records in JSON, every message different, so only repeated keys and values are compressible. The dictionary is 8 KiB, trained on separate samples of the same generator. TrevRPC compresses at zstd level 1 and the baselines' zstd at klauspost's fastest level; gzip uses each library's default.

`--table compression` and `--table link` on the [bench host](#the-bench-host). TrevRPC rows are each runtime's client against its own server, and the Python client against the Go server; QMux and Erlang rows have no wire bytes, since those clients do not count them. The browser client's modes are under [Compression in the browser](#compression-in-the-browser).

Wire bytes per message, `bidi` with 64 workers:

| Runtime, size      | `none` | `gzip` | `zstd` | `dictionary` | `stream` | `stream-dictionary` |
| ------------------ | ------ | ------ | ------ | ------------ | -------- | ------------------- |
| Go QUIC, 256 B     | 559    |        |        | 185          | 219      | 175                 |
| gRPC, 256 B        | 555    | 451    | 438    |              |          |                     |
| Connect, 256 B     | 626    | 508    | 498    |              |          |                     |
| Go QUIC, 1 KiB     | 2,122  |        |        | 518          | 562      | 521                 |
| Python QUIC, 1 KiB | 2,135  |        |        | 517          | 558      | 519                 |
| gRPC, 1 KiB        | 2,094  | 891    | 883    |              |          |                     |
| Connect, 1 KiB     | 2,183  | 951    | 944    |              |          |                     |
| Go QUIC, 4 KiB     | 8,390  |        |        | 1,845        | 1,878    | 1,873               |
| gRPC, 4 KiB        | 8,245  | 2,256  | 2,295  |              |          |                     |
| Connect, 4 KiB     | 8,405  | 2,328  | 2,353  |              |          |                     |

Thousands of messages per second over loopback, 1 KiB, 64 workers:

| Runtime, scenario          | `none` | `gzip` | `zstd` | `dictionary` | `stream` | `stream-dictionary` |
| -------------------------- | ------ | ------ | ------ | ------------ | -------- | ------------------- |
| Go QUIC, `bidi`            | 116    |        |        | 105          | 78       | 79                  |
| Rust QUIC, `bidi`          | 158    |        |        | 115          | 93       | 82                  |
| Erlang QUIC, `bidi`        | 50     |        |        | 42           | 37       | 37                  |
| Python QUIC, `bidi`        | 4.8    |        |        | 5.3          | 4.8      | 4.8                 |
| Go QMux, `bidi`            | 173    |        |        | 131          | 91       | 93                  |
| Rust QMux, `bidi`          | 170    |        |        | 148          | 106      | 88                  |
| Erlang QMux, `bidi`        | 54     |        |        | 42           | 37       | 37                  |
| Python QMux, `bidi`        | 6.9    |        |        | 6.2          | 5.6      | 5.6                 |
| gRPC, `bidi`               | 256    | 69     | 99     |              |          |                     |
| Connect, `bidi`            | 32     | 31     | 32     |              |          |                     |
| Rust QUIC, `unary`         | 114    |        |        | 90           | 85       | 90                  |
| gRPC, `unary`              | 83     | 51     | 68     |              |          |                     |
| Rust QUIC, `client-stream` | 606    |        |        | 598          | 554      | 498                 |
| Rust QMux, `client-stream` | 331    |        |        | 579          | 539      | 495                 |
| gRPC, `client-stream`      | 247    | 138    | 176    |              |          |                     |

`unary` in the `stream` modes compresses each message on its own [without a dictionary](Compression.md#compression-without-a-dictionary) (the `stream-dictionary` mode with the dictionary), since a unary call has no stream to compress against.

Thousands of messages per second over a 100 Mbit/s link with a 20 ms round trip (`--netem 'delay 10ms rate 100mbit'`), 64 workers, 20 messages per streaming call:

| Runtime, scenario, size           | `none` | `gzip` | `zstd` | `dictionary` | `stream` | `stream-dictionary` |
| --------------------------------- | ------ | ------ | ------ | ------------ | -------- | ------------------- |
| Rust QUIC, `client-stream`, 1 KiB | 5.6    |        |        | 25.0         | 22.6     | 24.8                |
| gRPC, `client-stream`, 1 KiB      | 5.6    | 17.4   | 17.5   |              |          |                     |
| Connect, `client-stream`, 1 KiB   | 5.3    | 13.9   | 14.0   |              |          |                     |
| Rust QUIC, `client-stream`, 4 KiB | 1.5    |        |        | 6.6          | 6.5      | 6.5                 |
| gRPC, `client-stream`, 4 KiB      | 1.4    | 5.7    | 5.8    |              |          |                     |
| Rust QUIC, `bidi`, 4 KiB          | 1.4    |        |        | 3.1          | 3.1      | 3.1                 |
| gRPC, `bidi`, 4 KiB               | 1.4    | 3.1    | 3.1    |              |          |                     |

- **Size.** TrevRPC's modes carry 22-27% of the uncompressed bytes at 1-4 KiB, against 27-44% for gzip and zstd. Small messages show the difference most: at 256 B, a dictionary or stream context brings a message to 31-39% of its size, while per-message gzip and zstd manage only 79-81%, since a lone small message has little to compress against. The Python client's messages take the same bytes as Go's.
- **Unary calls without a dictionary.** A 1 KiB unary message compressed on its own takes 948 bytes on the wire against 2,182 uncompressed, about the same as gRPC's per-message zstd (912), and costs Rust 25% of its unary calls against gRPC's 18%. A trained dictionary brings it to 584.
- **Stream compression without a dictionary** comes within 8-18% of a trained dictionary's size at 256 B to 1 KiB and within 2% at 4 KiB, with nothing to train or deploy. Starting the stream from the dictionary adds little on this payload, whose 32-digit trace IDs and other unique values bound what either can find.
- **CPU.** Over loopback, where CPU is the limit, compression costs throughput almost everywhere: Go's and Rust's dictionary mode 9-27% of `bidi` round trips, their stream modes 32-48%, gRPC's zstd 61% and its gzip 73%. Stream compression costs more CPU than a dictionary for about the same size: its encoders build entropy tables for every message, which a trained dictionary provides ready-made. Fewer bytes can pay for compression even on loopback: Rust's dictionary mode streams 75% more `client-stream` messages over QMux than without it, and over QUIC level.
- **Erlang and Python.** Erlang's round trips lose 16% to the dictionary and 26% to the stream modes over QUIC, and 22% and 31% over QMux. The Python client's QUIC, limited by packets, gains 10% from the dictionary and loses nothing to the stream modes; over QMux it loses 10% and 19%.
- **Constrained links.** On the 100 Mbit/s link, where bandwidth is the limit, every compressed mode multiplies throughput. TrevRPC's dictionary mode streams 1 KiB messages 43-80% faster than gRPC's and Connect's gzip and zstd, since its messages are 28-34% smaller. `bidi` reaches the round-trip limit (64 workers per 20 ms) once compressed, whatever the method.
- **`client-stream` with `stream` compression.** Clients compress requests [optimistically](Protocol-and-Wire-Format.md#optimistic-stream-compression), without waiting for the server's answer, so a burst upload compresses from its third message, and the scenario's single response, the concatenation of every request, is compressed [without a dictionary](Compression.md#compression-without-a-dictionary). On the 100 Mbit/s link that takes the `stream` mode from 5.6k to 22.6k 1 KiB messages per second, past gRPC's zstd (17.5k) and within about 10% of a trained dictionary.
- **Baseline memory.** The baseline's gRPC zstd uses a shared, bounded encoder and decoder: `mostynb/go-grpc-compression`'s own, with klauspost's default 8 MiB window and decoders returned to their pool only through finalizers, grew the gRPC server past 1 GB per cell.

## Lossy links

Loopback has no loss and almost no latency, which hides what QUIC is for. `--netem PROFILE` runs the benchmark in a Linux network namespace whose loopback link applies [netem](https://man7.org/linux/man-pages/man8/tc-netem.8.html), such as `--netem 'delay 10ms loss 1%'`, without root. The link has a 1500-byte MTU and segments offloaded super-packets before netem, as a NIC would, so loss applies to each frame. Netem delays each direction, so `delay 10ms` is a 20 ms round trip. Given more than once, `--netem` runs the matrix once per profile. See [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#network-emulation) for the details.

```sh
nix run .#trevrpc-bench -- --netem 'delay 10ms' --netem 'delay 10ms loss gemodel 1% 20% 60% 0%'
```

Random, independent loss is a poor model of real links: Wi-Fi and cellular retransmit below IP, so their losses mostly show up as delay, and what does get lost goes in bursts. The table therefore uses netem's Gilbert-Elliott model, which drops packets in bursts. It alternates between a good state that loses nothing and a bad one, entered with probability `p` per packet and left with probability `r`, that loses `1-h` of its packets:

- `loss gemodel 0.5% 25% 50% 0%` loses about 1%, half the packets of 4-packet bad runs.
- `loss gemodel 1% 20% 60% 0%` loses about 3%, 60% of 5-packet bad runs.

Even so, these are stress tests of loss recovery more than models of the networks phones use: measured IP-level loss on working Wi-Fi and LTE links is far lower, and about 3% in bursts is closer to the edge of coverage. [Access networks](#access-networks) models those links as they are measured.

`--table lossy` on the [bench host](#the-bench-host): 64 workers share one channel, a 20 ms round trip, and 1 KiB messages, with 10 messages per streaming call, in 20 s windows after 3 s of warmup. Python and Android run against the Go server, Android over HTTP/3 in the QUIC columns and HTTP/2 in the QMux ones. Messages per second:

| Scenario        | Loss       | gRPC  | Connect | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Android HTTP/3 | Go QMux | Rust QMux | Erlang QMux | Python QMux | Android HTTP/2 |
| --------------- | ---------- | ----- | ------- | ------- | --------- | ----------- | ----------- | -------------- | ------- | --------- | ----------- | ----------- | -------------- |
| `unary`         | none       | 3.2k  | 3.2k    | 3.2k    | 3.2k      | 3.2k        | 2.8k        | 2.6k           | 3.2k    | 3.2k      | 3.1k        | 3.1k        | 2.4k           |
| `unary`         | ~1% bursty | 779   | 770     | 1.2k    | 1.0k      | 1.1k        | 875         | 1.2k           | 785     | 762       | 832         | 708         | 720            |
| `unary`         | ~3% bursty | 456   | 364     | 782     | 624       | 705         | 546         | 815            | 426     | 417       | 424         | 319         | 432            |
| `bidi`          | none       | 3.2k  | 3.2k    | 3.2k    | 3.2k      | 3.2k        | 2.8k        | 3.0k           | 3.2k    | 3.2k      | 3.2k        | 3.1k        | 2.8k           |
| `bidi`          | ~1% bursty | 747   | 782     | 1.3k    | 1.0k      | 1.2k        | 978         | 1.4k           | 794     | 820       | 813         | 766         | 791            |
| `bidi`          | ~3% bursty | 409   | 387     | 859     | 586       | 741         | 575         | 854            | 470     | 395       | 358         | 424         | 418            |
| `server-stream` | none       | 31.7k | 28.5k   | 31.5k   | 31.8k     | 29.9k       | 19.4k       | 19.1k          | 31.7k   | 31.7k     | 31.2k       | 30.4k       | 23.4k          |
| `server-stream` | ~1% bursty | 1.0k  | 1.1k    | 1.7k    | 1.3k      | 1.4k        | 1.5k        | 1.6k           | 1.1k    | 1.1k      | 923         | 1.1k        | 1.1k           |
| `server-stream` | ~3% bursty | 458   | 134     | 1.0k    | 716       | 861         | 951         | 909            | 535     | 438       | 391         | 268         | 526            |
| `client-stream` | none       | 31.6k | 27.5k   | 30.3k   | 31.6k     | 29.1k       | 11.0k       | 9.9k           | 31.5k   | 31.4k     | 31.3k       | 29.2k       | 11.4k          |
| `client-stream` | ~1% bursty | 866   | 866     | 1.3k    | 1.1k      | 1.2k        | 872         | 1.5k           | 911     | 810       | 938         | 944         | 908            |
| `client-stream` | ~3% bursty | 455   | 487     | 809     | 588       | 802         | 554         | 906            | 336     | 445       | 508         | 482         | 482            |

Round trips of `unary` and `bidi` at p99 / p999, in milliseconds:

| Scenario | Loss       | gRPC          | Connect     | Go QUIC   | Rust QUIC | Erlang QUIC | Python QUIC | Android HTTP/3 | Go QMux     | Rust QMux   | Erlang QMux   | Python QMux | Android HTTP/2 |
| -------- | ---------- | ------------- | ----------- | --------- | --------- | ----------- | ----------- | -------------- | ----------- | ----------- | ------------- | ----------- | -------------- |
| `unary`  | ~1% bursty | 181 / 217     | 202 / 279   | 123 / 160 | 161 / 220 | 105 / 143   | 244 / 410   | 102 / 116      | 160 / 183   | 187 / 268   | 210 / 857     | 225 / 408   | 181 / 220      |
| `unary`  | ~3% bursty | 419 / 509     | 476 / 3,622 | 233 / 309 | 339 / 674 | 204 / 235   | 428 / 1,048 | 147 / 169      | 646 / 1,941 | 454 / 586   | 654 / 940     | 921 / 965   | 361 / 545      |
| `bidi`   | ~1% bursty | 381 / 760     | 256 / 318   | 116 / 158 | 172 / 264 | 119 / 143   | 243 / 345   | 393 / 1,383    | 207 / 448   | 187 / 269   | 208 / 290     | 195 / 368   | 180 / 200      |
| `bidi`   | ~3% bursty | 1,895 / 3,269 | 551 / 2,118 | 218 / 323 | 387 / 495 | 183 / 223   | 405 / 578   | 815 / 2,706    | 412 / 485   | 482 / 4,883 | 1,918 / 2,659 | 905 / 1,291 | 539 / 623      |

Cells over TCP spread widely at about 3% in bursts, where TCP backs off its retransmission timer exponentially when a burst takes several packets in a row, and can wait out most of a 20 s window: one of Connect's three `server-stream` runs carried no messages, and the others 134 and 556 per second, and one of Go over QMux's `client-stream` runs and one of Python over QMux's `server-stream` runs carried almost nothing too. No run failed.

- **Without loss.** Every native transport completes calls in one round trip (20.1-20.3 ms at the median) and runs at about 64 calls per round trip, except where a client's CPU is the limit: Erlang over QUIC streams 29-30k 1 KiB messages per second, where the others reach 28-32k, the Python client over QUIC 11-19k, and the Android emulator 10-23k. QUIC and QMux let a client open four times the server's per-connection stream limit, since a stream's credit comes back about two round trips after the client opened it; with exactly the limit, 64 workers would start only about 32 calls per round trip (see [Load Shedding](Operations-Limits-and-Security.md#load-shedding)).
- **Bursts.** QUIC handles bursts best. At about 3% in bursts, Go's QUIC carries 1.7-2.2 times what the faster of gRPC and Connect does, Erlang's 1.55-1.9 times, Rust's 1.2-1.6 times, the Python client's 1.1-2.1 times, and Cronet's 1.8-2.1 times. At about 1%, Go's carries 1.5-1.7 times, Erlang's 1.25-1.55 times, Rust's 1.15-1.3 times, Python's 1.0-1.4 times and Cronet's 1.4-1.8 times.
- **The tail.** QUIC's slowest calls finish soonest: at about 3% in bursts, 1 in 1,000 unary calls takes longer than 235 ms over Erlang's QUIC and 309 ms over Go's, against 509 ms to 3.6 s over TCP.
- **Go, Rust, Erlang and Cronet.** Go's QUIC and Cronet's HTTP/3 lead the lossy cells between them. Erlang's QUIC comes next, ahead of Rust's in every lossy cell, by 8-36%. The Erlang channel uses erlang_quic's NewReno, set to leave recovery a round trip after a loss rather than erlang_quic's 100 ms ([Erlang](Erlang-Guide.md#unreliable-methods)). The Rust channel uses Cubic, counting a window recent bursts used half of as limited ([Datagram messages](#at-a-fixed-rate)); Quinn's BBR is unmaintained, and its replacement, BBRv3, has not yet been merged ([quinn#2481](https://github.com/quinn-rs/quinn/pull/2481), [#773](https://trev.zip/llc/TrevRPC/issues/773)). On the lossy links neither the Rust nor the Erlang channel opens a second connection, since none of them reaches the call or byte rate, or lets streams crowd a connection, that spreads their calls ([Rust](Rust-Guide.md#several-quic-connections), [Erlang](Erlang-Guide.md#several-quic-connections)).
- **QMux** runs over TCP, so a lost segment stalls every stream on the connection, just as it does for gRPC and Connect. It runs from 15% below to 9% above the baselines at about 1%, and from 42% below to 17% above at about 3% in bursts, where every transport over TCP spreads widely.
- Real-time traffic on these links is in [Datagram messages](#at-a-fixed-rate): `--table lossy` also runs `paced` and `unreliable-paced`.

## Access networks

Phones and laptops mostly reach a server over Wi-Fi or a cellular link, and those retransmit lost frames below IP, so what an application sees is delay, a bottleneck with a deep queue, a capacity that changes as the phone moves, and outages when a laptop roams between access points or a phone hands over between cells, far more than loss ([#734](https://trev.zip/llc/TrevRPC/issues/734) has the measurements). `--table access` runs the cells of [Lossy links](#lossy-links) over five profiles built from published measurements, which [`bench/tables.py`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/tables.py) cites:

| Profile        | Round trip                                                          | Rate                                                            | Queue            | Loss  | Outages                         |
| -------------- | ------------------------------------------------------------------- | --------------------------------------------------------------- | ---------------- | ----- | ------------------------------- |
| Wi-Fi          | 20 ms, plus a few ms, and up to 60 ms in episodes 4 s of every 10 s | 100 Mbit/s, shared                                              | about 120 ms     | none  | none                            |
| Wi-Fi, roaming | the same                                                            | the same                                                        | the same         | none  | 400 ms every 5 s, dropped       |
| LTE            | 60 ms                                                               | 20 Mbit/s down, 5 Mbit/s up                                     | about 1 s each   | 0.05% | none                            |
| LTE, driving   | 60 ms                                                               | a recorded drive's, every 100 ms: 5.5 Mbit/s down at the median | up to 1 s each   | 0.05% | where the trace has no capacity |
| 5G             | 70 ms                                                               | 40 Mbit/s down, 12 Mbit/s up                                    | about 0.5 s each | none  | 170 ms every 5 s, held          |

Wi-Fi's extra delay comes from netem's `slot`, which holds packets and releases them in bursts, as an aggregating link layer does: small slots most of the time, which give the median measured on a campus network, and episodes of large ones, which give its tail of 250 ms and more at p99. One medium carries both directions, so they share one queue. The cellular profiles give each direction its own queue and rate. "LTE, driving" steps each direction's rate through 23 s of Mahimahi's Verizon LTE driving trace, which matches the whole trace's rates. A roaming outage drops every packet both ways; a 5G handover holds them and lets them go when it ends, as the network forwards what the old cell held to the new one. Handovers on a real phone are rarer than every 5 s; this rate gives each window four of them. The profile syntax is in [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#network-emulation).

`--table access` on the [bench host](#the-bench-host): the same 64 workers, 1 KiB messages and 10 messages per streaming call as [Lossy links](#lossy-links), in 20 s windows after 3 s of warmup. Messages per second:

| Scenario        | Profile        | gRPC | Connect | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Android HTTP/3 | Go QMux | Rust QMux | Erlang QMux | Python QMux | Android HTTP/2 |
| --------------- | -------------- | ---- | ------- | ------- | --------- | ----------- | ----------- | -------------- | ------- | --------- | ----------- | ----------- | -------------- |
| `unary`         | Wi-Fi          | 1.7k | 1.8k    | 1.8k    | 1.8k      | 1.7k        | 1.7k        | 1.5k           | 1.8k    | 1.8k      | 1.7k        | 1.6k        | 1.5k           |
| `unary`         | Wi-Fi, roaming | 1.4k | 1.4k    | 1.5k    | 1.5k      | 1.5k        | 1.5k        | 1.4k           | 1.4k    | 1.4k      | 1.5k        | 1.4k        | 1.2k           |
| `unary`         | LTE            | 528  | 500     | 529     | 542       | 532         | 505         | 463            | 504     | 516       | 521         | 498         | 475            |
| `unary`         | LTE, driving   | 440  | 408     | 458     | 471       | 466         | 439         | 407            | 417     | 433       | 441         | 398         | 394            |
| `unary`         | 5G             | 864  | 869     | 869     | 869       | 869         | 866         | 852            | 867     | 870       | 864         | 856         | 856            |
| `bidi`          | Wi-Fi          | 1.8k | 1.8k    | 1.8k    | 1.8k      | 1.8k        | 1.7k        | 1.7k           | 1.8k    | 1.7k      | 1.7k        | 1.6k        | 1.6k           |
| `bidi`          | Wi-Fi, roaming | 1.3k | 1.5k    | 1.5k    | 1.5k      | 1.6k        | 1.5k        | 1.5k           | 1.4k    | 1.4k      | 1.5k        | 1.3k        | 1.2k           |
| `bidi`          | LTE            | 534  | 488     | 563     | 560       | 553         | 532         | 563            | 536     | 540       | 537         | 524         | 524            |
| `bidi`          | LTE, driving   | 456  | \*      | 473     | 480       | 470         | 437         | 459            | 448     | 440       | 442         | 431         | 423            |
| `bidi`          | 5G             | 869  | 869     | 870     | 870       | 870         | 866         | 865            | 868     | 870       | 863         | 850         | 845            |
| `server-stream` | Wi-Fi          | 7.0k | 7.0k    | 7.3k    | 7.0k      | 7.0k        | 7.1k        | 4.9k           | 7.4k    | 7.6k      | 7.6k        | 7.5k        | 7.3k           |
| `server-stream` | Wi-Fi, roaming | 6.1k | 5.5k    | 5.6k    | 6.1k      | 6.2k        | 6.1k        | 4.2k           | 6.1k    | 5.6k      | 6.0k        | 6.3k        | 5.6k           |
| `server-stream` | LTE            | 1.2k | 1.1k    | 1.6k    | 2.0k      | 1.6k        | 2.0k        | 1.6k           | 1.2k    | 1.4k      | 2.0k        | 1.5k        | 1.7k           |
| `server-stream` | LTE, driving   | 622  | 606     | 621     | 662       | 647         | 612         | 625            | 618     | 640       | 634         | 643         | 609            |
| `server-stream` | 5G             | 4.4k | 4.2k    | 4.5k    | 4.5k      | 4.4k        | 4.4k        | 4.3k           | 4.5k    | 4.4k      | 4.5k        | 4.4k        | 4.4k           |
| `client-stream` | Wi-Fi          | 4.6k | 4.3k    | 4.3k    | 4.2k      | 4.5k        | 3.8k        | 3.6k           | 4.7k    | 4.6k      | 4.7k        | 4.6k        | 4.2k           |
| `client-stream` | Wi-Fi, roaming | 3.1k | 3.5k    | 3.4k    | 3.5k      | 4.1k        | 3.1k        | 3.1k           | 3.8k    | 2.9k      | 4.0k        | 3.9k        | 3.2k           |
| `client-stream` | LTE            | 560  | 534     | 551     | 588       | 541         | 546         | 549            | 583     | 590       | 560         | 560         | 533            |
| `client-stream` | LTE, driving   | 420  | 416     | 437     | 484       | 460         | 412         | 435            | 440     | 430       | 435         | 446         | 409            |
| `client-stream` | 5G             | 1.3k | 1.3k    | 1.2k    | 1.4k      | 1.3k        | 1.3k        | 1.3k           | 1.4k    | 1.4k      | 1.4k        | 1.4k        | 1.3k           |

\* No result: in the session and in a rerun right after it, Connect's first run of this cell kept its client running past its window until the runner stopped it after 103 s ([#836](https://trev.zip/llc/TrevRPC/issues/836)).

Round trips of `unary` and `bidi` at p99 / p999, in milliseconds:

| Scenario | Profile        | gRPC        | Connect     | Go QUIC     | Rust QUIC   | Erlang QUIC | Python QUIC | Android HTTP/3 | Go QMux     | Rust QMux   | Erlang QMux | Python QMux | Android HTTP/2 |
| -------- | -------------- | ----------- | ----------- | ----------- | ----------- | ----------- | ----------- | -------------- | ----------- | ----------- | ----------- | ----------- | -------------- |
| `unary`  | Wi-Fi          | 271 / 323   | 222 / 494   | 276 / 395   | 272 / 342   | 274 / 338   | 259 / 318   | 285 / 500      | 270 / 412   | 275 / 314   | 281 / 458   | 278 / 405   | 297 / 511      |
| `unary`  | Wi-Fi, roaming | 386 / 902   | 533 / 782   | 356 / 1,061 | 369 / 1,103 | 321 / 1,089 | 338 / 1,024 | 464 / 1,104    | 441 / 768   | 416 / 755   | 399 / 726   | 306 / 855   | 727 / 1,417    |
| `unary`  | LTE            | 218 / 261   | 227 / 249   | 161 / 190   | 163 / 252   | 152 / 225   | 244 / 321   | 171 / 274      | 241 / 271   | 223 / 240   | 217 / 272   | 233 / 253   | 240 / 259      |
| `unary`  | LTE, driving   | 509 / 2,713 | 529 / 2,739 | 567 / 2,624 | 501 / 2,694 | 507 / 2,702 | 522 / 2,715 | 548 / 2,789    | 518 / 2,711 | 513 / 2,702 | 482 / 2,709 | 522 / 2,736 | 540 / 2,785    |
| `unary`  | 5G             | 221 / 240   | 219 / 241   | 223 / 251   | 226 / 254   | 218 / 241   | 228 / 245   | 227 / 242      | 222 / 240   | 219 / 239   | 221 / 241   | 223 / 242   | 223 / 242      |
| `bidi`   | Wi-Fi          | 268 / 310   | 252 / 355   | 290 / 501   | 252 / 501   | 273 / 348   | 247 / 316   | 285 / 502      | 242 / 464   | 281 / 426   | 302 / 428   | 279 / 365   | 278 / 401      |
| `bidi`   | Wi-Fi, roaming | 581 / 1,001 | 423 / 1,036 | 392 / 879   | 357 / 916   | 378 / 817   | 435 / 1,102 | 388 / 1,082    | 319 / 1,124 | 336 / 1,434 | 334 / 1,669 | 394 / 1,406 | 723 / 1,531    |
| `bidi`   | LTE            | 217 / 231   | 235 / 292   | 136 / 175   | 133 / 192   | 117 / 232   | 297 / 426   | 165 / 1,125    | 214 / 330   | 214 / 233   | 216 / 228   | 229 / 317   | 218 / 242      |
| `bidi`   | LTE, driving   | 490 / 2,675 | \*          | 516 / 2,597 | 493 / 2,674 | 502 / 2,688 | 495 / 2,426 | 535 / 2,479    | 442 / 650   | 504 / 2,689 | 502 / 2,719 | 672 / 2,509 | 506 / 1,058    |
| `bidi`   | 5G             | 220 / 241   | 219 / 240   | 226 / 249   | 226 / 257   | 220 / 232   | 224 / 244   | 224 / 245      | 221 / 241   | 221 / 240   | 222 / 241   | 223 / 243   | 225 / 241      |

How long each client took after an outage or handover to get back to 90% of its throughput before it, the median over the window's outages, in milliseconds:

| Scenario        | Profile        | gRPC | Connect | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Android HTTP/3 | Go QMux | Rust QMux | Erlang QMux | Python QMux | Android HTTP/2 |
| --------------- | -------------- | ---- | ------- | ------- | --------- | ----------- | ----------- | -------------- | ------- | --------- | ----------- | ----------- | -------------- |
| `unary`         | Wi-Fi, roaming | 172  | 566     | 125     | 119       | 326         | 415         | 20             | 116     | 160       | 347         | 314         | 583            |
| `unary`         | 5G             | 95   | 45      | 6       | 50        | 7           | 48          | 38             | 47      | 40        | 19          | 184         | 8              |
| `bidi`          | Wi-Fi, roaming | 264  | 964     | 77      | 269       | 281         | 519         | 62             | 365     | 164       | 439         | 364         | 785            |
| `bidi`          | 5G             | 96   | 45      | 6       | 50        | 53          | 44          | 23             | 96      | 90        | 21          | 287         | 18             |
| `server-stream` | Wi-Fi, roaming | 165  | 164     | 676     | 569       | 380         | 415         | 44             | 215     | 612       | 1,045       | 415         | 264            |
| `server-stream` | 5G             | 45   | 45      | 55      | 50        | 11          | 47          | 12             | 46      | 40        | 17          | 43          | 44             |
| `client-stream` | Wi-Fi, roaming | 317  | 221     | 225     | 419       | 178         | 118         | 98             | 169     | 562       | 587         | 423         | 371            |
| `client-stream` | 5G             | 46   | 46      | 5       | 0         | 11          | 48          | 49             | 47      | 42        | 31          | 42          | 12             |

Paced messages, 25 per second from each of 64 workers, as p50 / p90 / p99 with the share lost, which for a stream is the share of echoes later than 500 ms:

| Runtime | Profile        | QUIC datagrams          | QUIC stream             | QMux stream             |
| ------- | -------------- | ----------------------- | ----------------------- | ----------------------- |
| Go      | Wi-Fi          | 23 / 141 / 304 ms, 7.2% | 24 / 194 / 309 ms       | 24 / 203 / 443 ms, 0.5% |
| Go      | Wi-Fi, roaming | 23 / 202 / 379 ms, 15%  | 25 / 232 / 451 ms, 8.9% | 25 / 259 / 475 ms, 12%  |
| Go      | LTE            | 65 / 69 / 70 ms, 0.1%   | 66 / 70 / 71 ms         | 66 / 81 / 138 ms        |
| Go      | LTE, driving   | 63 / 71 / 259 ms, 15%   | 64 / 72 / 292 ms, 15%   | 64 / 80 / 406 ms, 16%   |
| Go      | 5G             | 72 / 74 / 228 ms, 1.6%  | 72 / 74 / 229 ms        | 72 / 74 / 208 ms        |
| Rust    | Wi-Fi          | 24 / 184 / 345 ms       | 24 / 177 / 297 ms       | 24 / 185 / 370 ms       |
| Rust    | Wi-Fi, roaming | 24 / 206 / 376 ms, 6.0% | 24 / 239 / 476 ms, 9.0% | 24 / 293 / 482 ms, 16%  |
| Rust    | LTE            | 66 / 70 / 73 ms, 0.1%   | 67 / 71 / 74 ms         | 68 / 71 / 102 ms        |
| Rust    | LTE, driving   | 63 / 74 / 365 ms, 15%   | 64 / 74 / 331 ms, 17%   | 65 / 81 / 270 ms, 15%   |
| Rust    | 5G             | 72 / 74 / 233 ms        | 73 / 75 / 235 ms        | 72 / 74 / 212 ms        |
| Erlang  | Wi-Fi          | 25 / 220 / 374 ms       | 24 / 175 / 319 ms       | 25 / 174 / 311 ms       |
| Erlang  | Wi-Fi, roaming | 25 / 180 / 332 ms, 9.0% | 25 / 254 / 448 ms, 2.8% | 25 / 358 / 488 ms, 8.8% |
| Erlang  | LTE            | 68 / 73 / 74 ms, 0.1%   | 66 / 68 / 69 ms         | 68 / 70 / 88 ms         |
| Erlang  | LTE, driving   | 66 / 76 / 379 ms, 18%   | 63 / 71 / 282 ms, 15%   | 64 / 76 / 182 ms, 17%   |
| Erlang  | 5G             | 73 / 75 / 214 ms        | 72 / 73 / 222 ms        | 73 / 74 / 209 ms        |
| Python  | Wi-Fi          | 24 / 154 / 301 ms, 7.5% | 25 / 206 / 358 ms       | 25 / 168 / 318 ms, 0.2% |
| Python  | Wi-Fi, roaming | 24 / 163 / 355 ms, 16%  | 25 / 304 / 481 ms, 5.9% | 25 / 328 / 486 ms, 12%  |
| Python  | LTE            | 66 / 68 / 69 ms, 0.1%   | 66 / 68 / 70 ms         | 68 / 69 / 119 ms        |
| Python  | LTE, driving   | 63 / 69 / 181 ms, 16%   | 63 / 71 / 263 ms, 16%   | 64 / 87 / 331 ms, 17%   |
| Python  | 5G             | 72 / 73 / 220 ms, 1.6%  | 72 / 73 / 223 ms        | 72 / 73 / 233 ms        |
| Android | Wi-Fi          |                         | 24 / 187 / 349 ms       |                         |
| Android | Wi-Fi, roaming |                         | 25 / 285 / 470 ms, 13%  |                         |
| Android | LTE            |                         | 61 / 61 / 64 ms         |                         |
| Android | LTE, driving   |                         | 60 / 65 / 319 ms, 18%   |                         |
| Android | 5G             |                         | 71 / 71 / 214 ms        |                         |

- **On these links the round trip and the bottleneck set the rate, not the transport.** `unary` and `bidi` run within 2-22% of each other across the ten native lanes on every profile, within 2% on 5G. QUIC leads by a few percent on roaming Wi-Fi and on LTE while driving (1,456-1,538 unary calls per second over QUIC while roaming against 1,356-1,517 over TCP). What [Lossy links](#lossy-links) shows, QUIC carrying up to twice what TCP does, is a property of random and burst loss, which these links mostly hide as delay.
- **LTE's 0.05% loss shows in the tail.** Over TCP every lane's p99 is 214-241 ms, where a lost segment holds every stream on the connection; over Go's, Rust's and Erlang's QUIC unary calls answer in 152-163 ms and `bidi` round trips in 117-136 ms, and Cronet's in 165-171 ms. The Python client's QUIC, whose event loop runs behind, answers in 244-297 ms.
- **5G handovers cost every transport the same.** A 170 ms handover holds every packet and then lets it go, so nothing is lost and nothing needs recovering: every lane answers in 218-228 ms at p99, 1.5% of its calls take longer than twice the round trip, and most lanes are back at full rate 5-100 ms after the handover. An earlier revision of this page dropped the packets of each handover instead, and there QUIC finished the calls caught in one sooner.
- **Roaming outages** hold every call in flight for 400 ms; the slowest calls take 0.7-1.7 s at p999 on every lane, and how soon a lane is back at full rate swings from tens of milliseconds to a second without favouring either transport.
- **On Wi-Fi the episodes set the tail.** Every lane's p99 is 222-302 ms, from the episodes of large slots, and paced messages arrive in 141-220 ms at p90, so datagrams gain nothing there over a stream; Go's and Python's datagrams lose 7% when the slots back up their queue, and Rust's and Erlang's none.
- **Datagrams don't wait out a capacity dip either.** On LTE while driving, every lane, datagrams or stream, loses 15-18% of paced messages to echoes later than 500 ms, since the trace's capacity falls near zero; a datagram that cannot be sent is as late as a stream message waiting behind it. On LTE without the trace, paced echoes over QMux reach 88-138 ms at p99, where QUIC's stay within 69-74 ms.
- **Streams are mostly level.** On every profile downloads and uploads run within 7-24% of each other across the native lanes, with three exceptions: the Android emulator's HTTP/3 downloads on Wi-Fi (4.9k messages per second against 7.0-7.6k); uploads while roaming, from 2.9k (Rust over QMux) to 4.1k (Erlang over QUIC); and downloads behind LTE's second of queue, 1.1k to 2.0k, whose runs vary up to 79% (gRPC's and Connect's most) and so rank nothing.
- **Limits of the profiles.** The p99 tail of real Wi-Fi comes in episodes of minutes, which a 20 s window either catches or misses; outages drop packets, where some roaming keeps them; and poor coverage, where 64 workers complete nothing, runs on its own ([Poor coverage](#poor-coverage)). Statistics that would summarize these links better than a median of three are [#740](https://trev.zip/llc/TrevRPC/issues/740).

## Poor coverage

`--table coverage` runs LTE at its 5th percentile ([#734](https://trev.zip/llc/TrevRPC/issues/734)'s sources): a 467 ms round trip, 0.5 Mbit/s down and 38 kbit/s up, behind byte-sized cellular buffers that hold 2.4 s down and 9.5 s up at these rates. 64 workers complete nothing there, so it runs one and four, with 1 KiB messages, 10 per streaming call, in 20 s windows after 3 s of warmup, and without the paced scenarios, whose messages would arrive right at their 500 ms deadline. Messages per second:

| Scenario, workers  | gRPC | Connect | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Android HTTP/3 | Go QMux | Rust QMux | Erlang QMux | Python QMux | Android HTTP/2 |
| ------------------ | ---- | ------- | ------- | --------- | ----------- | ----------- | -------------- | ------- | --------- | ----------- | ----------- | -------------- |
| `unary`, 1         | 1.3  | 1.4     | 1.3     | 1.4       | 1.4         | 1.4         | 1.3            | 1.3     | 1.4       | 1.4         | 1.4         | 1.3            |
| `unary`, 4         | 3.8  | 3.6     | 3.8     | 4.0       | 3.9         | 3.9         | 3.3            | 3.6     | 3.8       | 4.0         | 3.6         | 3.2            |
| `server-stream`, 1 | 10.5 | 10.4    | 10.5    | 11.3      | 11.0        | 11.1        | 10.5           | 11.0    | 11.0      | 11.0        | 11.0        | 10.5           |
| `server-stream`, 4 | 31   | 25      | 29      | 32        | 29          | 27          | 26             | 32      | 31        | 32          | 32          | 30             |
| `client-stream`, 1 | 3.5  | 3.5     | 3.5     | 3.5       | 3.5         | 3.5         | 3.5            | 3.0     | 3.0       | 3.0         | 3.0         | 3.5            |
| `client-stream`, 4 | 4.5  | 4.0     | 3.5     | 4.0       | 3.0         | 3.5         | 3.1            | 4.0     | 4.5       | 4.0         | 4.0         | 3.5            |

- **Every lane is level.** One unary call at a time takes 724-781 ms at the median, a round trip and about a quarter second for its request's 1 KiB to cross the 38 kbit/s uplink, and four in flight take 966-1,255 ms. A download of ten 1 KiB messages takes 0.9-1.0 s with one worker and 1.2-1.6 s with four, and an upload of ten 3.0-3.3 s with one and 6.6-10.9 s with four, as the uplink's queue fills.
- **Too few calls to rank.** A 20 s window holds 7-80 calls here, so the runs of a cell spread by up to 38%, and the differences between lanes are within that spread.

## Metadata cost

`--metadata-sizes` measures what request metadata, such as a bearer token, costs. TrevRPC sends a call's metadata in its REQUEST frame without compression, while gRPC sends it as HTTP/2 headers, which HPACK's dynamic table reduces to a few bytes after the first call on a connection. `--metadata-scopes connection` sends it as TrevRPC's [connection metadata](Protocol-and-Wire-Format.md#connection-metadata) instead, which crosses each connection in its first calls and is referred to by ID after that.

`--table metadata` runs 64-byte messages with a 1 KiB `bench-pad` entry against none. Unary calls, in ops/s and wire bytes per call over QUIC:

| Client, transport, calls in flight |    No metadata |       1 KiB per call | 1 KiB per connection |
| ---------------------------------- | -------------: | -------------------: | -------------------: |
| Go, QUIC, 64                       |  73.4k (215 B) | 60.9k, -17% (1272 B) |   72.8k, -1% (219 B) |
| Go, QMux, 64                       |          92.5k |          72.0k, -22% |           90.7k, -2% |
| Rust, QUIC, 64                     | 131.9k (232 B) | 121.6k, -8% (1286 B) |  129.7k, -2% (236 B) |
| Rust, QMux, 64                     |         135.1k |          124.5k, -8% |          133.8k, -1% |
| Erlang, QUIC, 64                   |          56.2k |           51.6k, -8% |           54.6k, -3% |
| Erlang, QMux, 64                   |          54.3k |           51.9k, -5% |           53.8k, -1% |
| Python, QUIC, 64                   |  11.6k (201 B) |  7.8k, -33% (1273 B) |   10.8k, -7% (206 B) |
| Python, QMux, 64                   |          15.3k |          12.9k, -16% |           14.1k, -8% |
| grpc-go, 64                        |  90.0k (207 B) |  78.9k, -12% (209 B) |                    - |
| connect-go, 64                     |  22.8k (237 B) |   21.4k, -6% (240 B) |                    - |
| Go, QUIC, 1                        |           7.7k |            7.2k, -6% |            7.6k, -1% |
| Rust, QUIC, 1                      |          13.7k |           13.0k, -5% |           13.5k, -1% |
| Erlang, QUIC, 1                    |           4.6k |            4.4k, -4% |            4.5k, -2% |
| Python, QUIC, 1                    |           3.0k |            2.8k, -8% |            2.9k, -5% |
| grpc-go, 1                         |          10.0k |            9.7k, -3% |                    - |

- A reference costs 4 bytes per call: per-connection metadata brings the wire bytes back to within a few bytes of none, as HPACK does for gRPC.
- Per-connection metadata runs within 1-3% of none with 64 calls in flight, for Go, Rust and Erlang over QUIC and QMux, where 1 KiB per call costs Go 17-22%, Rust 8% and Erlang 5-8%: the server merges the connection's stored values into each call's map without copying them.
- The Python client pays the most for metadata in either scope: 1 KiB per call costs it 33% of its unary calls over QUIC, since aioquic's cost goes with packets, and per connection 7-8%, as encoding and merging the map runs on its one event loop.
- One call at a time, the metadata costs a few percent either way, about what the run-to-run spread is.
- `bidi` showed no measurable change in any scope: metadata is sent once per stream, not per message.
- The Android client's runs over loopback spread too widely to show a cost: its unary calls ran faster with 1 KiB of metadata than without, by up to three times over HTTP/3.

Streaming calls amortize metadata over their messages, so the cost matters mostly for many small unary calls with large metadata, which is what connection metadata is for.

## Request validation

`--table validation` measures what request validation with `buf.validate` rules costs on the server, for [Go](Go-Guide.md#request-validation), [Rust](Rust-Guide.md#request-validation) and [Erlang](Erlang-Guide.md#request-validation). Its `validation-unary` and `validation-client-stream` scenarios send the same request to three methods of the interop servers' `ValidationBench` service, whose request types differ only in their rules: none, standard rules only (a UUID, an email address, a value from a list, a range, labels with a length each, and a maximum length on the 64 B or 4 KiB payload), or the same standard rules and two CEL rules, one comparing two fields and one iterating over the labels ([`validation_bench.proto`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/proto/validation_bench.proto)). Each runtime's client runs against its own server over QUIC, and the Python client against the Go server. The Go server checks each decoded request with `protovalidatetrevrpc`; the Rust server checks the encoded request with `trevrpc-protovalidate`, which decodes it a second time, into a `DynamicMessage`, copies it, and evaluates the rules with prost-protovalidate's runtime engine; the Erlang server checks it with `trevrpc_protovalidate`.

Thousands of messages per second, and the change from no rules, for Go and Rust:

| Scenario, size, workers    | Go, no rules | Go, standard |    Go, CEL | Rust, no rules | Rust, standard |  Rust, CEL |
| -------------------------- | -----------: | -----------: | ---------: | -------------: | -------------: | ---------: |
| `unary`, 64 B, 1           |          7.6 |    7.2 (-6%) | 6.8 (-11%) |           13.4 |    11.0 (-18%) | 8.9 (-33%) |
| `unary`, 64 B, 64          |           71 |     69 (-3%) |   66 (-7%) |            128 |     112 (-13%) |  93 (-27%) |
| `unary`, 4 KiB, 1          |          5.3 |    5.0 (-6%) | 4.8 (-10%) |            9.5 |     8.3 (-12%) | 7.2 (-24%) |
| `unary`, 4 KiB, 64         |           30 |     30 (-0%) |   30 (-1%) |             87 |      78 (-10%) |  67 (-23%) |
| `client-stream`, 64 B, 1   |          153 |   130 (-15%) | 104 (-32%) |            378 |     169 (-55%) |  55 (-85%) |
| `client-stream`, 64 B, 64  |          767 |   639 (-17%) | 515 (-33%) |          2,519 |   1,144 (-55%) | 459 (-82%) |
| `client-stream`, 4 KiB, 1  |           27 |     26 (-1%) |   26 (-3%) |             62 |      56 (-10%) |  34 (-46%) |
| `client-stream`, 4 KiB, 64 |           46 |     45 (-2%) |   45 (-3%) |            145 |      139 (-4%) | 123 (-15%) |

And for Erlang, and the Python client against the Go server:

| Scenario, size, workers    | Erlang, no rules | Erlang, standard | Erlang, CEL | Python, no rules | Python, standard | Python, CEL |
| -------------------------- | ---------------: | ---------------: | ----------: | ---------------: | ---------------: | ----------: |
| `unary`, 64 B, 1           |              4.6 |        4.3 (-7%) |  4.1 (-11%) |              2.9 |        2.8 (-4%) |   2.7 (-6%) |
| `unary`, 64 B, 64          |               55 |        49 (-11%) |   48 (-13%) |             10.7 |       10.7 (+0%) |  10.8 (+1%) |
| `unary`, 4 KiB, 1          |              3.3 |        3.1 (-7%) |   3.0 (-9%) |              1.7 |        1.7 (+1%) |   1.7 (-1%) |
| `unary`, 4 KiB, 64         |               28 |         27 (-5%) |    27 (-5%) |              3.0 |        3.0 (-1%) |   3.0 (-0%) |
| `client-stream`, 64 B, 1   |               29 |         30 (+6%) |    29 (+2%) |               46 |         44 (-5%) |   40 (-14%) |
| `client-stream`, 64 B, 64  |              314 |       272 (-14%) |  252 (-20%) |               56 |         56 (-1%) |    55 (-2%) |
| `client-stream`, 4 KiB, 1  |             13.1 |       13.1 (+0%) |  13.2 (+1%) |              3.8 |        3.8 (+0%) |   3.7 (-0%) |
| `client-stream`, 4 KiB, 64 |               61 |         59 (-4%) |    58 (-6%) |              3.4 |        3.4 (+1%) |   3.4 (-1%) |

The microbenchmarks time the checks alone, and the session did not rerun them: they come from the same bench host before it ran benchmarks on pinned cores with boost off, with TrevRPC at `d5daa11` and the benchmark of #378, on 2026-11-09. They are Go's `BenchmarkValidateBenchRequest` and `BenchmarkDecodeBenchRequest` (`-count 10`, each within 1%), and Rust's `validation` bench (medians of 1,000 samples). Compare their rows with each other, not with the tables above. Per request, at 64 B and 4 KiB:

| Step                                  | Go                        | Rust                         |
| ------------------------------------- | ------------------------- | ---------------------------- |
| Decoding into the request type        | 0.47 / 1.13 µs            | 0.20 / 0.35 µs               |
| Decoding into a `DynamicMessage`      | -                         | 0.57 / 0.72 µs               |
| Checking standard rules               | 2.93 / 4.04 µs, 13 allocs | 2.20 / 2.60 µs, 31 allocs    |
| Checking standard rules and CEL rules | 4.64 / 5.75 µs, 36 allocs | 10.76 / 11.57 µs, 257 allocs |

- **Routes without rules cost nothing.** In Go, a server with a validator keeps the original handler of a route whose request type has no rules: `BenchmarkUnaryValidator` measured 76.07 µs per 16-byte unary call over QUIC with a validator and 76.16 µs without (benchstat: no difference, p = 0.81, n = 10), with 134 allocations each. In Rust, the generator's tests check that such a route's registration is the same code with `validate=true` as without it.
- **A check costs several decodes.** Go's check of standard rules takes 6 times as long as decoding the 64 B request, and Rust's 11 times. The rules here are on short fields, so the cost is mostly per message: the 4 KiB payload adds 0.4-1.1 µs, for counting its characters against the maximum length.
- **Small streamed messages pay the most.** With standard rules, Go streams 15-17% fewer 64 B client-stream messages, Erlang 14% fewer with 64 workers, and Rust 55% fewer. Unary calls lose up to 18%, and 4 KiB streams 1-10%, where the transport dominates.
- **Rust's CEL rules are expensive.** Its runtime engine takes 10.8 µs and 257 allocations per check with the two CEL rules, five times its standard rules and more than twice Go's 4.6 µs. They cost Rust 23-33% of its unary calls and 82-85% of its 64 B client-stream messages: with 64 workers it streams 459k against Go's 515k, and with one 55k against Go's 104k, where without rules it streams 2.5-3.3 times as many as Go.
- **Rust decodes twice.** A Rust check decodes the request into a `DynamicMessage` (0.57 µs at 64 B, three times the prost decode) and copies it before it evaluates anything. #378 names the follow-ups this justifies: validators generated at build time for request types with only standard rules, and evaluating the dynamic message without the copy.
- **Erlang's checks cost about what Go's do**: 5-13% of its unary calls and 14-20% of its small streamed messages with 64 workers. One Erlang stream over QUIC carries few enough messages that its checks do not show.
- **The Python client** is its own limit, so the Go server's checks cost it nothing measurable, except with one worker streaming small messages (5-14%), where each message waits for the server.

### Checking on the client

`--client-validations off,on`, which the table runs, also runs each cell with the client checking every request against its rule set's rules before it sends it, as an app with client-side validation does, and the server checking it again. Each client checks with its runtime's request validation: Go with `protovalidatetrevrpc` as its `DialOptions.Validator`, Rust with `trevrpc-protovalidate`'s request check, Erlang with `trevrpc_protovalidate` as its channel's `validator`, Python with `trevrpc.protovalidate.RequestValidator`, Swift with `TrevRPCProtoValidate`'s `ProtoValidateValidator` (see [its README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift/README.md#validating-requests)), the browser client with `@trevrpc/protovalidate`, and Android with `zip.trev.trevrpc:protovalidate-javalite` (see each guide's request validation section). The native clients ran against their own servers over QUIC, Python and Swift against the Go server, and Chromium over WebTransport against the Go server, with `--repeat 3 --tolerance 3` on 7 cores of the bench host, on 2026-12-15, at `652bd76a` with the client-side checks added; Android ran the same way on its [emulator](#android) earlier that day, at `f40e41d9`, and Swift later that day, at `f8495cd0`, the commit of [#1108](https://trev.zip/llc/TrevRPC/pulls/1108) that added its request validation.

The change in messages per second that the client's check makes, against the same cell with the server checking alone, with standard rules:

| Scenario, size, workers    |   Go | Rust | Erlang | Python | Swift | Chromium | Android |
| -------------------------- | ---: | ---: | -----: | -----: | ----: | -------: | ------: |
| `unary`, 64 B, 1           |  -6% | -11% |    -9% |    -2% |   -5% |      -6% |       - |
| `unary`, 64 B, 64          | -10% | -12% |    -9% |    -7% |   -1% |      -2% |     -2% |
| `unary`, 4 KiB, 1          |  -5% |  -9% |    -6% |    -5% |   -6% |      -8% |    -17% |
| `unary`, 4 KiB, 64         |  -3% |  -9% |    -4% |    -2% |   -2% |     -12% |     -3% |
| `client-stream`, 64 B, 1   | -14% |  -9% |   -34% |   -12% |  -16% |      -8% |    -28% |
| `client-stream`, 64 B, 64  | -13% | -31% |   -21% |   -14% |  -14% |     -19% |    -26% |
| `client-stream`, 4 KiB, 1  | -20% |  -5% |   -19% |    -2% |     - |      -2% |    -29% |
| `client-stream`, 4 KiB, 64 |  -0% |  -6% |    -6% |    +1% |     - |      +3% |    -19% |

And with the same standard rules and the two CEL rules:

| Scenario, size, workers    |   Go | Rust | Erlang | Python | Swift | Chromium | Android |
| -------------------------- | ---: | ---: | -----: | -----: | ----: | -------: | ------: |
| `unary`, 64 B, 1           | -10% | -23% |   -10% |    -9% |   -8% |      -7% |       - |
| `unary`, 64 B, 64          | -16% | -22% |   -14% |   -25% |   -3% |     -13% |    -12% |
| `unary`, 4 KiB, 1          |  -9% | -19% |    -8% |    -6% |  -10% |     -10% |    -24% |
| `unary`, 4 KiB, 64         |  -5% | -17% |    -8% |   -11% |   -3% |     -21% |     -6% |
| `client-stream`, 64 B, 1   | -21% | -18% |   -44% |   -41% |  -36% |     -26% |    -45% |
| `client-stream`, 64 B, 64  | -24% | -49% |   -34% |   -47% |  -22% |     -44% |    -35% |
| `client-stream`, 4 KiB, 1  | -25% | -11% |   -26% |    -7% |     - |     -14% |    -40% |
| `client-stream`, 4 KiB, 64 |  -2% | -16% |    -9% |    +3% |     - |      -6% |    -19% |

Android, on Cronet in the emulator, in thousands of messages per second, server-only and with the client's check:

| Scenario, size, workers    | No rules | No rules, client | Standard | Standard, client | CEL | CEL, client |
| -------------------------- | -------: | ---------------: | -------: | ---------------: | --: | ----------: |
| `client-stream`, 64 B, 1   |      5.6 |        5.3 (-5%) |      5.4 |       3.9 (-28%) | 5.4 |  3.0 (-45%) |
| `client-stream`, 64 B, 64  |       19 |         19 (+1%) |       18 |        14 (-26%) |  18 |   12 (-35%) |
| `client-stream`, 4 KiB, 1  |      2.7 |        3.0 (+8%) |      3.0 |       2.1 (-29%) | 3.0 |  1.8 (-40%) |
| `client-stream`, 4 KiB, 64 |      6.6 |        6.9 (+5%) |      6.7 |       5.5 (-19%) | 7.1 |  5.8 (-19%) |
| `unary`, 64 B, 64          |      3.3 |        3.3 (-1%) |      3.2 |        3.1 (-2%) | 3.2 |  2.8 (-12%) |
| `unary`, 4 KiB, 1          |      1.2 |        1.2 (+2%) |      1.2 |       1.0 (-17%) | 1.2 |  0.9 (-24%) |
| `unary`, 4 KiB, 64         |      2.6 |        2.6 (-1%) |      2.5 |        2.5 (-3%) | 2.5 |   2.4 (-6%) |

- **Types without rules cost nothing.** Every client asks once per request type and skips one without rules: its `none` cells are within 3% of the server-only ones, but for one Python cell (-8%, 4 KiB streamed by 64 workers, where Python is its own limit).
- **A check costs microseconds per message.** One worker streaming 64 B messages spends this much more on each, with standard rules and then with CEL rules: Rust 0.6 and 4.2 µs, Go 1.3 and 2.6 µs, Chromium 1.7 and 7.3 µs, Python 3.4 and 18 µs, Swift 7.3 and 20 µs, Erlang 19 and 28 µs, and the Android emulator 73 and 150 µs. In Go the client's check costs as much as the server's (15% of these messages with standard rules on the server, 14% on the client). Rust's client pays less than its server: 9% of these messages against the server's 55%.
- **Small streamed messages pay the most**, as on the server: with CEL rules, 64 workers streaming 64 B messages lose 22-24% in Go and Swift and 34-49% in the other runtimes. Unary calls lose 1-25%, and 4 KiB streams up to a quarter with one worker but under a fifth with 64, where the transport dominates.
- **Android's numbers are upper bounds.** It runs the interop app's debug build on an emulator, and androidx.benchmark warns that a debuggable build runs much slower than a release build. protovalidate-javalite also encodes each request once more, since it reads messages from their encoding, which is why a 4 KiB check costs it more (170 µs and 260 µs at the median for a unary call). Its single-worker 64 B `unary` cells are left out: their runs spread by 52-260%, the emulator's noise over loopback (see [Android](#android)).
- **Swift's 4 KiB streams are left out.** The Swift client streams 4 KiB messages at 0.8k a second with one worker and 2.2k with 64, a quarter or less of its 4 KiB unary calls, so its QUIC transport, not the checks, sets their pace: a Swift QUIC stream carries about 5 MB/s ([#1107](https://trev.zip/llc/TrevRPC/issues/1107)). With the check they ran 1-48% faster, and the 64-worker runs spread by up to 48%. Its unary calls and 64 B streams pay what the other native clients do; 64 workers lose less on unary calls, which spread over several QUIC connections whose event loops are the limit (see [Swift](#swift)).

## Bursts after idle pauses

`--table burst` measures how a stream delivers a burst after it sat idle, the way a watch that is quiet for seconds delivers a batch of changes, or a feed a page at a time. Each worker keeps one `Bidi` stream open and asks for 100 echoes with one request (`burst-stream`), reads them, and leaves the stream idle for a second before the next request, about 20 bursts per worker in each 20 s window. Only the time in bursts counts: the columns are each worker's rate within its bursts, times the workers, so the 64-worker rows read what the workers carry together only while their bursts overlap. Latency is per echo, from the burst's request. Loopback on the [bench host](#the-bench-host), TrevRPC at `f1a2cddd` (`main` after [#932](https://trev.zip/llc/TrevRPC/pulls/932)) with the table added, medians of up to three runs on 2026-12-06; each runtime's client against its own server, the Python and Android clients against the Go server. In thousands of messages per second while bursting:

| Size, workers | Go QUIC | Rust QUIC | Erlang QUIC | Python QUIC | Go QMux | Rust QMux | Erlang QMux | Python QMux |
| ------------- | ------- | --------- | ----------- | ----------- | ------- | --------- | ----------- | ----------- |
| 64 B, 1       | 173     | 216       | 34          | 56          | 236     | 205       | 122         | 86          |
| 64 B, 64      | 4,472   | 9,500     | 1,004       | 473         | 7,820   | 5,630     | 3,892       | 712         |
| 4 KiB, 1      | 57      | 77        | 23          | 9.1         | 101     | 80        | 47          | 43          |
| 4 KiB, 64     | 783     | 2,368     | 481         | 24          | 1,112   | 945       | 2,003       | 370         |

- **The first echo after the pause takes most of a burst.** A burst of 100 64-byte echoes takes 0.4-0.6 ms on Go's and Rust's clients, while their median echo arrives 0.37-0.50 ms after the request; with the echoes spread evenly after the first, that puts the first at about 0.35-0.4 ms and the other 99 in the remaining 0.06-0.2 ms. A warm `bidi` round trip takes 0.05-0.1 ms in the [comparison](#comparison-with-grpc-and-connect), so most of a burst goes to the first round trip after a second of idle, which points at waking up (parked threads and cold caches on both ends) rather than at the wire. Back to back, a fresh `server-stream` call of the same 100 messages ran at 2-3 times these rates on Go's and Rust's clients in the comparison, from a session on the same host three days earlier.
- **Erlang over QUIC** takes 3 ms per 64-byte burst, against 0.8 ms over its QMux, and its single-worker 64-byte cells spread 19% across runs. The Python client takes about three times as long as Go's per 64-byte burst over either transport, and its 4 KiB bursts over aioquic run at 16% of Go's QUIC.
- **With 64 workers**, Rust over QUIC carries the most 64-byte and 4 KiB bursts, and Erlang over QMux the second most 4 KiB ones. Bursts of 4 KiB from 64 workers that overlap are 26 MB at once, which the tails show: the p99 echo takes 7-42 ms on Go, Rust and Erlang, against 1.3-5.4 ms with one worker. The 64-worker cells spread up to 37% across runs (Go over QUIC), since how much the workers' bursts overlap changes from run to run.

### Android and #867

The Android client runs `burst-stream` too. [#867](https://trev.zip/llc/TrevRPC/pulls/867) sizes each of Cronet's HTTP/2 reads from how fast the last full read filled; the time a read waits includes the pause before a burst, so the first read after a pause looks slow and the next reads are sized smaller, down to half the last. To measure what that costs, the session ran the table's Android cells in three alternating rounds of two builds against the Go server: `main` with #867's read sizing, and `main` with it turned off, so that every HTTP/2 read asks for the whole 64 KiB buffer, as before #867. HTTP/3 reads ask for the whole buffer in both builds, so its cells show how far two runs of the same code differ on the emulator. Medians of the three rounds, thousands of messages per second while bursting, with the p99 echo in ms:

| Size, workers | HTTP/2, #867 | HTTP/2, before | HTTP/3, #867 | HTTP/3, before |
| ------------- | ------------ | -------------- | ------------ | -------------- |
| 64 B, 1       | 13.9, 10.5   | 14.0, 9.9      | 9.2, 32      | 7.1, 77        |
| 64 B, 64      | 1,383, 10.2  | 1,382, 13.9    | 2,454, 18    | 1,394, 34      |
| 4 KiB, 1      | 9.0, 13.9    | 8.7, 15.0      | 8.2, 15.9    | 8.5, 14.3      |
| 4 KiB, 64     | 479, 75      | 389, 96        | 32, 339      | 40, 422        |

- **#867 costs bursts nothing measurable.** Over HTTP/2 the single-worker cells are within 3% of each other, with the same median echo (5.5 ms at 64 B, 7.4-7.7 ms at 4 KiB), and the 64-worker cells differ by less than their rounds do: the 4 KiB rounds ran 375-542k messages per second with #867 and 277-513k without. HTTP/3, whose code is the same in both builds, differed by more between the builds (0.79 to 1.76 times) than HTTP/2 did.
- **The emulator dominates.** A 64-byte burst takes about 7 ms over HTTP/2, against 0.4 ms for Go's client over QMux.

## Call priority

`--table priority` measures what [call priority](Protocol-and-Wire-Format.md#priority) does for a call that shares its connection with a bulk one. One paced worker sends messages at a fixed rate on a `Bidi` stream (`paced`); next to it, `paced-bulk` keeps a bulk `ServerStream` of 16 KiB responses running on the same connection at the default priority, and `paced-background` asks for urgency 7 for the bulk call. Each runtime's client runs against its own server, and the Python client against the Go server, over a 20 ms round trip at 50 Mbit/s each way, each direction behind a 100-packet queue (24 ms), on the [bench host](#the-bench-host), medians of up to three runs of 20 s.

64 B at 100/s, as p50 / p99 in ms:

| Runtime, transport       |   Alone | Bulk, same priority | Bulk at urgency 7 |
| ------------------------ | ------: | ------------------: | ----------------: |
| Go, QUIC                 | 20 / 20 |             29 / 34 |           29 / 33 |
| Go, QMux                 | 20 / 21 |             53 / 64 |           53 / 65 |
| Rust, QUIC               | 21 / 21 |            47 / 116 |          43 / 114 |
| Rust, QMux               | 21 / 21 |            51 / 112 |          49 / 115 |
| Erlang, QUIC             | 21 / 21 |             26 / 31 |           26 / 41 |
| Erlang, QMux             | 20 / 21 |            47 / 137 |          44 / 134 |
| Python (Go server), QUIC | 20 / 21 |             29 / 34 |           29 / 33 |
| Python (Go server), QMux | 21 / 22 |             53 / 65 |           52 / 65 |

64 KiB at 10/s, as p50 / p99 in ms:

| Runtime, transport       |   Alone | Bulk, same priority | Bulk at urgency 7 |
| ------------------------ | ------: | ------------------: | ----------------: |
| Go, QUIC                 | 42 / 43 |             61 / 77 |           51 / 82 |
| Go, QMux                 | 42 / 43 |             78 / 94 |           68 / 82 |
| Rust, QUIC               | 45 / 49 |            89 / 152 |          64 / 132 |
| Rust, QMux               | 42 / 42 |             67 / 90 |           64 / 89 |
| Erlang, QUIC             | 43 / 43 |             43 / 44 |           43 / 44 |
| Erlang, QMux             | 43 / 43 |            71 / 168 |          57 / 159 |
| Python (Go server), QUIC | 44 / 44 |             55 / 59 |           45 / 48 |
| Python (Go server), QMux | 43 / 43 |             78 / 92 |           68 / 83 |

- **Small messages gain nothing from priority.** A 64-byte echo takes the next turn even when the bulk call shares its urgency, since the QUIC stacks and QMux senders take turns between the streams of one urgency. What it waits for is the link's queue, which the bulk call keeps full and no sender can reorder: on QUIC, Go's and the Python client's echoes take 9 ms more at the median with the bulk call at either priority.
- **Larger messages do.** A 64 KiB echo shares the link with a bulk call of the same priority, and goes ahead of one at urgency 7: on Go's QUIC its median drops from 61 to 51 ms, on Rust's from 89 to 64 ms, from the Python client from 55 to 45 ms, on Go's QMux from 78 to 68 ms, and on Erlang's from 71 to 57 ms, against 42-45 ms alone. The tail stays with the link's queue.
- **QMux over TLS** adds about 30 ms to small messages whatever the priorities, against 9 ms on QUIC: what TCP has accepted waits ahead of whatever the QMux scheduler picks next. Every runtime caps the unsent part at 16 KiB with `TCP_NOTSENT_LOWAT`, which cut the 64-byte medians next to the bulk call from about 192 to 49-53 ms on Go's, Rust's and the Python client's QMux, and Erlang's from 333 to 167 ms, with the bulk call's throughput within 1%. Erlang's QMux also let up to 256 KiB wait for its writer process, and about as much again in the socket's driver queue, where the scheduler could no longer reorder it; sizing that window to what the socket drains in 2 ms, between 16 and 256 KiB, brought its medians to 44-47 ms and lost none of the 64 KiB echoes, with loopback and 1 Gbit/s throughput within noise ([#916](https://trev.zip/llc/TrevRPC/issues/916)). Its p99, about 135 ms, stays above Go's 64 ms, as Rust's does at about 112 ms. Streaming throughput over a 20 ms round trip at 100 Mbit/s and a 50 ms one at 1 Gbit/s stayed within noise, except 64 concurrent 4 KiB uploads at 1 Gbit/s: their median fell 1% on Rust's QMux, 4% on Go's and 15% on Erlang's over six runs each. That is within Go's and Erlang's run-to-run spread (Erlang's runs ranged from 7,900 to 12,300 messages/s with the cap and without), so six runs cannot rule out a cost of that size either.
- **Rust over QUIC** adds 20-30 ms at the median and about 95 ms at p99 for small messages, at either priority: quinn admits writes against the connection's flow-control credit and send window before it schedules them, so the bulk call's writes hold up the paced ones ([#892](https://trev.zip/llc/TrevRPC/issues/892)).
- **Erlang over QUIC** used to starve calls of the bulk call's urgency: erlang_quic sent the data of one urgency in the order it was written, so a paced echo waited behind the 8-16 MB the bulk call kept queued, and none arrived within 500 ms next to a bulk call at the default priority ([#893](https://trev.zip/llc/TrevRPC/issues/893)). TrevRPC's fork of erlang_quic shares an urgency among its streams, and these Erlang QUIC rows come from a rerun with it (2026-12-18, `--table priority`, `trevrpc_quic` 3.4.3, medians of up to three runs, on the same hosts and link): a 64-byte echo next to the bulk call takes 26 ms at the median at either priority, against Go's 29 ms, and a 64 KiB echo 43 ms at the median and 44 ms at p99, the idle link's. Before 3.4.3, 12-18% of the 64 KiB echoes took over 500 ms, at either priority (12% and 18% in a same-session rerun on 3.4.1): erlang_quic refused any write that would take a connection's send queue past 16 MiB, which the bulk call kept between 8 and 16 MiB, and a refused write waited until the queue fell to half, about 1.5 s at the bulk call's rate. The fork keeps the queue's last MiB for streams with at most 256 KiB waiting, so the echo is admitted and takes its turn ([#1209](https://trev.zip/llc/TrevRPC/issues/1209)).

## Datagram messages

The `unreliable-*` scenarios measure [datagram messages](Protocol-and-Wire-Format.md#datagram-messages). Over QUIC the streamed messages travel as datagrams; over QMux they stay on the stream. `unreliable-server-stream` and `unreliable-client-stream` send as fast as they can, so they measure overload. The paced scenarios send at a fixed rate, as game state, voice, or telemetry would, and measure how many messages arrive and how late: each worker keeps one stream open and sends a message asking for one echo `--rate` times a second, as datagrams with `unreliable-paced` and on the reliable stream with `paced`. A message whose echo takes longer than 500 ms counts as lost, and its latency is its round trip.

### At a fixed rate

`--table datagrams` and the paced cells of `--table lossy` on the [bench host](#the-bench-host): 64 workers sending 64-byte messages, medians of up to three runs. Each runtime's datagrams over QUIC, its reliable stream over QUIC (`paced`), and its stream over QMux (`unreliable-paced` over TCP); the Python client against the Go server.

Over loopback, as p50 / p99, with the share lost where there was any:

| Runtime, rate per worker (total) | QUIC datagrams         | QUIC stream            | QMux stream            |
| -------------------------------- | ---------------------- | ---------------------- | ---------------------- |
| Go, 100/s (6.4k/s)               | 0.24 / 0.64 ms         | 0.17 / 0.61 ms         | 0.14 / 0.37 ms         |
| Go, 1,000/s (64k/s)              | 0.31 / 0.86 ms         | 0.23 / 0.68 ms         | 0.17 / 0.47 ms         |
| Go, 10,000/s (640k/s)            | 2.1 / 5.1 ms, 5% lost  | 0.82 / 3.4 ms          | 0.50 / 1.9 ms          |
| Rust, 100/s (6.4k/s)             | 0.25 / 0.47 ms         | 0.28 / 0.51 ms         | 0.31 / 0.42 ms         |
| Rust, 1,000/s (64k/s)            | 0.36 / 0.72 ms         | 0.40 / 0.83 ms         | 0.32 / 0.54 ms         |
| Rust, 10,000/s (640k/s)          | 0.47 / 0.90 ms         | 0.56 / 1.4 ms          | 0.52 / 1.5 ms          |
| Erlang, 100/s (6.4k/s)           | 1.2 / 2.4 ms           | 0.37 / 0.65 ms         | 0.59 / 0.78 ms         |
| Erlang, 1,000/s (64k/s)          | 6.1 / 9.1 ms           | 0.42 / 0.90 ms         | 0.45 / 0.66 ms         |
| Erlang, 10,000/s (640k/s)        | 28 / 58 ms, 3% lost    | 3.8 / 21 ms            | 427 / 499 ms, 60% lost |
| Python, 100/s (6.4k/s)           | 1.2 / 1.9 ms           | 2.2 / 3.3 ms           | 1.2 / 1.8 ms           |
| Python, 1,000/s (64k/s)          | 191 / 490 ms, 80% lost | 381 / 497 ms, 84% lost | 13.8 / 17.0 ms         |
| Python, 10,000/s (640k/s)        | 115 / 134 ms, 94% lost | none in time\*         | none in time\*         |

\* No echo arrived within 500 ms in any of three attempts.

Over a 20 ms round trip at 25 messages per second per worker (1,600/s), as p50 / p90 / p99:

| Go, loss   | QUIC datagrams            | QUIC stream         | QMux stream               |
| ---------- | ------------------------- | ------------------- | ------------------------- |
| none       | 20.3 / 20.4 / 21 ms       | 20.2 / 20.4 / 21 ms | 20.2 / 20.5 / 21 ms       |
| ~1% bursty | 20.3 / 20.4 / 21 ms, 2.2% | 20.2 / 20.4 / 40 ms | 20.9 / 41 / 70 ms         |
| ~3% bursty | 20.3 / 20.4 / 21 ms, 5.3% | 20.3 / 20.5 / 48 ms | 40 / 86 / 447 ms, 23%\*\* |

| Rust, loss | QUIC datagrams            | QUIC stream         | QMux stream                   |
| ---------- | ------------------------- | ------------------- | ----------------------------- |
| none       | 20.2 / 20.5 / 21 ms       | 20.2 / 20.4 / 21 ms | 20.9 / 21.0 / 21 ms           |
| ~1% bursty | 20.2 / 20.5 / 21 ms, 2.4% | 20.2 / 20.4 / 40 ms | 20.9 / 40 / 62 ms             |
| ~3% bursty | 20.2 / 20.5 / 39 ms, 6.1% | 20.2 / 20.6 / 44 ms | 21.1 / 103 / 363 ms, 2.5%\*\* |

| Erlang, loss | QUIC datagrams            | QUIC stream         | QMux stream                  |
| ------------ | ------------------------- | ------------------- | ---------------------------- |
| none         | 20.7 / 21.1 / 22 ms       | 21.5 / 21.9 / 22 ms | 21.4 / 21.9 / 22 ms          |
| ~1% bursty   | 20.8 / 21.3 / 60 ms, 2.0% | 21.1 / 21.8 / 44 ms | 21.4 / 41 / 371 ms, 2.2%\*\* |
| ~3% bursty   | 20.8 / 47 / 69 ms, 5.1%   | 21.0 / 22.1 / 83 ms | 21.8 / 104 / 453 ms, 15%\*\* |

| Python, loss | QUIC datagrams            | QUIC stream         | QMux stream                 |
| ------------ | ------------------------- | ------------------- | --------------------------- |
| none         | 20.7 / 22.0 / 22 ms       | 21.5 / 22.1 / 23 ms | 20.9 / 21.7 / 22 ms         |
| ~1% bursty   | 20.6 / 21.7 / 23 ms, 2.0% | 21.5 / 22.2 / 43 ms | 21.4 / 41 / 61 ms           |
| ~3% bursty   | 20.7 / 22.0 / 42 ms, 5.9% | 21.5 / 22.6 / 49 ms | 38 / 103 / 383 ms, 8.9%\*\* |

\*\* Echoes later than 500 ms.

The Android client sends paced messages on its HTTP/3 stream, which has no datagrams: 20.5 / 20.6 / 23 ms without loss, 20.5 / 20.7 / 43 ms at about 1% in bursts, and 20.5 / 21.7 / 45 ms at about 3%. Over loopback the emulator cannot keep up with these rates: at 100 messages per second per worker, 6.4k/s in all, about the 6.2k round trips per second it manages on `bidi`, its echoes queue past 500 ms, and a rerun's three runs got 81 to 711 of the 6,400 messages a second back in time (163 at the median, 451 ms at p50). At 64k/s most of its runs got none back in time, and at 640k/s the app ran out of memory, as its paced sender queues messages without bound ([#838](https://trev.zip/llc/TrevRPC/issues/838)).

- **A QUIC stream is nearly as good as datagrams under loss, and loses nothing.** Each worker's stream recovers its own losses, so a lost packet delays only the messages it carried: for Go, Rust and Python, p90 stays within 0.1-0.6 ms of the datagrams', and p99 is a round trip later (40-49 ms), where the datagrams drop those 2-6% of messages instead; Cronet's stream answers as fast (43-45 ms at p99). Over QMux one lost segment stalls every stream on the TCP connection: p90 40-41 ms with about 1% loss and 86-104 ms with 3% in bursts, and p99 up to 363-453 ms, with up to 23% of echoes later than 500 ms.
- **Erlang's datagrams still fall back to its stream under loss.** At 3% in bursts they arrive in 20.8 ms at the median, but in 47 ms at p90, against 22.1 ms on its QUIC stream. erlang_quic refuses a datagram that finds its congestion window full, and the runtime then sends its messages on the stream, where they wait behind the same window ([#623](https://trev.zip/llc/TrevRPC/issues/623), [erlang_quic#605](https://github.com/benoitc/erlang_quic/issues/605)). quic-go instead queues up to 32 datagrams while its window is full.
- **Without loss, datagrams are no faster than a stream.** On loopback Go's QUIC stream answers in 0.17-0.23 ms at the median at 100 and 1,000 messages per second per worker, where its datagrams take 0.24-0.31 ms, and Rust's datagrams and stream run within 0.1 ms of each other. At 640k messages per second Go's datagram path queues, with a 2.1 ms median and 5% lost, while every stream delivers everything. Rust's datagrams deliver everything there too: its channel spreads the 64 paced streams over [several connections](Rust-Guide.md#several-quic-connections), so each connection's datagram reader carries a share of them. QMux has the lowest median for Go at every rate.
- **Erlang at high rates.** A paced flow has one message at a time to pack, so each of its datagrams still costs a packet through erlang_quic's one process per connection: at 64k/s they queue to a 6.1 ms median, and at 640k/s to 28 ms, losing 3%. Its QMux stream, one TCP connection through one process, falls behind at 640k/s and loses 60% to late echoes.
- **The Python client** keeps up at 6.4k messages per second on every lane. At 64k/s only its QMux stream does (13.8 ms at the median): its QUIC lanes take a packet per message, past what aioquic handles on one event loop ([#816](https://trev.zip/llc/TrevRPC/issues/816)), so 80-84% of echoes come back later than 500 ms. On the lossy link, where it sends 1,600 a second, its datagrams and streams arrive within about 2 ms of Go's at the median and p90.
- **Where the datagram time goes.** A datagram is demultiplexed on its way in, and a stream message is not: each connection has one reader that takes every datagram and hands it to its call, where the transport hands a stream's data straight to the stream's reader. In Rust that reader also contends for the connection's lock with every stream; with [connection threads](Rust-Guide.md#connection-threads) on the server that contention goes. In Go, quic-go's `SendDatagram` blocks, without a context, when its queue of 32 datagrams is full, and quic-go puts at most one DATAGRAM frame in a packet.
- **When datagrams pay off**, then, is when a late message is worthless: under loss Go's, Rust's and Python's trade the 2-6% they lose for a p99 a round trip earlier. A paced sender that needs every message is better served by a QUIC stream of its own. On the [access networks](#access-networks), where the link delays rather than drops, datagrams gain nothing over a stream.
- **Sizing.** These rates stay well under what one lossy connection carries, roughly 1 MB/s. At 25 messages of 1 KiB per worker, 1.6 MB/s, the queues grew until nearly every echo took longer than 500 ms, over TCP as over QUIC; at 100 messages of 64 bytes the round trips were already up to twice as long.

### As fast as possible

`--table datagrams`: 64-byte messages, 100 per call, over QUIC. Nothing paces these senders except congestion control, which barely limits loopback, so they blast as fast as the receiver drains: loss at 64 workers is receiver overload, not something a paced sender sees.

| Scenario, workers              | Go msgs/s | Go lost | Rust msgs/s | Rust lost | Erlang msgs/s | Erlang lost | Python msgs/s | Python lost | Wire bytes per message |
| ------------------------------ | --------- | ------- | ----------- | --------- | ------------- | ----------- | ------------- | ----------- | ---------------------- |
| `unreliable-server-stream`, 1  | 283k      | 0       | 422k        | 0         | 156k          | 0           | 72k           | 0           | 77-78                  |
| `unreliable-server-stream`, 64 | 1.08M     | 0.19%   | 3.71M       | 0         | 606k          | 0           | 117k          | 0           | 76                     |
| `unreliable-client-stream`, 1  | 322k      | 0       | 513k        | 0         | 186k          | 0           | 68k           | 0           | 74-75                  |
| `unreliable-client-stream`, 64 | 1.30M     | 0.02%   | 3.39M       | 0.01%     | 464k          | 0           | 99k           | 0           | 73                     |
| `server-stream` (stream), 1    | 359k      | 0       | 600k        | 0         | 55k           | 0           | 70k           | 0           | 76                     |
| `client-stream` (stream), 1    | 209k      | 0       | 445k        | 0         | 31k           | 0           | 61k           | 0           | 138-145                |

- **Almost no end-of-call loss.** A direction that sent datagrams ends with [DATAGRAM_COUNT](Protocol-and-Wire-Format.md#datagram-count) (#553), and the receiver waits up to 10 ms for those its stack had not handed over yet, so a call's STATUS, on the stream, does not overtake and drop its last datagrams. With one worker no runtime loses any, and with 64 workers 0.19% at most, the receiver's queue overflowing.
- **Erlang carries 156-186k datagram messages per second with one worker and 464-606k with 64**, and loses none: 3-6 times what its streams carry with one worker. A paced flow has one message at a time to pack, though, so at 64k/s each of its datagrams still costs a packet ([At a fixed rate](#at-a-fixed-rate)).
- **The Python client** carries 68-72k datagram messages per second with one worker, about what its streams do, and 99-117k with 64, aioquic's packet rate.
- **Batching** matters most for Go: quic-go puts at most one DATAGRAM frame in a packet, and the Go, Rust and Erlang senders pack the messages already queued for a call into as few datagrams as fit; erlang_quic, like quic-go, puts each DATAGRAM frame in a packet of its own.

## Live frames

`--table live` measures what [droppable messages](Protocol-and-Wire-Format.md#message-streams) are for: live frames, such as video or state snapshots, where each new frame makes the older ones worthless. A server streams frames on a fixed schedule for 20 s, and the client measures how stale the newest frame it has is, every millisecond: a lost packet shows as a ramp that lasts until a newer frame gets through. `live` sends the frames on the call's stream, where a lost packet holds back every frame behind it; `live-droppable` sends each frame on a message stream of its own and supersedes the frames still being written before each new one. See [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#live-frames) for the details.

One call, over QUIC from each runtime's client to its own server, the Python client to the Go server, and Chromium over WebTransport to each server, on the [bench host](#the-bench-host) over a 20 ms round trip, without loss and with the two [bursty loss profiles](#lossy-links), medians of two or three runs. Staleness as p50 / p99 in ms, with the share of the frames due in the window that never arrived, superseded or still queued when the call ended.

100 KiB frames at 10/s (1 MB/s):

| Client                     | No loss, stream | No loss, droppable | ~1% bursty, stream | ~1% bursty, droppable |      ~3% bursty, stream |   ~3% bursty, droppable |
| -------------------------- | --------------: | -----------------: | -----------------: | --------------------: | ----------------------: | ----------------------: |
| Go                         |        64 / 113 |           65 / 114 |          126 / 342 |    117 / 361, 5% lost |   419 / 1,176, <1% lost |   170 / 1,306, 40% lost |
| Rust                       |        73 / 122 |           74 / 123 |          128 / 268 |    147 / 361, 6% lost | 3,411 / 6,493, 28% lost |   260 / 1,781, 38% lost |
| Erlang                     |        62 / 111 |           63 / 112 |          131 / 564 |    140 / 382, 5% lost | 5,453 / 7,307, 34% lost |     200 / 907, 24% lost |
| Python (Go server)         |        64 / 113 |           64 / 113 |          126 / 276 |    122 / 301, 4% lost |               205 / 537 |   172 / 1,403, 40% lost |
| Chromium (Go server)       |        64 / 113 |           65 / 114 |          119 / 290 |    126 / 364, 6% lost |  1,327 / 2,016, 6% lost |   270 / 2,797, 56% lost |
| Chromium (Rust server)     |        74 / 123 |           74 / 123 |        437 / 1,282 |    170 / 342, 8% lost | 3,030 / 5,174, 22% lost |   262 / 1,172, 36% lost |
| Chromium (Erlang server)\* |        62 / 111 |           63 / 112 |          116 / 184 |             107 / 204 | 2,170 / 8,587, 44% lost | 4,272 / 6,042, 24% lost |

16 KiB frames at 60/s (1 MB/s):

| Client                     | No loss, stream | No loss, droppable | ~1% bursty, stream | ~1% bursty, droppable |      ~3% bursty, stream | ~3% bursty, droppable |
| -------------------------- | --------------: | -----------------: | -----------------: | --------------------: | ----------------------: | --------------------: |
| Go                         |         20 / 28 |            20 / 28 |            23 / 95 |      23 / 89, 3% lost |               133 / 577 |    30 / 262, 24% lost |
| Rust                       |         21 / 31 |            21 / 31 |           26 / 263 |      24 / 80, 3% lost | 3,117 / 7,310, 35% lost |  49 / 1,854, 37% lost |
| Erlang                     |         20 / 29 |            21 / 29 |           24 / 112 |     24 / 125, 3% lost | 4,880 / 8,022, 36% lost |  42 / 2,129, 32% lost |
| Python (Go server)         |         20 / 28 |            20 / 28 |           25 / 152 |      25 / 77, 5% lost |  1,105 / 1,811, 5% lost |    39 / 499, 37% lost |
| Chromium (Go server)       |         20 / 29 |            20 / 28 |           29 / 239 |      25 / 84, 5% lost |  1,157 / 2,026, 8% lost |    34 / 317, 31% lost |
| Chromium (Rust server)     |         21 / 31 |            20 / 30 |           32 / 412 |     28 / 672, 9% lost | 3,954 / 5,870, 28% lost |    49 / 600, 35% lost |
| Chromium (Erlang server)\* |         21 / 29 |            20 / 29 |           26 / 130 |              26 / 219 |   948 / 2,387, 11% lost |  961 / 1,873, 7% lost |

\* The Erlang server sent its responses on the call's stream over WebTransport when this was measured, since replaced by message streams ([Current Limitations](Current-Limitations.md#message-delivery)), so both of its columns measure the call's stream: the gap between them shows how far apart two measurements of the same path land at about 3% loss in bursts.

- **From the Go and Rust servers, droppable frames beat the call's stream under loss.** At about 3% in bursts, the median staleness of 16 KiB frames drops to 30-49 ms on every client of the two servers, from 133-3,954 ms on the call's stream, and that of 100 KiB frames to 170-270 ms, from 205-3,411 ms: from the Go server to the Go client, 100 KiB frames go from 419 to 170 ms, and from the Rust server to its client, 16 KiB frames from 3,117 to 49 ms. The price is the frames superseded, counted as lost: 24-37% of 16 KiB frames and 36-56% of 100 KiB ones. Where the call's stream kept up, p99 is worse with 100 KiB frames, such as from the Go server to the Python client (537 against 1,403 ms).
- **Supersede abandons the frames the sender still holds.** A sender may abandon only a message stream it has not ended with FIN ([Message Streams](Protocol-and-Wire-Format.md#message-streams)). Go writes a frame larger than a packet with quic-go's blocking write, so its stream stays abandonable until QUIC sends it ([#939](https://trev.zip/llc/TrevRPC/pulls/939)), and Rust holds frames back while the call's streams the peer has not acknowledged exceed two congestion windows ([#946](https://trev.zip/llc/TrevRPC/pulls/946)). Erlang now does what Rust does: erlang_quic tells its owner when the peer has acknowledged a stream (`quic:notify_stream_acked/2`), and the sender holds a frame back, where supersede can drop it without a stream, while the streams not yet acknowledged exceed two congestion windows ([#951](https://trev.zip/llc/TrevRPC/issues/951)). Before that, Erlang handed erlang_quic each frame with its FIN as soon as it had a stream, so superseding dropped almost none: its droppable frames arrived at 156 ms at the median with 16 KiB frames, and 1,389 ms with 100 KiB frames, of which half never arrived, against 42 and 200 ms now, with 32% and 24% of the frames superseded, the price the Go and Rust servers pay too. The Erlang row's droppable columns are from a run after that change, its other columns from the run before, whose call's stream columns differ widely from run to run (see below). The p99 of the 16 KiB frames at about 3% is still far above Go's (2,129 ms against 262): in an earlier run on three cores it was 269 ms, so it varies widely from run to run.
- **At about 1% in bursts both scenarios keep up:** the medians stay within 20 ms of each other, apart from Chromium on the Rust server with 100 KiB frames (437 against 170 ms). Superseding drops 3-9% of the frames from the Go and Rust servers, and p99 moves either way.
- **At about 3% in bursts the link barely carries 1 MB/s,** so the call's stream falls behind and its staleness grows for as long as the call runs: these numbers are for a 20 s call. From the Rust and Erlang servers to their own clients, the call's stream misses 28-36% of the frames. Runs differ widely on this profile, as the Erlang server's two measurements of one path show (948 and 961 ms with 16 KiB frames, but 2,170 and 4,272 ms with 100 KiB ones). In one of the three runs of the Erlang client's call's stream with 100 KiB frames, the client lost its QUIC connection after 18.5 s ([#837](https://trev.zip/llc/TrevRPC/issues/837)); the table shows the median run.
- **Without loss the scenarios cost the same.** The staleness without loss is the time a frame takes to cross the link plus how long ago the newest one was due, which for frames 100 ms apart averages 50 ms: 62-74 ms at the median for 100 KiB frames and 20-21 ms for 16 KiB ones, with both scenarios within 2 ms of each other on every client.

## Video frames

`--table video` measures what [tagged supersede and per-message urgency](Streaming-Media.md#sending) do for video, where frames depend on each other. The server streams a group of pictures a second at 60 frames a second for 20 s: a 64 KiB keyframe, then 59 delta frames of 16 KiB, about 1 MB/s. The delta frames at odd positions are layer 1, which no other frame needs; those at even positions are layer 0, and each depends on the layer 0 frames before it, back to the keyframe. The client counts a frame once it and every frame it depends on have arrived, and measures every millisecond how stale the newest frame it could decode is. It also measures how long after it was due each keyframe arrived. Each frame goes on a message stream of its own, tagged with its group and layer, and the scenarios differ in what the server supersedes:

- `live-video`: before each keyframe, the older groups (`BeforeGroup`), which is safe without layers.
- `live-video-layers`: also layer 1 and up before each delta frame (`FromLayer(1)`), so the base layer stays decodable.
- `live-video-urgent`: `live-video-layers`, with each keyframe at urgency 0, ahead of the delta frames at the call's urgency, on senders that schedule by priority.

See [`bench/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#video-frames) for the details.

One call, over QUIC from each runtime's client to its own server, the Python client to the Go server, and Chromium over WebTransport to each server, on the [bench host](#the-bench-host) over a 20 ms round trip, with the two [bursty loss profiles](#lossy-links) below and without loss in the last point. TrevRPC at `6c0155a3` (`main` after [#1161](https://trev.zip/llc/TrevRPC/pulls/1161)) with the video scenarios added, on 2026-12-17. Each cell ran two or three times and shows the run with the median rate of decodable frames: its figures all come from that one run. Staleness of the newest decodable frame as p50 / p99 in ms, with the share of the frames due in the window that never became decodable (shed and superseded frames included). Then the keyframes' latency, from when each was due to its arrival, as p50 / p99 in ms, with the share of the keyframes due in the window that never arrived. A keyframe that never arrived counts in the latency until its call ended, a lower bound, and with 20 keyframes in a window, p99 is the worst of them.

About 1% in bursts:

| Client                       |       Keyframes only |   Shedding layer 1 |  Urgent keyframes | Keyframe, keyframes only | Keyframe, shedding layer 1 | Keyframe, urgent |
| ---------------------------- | -------------------: | -----------------: | ----------------: | -----------------------: | -------------------------: | ---------------: |
| Go                           |              24 / 83 |  25 / 109, 4% lost |  25 / 85, 5% lost |                 74 / 131 |                   71 / 212 |          52 / 79 |
| Rust                         |    26 / 280, 2% lost | 29 / 199, 10% lost | 25 / 180, 6% lost |                 53 / 126 |                   60 / 154 |         53 / 157 |
| Erlang                       |             29 / 368 |           25 / 167 |          24 / 155 |                 55 / 372 |                    39 / 60 |         35 / 105 |
| Python (Go server)           |    27 / 844, 1% lost |  26 / 364, 5% lost |  24 / 75, 4% lost |                 78 / 689 |                   78 / 140 |          42 / 89 |
| Chromium (Go server)\*       |    29 / 489, 2% lost |  26 / 180, 8% lost | 26 / 233, 7% lost |                 82 / 254 |                   76 / 223 |         62 / 167 |
| Chromium (Rust server)       | 38 / 1,270, 11% lost |  29 / 138, 9% lost | 24 / 182, 7% lost |               67 / 1,024 |                   64 / 120 |         37 / 133 |
| Chromium (Erlang server)\*\* |             23 / 102 |           25 / 100 |          30 / 226 |                 38 / 105 |                   42 / 118 |         53 / 252 |

About 3% in bursts:

| Client                       |          Keyframes only |        Shedding layer 1 |        Urgent keyframes | Keyframe, keyframes only | Keyframe, shedding layer 1 |        Keyframe, urgent |
| ---------------------------- | ----------------------: | ----------------------: | ----------------------: | -----------------------: | -------------------------: | ----------------------: |
| Go                           |   214 / 2,105, 22% lost |      42 / 300, 23% lost |      39 / 376, 22% lost |    213 / 2,490, 10% lost |                  134 / 333 |                76 / 239 |
| Rust                         | 2,042 / 3,403, 55% lost |      87 / 625, 36% lost |   106 / 1,051, 39% lost |  1,723 / 3,120, 10% lost |                  106 / 438 |               126 / 863 |
| Erlang                       |    309 / 1,296, 6% lost |      373 / 935, 3% lost |   532 / 1,192, 14% lost |              226 / 1,172 |                  399 / 889 |                85 / 787 |
| Python (Go server)           |   330 / 5,138, 49% lost |      45 / 513, 27% lost |      42 / 382, 25% lost |    429 / 9,489, 40% lost |                  126 / 673 |                76 / 159 |
| Chromium (Go server)\*       |   472 / 3,070, 40% lost |      45 / 633, 26% lost |    53 / 1,854, 32% lost |   681 / 16,487, 25% lost |                  143 / 590 |    151 / 2,055, 5% lost |
| Chromium (Rust server)       | 1,028 / 3,427, 49% lost |   186 / 1,539, 43% lost |      65 / 496, 32% lost |    768 / 3,048, 10% lost |                133 / 1,349 |               104 / 261 |
| Chromium (Erlang server)\*\* | 2,015 / 3,255, 13% lost | 2,853 / 7,720, 39% lost | 3,318 / 4,909, 21% lost |  2,033 / 3,241, 10% lost |    2,641 / 7,487, 35% lost | 3,487 / 4,937, 20% lost |

\* The Go server ignores urgency over WebTransport ([Current Limitations](Current-Limitations.md#call-priority)), so its last two scenarios send the same way: the gap between them shows how far apart two measurements of the same path land.

\*\* The Erlang server sent its responses on the call's stream over WebTransport when this was measured, since replaced by message streams ([Current Limitations](Current-Limitations.md#message-delivery)), so all three of its scenarios measure the call's stream.

- **With layers, video from the Go and Rust servers stays fresh under loss.** At about 3% in bursts, the median staleness on the five paths from those servers is 42-186 ms when the server also sheds layer 1, and 39-106 ms with urgent keyframes as well, against 214-2,042 ms when it supersedes only before keyframes. That is not far from the 30-49 ms of [live frames](#live-frames) that are each useful on their own. The price is the frames that never became decodable: 22-43% of them.
- **Superseding only before keyframes loses keyframes.** At about 3% in bursts, 10-40% of the keyframes due never arrived on those five paths, against none on any of them once the server sheds layer 1, but for one path where urgency does not apply (5%). Without shedding, a keyframe queues behind every delta frame still being sent, and if it is still being written when the next keyframe is due, superseding the older groups abandons it with its group. Counted until their calls ended, those keyframes put keyframe p99 at 2.5-16.5 s, against 333-1,349 ms with shedding.
- **Urgent keyframes go first where the sender schedules by priority, but shedding does most of the work.** At about 3% in bursts, the keyframes' median falls with urgency from 134 to 76 ms from the Go server to its client and from 126 to 76 ms to Python, and from 133 to 104 ms from the Rust server to Chromium, but rises from 106 to 126 ms to the Rust client. erlang_quic ranked streams by urgency only when this was measured (it now shares each urgency among its streams, [#893](https://trev.zip/llc/TrevRPC/issues/893)), which was enough here: the Erlang server's keyframes arrive in 85 ms at the median, against 399 ms without urgency, though its frames as a whole stay 309-532 ms stale at the median, since supersede finds little to abandon in Erlang ([Current Limitations](Current-Limitations.md#message-delivery)). Over WebTransport the Go server ignores urgency, and its two measurements of the same path land at 45 and 53 ms in median staleness, and at 590 ms and 2,055 ms in keyframe p99, one of its keyframes lost in the second: differences in staleness between shedding alone and urgent keyframes, and in p99 on this profile, are within that spread.
- **Runs differ widely at about 3% in bursts.** An earlier run of the whole table the same day, before the clients counted the keyframes that never arrived, agreed on the points above, with the Erlang server's keyframes at 84 against 620 ms at the median, but not on single cells: there, shedding layer 1 alone left the Rust server's paths at 159 and 1,725 ms in median staleness, against 87 and 186 ms here.
- **At about 1% in bursts every path keeps up at the median** (23-38 ms), and no keyframe went missing. Shedding and urgency show at p99: from the Go and Rust servers it is 83-1,270 ms with keyframes only, 109-364 ms when shedding layer 1, and 75-233 ms with urgent keyframes. A shed layer 1 frame counts as lost, so shedding raises the share of frames lost, such as from none to 4% from the Go server to its client.
- **Without loss the scenarios cost the same:** the newest decodable frame is 19-21 ms old at the median and 27-29 ms at p99 on every path, and keyframes arrive 12-16 ms after they are due at the median, 12-20 ms at p99: the 10 ms one-way delay plus the time to send 64 KiB.
