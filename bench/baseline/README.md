# gRPC and Connect baselines

The [load benchmarks](../README.md) compare each TrevRPC runtime with the stock gRPC and Connect libraries of the same language, so that a client's numbers are read next to what its own ecosystem already offers rather than next to Go's. Each directory here is one language's baseline, a program of its own that does not depend on TrevRPC:

| Directory                    | Package                         | gRPC                      | Connect                               | Server                          |
| ---------------------------- | ------------------------------- | ------------------------- | ------------------------------------- | ------------------------------- |
| [`go`](go/README.md)         | `trevrpc-bench-baseline-go`     | grpc-go                   | connect-go                            | its own                         |
| [`rust`](rust/README.md)     | `trevrpc-bench-baseline-rust`   | tonic                     | connect-rust                          | its own                         |
| [`erlang`](erlang/README.md) | `trevrpc-bench-baseline-erlang` | grpcbox                   | none: BEAM has no Connect             | its own                         |
| [`python`](python/README.md) | `trevrpc-bench-baseline-python` | grpcio (`grpc.aio`)       | connect-py                            | none: Go's, as TrevRPC Python's |
| [`swift`](swift/README.md)   | `trevrpc-bench-baseline-swift`  | grpc-swift 2 (NIO HTTP/2) | none: connect-swift needs Apple's SDK | none: Go's, as TrevRPC Swift's  |

Python and Swift, whose TrevRPC runtimes have a client only and run against the Go server, have a client only too, and run against the Go baseline's servers.

Where a library's defaults fail under the benchmark's load, a baseline changes as little as makes it work, and its README says what and why. Two of them work around bugs in their HTTP/2 libraries: the Rust baseline's Connect server sets fixed flow-control windows, since h2 closes a connection whose peer sends many small DATA frames into connect-rust's default adaptive window, and the Erlang baseline patches chatterbox, which sends a message twice when a send overdraws the connection's window. The Swift baseline lets a server send more control frames than grpc-swift allows by default, since grpc-go's server pings to estimate bandwidth, about once per round trip. The benchmarks' tables run [`go`](go/README.md)'s, the reference since the first comparisons, next to each language's own.

## Contract

Every baseline is one executable, `trevrpc-bench-baseline-LANGUAGE`, with two subcommands, which `bench/run.py` runs as `--baseline LANGUAGE=CMD`. Both use each library's defaults, without tuning, and say in the language's README where they could not.

`server --cert FILE --key FILE` (Go, Rust and Erlang) serves `trevrpc.interop.v1.Echo` from [`interop.proto`](../../interop/proto/interop.proto) with the behavior in [`interop/README.md`](../../interop/README.md#service), over HTTP/2 with TLS (ALPN `h2`) on `127.0.0.1`, each protocol on an ephemeral port of its own. Once every listener accepts, it prints one JSON line of its ports, `{"grpc":<port>,"connect":<port>}`, naming only the protocols it serves, and it exits when its stdin reaches EOF. It accepts every compression its library has, and answers with the request's.

`bench --transport grpc|connect` is a load client with the flags and the JSON line of the [client contract](../README.md#client), restricted to what gRPC and Connect have:

- Flags: `--addr HOST:PORT --ca FILE [--server-name localhost] --scenario unary|server-stream|client-stream|bidi --size BYTES --concurrency N --duration SECONDS --warmup SECONDS --messages N --metadata-size BYTES --payload repeat|records --compression MODE [--slow-us N] [--timeline-ms N]`. `--tcp-addr` is accepted and ignored. A compression mode the library does not have is a usage error, and `run.py` does not ask for it.
- Every worker shares one channel over one connection and has one call in flight; `bidi` keeps one stream per worker open for the whole run and reopens it only after an error.
- `--payload records` makes the messages with a copy of [`payload.py`](../payload.py)'s generator, checked by a test against its digest; `--metadata-size N` sends one `bench-pad` metadata entry of N `x` bytes with every call.
- It connects before the warmup, and says `could not connect` in its error when it does not; connection setup is never measured. A window whose every call failed is a result with no operations, as the Go baseline reports it.
- It prints the same JSON line as the Go baseline (`scenario`, `transport`, `size`, `metadata_size`, `concurrency`, `duration_s`, `ops`, `msgs`, `errors`, `ops_per_sec`, `msgs_per_sec`, `bytes_per_sec`, `latency_us` with `p50`, `p90`, `p99` and `p999`, `payload`, `compression`, and with their flags `slow` and `timeline`), and `wire_bytes_per_msg`, the bytes of the client's TCP connection (TLS records and HTTP/2 framing included) per message, when it can count them.

Each baseline has a smoke test, run by its checks, that runs every scenario briefly against its own server, or for Python and Swift against the Go baseline's, and checks the JSON line.
