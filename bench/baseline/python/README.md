# Python baseline: grpcio and connect-py

`trevrpc-bench-baseline-python` is the Python baseline of the [load benchmarks](../../README.md) (see [the baselines](../README.md)): a load client over [grpcio](https://pypi.org/project/grpcio/)'s asyncio API (`grpc.aio`) and over [connect-py](https://github.com/connectrpc/connect-py)'s async client, so that TrevRPC's Python client can be compared with the gRPC and Connect clients Python already has. It has a client only and runs against the Go baseline's servers, as TrevRPC's Python client runs against the Go server. It does not depend on `trevrpc-py`.

`bench --transport grpc|connect` follows the [baseline contract](../README.md#contract): the Go baseline's flags and JSON line (`--tcp-addr` is accepted and ignored), every worker a task on one asyncio event loop, as in TrevRPC's Python client, with one call in flight, all of them sharing one channel over one HTTP/2 connection. [`bench.py`](bench.py) is the measurement, the Go baseline's in Python: the same windows, counts, percentiles, `--slow-us` and `--timeline-ms`, and failures (`could not connect`, and `no operation completed` for a window in which nothing moved). [`trevrpc_bench_baseline.py`](trevrpc_bench_baseline.py) has the two libraries' transports. `--payload records` takes its messages from the benchmarks' own generator, [`payload.py`](payload.py), a link to [`bench/payload.py`](../../payload.py), and a test checks them against its digest.

Both libraries keep their defaults, but for the TLS settings and the compression:

- **grpcio** uses one `grpc.aio` secure channel, with `grpc.ssl_target_name_override` set to `--server-name`, and its messages on Google's protobuf runtime, as `grpcio-tools` generates them. `--metadata-size N` sends the `bench-pad` entry as gRPC metadata.
- **connect-py** uses the Connect protocol with its binary codec, on its default protobuf runtime, [protobuf-py](https://protobufpy.com/), as `protoc-gen-py` and `protoc-gen-connectrpc` generate them, over [pyqwest](https://pypi.org/project/pyqwest/)'s HTTP client (reqwest, in Rust), which negotiates HTTP/2 with ALPN and multiplexes every call over one connection. The client trusts `--ca`, and resolves `--server-name` to `--addr`'s host. Without `--compression` it compresses nothing: connect-py otherwise gzips every request and accepts gzipped responses, which the Go server would then send. `--metadata-size N` sends the `bench-pad` entry as a request header.

Compression, as `--compression` sets it, compresses every message on its own:

| Mode   | grpcio                              | connect-py                                                 |
| ------ | ----------------------------------- | ---------------------------------------------------------- |
| `gzip` | grpcio's gzip, at its default level | connect-py's `GzipCompression`, at its default level (6)   |
| `zstd` | none: grpcio has no zstd            | connect-py's `ZstdCompression`, on `zstandard`, at level 1 |

zstd runs at level 1, the level TrevRPC compresses at, as the Go baseline's zstd runs at klauspost's fastest level; connect-py's default is 3. The channel or client compresses every request, and the Go servers answer with the request's encoding. A mode the transport has not is a usage error, and `run.py` does not ask for it.

`wire_bytes_per_msg` counts the bytes of the client's TCP connection both ways, TLS records and HTTP/2 framing included, as the Go baseline's counting `net.Conn` does, but read from the kernel instead: the client finds the connection among its sockets by the server's address and reads `tcpi_bytes_acked` and `tcpi_bytes_received` from `TCP_INFO`, which leaves both libraries' transports as they are. It is Linux only; elsewhere the line has no `wire_bytes_per_msg`. The client says on stderr when the workers used more than one connection.

The Echo bindings are not committed: [`generate.sh`](generate.sh) generates them into `gen/` with the locked generators, and the package does when it builds, since grpcio's generated code requires a grpcio at least as new as the `grpcio-tools` that generated it, which every update would otherwise have to regenerate. To run the client from the checkout:

```sh
cd bench/baseline/python
uv sync
./generate.sh
.venv/bin/python trevrpc_bench_baseline.py bench --addr 127.0.0.1:PORT --ca ca.pem --transport grpc --scenario unary
```

On NixOS, grpcio's wheels need `LD_LIBRARY_PATH` to name a `libstdc++` outside the Nix build.

The package runs the unit tests of [`test_bench.py`](test_bench.py), and the checks are `typecheck`, strict pyrefly with the locked dependencies, and `smoke`, [`test_smoke.py`](test_smoke.py), which runs the packaged client against the Go baseline's servers: every scenario over both transports, every compression mode each has, the metadata, slow and timeline options, and a server that does not answer.
