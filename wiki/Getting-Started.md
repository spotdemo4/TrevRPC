# Getting Started

This page walks through the whole workflow: define a protobuf service, generate bindings, serve it, and call it from any client runtime. The language guides cover each runtime in detail.

## 1. Define a Service

```proto
syntax = "proto3";

package example.greeter;

service Greeter {
  rpc SayHello(HelloRequest) returns (HelloReply);
  rpc LotsOfReplies(HelloRequest) returns (stream HelloReply);
  rpc LotsOfGreetings(stream HelloRequest) returns (HelloReply);
  rpc BidiHello(stream HelloRequest) returns (stream HelloReply);
}

message HelloRequest {
  string name = 1;
}

message HelloReply {
  string message = 1;
}
```

| Protobuf shape             | TrevRPC kind            |
| -------------------------- | ----------------------- |
| `Req -> Res`               | Unary                   |
| `Req -> stream Res`        | Server streaming        |
| `stream Req -> Res`        | Client streaming        |
| `stream Req -> stream Res` | Bidirectional streaming |

## 2. Generate Bindings

Go, Rust, Erlang, Gleam, Elixir, Kotlin and Python have a TrevRPC `protoc` plugin; JavaScript uses the service descriptors protobuf-es generates, and TrevRPC's optional JavaScript plugin adds faster message codecs. Servers need the Go, Rust, Erlang, Gleam or Elixir plugin; clients can use any of them.

| Plugin                             | Generates                                                                      | Message types come from                                  |
| ---------------------------------- | ------------------------------------------------------------------------------ | -------------------------------------------------------- |
| `protoc-gen-trevrpc-go`            | Server interface, `Register...Server`, typed client                            | `protoc-gen-go`                                          |
| `protoc-gen-trevrpc-rust`          | Service trait, `register_*`, typed client                                      | `prost`, or `buffa` with `codec=buffa`                   |
| `protoc-gen-es` (protobuf-es)      | Messages and service descriptors for `createClient()` (no server code)         | `protoc-gen-es`                                          |
| `protoc-gen-trevrpc-js` (optional) | Message codecs for `createClient()`'s `codecs` option, faster than protobuf-es | `protoc-gen-es`                                          |
| `protoc-gen-trevrpc-kotlin`        | Typed client with `suspend` and `Flow` (no server code)                        | `protoc --java_out` (protobuf-javalite or protobuf-java) |
| `protoc-gen-trevrpc-py`            | Method descriptors and a typed asyncio client per service (no server code)     | `protoc-gen-py` (protobuf-py)                            |
| `protoc-gen-trevrpc-erlang`        | Message modules, a behaviour, `routes/1`, client functions                     | The same plugin, through gpb                             |
| `protoc-gen-trevrpc-gleam`         | Gleam message types, `Handlers`, `routes`, client functions                    | The same plugin, through gpb                             |
| `protoc-gen-trevrpc-elixir`        | gpb message modules, an Elixir behaviour, `routes/1`, client functions         | The same plugin, through gpb                             |

Runtimes are published to each language's registry. Each runtime guide's Packages section lists every package it publishes, including add-ons such as OpenTelemetry and request validation:

| Runtime                                                                        | Package                                                                       |
| ------------------------------------------------------------------------------ | ----------------------------------------------------------------------------- |
| [Go](Go-Guide.md#packages)                                                     | Module `trev.zip/llc/trevrpc/trevrpc-go`                                      |
| [Rust](Rust-Guide.md#packages)                                                 | Crate `trevrpc`                                                               |
| [JavaScript](JavaScript-Guide.md#packages)                                     | npm package `@trevrpc/trevrpc-js`                                             |
| [Kotlin](Kotlin-Guide.md#packages)                                             | Maven Central `zip.trev.trevrpc:core` and `zip.trev.trevrpc:transport-cronet` |
| [Python](Python-Guide.md#packages)                                             | PyPI package `trevrpc`                                                        |
| [Erlang, Gleam, Elixir](Erlang-Guide.md#packages)                              | Hex package `trevrpc`                                                         |
| [Swift](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift#installing) | SwiftPM package `github.com/trev-zip/trevrpc-swift`                           |

Plugins:

```sh
go install trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@latest
npm install @trevrpc/trevrpc-js @bufbuild/protobuf && npm install --save-dev @bufbuild/protoc-gen-es
npm install --save-dev @trevrpc/protoc-gen-trevrpc-js   # optional
cargo install protoc-gen-trevrpc-rust
(cd trevrpc-kotlin && ./gradlew :protoc-gen-trevrpc-kotlin:installDist)   # from a checkout
pip install trevrpc && pip install protoc-gen-py protoc-gen-trevrpc-py   # or uv add / uv tool install
mix escript.install hex protoc_gen_trevrpc_erlang   # and protoc_gen_trevrpc_elixir, into ~/.mix/escripts
gleam add --dev protoc_gen_trevrpc_gleam   # in a Gleam project: gleam run -m protoc_gen_trevrpc_gleam/run
```

Swift has no package manager that installs a tool: a Swift package or Xcode project applies trevrpc-swift's `TrevRPCGenerator` build plugin to its target, which builds protoc and both Swift plugins from source and generates the target's protos as it builds (see [Generating a client](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift#generating-a-client)).

The Kotlin executable is under `trevrpc-kotlin/protoc-gen-trevrpc-kotlin/build/install/protoc-gen-trevrpc-kotlin/bin/`. Maven Central also has it as an executable JAR, `zip.trev.trevrpc:protoc-gen-trevrpc-kotlin:<version>:jdk21`, which runs with `java -jar` on JDK 21+ behind a small wrapper script. Each runtime's Nix package (`nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-<runtime>`) provides its plugins too. [`trevrpc generate`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) installs the plugins it doesn't find: with each language's package manager, by downloading the Kotlin JAR from Maven Central, which it runs with `java -jar`, with Mix and Gleam for the Erlang, Elixir and Gleam plugins, and for Swift's, by building it from the newest release of trevrpc-swift with `swift build`.

### Plugin options

Pass options as `--trevrpc-<lang>_opt=key=value` or, with Buf, `opt:`.

| Plugin | Option                                         | Default                           | Purpose                                                  |
| ------ | ---------------------------------------------- | --------------------------------- | -------------------------------------------------------- |
| Go     | `runtime_import`                               | `trev.zip/llc/trevrpc/trevrpc-go` | Import path of the runtime                               |
| Go     | `file_suffix`                                  | `.trevrpc.go`                     | Generated file suffix                                    |
| Go     | `service_prefix`                               | empty                             | Prefix for generated service types and helpers           |
| Rust   | `runtime_path`                                 | `::trevrpc`                       | Path used to reference the runtime                       |
| Rust   | `file_suffix`                                  | `.trevrpc.rs`                     | Generated file suffix (one file per protobuf package)    |
| Rust   | `package_root`                                 | `crate`                           | Root path for message types from other protobuf packages |
| Rust   | `codec`                                        | `prost`                           | Protobuf library of the messages: `prost` or `buffa`     |
| Rust   | `views`                                        | `false`                           | With `codec=buffa`, decode messages as zero-copy views   |
| Kotlin | `runtime_package`                              | `zip.trev.trevrpc`                | Package of the Kotlin core runtime                       |
| Kotlin | `file_suffix`                                  | `.trevrpc.kt`                     | Generated file suffix                                    |
| Kotlin | `paths`                                        | `import`                          | `source_relative` writes files beside the proto files    |
| Erlang | `msg_format`                                   | `maps`                            | gpb messages as `maps` or `records`                      |
| Erlang | `module_prefix`, `pb_suffix`, `service_suffix` | empty, `_pb`, empty               | Generated module names                                   |

The Go plugin also honors the standard `paths=`, `module=`, and `M...=` options. The Kotlin plugin writes each file under its Kotlin package's directory (from `java_package`, or else the protobuf package), as protoc's Java plugin does, so `cursor/v1/service.proto` with `java_package = "com.example.cursor.v1"` becomes `com/example/cursor/v1/service.trevrpc.kt`; `paths=source_relative` writes it to `cursor/v1/service.trevrpc.kt` instead. Two files of one package with the same name in different directories need `paths=source_relative` or a rename. The Python plugin takes no options. The Go, Rust, Kotlin and Python plugins emit output only for requested proto files that contain services, and the Erlang, Gleam and Elixir ones a message module for every requested file and a service module per service; the JavaScript one emits a codec file for every requested file with messages or services. For JavaScript, see protoc-gen-es's [options](https://github.com/bufbuild/protobuf-es/blob/main/MANUAL.md#generate-with-protoc), such as `target=ts`, which `protoc-gen-trevrpc-js` takes too: give both plugins the same `target` and `import_extension`.

### Example invocations

```sh
# Go
protoc --go_out=. --go_opt=paths=source_relative \
       --trevrpc-go_out=. --trevrpc-go_opt=paths=source_relative greeter.proto

# JavaScript: writes greeter_pb.ts, with the Greeter service descriptor createClient() takes, and
# greeter_trevrpc.ts, with the GreeterCodecs its codecs option takes
protoc --plugin=protoc-gen-es=node_modules/.bin/protoc-gen-es \
       --es_out=src/gen --es_opt=target=ts \
       --plugin=protoc-gen-trevrpc-js=node_modules/.bin/protoc-gen-trevrpc-js \
       --trevrpc-js_out=src/gen --trevrpc-js_opt=target=ts greeter.proto

# Kotlin: lite: generates the messages for protobuf-javalite; drop it for protobuf-java
protoc --java_out=lite:build/generated \
       --plugin=protoc-gen-trevrpc-kotlin=path/to/protoc-gen-trevrpc-kotlin \
       --trevrpc-kotlin_out=build/generated greeter.proto

# Python: writes greeter_pb.py, with the messages, and greeter_trevrpc.py, with GreeterClient and a
# Method descriptor per RPC
protoc --py_out=gen --trevrpc-py_out=gen greeter.proto

# Erlang: writes greeter_pb.erl and example_greeter_greeter.erl
protoc -I . -I path/to/TrevRPC/proto --trevrpc-erlang_out=src/generated greeter.proto

# Gleam: writes greeter.gleam, greeter_trevrpc.gleam, and the gpb module and shim beside them
protoc -I . -I path/to/TrevRPC/proto --trevrpc-gleam_out=src greeter.proto

# Elixir: writes greeter_pb.erl and example/greeter/greeter.ex (add gen to elixirc_paths and erlc_paths)
protoc -I . -I path/to/TrevRPC/proto --trevrpc-elixir_out=gen greeter.proto
```

For Rust, run `prost` for the messages and `protoc-gen-trevrpc-rust` for the service, and `include!` both into the same module:

```rust
pub mod greeter {
    include!(concat!(env!("OUT_DIR"), "/example.greeter.rs"));
    include!(concat!(env!("OUT_DIR"), "/example.greeter.trevrpc.rs"));
}
```

### Schema options

TrevRPC's schema options, `(trevrpc.method)` for [message delivery](Protocol-and-Wire-Format.md#delivery) (droppable and unreliable directions), [stream compression](Protocol-and-Wire-Format.md#stream-compression), and [compression without a dictionary](Compression.md#compression-without-a-dictionary), are in `trevrpc/options.proto`. It is published to the Buf Schema Registry as [`buf.build/trevrpc/trevrpc`](https://buf.build/trevrpc/trevrpc). Add it to your `buf.yaml` and run `buf dep update`:

```yaml
version: v2
modules:
  - path: proto
deps:
  - buf.build/trevrpc/trevrpc
```

Without Buf, put TrevRPC's [`proto/`](https://trev.zip/llc/TrevRPC/src/branch/main/proto) directory on your `protoc` include path.

### With Buf

`buf generate` runs the TrevRPC plugins as local plugins. It generates code for your own files only, not for dependencies, which is what Go needs: the Go code for `trevrpc/options.proto` ships in `trev.zip/llc/trevrpc/trevrpc-go/trevrpcpb`. If you use managed mode, exclude the TrevRPC module so your `go_package_prefix` does not rewrite its import path:

```yaml
version: v2
managed:
  enabled: true
  override:
    - file_option: go_package_prefix
      value: example.com/app/gen
  disable:
    - module: buf.build/trevrpc/trevrpc
      file_option: go_package_prefix
plugins:
  - local: protoc-gen-go
    out: gen
    opt: paths=source_relative
  - local: protoc-gen-trevrpc-go
    out: gen
    opt: paths=source_relative
inputs:
  - directory: proto
```

[`trevrpc generate`](https://trev.zip/llc/TrevRPC/src/branch/main/cli#file-options) takes `go_package_prefix`, `java_package_prefix` and `java_multiple_files` as Go and Kotlin options, which it gives only the protos that don't declare them, so the TrevRPC module, which declares its own, needs no exclusion there.

Kotlin and JavaScript also need the code for imported files: set `include_imports: true` on the `java` plugin alongside `protoc-gen-trevrpc-kotlin` (with `opt: lite`, only the files whose messages your schema uses are needed, since protobuf-javalite code does not refer to files imported only for their options), and on the `es` plugin, whose files import `trevrpc/options_pb` when your schema uses TrevRPC's options. Set it on `protoc-gen-trevrpc-js` as well, or messages of imported files are encoded by protobuf-es instead of a codec. Python's `py` plugin needs the files whose messages your schema uses: protobuf-py code imports the modules of the messages it refers to, not those of files imported only for their options. The Rust plugin needs only your own files. The Erlang and Elixir plugins' message modules already include the messages they use from imported files; the Gleam plugin needs every imported file generated too.

## 3. Serve

Every server needs a TLS certificate and serves native QUIC by default. The Go and Erlang servers also bind a TCP port next to the UDP port for clients that cannot use UDP; in Rust, TCP is opt-in. A minimal Go server:

```go
server := trevrpc.NewServer()
greeter.RegisterGreeterServer(server, greeterService{})

listener, err := trevrpc.Listen("0.0.0.0:50051", server, trevrpc.ListenOptions{
	TLSConfig: &tls.Config{Certificates: []tls.Certificate{certificate}},
})
if err != nil {
	return err
}
defer listener.Close()
return listener.Serve(ctx)
```

Enable HTTP (HTTP/3 and HTTP/2, for Android) and WebTransport (for browsers, with a QMux over WebSocket fallback) in the server options. See [TCP Fallback](TCP-Fallback.md) for the TCP side, and the [Go Guide](Go-Guide.md#server), [Rust Guide](Rust-Guide.md#server) and [Erlang, Gleam, and Elixir Guide](Erlang-Guide.md#server) for the service implementation and the complete setup.

## 4. Call

| Client               | Connect with                                                            | Guide                                        |
| -------------------- | ----------------------------------------------------------------------- | -------------------------------------------- |
| Go                   | `trevrpc.Dial(ctx, "host:port", trevrpc.DialOptions{...})`              | [Go Guide](Go-Guide.md#client)               |
| Rust                 | `trevrpc::client::Channel::builder("https://host:port")?.connect()`     | [Rust Guide](Rust-Guide.md#client)           |
| JavaScript (browser) | `connect("https://host:port/trevrpc")`                                  | [JavaScript Guide](JavaScript-Guide.md)      |
| Kotlin (Android)     | `CronetRpcChannel.create(engine, "https://host:port", executor)`        | [Kotlin Guide](Kotlin-Guide.md)              |
| Python (asyncio)     | `trevrpc.Channel("host:port")`, or `await trevrpc.connect("host:port")` | [Python Guide](Python-Guide.md#client)       |
| Erlang               | `trevrpc_channel:connect(#{host => Host, port => Port}, 5000)`          | [Erlang Guide](Erlang-Guide.md#client)       |
| Gleam                | `channel.connect(channel.config(host, port), 5000)`                     | [Erlang Guide](Erlang-Guide.md#gleam-client) |
| Elixir               | `:trevrpc_channel.connect(%{host: host, port: port}, 5000)`             | [Erlang Guide](Erlang-Guide.md#elixir)       |

Every client prefers QUIC (WebTransport in browsers, HTTP/3 through Cronet) and falls back to TCP automatically. See [TCP Fallback](TCP-Fallback.md).

Pass the resulting channel to the generated client. Create one channel, share it between clients, and close it on shutdown. See [Connection Lifecycle](Connection-Lifecycle.md) for reconnection rules.

## 5. Before Production

- Use real certificates and trust roots. Self-signed certificates are for development only.
- Set client deadlines.
- Set server limits and authorization.
- Test graceful shutdown with active streaming calls.

All of these are covered in [Operations, Limits, and Security](Operations-Limits-and-Security.md). For running the repository's examples and tests, see [Local Development](Local-Development.md).
