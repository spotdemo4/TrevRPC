# Compression

TrevRPC can compress messages with zstd and a dictionary trained on your own messages. It is built for small, frequent messages: without a dictionary, protobuf messages of a few hundred bytes barely compress, while a trained dictionary typically shrinks label-heavy or text-heavy messages two to five times, at a microsecond or two per message. Messages made mostly of random IDs or floats do not compress, and travel unchanged.

Compression is optional and negotiated per connection, in every runtime: Go, Rust, and Erlang servers and clients, the browser client, and the Kotlin, Python and Swift clients. A peer without the dictionary a message needs receives that message uncompressed. The wire format is described in [Compressed Messages](Protocol-and-Wire-Format.md#compressed-messages); the measurements behind the design are in [`bench/compression`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/compression/README.md).

There are two ways to compress, and they combine:

- **Dictionaries** compress every message, including unary calls and datagrams, but you train a dictionary on real traffic and deploy it to both sides first.
- **[Stream compression](#stream-compression)** needs no setup beyond one schema option: a streaming call compresses each message against the call's earlier messages. It only helps streams that carry many similar messages, and costs memory for as long as the call lasts.

## Training a Dictionary

A dictionary is trained with the reference `zstd` command-line tool on samples of the messages it will compress, one protobuf-encoded message per file:

```sh
# samples/ holds thousands of real messages of one type, such as dumps of proto.Marshal output.
zstd --train -r samples/ -o metrics.dict --maxdict=16384 --dictID=1
```

- **One dictionary per message type**, or per group of similar types. A dictionary trained on one type is 4 to 14% better for it than one shared by all types, and a shared one can be useless for small types.
- **Size:** 8 to 32 KiB is plenty; 2 KiB already gets most of the gain.
- **IDs:** `--dictID` sets the ID peers know the dictionary by. IDs below 256 cost one byte per message. An ID must always mean the same dictionary: a retrained dictionary is a new dictionary with a new ID. Peers compare dictionary fingerprints when they negotiate, so a reused ID disables that dictionary rather than corrupting messages, but it also stops compressing.
- **Samples** should come from real traffic. Low-cardinality values (enum-like strings, field names in maps, common prefixes) are what a dictionary captures; values unique to each message are not. A few hundred messages are enough: on the spike corpus, 200 samples got within about 5% of 20,000. Messages generated from the schema with random values do not work at all, because the schema holds none of those values.
- **Privacy:** a dictionary contains verbatim pieces of its samples, mostly the recurring ones, and browser and Android clients ship it inside the app. Train on traffic whose recurring values may be public (no internal host names, tenant or customer names), or scrub the samples first.

Dictionaries are part of your deployment, like the schema: clients and servers load the same files.

## Go

```go
dictionary, err := os.ReadFile("metrics.dict")
if err != nil { /* ... */ }
compression := &trevrpc.Compression{Dictionaries: []trevrpc.Dictionary{{
	Data:     dictionary,
	Messages: []string{"example.v1.MetricSample"},
}}}

channel, err := trevrpc.Dial(ctx, addr, trevrpc.DialOptions{TLSConfig: tlsConfig, Compression: compression})

options := server.Options()
options.Compression = compression
server.SetOptions(options)
```

`Messages` names the protobuf message types the dictionary compresses, by full name; the runtime finds each message's type through protobuf reflection, so generated code needs nothing extra. `Level` sets the zstd level (default 1; level 3 is 3 to 4% smaller for up to 45% more CPU).

Binaries built with cgo compress with libzstd, using the copy that `github.com/DataDog/zstd` compiles. Binaries built with `CGO_ENABLED=0` use the pure-Go `github.com/klauspost/compress/zstd` instead, which is slower (see [Current Limitations](Current-Limitations.md#compressed-messages)). Each decodes what the other writes, so peers built either way interoperate. The `trevrpc_purego` build tag selects `klauspost/compress` in a cgo build too.

## Rust

```rust
use trevrpc::{Compression, Dictionary};

let compression = Compression::new()
    .with_dictionary(Dictionary::new(std::fs::read("metrics.dict")?).with_messages(["example.v1.MetricSample"]));

let config = ChannelConfig::new().with_compression(compression.clone());
let channel = Channel::connect_with_config(endpoint, addr, "localhost", config).await?;

server.set_options(ServerOptions::new().with_compression(compression));
```

Generated clients and `register_*` functions pass each method's message types to the runtime (`Call::message_types`, `RouteOptions::with_message_types`), which picks the dictionaries from them. Hand-written calls and routes without message types send uncompressed messages, and still accept compressed ones. Connecting fails, and so do `Server::quic_config` and the `serve` functions, when a dictionary is invalid.

## JavaScript

```js
import { connect } from "@trevrpc/trevrpc-js";
import { createCompression } from "@trevrpc/trevrpc-js/zstd";

const compression = await createCompression({
  dictionaries: [
    {
      data: await (await fetch("/metrics.dict")).arrayBuffer(),
      messages: ["example.v1.MetricSample"],
    },
  ],
});
const channel = await connect("https://rpc.example.com/trevrpc", { compression });
```

`compression` also takes the promise `createCompression()` returns, so `createChannel()` can create a channel at module scope without a top-level await. The WebAssembly compiles while the first session is established, and the channel becomes ready, compressing every call, once both are done. If the promise rejects, the channel goes on uncompressed and reports the error as `compressionError` in its next state change to `"ready"`, or to `"closed"` if it closes first.

The codec is the reference libzstd compiled to WebAssembly, [`@trevrpc/zstd`](JavaScript-Guide.md#packages) (about 130 KB gzipped), which only the `@trevrpc/trevrpc-js/zstd` entry point loads, so applications without compression never load it. It keeps only the strategies of levels 1 to 4; higher levels fall back to them. Generated clients carry each method's message types, which pick the dictionaries. `createCompression` rejects an invalid dictionary, a dictionary ID used twice, and a message type in two dictionaries with a `TypeError`, and a level outside libzstd's range, -131072 to 22, with a `RangeError`. In the browser it needs a secure context, which WebTransport needs anyway.

## Kotlin

```kotlin
val compression = Compression(listOf(Dictionary(context.assets.open("metrics.dict").readBytes(), listOf("example.v1.MetricSample"))))
val channel = CronetRpcChannel.create(engine, origin, executor, CronetTransportOptions(compression = compression))
```

Compression calls [zstd-jni](https://github.com/luben/zstd-jni), which `core` compiles against but does not ship: the application adds `com.github.luben:zstd-jni` as an `aar` on Android (its AAR needs `compileSdk` 37) or the JAR on the JVM, at the version TrevRPC is tested with in [`libs.versions.toml`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/gradle/libs.versions.toml). Constructing a `Compression` without it fails, and an app that configures none never loads it. `core`'s JAR carries an R8 and ProGuard rule for it, which both apply on their own, so an app shrinks with R8 whether or not it adds zstd-jni. An Android app that shrinks with zstd-jni needs 1.6.0-2 or later, whose AAR carries the rules that keep what zstd-jni's native code looks up by name; earlier versions carry none, so R8 strips or renames fields such as `nativePtr` and compression fails at run time. zstd-jni's JAR carries no rules, so a JVM app that shrinks zstd-jni adds them itself, from the AAR's `proguard.txt`. Generated codecs carry each message's protobuf type; hand-written `MessageCodec`s need `messageType` to be compressed.

## Python

```python
compression = trevrpc.Compression(
    [trevrpc.Dictionary(Path("metrics.dict").read_bytes(), ["example.v1.MetricSample"])],
    level=1,
)
channel = trevrpc.Channel("rpc.example.com:443", compression=compression)
```

The codec is the standard library's `compression.zstd` (Python 3.14), so compression needs no extra dependency; on a Python built without zstd support, the channel compresses nothing and offers nothing. Generated method descriptors carry each method's message types, which pick the dictionaries. `trevrpc.Compression` raises `ValueError` for an invalid dictionary, a dictionary ID used twice, and a message type in two dictionaries. A channel without the `compression` option still compresses without a dictionary and stream-compresses, at level 1.

## Swift

```swift
let dictionary = try Array(Data(contentsOf: URL(fileURLWithPath: "metrics.dict")))
let compression = try Compression(dictionaries: [CompressionDictionary(dictionary, messages: ["example.v1.MetricSample"])])
let channel = try Channel(address: "rpc.example.com:443", dialer: dialer, options: ChannelOptions(compression: compression))
```

The codec is libzstd, built from the reference sources through their own SwiftPM manifest (the `zstd` package, pinned exactly), so the client compresses the same way on iOS as on Linux. A call picks its dictionaries by the protobuf full names of its method's request and response types, which it reads from the generated messages (`protoMessageName`). SwiftProtobuf keeps no field options at run time, so the generator marks a method descriptor `requestRedacted` or `responseRedacted` when its request or response type contains a field marked `debug_redact`, and a hand-written descriptor sets those flags itself. `Compression(dictionaries:level:)` throws an `INVALID_ARGUMENT` `RPCError` for an invalid dictionary, a dictionary ID used twice, a message type in two dictionaries, and a level outside libzstd's range. A channel without the `compression` option still compresses without a dictionary and stream-compresses, at level 1; its budget is `ChannelOptions.streamCompressionMemory` (a negative value turns stream compression off), which [field compression](#field-compression) shares; `ChannelOptions.fieldCompression = false` turns field compression off.

## Erlang

```erlang
{ok, Dictionary} = file:read_file("metrics.dict"),
Compression = #{dictionaries => [#{data => Dictionary, messages => [<<"example.v1.MetricSample">>]}]},
{ok, Server} = trevrpc_server:start_link(#{..., compression => Compression}),
{ok, Channel} = trevrpc_channel:connect(#{..., compression => Compression}, 5000).
```

The codec is OTP's `zstd` module (Erlang/OTP 29). Routes and calls carry their methods' message types (`request_type`, `response_type`), which generated code sets and which pick the dictionaries; without them no dictionary applies, but a method that allows compression without a dictionary or of the stream still compresses that way. The Gleam binding takes no compression settings. See the [Erlang Guide](Erlang-Guide.md#compressed-messages).

## Compression Without a Dictionary

A message of a few hundred bytes or more compresses on its own, without a dictionary: a 315-byte JSON record shrinks to 177 bytes. Mark a method with `compression: COMPRESSION_MESSAGE`, and its messages of 256 bytes or more travel compressed when no dictionary applies to their type and compressing makes them smaller:

```proto
service Reports {
  rpc Get(GetReportRequest) returns (Report) {
    option (trevrpc.method) = {compression: COMPRESSION_MESSAGE};
  }
}
```

- **Negotiation:** a peer receives such messages only if it said it decodes them, so older peers keep receiving MESSAGE frames. Responses compress from a connection's first call; requests from the second, once the first call's answer has arrived ([negotiation](Protocol-and-Wire-Format.md#compression-without-a-dictionary)).
- **Precedence:** a dictionary configured for the message type wins, and on a `COMPRESSION_STREAM` method the stream context takes over from each direction's third message. `COMPRESSION_STREAM` includes `COMPRESSION_MESSAGE`, which covers each direction's first two messages and the single message of a unary direction, such as a client-streaming call's response.
- **Confidentiality:** as with any compression, mixing a secret with attacker-chosen data in one message can leak information through its compressed size. Do not set it on such methods. Fields marked `[debug_redact = true]` keep their message type out of it automatically.
- **Runtimes:** every runtime, with no configuration in Go, Rust, Erlang, Python, and Swift. JavaScript and Kotlin channels need compression settings, which load the codec, but no dictionaries. Kotlin compresses unary and server-streaming requests never, as with dictionaries.

## Stream Compression

Mark a streaming method with `compression: COMPRESSION_STREAM`, and each direction of its calls compresses with one zstd context that lasts as long as the call:

```proto
import "trevrpc/options.proto";

service Telemetry {
  rpc Subscribe(SubscribeRequest) returns (stream MetricSample) {
    option (trevrpc.method) = {compression: COMPRESSION_STREAM};
  }
}
```

Regenerate the code; the runtimes then negotiate it per call. Go, Rust, Erlang, Python, and Swift need nothing configured; JavaScript and Kotlin need compression settings, which load the codec, but no dictionaries. Later messages compress against earlier ones, so a stream of similar messages compresses about as well as with a trained dictionary after its first few messages, and when a dictionary is negotiated too, the stream starts from it and does better than either alone. Measured on the spike corpus, metric samples shrank from 230 to 47 bytes on a stream without any dictionary.

- **When it applies:** only to the streamed directions of a method, from each direction's third message. Unary calls, the first two messages, and directions marked droppable or unreliable (whose messages mostly travel on message streams or as datagrams) use per-message compression as before. Clients compress requests optimistically, without waiting for the server's answer; a server out of memory refuses the call before the handler runs, and the client replays it without stream compression, transparently.
- **Memory:** about 0.6 MiB to compress and 0.35 MiB to decompress one direction, for as long as the call lasts. Each server and client channel has a budget (256 MiB per server and 64 MiB per channel by default); calls beyond it fall back to per-message compression. See [Operations](Operations-Limits-and-Security.md#receive-memory). Go: `ServerOptions.StreamCompressionMemory` and `DialOptions.StreamCompressionMemory`; Rust: `ServerOptions::with_stream_compression_memory` and `ChannelConfig::with_stream_compression_memory`; Erlang: `stream_compression_memory` on the server and the channel; Python: the `stream_compression_memory` channel option (a negative value turns it off); Swift: `ChannelOptions.streamCompressionMemory` (likewise).
- **Confidentiality:** within a call, the compressed size of one message depends on earlier messages. Do not set `COMPRESSION_STREAM` on a method whose streams mix data an attacker can influence with secrets, such as a feed that interleaves other users' posts with the viewer's private data. Fields marked `[debug_redact = true]` keep their message type out of stream compression automatically.
- **Level:** the dictionaries' compression level when compression is configured, level 1 otherwise.
- **CPU:** every message is its own zstd block, so that it can be decoded as soon as it arrives, and each block builds its own entropy tables; on the earlier bench host (before the [current one](Benchmarks.md#the-bench-host)), with 1 KiB records messages between Rust peers, stream compression cut the wire bytes of a `bidi` round trip by 73% and its throughput by about a third. A negative level skips Huffman coding of literals, which saves most of the table building: level -1 carried about 20% more `client-stream` messages per second and 5-10% more `bidi` round trips than level 1, for 19-30% more bytes. Set it with the level of the compression settings.
- **Runtimes:** every runtime. A JavaScript channel needs `compression: createCompression()` (with or without dictionaries) for zstd, and its budget is the `streamCompressionMemory` connect option. A Kotlin channel needs `CronetTransportOptions(compression = Compression(emptyList()))` or one with dictionaries for zstd, and its budget is `CronetTransportOptions.streamCompressionMemory`. Both use [field compression](#field-compression) without them.

### Field Compression

Between peers that implement it, stream compression also encodes each message field by field against the call's earlier messages, before or instead of zstd: a timestamp travels as its difference from the last one, a price as a small decimal delta, a repeated name or nested label set as a one-byte reference to a value sent before. It needs nothing beyond `COMPRESSION_STREAM`; the runtimes negotiate it per call, and peers without it keep using zstd alone. See [Field Compression](Protocol-and-Wire-Format.md#field-compression) for the format.

- **Gains:** on streams of small structured messages it is two to three times smaller than raw where zstd barely helps (positions 52 to 23 bytes, quotes 51 to 17), at about a third of zstd's CPU per message, and it adds zstd behind itself where text still compresses (metric samples 31 to 15 bytes). Where zstd runs behind it, on text-heavy messages such as logs, chat or orders, it costs up to about a third more CPU than zstd alone for 9 to 17% fewer bytes. It starts from a call's first message once the call is answered, instead of the third.
- **Memory:** from the same budget as stream compression. A direction reserves about 250 KiB where it is decoded, the most its state can hold. Where it is encoded, it reserves what its state holds, usually a few KiB, in steps as it grows; a direction the budget cannot grow stops field compression, frees its state, and goes on with zstd.
- **Confidentiality:** a reference says a field repeats a value sent earlier in the call, so the same guards apply: fields marked `[debug_redact = true]` keep their message type out of it, and methods whose streams mix secrets with data an attacker can influence should not set `COMPRESSION_STREAM`.
- **Runtimes:** the Go, Rust and Erlang servers and clients and the JavaScript, Kotlin, Python and Swift clients, on by default. It needs no zstd, so JavaScript and Kotlin channels use it without compression settings, and so without loading the zstd WebAssembly module or zstd-jni; they add ZSTD_FIELD_MESSAGE when compression is configured. Turn it off, so that stream compression uses zstd alone, with:
  - Go: `DialOptions.DisableFieldCompression` and `ServerOptions.DisableFieldCompression`
  - Rust: `ChannelConfig::with_field_compression(false)` and `ServerOptions::with_field_compression(false)`
  - Erlang: `field_compression => false` in the server and channel options; the Gleam binding keeps it on
  - JavaScript: the `fieldCompression: false` connect option
  - Kotlin: `CronetTransportOptions(fieldCompression = false)`
  - Python: the `field_compression=False` channel option
  - Swift: `ChannelOptions.fieldCompression = false`

## Rolling Out a Dictionary

Negotiation keeps mixed deployments working: a message is compressed only with a dictionary both peers hold, with the same fingerprint. To introduce a dictionary without a moment where receivers lack it:

1. Deploy it everywhere without `Messages`. Peers hold and offer it, but nothing compresses with it yet.
2. Deploy again with `Messages` set; senders start using it as soon as each connection has confirmed it.
3. Remove an old dictionary only once no peer compresses with it.

## Behavior

- **Level:** each runtime's compression settings take one zstd level for everything the peer compresses: dictionaries, compression without a dictionary, stream compression and the zstd behind field compression. It is 1 by default, and a level of 0 means 1 in every runtime, not libzstd's own default of 3.
- **Per message:** a message is compressed only when that makes it smaller, so incompressible messages cost nothing but the attempt.
- **First call:** a client learns which dictionaries a connection shares from the server's first response, so the request messages of a connection's first call go uncompressed. Go, Rust, Erlang, Python, Swift and JavaScript clients start compressing a request stream as soon as that answer arrives.
- **Kotlin:** Cronet does not say which calls share a connection, so the Kotlin client asks on every call, which adds about 14 bytes per dictionary to each REQUEST and ANSWER. Responses are compressed from the first call; a streaming request is compressed once its own call's answer arrives, and unary and server-streaming request messages never are.
- **Datagrams:** messages of unreliable directions are compressed too, so more of them fit a datagram.
- **Limits:** the frame size and every message limit apply to the decompressed message, and a receiver checks the declared size before decompressing, so compression cannot be used to get more data past a limit.
- **Confidentiality:** each message is compressed on its own, so compression cannot reveal anything across messages. Within one message, mixing a secret with attacker-chosen data can leak information through the compressed size, as with any compression; keep such messages out of compressed types.
