# Kotlin Guide

The Kotlin runtime is a **client-only** library for Android. Calls are `POST /trevrpc` over HTTP/3 through [Cronet](https://developer.android.com/develop/connectivity/cronet), against a Go, Rust, or Erlang server with HTTP enabled (the Android interop runs against all three). Cronet uses HTTP/3 when it can and falls back to HTTP/2 over TCP when UDP is blocked; servers serve the same mapping on both. See [HTTP/3 and HTTP/2](HTTP3.md) for the transport mapping and server setup.

The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other; see [Releases](Current-Limitations.md#releases).

## Packages

Published to Maven Central under the group `zip.trev.trevrpc`.

| Package                                                                                                                    | Install                                                               | Purpose                                                                                                                                              |
| -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`zip.trev.trevrpc:core`](https://central.sonatype.com/artifact/zip.trev.trevrpc/core)                                     | `implementation("zip.trev.trevrpc:core:<version>")`                   | Client runtime: calls, framing, metadata, status, wire codec                                                                                         |
| [`zip.trev.trevrpc:transport-cronet`](https://central.sonatype.com/artifact/zip.trev.trevrpc/transport-cronet)             | `implementation("zip.trev.trevrpc:transport-cronet:<version>")`       | `CronetRpcChannel`, the Cronet HTTP/3 transport                                                                                                      |
| [`protoc-gen-trevrpc-kotlin`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protoc-gen-trevrpc-kotlin)            | `zip.trev.trevrpc:protoc-gen-trevrpc-kotlin:<version>:jdk21`          | `protoc` plugin: one client class per service                                                                                                        |
| [`zip.trev.trevrpc:protovalidate-javalite`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protovalidate-javalite) | `implementation("zip.trev.trevrpc:protovalidate-javalite:<version>")` | [Request validation](#request-validation) for protobuf-javalite messages, with protovalidate-javalite; a version of its own; needs kotlin-stdlib 2.5 |
| [`zip.trev.trevrpc:protovalidate`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protovalidate)                   | `implementation("zip.trev.trevrpc:protovalidate:<version>")`          | [Request validation](#request-validation) for protobuf-java messages, with protovalidate-java; a version of its own                                  |

The plugin is an executable JAR with its dependencies that runs with `java -jar` on JDK 21+; `protoc` needs a small wrapper script that calls it. The `trevrpc-kotlin` Nix package also provides the plugin: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-kotlin`. [`trevrpc generate --kotlin`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) needs neither: it downloads the JAR from Maven Central into its cache and runs it with `java -jar`. From a checkout, `./gradlew :protoc-gen-trevrpc-kotlin:installDist` builds it under `protoc-gen-trevrpc-kotlin/build/install/protoc-gen-trevrpc-kotlin/bin/`.

`core` compiles against the API that protobuf-javalite and protobuf-java share and depends on neither, since the two hold the same classes and clash on one classpath. The application adds the runtime its generated messages use: `com.google.protobuf:protobuf-javalite` on Android, or `com.google.protobuf:protobuf-java`, at the version TrevRPC is tested with in [`libs.versions.toml`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/gradle/libs.versions.toml) or newer.

The repository also has an `interop-android` app and instrumented test that run the [interop scenarios](Local-Development.md#interop-tests) on an emulator, over HTTP/3 and over HTTP/2 (`--transport http3|http2`). It is not published.

## Generate a Client

Generate Java messages with `protoc` and the client with the plugin:

```shell
protoc \
  --java_out=lite:build/generated \
  --plugin=protoc-gen-trevrpc-kotlin=path/to/protoc-gen-trevrpc-kotlin \
  --trevrpc-kotlin_out=build/generated \
  greeter.proto
```

The plugin writes `greeter.trevrpc.kt`, under its Kotlin package's directory like the Java messages, with a `GreeterClient(transport, defaultCallOptions)` class that uses the protobuf Java message classes, `suspend` functions, and `Flow`. See [Getting Started](Getting-Started.md#plugin-options) for options.

`lite:` (`opt: lite` on Buf's `java` plugin) generates the messages for protobuf-javalite, the runtime Android apps use: its code is smaller, it is built to be shrunk with R8 (see protobuf's [lite guide](https://github.com/protocolbuffers/protobuf/blob/main/java/lite.md) for its keep rule), and it does not refer to files that the schema imports only for their options, such as `trevrpc/options.proto` or `buf/validate/validate.proto`. Without `lite:`, protoc generates them for protobuf-java, and the same client works with them unchanged: each codec checks fields' wire types against a table the plugin computes from the schema, not against the message's descriptor, which lite messages lack.

### Editions

The plugin reads proto2, proto3 and editions files up to edition 2024, and declares that to `protoc`, `buf` and `trevrpc generate`, which refuse a later edition (the plugin refuses it too, if it is run without them). The client is the same for every syntax; what an edition changes is which Java classes the generated code names and the wire types its codecs accept, and the plugin follows protoc's Java generator in both, with `--java_out` and `--java_out=lite:` alike:

- **Before edition 2024**, the file's `java_multiple_files` option decides whether its top-level messages and enums are classes of the Java package or nest in the file's outer class. The outer class is named after the file, `Greeter` for `greeter.proto`, with `OuterClass` after the name when a message, enum or service of the file, nested at any depth, has it already (and an error asking for `java_outer_classname` if that name is taken too).
- **Edition 2024** removes `java_multiple_files`. Top-level messages and enums are classes of the Java package, unless the type sets `features.(pb.java).nest_in_file_class = YES`, which nests it in the outer class; that needs `import option "google/protobuf/java_features.proto";`, and a file can't set it for all its types. The outer class is named after the file with `Proto` after it (`GreeterProto` for `greeter.proto`), with no fallback: a type of the file that has the name is an error, which `java_outer_classname` solves, as it does before.
- **Delimited fields.** A message field whose `features.message_encoding` is `DELIMITED`, set on the field or on the file, is encoded as a group, as proto2's groups are, and the codec accepts the group's wire type for it and not the length-delimited one. Entries of map fields are length-prefixed whatever the feature says. The other features, such as field presence, packed or expanded repeated fields and open or closed enums, change nothing the codec checks: it accepts both encodings of a repeated scalar field.

### Method paths

Every call names its method by one path, `/package.Service/Method` (such as `/example.greeter.Greeter/SayHello`), which the generator emits as a path constant per method, here `GREETER_SAY_HELLO_PATH`. Calling `Client` directly takes that path:

```kotlin
val reply = client.unary(GREETER_SAY_HELLO_PATH, request, requestCodec, responseCodec)
```

## Client

The application owns the `CronetEngine` and callback executor; the channel never shuts them down. `transport-cronet` is a JVM 17 library that compiles against Cronet but does not ship it, so the application adds Cronet and chooses its provider: `org.chromium.net:cronet-bundled` embeds the native library, while `org.chromium.net:cronet` alone uses the platform `HttpEngine` (Android 14+) or a Google Play services provider. Cronet 500.x requires `minSdk` 24 (Android 7.0) and no longer merges its permissions into the app, so the application must declare `android.permission.INTERNET` and `android.permission.ACCESS_NETWORK_STATE`. `core` and `transport-cronet` are built for Kotlin 2.3 (language and API version, against kotlin-stdlib 2.3.0), so applications can use Kotlin 2.3 or newer. So is `protovalidate`, but `protovalidate-javalite` depends on protovalidate-javalite's runtime, which is built with Kotlin 2.5 and depends on kotlin-stdlib 2.5, so an application that adds it needs a Kotlin compiler that reads Kotlin 2.5 metadata.

```kotlin
val origin = "https://rpc.example.com"
val engine = CronetEngine.Builder(context).enableQuic(true).addTrevRpcQuicHint(origin).build()
val executor = Executors.newSingleThreadExecutor()
val channel = CronetRpcChannel.create(engine, origin, executor)
val client = GreeterClient(channel, CallOptions(timeout = 10.seconds))

fun req(name: String) = HelloRequest.newBuilder().setName(name).build()

// Unary
val reply = client.sayHello(req("TrevRPC"))

// Server streaming
client.lotsOfReplies(req("TrevRPC")).collect { println(it.message) }

// Client streaming
val summary = client.lotsOfGreetings(flowOf(req("Alice"), req("Bob")))

// Bidirectional streaming
client.bidiHello(flowOf(req("Alice"), req("Bob"))).collect { println(it.message) }

// Per-call options start from the client's defaults
val quick = client.sayHello(req("TrevRPC")) { copy(timeout = 2.seconds) }

// A successful close proves every call has settled; only then release the engine and executor.
channel.close()
engine.shutdown()
executor.shutdown()
```

`CronetRpcChannel.create(engine, origin, callbackExecutor, options, coroutineContext)` returns a `CronetChannel`, an `RpcChannel` that also reports the HTTP version of the latest response (see [HTTP/3 or HTTP/2](#cronet-notes)). The origin must be an `https://` origin with no path; the RPC URL is always `<origin>/trevrpc`. `CronetEngine.Builder.addTrevRpcQuicHint(origin, udpPort)` tells the engine that the server speaks HTTP/3; see [QUIC discovery](#cronet-notes). `CronetTransportOptions` sets `readBufferSize`, `responseChannelCapacity`, `maxFrameSize` (default 4 MiB), and `closeTimeout` (default 5 s). Each call allocates one direct buffer of `readBufferSize` (64 KiB by default) and reuses it for all its response reads. It asks Cronet for the next read while it decodes the last one. When the reader falls behind, up to `responseChannelCapacity` decoded frames (8 by default) wait for it, then up to four reads wait to be decoded, and then the call stops reading until the reader catches up, so the stream's flow control holds the server back. Over HTTP/2, Cronet holds a read until its length fills for as long as more data keeps arriving within a millisecond, so a stream of small, frequent messages would wait for 64 KiB; there, the first read asks for 16 KiB, a read that Cronet held asks next for about a millisecond's worth of data at the rate it arrived, but at least half as much as before and at least 256 bytes, since a pause before the data counts as a slow rate, and a read that found the data already waiting asks next for twice as much, up to `readBufferSize`.

A generated client has one function per RPC: unary calls `suspend` and return the response, server-streaming calls return a `Flow` of responses, client-streaming calls take a `Flow` of requests, and bidirectional calls take a `Flow` of requests and return a `Flow` of responses. A response `Flow` makes its call when collected and cancels it when collection ends early. The last parameter changes the client's default `CallOptions` for one call: `client.sayHello(request) { copy(timeout = 2.seconds) }`. To send and receive one message at a time, `Client` has `openServerStreaming`, `openClientStreaming`, and `openBidirectionalStreaming`, which return call objects with `send`, `closeSend`, `receive`, `headers()`, and `close`; those must be closed by the caller. `receive` returns null only after the server's OK status; a call that ends any other way throws, and every later `receive` and `headers()` throws the same error. Closing the call, or cancelling a `receive` or `headers()` that is reading the stream, ends a call that has no final status yet as `CANCELLED`; bound waits with the `timeout` or `streamIdleTimeout` options to keep the call's outcome.

Response headers (sent before the first message) and trailing metadata reach the `onResponseHeaders` and `onResponseMetadata` callbacks of `CallOptions`: the headers, empty when the server sent none, when the headers, the first message or the final status arrives, and the trailing metadata when the call succeeds, before its result is returned or its flow completes. A failed call carries its metadata on the `TrevRpcException`; a callback that throws fails the call.

```kotlin
var headers = Metadata.EMPTY
var trailers = Metadata.EMPTY
val reply =
    client.sayHello(req("TrevRPC")) {
        copy(onResponseHeaders = { headers = it }, onResponseMetadata = { trailers = it })
    }
println(headers["x-request-id"]?.decodeToString())   // response headers
println(trailers["x-cost"]?.decodeToString())        // trailing metadata
```

A failed call's `TrevRpcException.status` also carries the status's [details](Protocol-and-Wire-Format.md#status-message), still encoded as `StatusDetail` values: `status.findDetails("buf.validate.Violations", Violations.parser())` decodes those of one message type, named by its full protobuf name, such as the `buf.validate.Violations` of a request that broke its validation rules. `status.retryDelay` (also on the exception) is a `kotlin.time.Duration?`: how long the server told the client to wait before it retries, from the status's standard `google.rpc.RetryInfo` detail, such as that of a call a server's [rate limit](Operations-Limits-and-Security.md#rate-limiting) rejected with `RESOURCE_EXHAUSTED`, or `null` without one.

### Ending a call early

A server may end a call before it has read the whole request. Client-streaming and bidirectional calls therefore read their response while they upload, in a coroutine of the `Client`'s `responseContext` (`Dispatchers.Default` unless you pass another context to `Client(channel, context)`). As soon as the server's terminal `STATUS` arrives, a `send` that is waiting on flow control is cancelled and later sends fail, even if nobody is calling `receive` and the server did not stop the request side:

| What ended the call                           | `send` throws                                                                  |
| --------------------------------------------- | ------------------------------------------------------------------------------ |
| Non-OK `STATUS`                               | `TrevRpcException` with that status, the same error `receive` reports          |
| OK `STATUS` before the upload finished        | `TrevRpcException` with `Code.CANCELLED`; `receive` still returns the response |
| Response failure (lost connection, bad frame) | `TrevRpcException` carrying that failure, not a generic "closed" error         |
| Response limit exceeded                       | `Code.RESOURCE_EXHAUSTED`, which is also what `receive` reports                |
| `closeSend()` or `close()` was called         | `Code.CANCELLED` ("request stream is closed")                                  |

`closeSend` does nothing once the call has ended, and `receive` reports the outcome. To stop at the first sign that the server is done, use `sendAll(flow)`: it sends every request, half-closes, and returns normally when the server ends the call early. The generated functions, which take a `Flow` of requests, use it, so they return the response (or throw the status) rather than a `CANCELLED` error from the upload.

Finding the status can mean reading responses the caller has not asked for yet. While the request side is open, that read-ahead is bounded by the call's own response limits: `maxResponseMessages` and `maxResponseStreamBodySize` (4096 messages and 16 MiB when they are `null`, as they are by default), plus the frame that crosses a limit. A frame that crosses a limit you set ends the call with `RESOURCE_EXHAUSTED`, as it would for `receive`; with no limit set, reaching the bound pauses reading until you receive. After `closeSend` the read-ahead falls back to two frames and the transport's flow control paces the server. The reading coroutine stops at `STATUS` or when the call closes.

If the call's own deadline passes while the client waits for the end of the stream after `STATUS`, the server's status still decides the outcome. Cancelling the caller's coroutine at that point propagates the cancellation, and `terminalStatus` holds the server's status.

A call's outcome is recorded once and every later `receive()` and `headers()` replays it. Cancelling a `receive()` or `headers()` that is waiting for the stream, for example with `withTimeout`, cancels the call, because a read abandoned in flight cannot be resumed without risking a lost message. The cancelled coroutine sees its own `CancellationException`, and every later `receive()` and `headers()` throws a `TrevRpcException` with `CANCELLED`. `close()` from another coroutine fails a pending `receive()` with the same `CANCELLED` error, and a `headers()` that waits for a pending `receive()` returns as soon as the headers arrive.

### Call options

`CallOptions` is a data class passed to the client constructor as the defaults; each call can change them with its `options` lambda.

| Field                       | Default | Meaning                                                                                                                                              |
| --------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `timeout`                   | none    | Call deadline, also sent to the server                                                                                                               |
| `maxResponseBodySize`       | 4 MiB   | Maximum size of one response message                                                                                                                 |
| `maxResponseMessages`       | `null`  | Maximum messages on a response stream (`null` for none)                                                                                              |
| `maxResponseStreamBodySize` | `null`  | Maximum cumulative stream body (`null` for none)                                                                                                     |
| `streamIdleTimeout`         | `null`  | Maximum idle time between messages (`null` for none)                                                                                                 |
| `metadata`                  | empty   | Request `Metadata`, for example `Metadata.of("authorization" to "Bearer token".encodeToByteArray())`                                                 |
| `onResponseHeaders`         | `null`  | Called with the response headers                                                                                                                     |
| `onResponseMetadata`        | `null`  | Called with the trailing metadata of a successful call                                                                                               |
| `onProtocol`                | `null`  | Called with the `HttpProtocol` (`HTTP3` or `HTTP2`) the response arrived over, before `onResponseHeaders`                                            |
| `priority`                  | `null`  | The call's [priority](#call-priority), over its method's schema default                                                                              |
| `messageTiming`             | `false` | Records when each response message of a server-streaming or bidirectional call object arrives; see [Message arrival timing](#message-arrival-timing) |

Failed calls throw `TrevRpcException` carrying a `Status` with a `Code`. Calls are never retried or replayed.

#### Call priority

A call's [priority](Protocol-and-Wire-Format.md#priority), a `Priority(urgency, incremental)`, ranks it against the other calls on its connection, with the meaning of RFC 9218's urgency (0, most urgent, to 7; larger values count as 7) and incremental flag (`false` by default, as in RFC 9218). At one urgency, calls that are not incremental go one at a time ahead of the incremental ones, which share what is left in turns. A call without one ranks as urgency 3, incremental. Generated clients pass a method's `trevrpc.method` default with `CallOptions.withDefaultPriority`, under the client's defaults and the call's `options` lambda, which override it:

```kotlin
val reply = client.sayHello(request) { copy(priority = Priority(urgency = 0, incremental = true)) }
```

Cronet hides its streams, so the client cannot schedule its request stream by it. It sends the priority to the server in the REQUEST, which the server schedules the response stream by, and as RFC 9218's `priority` request header (`u=0, i`), which the server's HTTP/3 stack may apply before it reads the REQUEST ([Current Limitations](Current-Limitations.md#call-priority)). A negative urgency makes `Priority` throw `IllegalArgumentException`.

Unary and server-streaming calls send `REQUEST`, the one `MESSAGE`, and the end of the request stream in a single write.

### Message arrival timing

A call object from `Client.openServerStreaming` or `openBidirectionalStreaming` with `messageTiming = true` in its `CallOptions` records how its response messages arrive. `receiveTimed()` returns a `TimedMessage(message, timing)`, or null at the end like `receive()`. The `MessageTiming` has `firstByteAt` and `lastByteAt` (`System.nanoTime()` nanoseconds), `wireSize` and `laterBytes`, and is null on a call without the option. Flows, and the generated clients that return them, get no timing; unary and client-streaming calls ignore the option. See [Message Arrival Timing](Connection-Lifecycle.md#message-arrival-timing) for what the fields mean.

The times are when Cronet completed each read. Every call reads its response ahead, up to four undecoded reads and the channel's decoded-frame capacity (8 by default), so the times follow the network even when the caller is slower, until those fill up. A timed call makes the channel stamp every Cronet callback when it is queued, which stays on for the channel. Over HTTP/2 Cronet holds a read for about a millisecond while data keeps arriving, so the times are coarser.

### Connection metadata

Metadata that every call carries, such as a bearer token, can be set once on the channel as [connection metadata](Protocol-and-Wire-Format.md#connection-metadata) with `CronetTransportOptions(connectionMetadata = ...)`, and replaced with `channel.setConnectionMetadata(...)` (empty metadata removes it). The server merges it into each call's metadata before validation and authorization; a call's own `metadata` wins for a key both have. Calls opened after `setConnectionMetadata` use the new set, and calls in flight keep theirs.

```kotlin
val options = CronetTransportOptions(connectionMetadata = Metadata.bearer(token))
channel.setConnectionMetadata(Metadata.bearer(refreshed))
```

`Metadata.bearer(token)` builds the `authorization` metadata of a bearer token, matching what the servers' `BearerToken` and `bearer_token` parse; it works in `CallOptions(metadata = ...)` too. It throws `TrevRpcException` with `Code.INVALID_ARGUMENT` for a token that is not an RFC 6750 `b64token` (ASCII letters, digits and `-._~+/`, then any number of `=`), such as an empty one or one with whitespace, so that a client bug is not mistaken for an expired session, which a server reports as `UNAUTHENTICATED`.

Cronet hides which calls share a connection, and servers keep nothing over the HTTP mapping, so every call carries the whole set: it saves setting the metadata on each call, not wire bytes.

### Compressed messages

`CronetTransportOptions(compression = Compression(...))` makes the channel compress messages with zstd dictionaries trained on them; see [Compression](Compression.md). It calls zstd-jni, which the application adds as an `aar` (`com.github.luben:zstd-jni`, which needs `compileSdk` 37) at the version TrevRPC is tested with in [`libs.versions.toml`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/gradle/libs.versions.toml). `core`'s JAR carries an R8 and ProGuard rule for zstd-jni, so an app can shrink with R8 with or without it. An app that shrinks with zstd-jni needs 1.6.0-2 or later, whose AAR carries the rules that keep what zstd-jni's native code looks up by name; earlier versions carry none, so R8 strips or renames fields such as `nativePtr` and compression fails at run time. Generated codecs pick each message's dictionary by its protobuf type. Every call asks the server which dictionaries it holds, since Cronet hides connections, so unary and server-streaming request messages are never compressed.

The same settings enable [stream compression](Compression.md#stream-compression) on methods marked `COMPRESSION_STREAM`, even without dictionaries (`Compression(emptyList())`); generated clients pass a `CompressStream` value to the streaming `Client` methods. `CronetTransportOptions.streamCompressionMemory` bounds the memory those contexts hold (64 MiB by default; 0 turns it off). Requests are compressed [optimistically](Protocol-and-Wire-Format.md#optimistic-stream-compression): a call keeps up to 1 MiB of its requests, within that budget, until the server accepts it, and replays itself transparently if the server refuses it; after a refusal, calls to that origin wait for the server's answer until one gets it.

[Field compression](Compression.md#field-compression) needs no zstd-jni: on methods marked `COMPRESSION_STREAM`, a channel encodes streamed messages field by field even without `Compression` settings, and adds zstd behind it when they are set. It shares `streamCompressionMemory`, and `CronetTransportOptions(fieldCompression = false)` turns it off.

They also enable [compression without a dictionary](Compression.md#compression-without-a-dictionary) on methods marked `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM`, even without dictionaries (`Compression(emptyList())` is enough); generated clients pass a `CompressMessages` value, leaving out message types with a field marked `debug_redact` (hand-written calls pass `compressMessages =`). Responses compress from the first call; a streaming request compresses once its own call's answer arrives, and unary and server-streaming requests never do.

### Request validation

`CronetTransportOptions(validator = ...)` checks every request message of the channel's calls before it is sent. Two modules implement it with [protovalidate](https://github.com/bufbuild/protovalidate), one for each protobuf runtime, since protobuf-javalite and protobuf-java clash on one classpath. They have the same API, `ProtovalidateValidator` and `violations()` in `zip.trev.trevrpc.protovalidate`, and versions of their own, and `core` itself depends on neither, nor on CEL:

- `zip.trev.trevrpc:protovalidate-javalite`, for the protobuf-javalite messages Android apps generate, with [protovalidate-javalite](https://trev.zip/llc/protovalidate-javalite). Lite messages carry no descriptors, so their rules are compiled when the messages are generated, by `protoc-gen-protovalidate-javalite`, which writes a class for each `.proto` file, such as `UsersValidationRules` for `users.proto`.
- `zip.trev.trevrpc:protovalidate`, for protobuf-java messages, with [protovalidate-java](https://github.com/bufbuild/protovalidate-java), which reads the rules from the messages' descriptors.

On protobuf-javalite, generate the rules beside the messages and the client, with `protoc-gen-protovalidate-javalite` from the protovalidate-javalite release the module depends on ([`libs.versions.toml`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/gradle/libs.versions.toml)), since its runtime only reads rules compiled by its own release. With protobuf-gradle-plugin:

```kotlin
implementation("zip.trev.trevrpc:protovalidate-javalite:<version>")

protobuf {
    plugins {
        create("protovalidate") {
            artifact = "zip.trev.llc:protovalidate-javalite-protoc-plugin:<protovalidate-javalite version>:jdk17@jar"
        }
    }
    generateProtoTasks {
        all().configureEach {
            builtins.named("java") { option("lite") }
            plugins { create("protovalidate") }
        }
    }
}
```

```kotlin
import zip.trev.llc.protovalidatejavalite.Validator
import zip.trev.trevrpc.protovalidate.ProtovalidateValidator
import zip.trev.trevrpc.protovalidate.violations

val validator = ProtovalidateValidator(Validator.fromEncoded(listOf(UsersValidationRules.encoded())))
val channel = CronetRpcChannel.create(engine, origin, executor, CronetTransportOptions(validator = validator))
val users = UsersClient(channel)
try {
    users.create(CreateUserRequest.newBuilder().setName("").build())
} catch (error: TrevRpcException) {
    for (violation in error.violations()) showError(violation.field, violation.message)
}
```

On protobuf-java, `implementation("zip.trev.trevrpc:protovalidate:<version>")` and `ProtovalidateValidator()` need nothing generated beyond the messages. Either way, put `buf/validate/validate.proto` on the include path without generating it: both protovalidate runtimes ship its Java classes.

- A request that breaks its [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules is not sent. It fails with `INVALID_ARGUMENT` and a `buf.validate.Violations` detail, as a server with [Go](Go-Guide.md#request-validation) or [Rust](Rust-Guide.md#request-validation) request validation reports it, so one handler serves both. The message names the first violation and counts the rest, and the detail lists at most `MAX_DETAIL_VIOLATIONS` (100). A rule that can't be evaluated for a message, such as a division by a field that is 0, fails it with `INTERNAL`.
- The request of a unary or server-streaming call fails the call before anything is sent. A message passed to `send()` of a client-streaming or bidirectional call throws without being sent, and the call goes on. `sendAll()` throws it and leaves the request side open, without sending the rest, so the generated methods for those calls, which send the whole flow for you, fail with it.
- The channel asks the validator once for each request class. Types without rules, directly or in a message they hold, are not checked and cost nothing, and neither are codecs that don't send protobuf messages. A type whose rules can't be used fails every call sending it with `INTERNAL`: on protobuf-java, rules that don't compile, which protovalidate-java type-checks, so a rule that names a field the message lacks is caught; on protobuf-javalite, a type whose rules weren't compiled, because its file was left out of `protoc-gen-protovalidate-javalite` or of the `Validator`, so no request goes out unchecked by mistake (protobuf's well-known types have no rules and are never checked). `protoc-gen-protovalidate-javalite` fails on rules that don't compile, unless given `allow_compilation_errors`.
- protovalidate-javalite reads messages from their encoding, so a request with rules is encoded once more to be checked. Its runtime depends on kotlin-stdlib 2.5, unlike TrevRPC's other Kotlin modules, which need only 2.3, so the application's Kotlin compiler must read Kotlin 2.5 metadata. On Android, it supports API 24 and later, and below API 26 needs [core library desugaring](https://developer.android.com/studio/write/java8-support#library-desugaring) for `java.time`. Its JAR carries the R8 rules it needs.
- On protobuf-java, `ProtovalidateValidator` compiles a type's rules by checking its empty message. When they can't be evaluated for it, as for a division by a field that is 0 by default, it logs a warning, once per type, on the `zip.trev.trevrpc.protovalidate` `java.util.logging` logger, where it is expected.
- Validation runs in the coroutine that sends the request, before encoding.
- To stop at a message's first violation, build protovalidate-javalite's `Validator` with `failFast = true`, or pass `ProtovalidateValidator` a protovalidate-java `Validator` built with a `Config` that sets `setFailFast(true)`, which can also enforce predefined rules (`setExtensionRegistry`).
- Any `RequestValidator` can be the validator. Its `validateFunc(messageClass)` returns the function that checks messages of that class, or `null` to skip them; that function throws to reject one. A `TrevRpcException` fails the request as it is, and any other exception fails it with `INVALID_ARGUMENT`. A transport of your own exposes one through `RpcTransport.messageValidator`.
- To check one message as a channel would, for a test, call `MessageValidator(validator).validate(message)`, which throws the `TrevRpcException` the call would fail with; on protobuf-java, `zip.trev.trevrpc.protovalidate.validate(message)` does the same with the default validator.
- `error.violations()` and `status.violations()` list the violations of a status's `buf.validate.Violations` details, whichever side rejected the request.
- Checking on the client saves a round trip, but servers should still check requests: other clients can skip it. The Go, Rust, [JavaScript](JavaScript-Guide.md#request-validation) and [Python](Python-Guide.md#request-validation) clients can check requests too.

## Cronet Notes

- **QUIC discovery.** Cronet uses QUIC only for origins it knows support it, through a QUIC hint or the `Alt-Svc` header of an earlier response. Without a hint, the engine's first call to an origin goes over HTTP/2 on TCP, and so does every call started while that HTTP/2 session is open, before the `Alt-Svc` it carries has led to a QUIC connection. A long-lived stream opened early, such as a watch started right after login, can then stay on TCP for its whole life, stalling behind every lost packet. Add the hint when building the engine, as the example above and the Android interop do: `addTrevRpcQuicHint(origin)` validates the origin as `CronetRpcChannel.create` does and calls Cronet's `addQuicHint(host, port, udpPort)`. The UDP port defaults to the origin's port (443 when it names none), which suits Go and Erlang servers, whose TCP listener takes the UDP socket's port number by default; pass `udpPort` when clients reach the server's UDP socket on another port, such as a Rust server whose TCP listener has a different port, or one behind a proxy or NAT. The hint needs `enableQuic(true)`, and where UDP is blocked, Cronet still falls back to HTTP/2.
- **TCP fallback.** Servers also serve the HTTP mapping over HTTP/2 on their TCP listener (the same port number as UDP in Go), and their HTTP/2 responses carry `Alt-Svc: h3=":<udp port>"`. When UDP is blocked, Cronet's built-in fallback uses HTTP/2 with no client configuration; the wire format and API are unchanged. The Android interop runner tests this with `--transport http2`, which disables QUIC. See [TCP Fallback](TCP-Fallback.md).
- **HTTP/3 or HTTP/2.** Each call is its own Cronet stream, and Cronet can keep one on HTTP/3 while it opens the next on HTTP/2, so the protocol belongs to the call: `CallOptions.onProtocol` reports it for any call, and the `protocol` of a `ServerStreamingCall`, `ClientStreamingCall` or `BidirectionalStreamingCall` is set once its first response frame arrives. `CronetRpcChannel.create` returns a `CronetChannel`, whose `protocol` is that of the latest response, for logs or a debug overlay. `HttpProtocol.transportName` is `"http3"` or `"http2"`, the names the other runtimes use.
- **Connection stats.** Cronet has no per-connection round-trip time, congestion window or loss counts, only engine-wide network quality estimates. `CronetChannel.connectionStats()` returns the [shared](Connection-Lifecycle.md#connection-stats) `ConnectionStats` with only `transport`, the latest response's `protocol`, and every other field null, or null before the first response and once the channel is closed.
- **Trust.** Cronet uses the device trust store. Production servers need a publicly or device-trusted certificate; the interop harness installs its test certificate in the emulator's system store.
- **Lifecycle.** `channel.close()` stops admission, cancels active exchanges, waits for TrevRPC-initiated Cronet callbacks to settle, and drains the contained callback queue within `closeTimeout`. A timeout means quiescence was not proven. Only after a successful close should the application shut down the engine and executor.
- **Connections.** Cronet owns its connection pool, reconnection, and path migration; the channel is ready until closed. See [Connection Lifecycle](Connection-Lifecycle.md).

- **Droppable and unreliable methods.** Cronet has no datagrams and no unidirectional streams, so methods whose schema sets `request_delivery` or `response_delivery` to `DELIVERY_DROPPABLE` or `DELIVERY_UNRELIABLE` (see [Delivery](Protocol-and-Wire-Format.md#delivery)) keep every message in order on the call's stream: the client never sets `datagram_flow` or `message_streams` on a request, and it skips the STREAM_COUNT and DATAGRAM_COUNT frames a server may send before STATUS. The generator validates the options, treats a value it does not know as `DELIVERY_UNSPECIFIED`, and notes the marking in KDoc. Get [`trevrpc/options.proto`](Getting-Started.md#schema-options) from `buf.build/trevrpc/trevrpc` or TrevRPC's `proto/` directory. With protobuf-java, generate Java for it too (`include_imports: true` on Buf's `java` plugin); protobuf-javalite code does not refer to it.

## Development

See [Development](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/README.md#development) in `trevrpc-kotlin/README.md` and [Local Development](Local-Development.md).
