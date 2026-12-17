# trevrpc-kotlin

The Kotlin client for [TrevRPC](https://trev.zip/llc/TrevRPC), an RPC framework like gRPC built on QUIC instead of HTTP/2. It is client-only and targets Android: calls are `POST /trevrpc` over HTTP/3 through [Cronet](https://developer.android.com/develop/connectivity/cronet), and when UDP is blocked Cronet falls back to HTTP/2 over TCP on its own, so there is nothing to configure. Servers are written in Go, Rust, or Erlang.

> **Compatibility:** the TrevRPC runtimes and code generators share one version, and runtimes of the same version are
> compatible with each other: `trevrpc-rust` 1.14.1 works with `trevrpc-go` 1.14.1, `trevrpc-js` 1.14.1,
> `trevrpc-kotlin` 1.14.1, `trevrpc-erlang` 1.14.1, `trevrpc-py` 1.14.1, and `trevrpc-swift` 1.14.1. Compatibility
> across different versions isn't guaranteed yet; that's a milestone for 2.0. The QMux packages and the integrations
> have versions of their own.

## Packages

Published to Maven Central under the group `zip.trev.trevrpc`.

| Package                                                                                                                    | Install                                                               | Purpose                                                                                                       |
| -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| [`zip.trev.trevrpc:core`](https://central.sonatype.com/artifact/zip.trev.trevrpc/core)                                     | `implementation("zip.trev.trevrpc:core:<version>")`                   | Client runtime: calls, framing, metadata, status, wire codec                                                  |
| [`zip.trev.trevrpc:transport-cronet`](https://central.sonatype.com/artifact/zip.trev.trevrpc/transport-cronet)             | `implementation("zip.trev.trevrpc:transport-cronet:<version>")`       | `CronetRpcChannel`, the Cronet HTTP/3 transport                                                               |
| [`protoc-gen-trevrpc-kotlin`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protoc-gen-trevrpc-kotlin)            | `zip.trev.trevrpc:protoc-gen-trevrpc-kotlin:<version>:jdk21`          | `protoc` plugin: one client class per service                                                                 |
| [`zip.trev.trevrpc:protovalidate`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protovalidate)                   | `implementation("zip.trev.trevrpc:protovalidate:<version>")`          | [protovalidate](https://github.com/bufbuild/protovalidate) request validation, for protobuf-java messages     |
| [`zip.trev.trevrpc:protovalidate-javalite`](https://central.sonatype.com/artifact/zip.trev.trevrpc/protovalidate-javalite) | `implementation("zip.trev.trevrpc:protovalidate-javalite:<version>")` | [protovalidate](https://github.com/bufbuild/protovalidate) request validation, for protobuf-javalite messages |

The plugin is an executable JAR with its dependencies that runs with `java -jar` on JDK 21+; `protoc` needs a small wrapper script that calls it. The `trevrpc-kotlin` Nix package also provides the plugin: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-kotlin`. [`trevrpc generate --kotlin`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) needs neither: it downloads the JAR from Maven Central into its cache and runs it with `java -jar`. From a checkout, `./gradlew :protoc-gen-trevrpc-kotlin:installDist` builds it under `protoc-gen-trevrpc-kotlin/build/install/protoc-gen-trevrpc-kotlin/bin/`. With `--version`, the plugin prints the version of its JAR, as `protoc-gen-trevrpc-kotlin <version>`.

`core` compiles against the API that protobuf-javalite and protobuf-java share and depends on neither, since the two hold the same classes and clash on one classpath. The application adds the runtime its generated messages use: `com.google.protobuf:protobuf-javalite` on Android, or `com.google.protobuf:protobuf-java`, at the version TrevRPC is tested with in [`libs.versions.toml`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin/gradle/libs.versions.toml) or newer.

`protovalidate` and `protovalidate-javalite` have versions of their own. `protovalidate` needs protobuf-java, since protovalidate-java reads messages through their descriptors, which protobuf-javalite messages lack; Android apps, which usually generate protobuf-javalite messages, use `protovalidate-javalite`, with rules compiled when the messages are generated. The two have the same API, built for each runtime; see [`protovalidate`](protovalidate) and [`protovalidate-javalite`](protovalidate-javalite).

Compression calls zstd-jni, which `core` doesn't depend on either; an application that configures compression adds it. Field compression, which encodes the messages of methods that allow stream compression field by field against the call's earlier ones, is written in plain Kotlin and needs no zstd-jni: it is on by default, even without compression settings, and `CronetTransportOptions(fieldCompression = false)` turns it off. It shares `streamCompressionMemory`, and a budget of 0 turns both off. `core`'s JAR carries an R8 and ProGuard rule (`META-INF/proguard/trevrpc-core.pro`), which both apply on their own, so an application can shrink with R8 with or without zstd-jni. With it, an Android application that shrinks needs zstd-jni 1.6.0-2 or later, whose AAR carries the rules that keep what zstd-jni's native code looks up by name; earlier versions carry none, so R8 strips or renames fields such as `nativePtr` and compression fails at run time. zstd-jni's JAR carries no rules, so a JVM application that shrinks zstd-jni adds them itself, from the AAR's `proguard.txt`.

## Example

Generate Java messages for protobuf-javalite with `protoc` (drop `lite:` for protobuf-java) and the client with `protoc-gen-trevrpc-kotlin`:

```sh
protoc \
  --java_out=lite:build/generated \
  --plugin=protoc-gen-trevrpc-kotlin=path/to/protoc-gen-trevrpc-kotlin \
  --trevrpc-kotlin_out=build/generated \
  greeter.proto
```

The plugin reads proto2, proto3 and editions files up to edition 2024, and names the Java classes of each as protoc's Java generator does; see [Editions](https://trev.zip/llc/TrevRPC/wiki/Kotlin-Guide#editions).

Open a Cronet channel and call the generated client:

```kotlin
// The QUIC hint makes Cronet use HTTP/3 from the first call instead of HTTP/2 until it sees Alt-Svc.
val origin = "https://rpc.example.com"
val engine = CronetEngine.Builder(context).enableQuic(true).addTrevRpcQuicHint(origin).build()
val executor = Executors.newSingleThreadExecutor()
val channel = CronetRpcChannel.create(engine, origin, executor)
val client = GreeterClient(channel, CallOptions(timeout = 10.seconds))

val reply = client.sayHello(HelloRequest.newBuilder().setName("TrevRPC").build())

// A successful close proves every call has settled; only then release the engine and executor.
channel.close()
engine.shutdown()
executor.shutdown()
```

### HTTP/3 or HTTP/2

Cronet falls back to HTTP/2 without telling the application, so a call can report which HTTP version its response arrived over, as an `HttpProtocol` (`HTTP3` or `HTTP2`; `transportName` is `http3` or `http2`). Every call is its own Cronet stream and Cronet can keep older streams on HTTP/3 while it opens new ones on HTTP/2, so the protocol belongs to the call:

```kotlin
// Unary and flow calls: a callback in the call options, which runs once, before onResponseHeaders.
client.sayHello(request) { copy(onProtocol = { protocol -> log("over ${protocol.transportName}") }) }

// Call objects, which `Client.openServerStreaming` and its siblings return: null until the
// response begins, and for a call that fails before it does.
val call = rpcClient.openServerStreaming(path, request, requestCodec, responseCodec)
call.headers()
call.protocol

// The channel: the protocol of the most recent response, which a new call may not share.
channel.protocol
```

`CronetRpcChannel.create` returns a `CronetChannel`, an `RpcChannel` with the `protocol` property and `connectionStats()`, which carries only that protocol, since Cronet has no per-connection stats. All three are null when Cronet reports a protocol other than `quic/1+spdy/3` (what its bidirectional streams report for HTTP/3), `h3`, an `h3-*` draft, or `h2`.

### Message arrival timing

A client that adapts to how fast the network delivers can ask a server-streaming or bidirectional call when each response message arrived. Open the call with `CallOptions(messageTiming = true)` and read it with `receiveTimed()`, which returns the message with a `MessageTiming`, or null at the end of the stream like `receive()`:

```kotlin
val call = rpcClient.openServerStreaming(path, request, requestCodec, responseCodec, CallOptions(messageTiming = true))
val timed = call.receiveTimed() ?: return
val timing = timed.timing!! // null on a call opened without messageTiming
// Estimated bytes per second, when the message took more than one read: later bytes over the time from the first read to the last.
val rate = timing.laterBytes * 1e9 / (timing.lastByteAt - timing.firstByteAt)
```

The times are `System.nanoTime()` values: when Cronet completed the read that brought the first and the last byte of the message's frame (`wireSize` bytes, header included and compressed if the message was, of which `laterBytes` arrived after the first read). Unlike the other runtimes, this client reads ahead of the caller on every call, so the times are those of the arrival, until a caller that falls far behind fills the read-ahead (four undecoded reads and eight decoded frames) and squeezes them together. Over HTTP/2, Cronet holds a read for about a millisecond while data keeps arriving, so the times are that much coarser. Cronet has no datagrams or message streams, so every message is on the call's stream. Generated clients return flows of plain messages, which carry no timing; use the call objects.

## Documentation

The [Kotlin guide](https://trev.zip/llc/TrevRPC/wiki/Kotlin-Guide) covers generating a client, the Cronet channel, calls and streams, headers and metadata, ending a call early, call options, compression, and Cronet notes. The rest of the [wiki](https://trev.zip/llc/TrevRPC/wiki) covers the transports, the protocol, compression, and operations.

## Development

```shell
cd trevrpc-kotlin
./gradlew check                    # core, transport, and generator tests
./gradlew verifyStagedMavenRepository   # stage and verify the published artifacts
ktlint "**/src/**/*.kt" "**/*.gradle.kts"  # lint and format check
python3 -I -m unittest discover -s interop-android
```

### Interop tests

`interop-android` is an Android app and instrumented test that generates its client from the shared [`interop/proto/interop.proto`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/proto/interop.proto) and runs every scenario in [`interop/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/interop/README.md) from an emulator against a Go, Rust, or Erlang server on the host. It is not published. It needs KVM, so it is built only with `-PtrevrpcAndroidInterop=true` and exposed as `trevrpc-kotlin.interopAndroid` in the flake. The flake check builds only its APKs (`trevrpc-kotlin.interopAndroidApks`); the runner adds the emulator SDK and its system image:

```shell
nix shell .#trevrpc-kotlin.interopAndroid .#trevrpc-go-interop --command \
  trevrpc-interop-android \
  --server-command trevrpc-interop-go \
  --output out/interop --work-dir /var/tmp/interop
```

`--transport http3` (the default) runs the scenarios over HTTP/3. `--transport http2` runs them with Cronet's QUIC disabled, as on a network that blocks UDP, to exercise the HTTP/2 mapping on the server's TCP listener. The `android` workflow runs both for each server.

The scenarios run on the debug build. The app's two minified builds check `core`'s shrinker rules, and the Nix package builds both: `release` leaves out zstd-jni, as an application without compression does, so R8 fails on `core`'s references to it without the rules; `zstd` adds it, and `:interop-android:verifyZstdShrinking` checks in R8's output that zstd-jni's rules kept what its native code looks up, under its own name.

The runner generates a certificate for `10.0.2.2` (the emulator's alias for the host), trusts it in the emulator's system store, turns the emulator's Wi-Fi off and waits until mobile data is its default network and reaches the host, so no network change interrupts the scenarios, and runs the server command with `server --cert <pem> --key <pem> --host 0.0.0.0 --dictionary <file>`. It prints `ok <name>` or `fail <name>: <reason>` per scenario and exits 0 only if every scenario passed and the server exited 0 once its stdin closed.

Several runs can share a host. Each run starts its own adb server on a free port, which does not scan for emulators and so knows only the emulator that registers with it, and the emulator picks a free console port itself.

The scenarios' class is `EchoScenarioTest`, which the runner names. The test APK also holds `BenchTest`, the load benchmark's Android client: `trevrpc-kotlin.benchAndroid` wraps `interop-android/bench.py` as `trevrpc-bench-android`, the [bench client contract](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#client) on a phone or emulator that adb reaches, which `bench/run.py --remote` runs to check the access network profiles on real networks (see [Real networks](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#real-networks)). It installs the APKs unless the device has them, runs one cell over Cronet with `am instrument -e class zip.trev.trevrpc.interop.BenchTest`, and prints the result line `BenchTest` reports as its `trevrpc-bench` status. `trevrpc-kotlin.benchAndroidEmulator` is the same client with the emulator SDK, whose `emulator` subcommand boots an emulator inside the network namespace of `bench/run.py --android-emulator`, reusing the interop runner's `Emulator`, so the client runs over the emulated link (see [Android emulator](https://trev.zip/llc/TrevRPC/src/branch/main/bench/README.md#android-emulator)). The measuring, in `src/main/kotlin/zip/trev/trevrpc/interop/bench`, is plain Kotlin, which the host tests in `src/test` cover with virtual time; the Nix package runs them with `:interop-android:testDebugUnitTest`.

See [Local Development](https://trev.zip/llc/TrevRPC/wiki/Local-Development) for the repository-wide checks.
