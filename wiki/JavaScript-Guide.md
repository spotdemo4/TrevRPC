# JavaScript Guide

`@trevrpc/trevrpc-js` is the **browser client**: a WebTransport runtime with a QMux over WebSocket fallback, for the messages and service descriptors that [protobuf-es](https://github.com/bufbuild/protobuf-es) generates. It has no Node.js runtime; the library runs only in browsers.

The client speaks to Go, Rust, and Erlang servers over [WebTransport](WebTransport.md) and falls back to QMux over WebSocket ([TCP Fallback](TCP-Fallback.md)) when WebTransport is missing or UDP is blocked. It is supported on Chromium, Firefox, and Safari with the Go, Rust, and Erlang servers. Browsers with no `WebTransport` API use the WebSocket fallback instead of failing.

The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other; see [Releases](Current-Limitations.md#releases).

## Packages

| Package                                                                                          | Install                                                      | Purpose                                                                                                |
| ------------------------------------------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ |
| [`@trevrpc/trevrpc-js`](https://www.npmjs.com/package/@trevrpc/trevrpc-js)                       | `npm install @trevrpc/trevrpc-js @bufbuild/protobuf`         | Browser client runtime                                                                                 |
| [`@trevrpc/qmux`](https://www.npmjs.com/package/@trevrpc/qmux)                                   | `npm install @trevrpc/qmux`                                  | Standalone [QMux](TCP-Fallback.md) (draft-ietf-quic-qmux-02) over WebSocket, with the WebTransport API |
| [`@trevrpc/zstd`](https://www.npmjs.com/package/@trevrpc/zstd)                                   | `npm install @trevrpc/zstd`                                  | Standalone libzstd as WebAssembly: dictionaries, one-shot frames and streams flushed per message       |
| [`@trevrpc/protoc-gen-trevrpc-js`](https://www.npmjs.com/package/@trevrpc/protoc-gen-trevrpc-js) | `npm install --save-dev @trevrpc/protoc-gen-trevrpc-js`      | Optional `protoc` plugin: [message codecs](#message-codecs), faster than protobuf-es                   |
| [`@trevrpc/effect`](https://www.npmjs.com/package/@trevrpc/effect)                               | `npm install @trevrpc/effect effect`                         | [Effect](#effect) clients whose calls are effects and streams                                          |
| [`@trevrpc/protovalidate`](https://www.npmjs.com/package/@trevrpc/protovalidate)                 | `npm install @trevrpc/protovalidate @bufbuild/protovalidate` | Checks requests against [protovalidate](#request-validation) rules before sending                      |

The `@trevrpc/trevrpc-js/zstd` entry point provides `createCompression()` for [compressed messages](#compressed-messages); it loads libzstd as WebAssembly from `@trevrpc/zstd` (about 130 KB gzipped), so applications without compression never load it.

The `trevrpc-js` Nix package provides the plugin: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-js`. Complete examples live in [`trevrpc-js/interop-browser`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-js/interop-browser), the interop client.

## Generate Messages and Descriptors

protobuf-es's `protoc-gen-es` generates the messages and the service descriptor, and `createClient()` takes the descriptor, as Connect-ES does. TrevRPC's own plugin, [`protoc-gen-trevrpc-js`](#message-codecs), is optional and only makes messages faster to encode and decode.

```proto
syntax = "proto3";

package example.greeter;

service Greeter {
  rpc SayHello(HelloRequest) returns (HelloReply);
  rpc LotsOfReplies(HelloRequest) returns (stream HelloReply);
  rpc LotsOfGreetings(stream HelloRequest) returns (HelloReply);
  rpc BidiHello(stream HelloRequest) returns (stream HelloReply);
}

message HelloRequest { string name = 1; }
message HelloReply { string message = 1; }
```

```sh
npm install @trevrpc/trevrpc-js @bufbuild/protobuf
npm install --save-dev @bufbuild/protoc-gen-es
protoc \
  --plugin=protoc-gen-es=node_modules/.bin/protoc-gen-es \
  --es_out=src/gen --es_opt=target=ts \
  greeter.proto
```

This writes `greeter_pb.ts` with the message schemas (`HelloRequestSchema`, `HelloReplySchema`), their types, and the `Greeter` service descriptor; `buf generate` with the `buf.build/bufbuild/es` plugin works the same. `@bufbuild/protobuf` is a peer dependency of `@trevrpc/trevrpc-js`, so the generated code and the client share one copy, and the same files serve Connect-ES clients too.

### Message Codecs

`@trevrpc/protoc-gen-trevrpc-js` runs after `protoc-gen-es`, with the same options, and writes `greeter_trevrpc.ts` next to `greeter_pb.ts`: a codec for each message, such as `HelloRequestCodec`, and the codecs of each service's request and response types, such as `GreeterCodecs`.

```sh
npm install --save-dev @trevrpc/protoc-gen-trevrpc-js
protoc \
  --plugin=protoc-gen-es=node_modules/.bin/protoc-gen-es \
  --es_out=src/gen --es_opt=target=ts \
  --plugin=protoc-gen-trevrpc-js=node_modules/.bin/protoc-gen-trevrpc-js \
  --trevrpc-js_out=src/gen --trevrpc-js_opt=target=ts \
  greeter.proto
```

```ts
import { GreeterCodecs } from "./gen/greeter_trevrpc.js";

const greeter = createClient(Greeter, channel, { codecs: GreeterCodecs });
```

- A codec encodes and decodes the same protobuf-es messages as `toBinary` and `fromBinary`, to the same bytes and with the same property order and `$unknown`, in code written for its message type. On the bench host, codecs let Chromium carry up to 31% more small streamed messages and 2-10% more unary calls ([Benchmarks](Benchmarks.md#browsers)); they gain the least for messages that are mostly one long string. A codec fails where protobuf-es fails, with protobuf-es's error.
- Decoding differs on two kinds of malformed input: a known field sent with another wire type is kept in `$unknown`, as the Go and Rust runtimes keep it, where `fromBinary` reads it as its declared type anyway; and a nested message or group whose last field runs past its length makes the codec fail and fall back to `fromBinary`, which accepts it, so such input is decoded twice. It differs on one kind of valid input too: when a message has fields it doesn't know besides a number its closed enum doesn't know, `fromBinary` loses the number (a bug of protobuf-es), where the codec keeps both in `$unknown`, in the order they came.
- Methods whose types have no codec use protobuf-es. So do clients without `codecs`, and codecs of another copy of the schema: a codec applies only to the schema its `_trevrpc.ts` imports, so regenerate both files together.
- The generated code covers the messages of proto3, proto2 and editions files: explicit and implicit presence, `required` fields, closed enums, groups and other delimited messages, packed and expanded lists, defaults and fields that don't validate UTF-8, as protobuf-es handles them. Messages with a wrapper (`google.protobuf.StringValue` and the like) or `google.protobuf.Struct` field, which protobuf-es represents specially, and fields of message types not generated in the same run, such as the other well-known types, are encoded by protobuf-es.
- `HelloRequestCodec.encode(message)` and `HelloRequestCodec.decode(bytes)` run a codec directly, like `toBinary` and `fromBinary`.

## Messages

Messages are protobuf-es messages; its [manual](https://github.com/bufbuild/protobuf-es/blob/main/MANUAL.md) has the details:

- Requests take a message or the init object `create()` takes, in which every field may be left out. Calls return and streams yield messages, in which scalars, enums, repeated fields and maps always have a value, and message fields are `undefined` when unset.
- Oneofs are `{ case, value }` objects, and enums are TypeScript enums.
- 64-bit integers are `bigint`, or `string` with `[jstype = JS_STRING]`. `JSON.stringify` throws on a `bigint`; protobuf-es's `toJson()` and `toJsonString()` serialize a message.
- `google.protobuf.Struct` is a JSON object, the wrapper types are their values, and `@bufbuild/protobuf/wkt` has helpers for the others, such as `timestampFromDate`, `timestampDate` and `durationFromMs`.

```ts
import { createClient } from "@trevrpc/trevrpc-js";
import { timestampDate, timestampFromDate } from "@bufbuild/protobuf/wkt";

import { Metrics, TimeInterval } from "./gen/metrics_pb.js";

const metrics = createClient(Metrics, channel);
const sample = await metrics.get({
  interval: TimeInterval.HOUR,
  at: timestampFromDate(new Date()),
});
sample.count; // bigint, never undefined
const at = sample.at && timestampDate(sample.at);
```

## Client

```js
import { connect, createClient } from "@trevrpc/trevrpc-js";
import { Greeter } from "./gen/greeter_pb.js";

const channel = await connect("https://example.com:4433/trevrpc");
const client = createClient(Greeter, channel, { timeoutMs: 5_000 });

// Unary
const reply = await client.sayHello({ name: "TrevRPC" });

// Server streaming
const replies = await client.lotsOfReplies({ name: "TrevRPC" });
for await (const reply of replies) console.log(reply.message);

// Client streaming
const upload = await client.lotsOfGreetings();
await upload.send({ name: "Alice" });
await upload.send({ name: "Bob" });
const summary = await upload.closeAndRecv();

// Client streaming from an iterable or async iterable
const batch = await client.lotsOfGreetings();
await batch.sendAll([{ name: "Alice" }, { name: "Bob" }]);
const batchSummary = await batch.closeAndRecv();

// Bidirectional streaming
const chat = await client.bidiHello();
await chat.send({ name: "Alice" });
console.log(await chat.recv());
await chat.closeSend();
for await (const reply of chat) console.log(reply.message);

channel.close();
```

`createClient(service, transport, options)` returns one function per method, named by the method's `localName` (`SayHello` is `sayHello`); response headers and trailing metadata reach the `onResponseHeaders` and `onResponseMetadata` call options. Any object with `createBidirectionalStream()`, including a plain `WebTransport` session, can be the transport of a client.

`createClient()` reads each method's `trevrpc.method` option ([Schema Options](Getting-Started.md#schema-options)) from the descriptor, which protoc-gen-es keeps: the delivery of each direction and the compression modes below. An option the method's kind cannot use, such as `request_delivery: DELIVERY_UNRELIABLE` on a unary method or `COMPRESSION_STREAM` on one that streams nothing, makes it throw a `TrevRpcError` with `Code.InvalidArgument`.

### Call options

Every method takes `CallOptions` as its last argument; `createClient()` accepts the same options as defaults, and per-call `metadata` is merged over the defaults per key. `createClient()` also takes `interceptors` ([below](#interceptors)), `validator` ([below](#request-validation)) and `codecs` ([above](#message-codecs)).

| Option               | Meaning                                                                                                                                                                  |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `timeoutMs`          | Deadline for the whole call, from the request to the final status. Also sent to the server, and bounds the wait for the server to end the stream after its final status. |
| `signal`             | `AbortSignal` that cancels the call.                                                                                                                                     |
| `metadata`           | Request metadata (`{ key: "value" }` or a `Map`); keys are lowercase, `trevrpc-` is reserved.                                                                            |
| `maxFrameSize`       | Largest frame accepted or sent in bytes (default 4 MiB).                                                                                                                 |
| `onResponseHeaders`  | Called with the response headers.                                                                                                                                        |
| `onResponseMetadata` | Called with the trailing metadata of a successful call.                                                                                                                  |
| `priority`           | The call's [priority](#call-priority), `{ urgency, incremental }`, over its method's default.                                                                            |
| `messageTiming`      | `true` records when each response message of a server-streaming or bidirectional call arrives; see [Message arrival timing](#message-arrival-timing).                    |

The browser client enforces no response message-count, cumulative-body, or idle limits; use `timeoutMs`, `signal`, and `maxFrameSize`.

### Delivery

The `request_delivery` and `response_delivery` fields of a method's `trevrpc.method` option choose how the messages of each streamed direction travel (see [Delivery](Protocol-and-Wire-Format.md#delivery)): `DELIVERY_UNSPECIFIED`, the default, `DELIVERY_DROPPABLE` or `DELIVERY_UNRELIABLE`. A value this client does not know is reliable, and a direction the method does not stream must be reliable, or `createClient()` throws `Code.InvalidArgument`. Get [`trevrpc/options.proto`](Getting-Started.md#schema-options) from `buf.build/trevrpc/trevrpc` or pass TrevRPC's `proto/` directory to `protoc` with `-I`, and generate it too (list `trevrpc/options.proto` among `protoc`'s inputs, or set `include_imports: true` with Buf), since the generated code imports `./trevrpc/options_pb`; the client reads the options from the service descriptor.

```proto
rpc Track(stream Position) returns (stream Position) {
  option (trevrpc.method) = {request_delivery: DELIVERY_UNRELIABLE, response_delivery: DELIVERY_UNRELIABLE};
}
```

- `DELIVERY_UNRELIABLE` directions may send their messages as WebTransport [datagrams](Protocol-and-Wire-Format.md#datagram-messages), which can be lost or reordered. Datagrams are used only over WebTransport: over the WebSocket fallback the same calls are reliable. Messages larger than the session's `datagrams.maxDatagramSize` travel on a [message stream](#message-streams) once the server accepted them, and on the call's stream before that and with servers that do not. A direction that sent datagrams ends with a count of them, and the receiving call waits up to 10 ms for any still on their way before it ends (see [Datagram Count](Protocol-and-Wire-Format.md#datagram-count)).
- `DELIVERY_DROPPABLE` directions send each message on a [message stream](Protocol-and-Wire-Format.md#message-streams) of its own over WebTransport, which the sender can abandon once the message is stale (see [Message streams](#message-streams)), and so do the messages of a `DELIVERY_UNRELIABLE` direction that do not fit a datagram. Over the WebSocket fallback, and with servers that do not take message streams, they travel on the call's stream, reliable and in order.
- Directions that are not reliable are not stream-compressed, whatever `COMPRESSION_STREAM` says.

### Message streams

A call to a method with a droppable or unreliable direction on a WebTransport session gets a flow and asks the server for [message streams](Protocol-and-Wire-Format.md#message-streams) in its REQUEST: a unidirectional stream per message, reliable on its own, independent of the call's other messages, and abandonable by the sender. The messages of such a direction can arrive in another order, relative to each other and to the messages on the call's stream, so applications that need an order add sequence numbers. Over QMux over WebSocket nothing changes: the REQUEST asks for nothing and every message stays in order on the call's stream.

- **Sending.** A client-streaming or bidirectional call whose `request_delivery` is droppable, or unreliable and too large for a datagram, sends each request message on a stream of its own (`createUnidirectionalStream({ sendOrder })`, with the call's [priority](#call-priority)), written and ended in one go, once the server's ANSWER accepted message streams; until then, and with a server that does not, request messages go on the call's stream. A call has at most 16 message streams open at a time, and a `send()` that finds none, or no stream credit (a browser that refuses the stream for want of credit is asked again), waits, honouring the call's cancellation and deadline; it never falls back to the call's stream. A request stream that ended any message stream ends with a STREAM_COUNT right before the end, after any DATAGRAM_COUNT, and `closeSend()` waits for the streams still being written first.
- **Receiving.** The client reads the session's incoming unidirectional streams in one loop per session, reads each stream's prefix without waiting for the others, and hands a stream to its call by flow ID: at most 16 per call at a time are read, and a call whose queue (32 messages or 1 MiB) is full stops reading more, so the browser's flow control slows the server down and nothing is dropped. Messages are delivered after the response headers, merged with the call's other messages in arrival order, and count toward the call's frame size limit; a stream that is not valid (no message frame, two, another known frame, a message that does not decompress) fails the call with `Code.Internal`, and one the server reset is dropped. Streams of an unknown type, of flow 0, of an unknown or ended flow, or of a call that does not take them are stopped (code 1) and ignored, as are those still being read when the responses end. A response that ends with a STREAM_COUNT above the streams received keeps the call open, with no time limit, until that many arrived; closing the call, its deadline or the loss of the session ends the wait.

An application that has a newer message supersedes the older ones with:

```js
const call = await track.bidi();
call.supersedeRequests(); // also on client-streaming calls
await call.send(newest);
```

`supersedeRequests()` resets (code 1) every request message stream that has not been ended yet, that is, one the call is still writing or has to wait for stream credit for, so the server drops its message and the stream stays out of the STREAM_COUNT, and drops the messages that have no stream yet because the call already has 16 open. A stream that was ended is never reset, even before the server read it: its message arrives, however long it takes, and counts in the STREAM_COUNT, so the server never ends the requests before the newest message. It affects only the messages already handed to the runtime, never those sent after it, nor datagrams, which cannot be taken back, nor messages on the call's stream, and it does nothing on calls without request message streams. The runtime does not order a call's message streams further than the browser's `sendOrder` does, and browsers may ignore it ([Current Limitations](Current-Limitations.md#call-priority)).

A message can carry a `group` and a `layer`, which stay with the client and let a supersede abandon only some of the unfinished messages: a filter `{ beforeGroup: g }` selects the messages of the groups below `g`, and `{ fromLayer: l }` those of layer `l` and above, in every group. `supersedeRequests()` given several filters abandons what any of them selects, and given none, everything. Messages are group 0 and layer 0 unless `send()` is given others; a group is a non-negative safe integer and a layer an integer from 0 to 255. A `beforeGroup` filter, unlike `fromLayer`, lasts: the sender also drops every message of a group below `g` that it takes for a message stream afterwards, whether the runtime had already taken it from the application before the supersede or it is sent later, so a call that supersedes by group should tag every message (an untagged one is group 0). A later supersede before a lower group does not lower it.:

```js
await call.send(frame, { group: gop, layer: 1 });
call.supersedeRequests({ beforeGroup: gop }); // what is left of the older groups
call.supersedeRequests({ fromLayer: 1 }); // all but the base layer
```

The options also take an `urgency` from 0 to 7 (larger values count as 7), a priority of the message's own: its message stream takes that urgency's `sendOrder`, with the call's incremental flag (incremental for a call without a priority), instead of the call's, so a keyframe can go ahead of the delta frames the call queued before it, where the browser honours `sendOrder`. A message without one follows the call's priority, and one with it keeps it when `setPriority` changes the call's.

Custom transports need `createUnidirectionalStream()` and `incomingUnidirectionalStreams` on the session that opens a call's stream, as a `WebTransport` session has them; without them a call has no message streams. Browsers manage the stream credit and receive windows of unidirectional streams themselves.

### Message arrival timing

A server-streaming or bidirectional call made with the `messageTiming: true` call option (or a client default of it) records how its response messages arrive. `recvTimed()` resolves with `{ message, timing }`, or `undefined` after the final OK status like `recv()`. `timing` is a `MessageTiming` with `firstByteAt` and `lastByteAt` (milliseconds from `performance.now()`), `wireSize` and `laterBytes`, and is `undefined` on a call without the option. Unary and client-streaming calls ignore the option, and `recvAvailable()`, `batches()` and iteration return messages only. See [Message Arrival Timing](Connection-Lifecycle.md#message-arrival-timing) for what the fields mean.

```js
const replies = await client.lotsOfReplies({ name: "TrevRPC" }, { messageTiming: true });
for (let next; (next = await replies.recvTimed());) {
  const { timing } = next;
  if (timing?.laterBytes && timing.lastByteAt > timing.firstByteAt) {
    reportRate((timing.laterBytes * 1000) / (timing.lastByteAt - timing.firstByteAt)); // bytes per second
  }
}
```

WebTransport hands a stream's bytes over when the client reads them, so messages on the call's stream are stamped when the read resolves; over the WebSocket fallback, when the call takes them from the QMux session, which queues them as they arrive. Datagrams and message streams are stamped as they arrive.

### Call priority

A call's [priority](Protocol-and-Wire-Format.md#priority) ranks it against the other calls on its connection, with the meaning of RFC 9218's urgency (0, most urgent, to 7; larger values count as 7) and incremental flag. At one urgency, calls that are not incremental go one at a time ahead of the incremental ones, which share what is left in turns. A call without one ranks as urgency 3, incremental. `createClient()` reads a method's default from the `priority` field of its `trevrpc.method` option, and the `priority` call option, `{ urgency, incremental }` with urgency 3 and incremental `false` when left out, overrides it; as a `createClient()` default it applies to every method:

```js
const upload = await client.upload({ priority: { urgency: 6 } });
```

The REQUEST carries the priority to the server, which schedules the response stream by it, and the call's stream opens with the matching WebTransport `sendOrder`: each urgency is a band of 2^24 send orders, with urgency 3, incremental, at 0, the default, and each non-incremental call takes a send order above its band's bottom that decreases with every non-incremental call the channel starts. QMux over WebSocket (`@trevrpc/qmux`) schedules its streams by `sendOrder` as WebTransport does. Whether a browser honours `sendOrder` is up to the browser ([Current Limitations](Current-Limitations.md#call-priority)). An invalid priority fails the call with `Code.InvalidArgument` before it opens a stream, and a schema urgency above 7 makes `createClient()` throw it.

A streaming call changes its priority while it runs with `setPriority({ urgency, incremental })` on its call handle, which takes a priority as the option does: the call's stream takes the new `sendOrder` at once, and so do the request message streams it opens afterwards, and the client sends the server a [priority update](Protocol-and-Wire-Format.md#priority-updates) on the request stream, over WebTransport and QMux over WebSocket alike, which the server applies to the response as it reads it. The latest change of the response's priority wins, the client's or the handler's. `setPriority` never waits: changes made while the request stream is busy go out as one, the latest, once it is free, and always ahead of the requests sent after them. A client-streaming or bidirectional call takes changes until `closeSend()` (or `closeAndRecv()`). A server-streaming call takes them only if it was started with the `priorityUpdates: true` call option: it then holds its request side open for them and finishes it when the response ends, which costs an open stream, and on the server a reader for the rest of the request stream while the call runs. Servers of TrevRPC 1.14 and earlier wait for that end before they run the call, so leave the option off against them. Without it, and once a call ended, `setPriority` does nothing. Unary calls have no `setPriority`.

```js
const feed = await client.liveFeed(request, { priorityUpdates: true });
// The tab went to the background: its feed can wait.
feed.setPriority({ urgency: 6 });
```

### Compressed messages

`connect(url, { compression })` makes the channel compress messages with zstd dictionaries trained on them; see [Compression](Compression.md). Create the settings with `createCompression()` from `@trevrpc/trevrpc-js/zstd`, a separate entry point that loads libzstd as WebAssembly from `@trevrpc/zstd` (about 130 KB gzipped), so applications without compression never load it. Clients pick each message's dictionary by its protobuf type. The option also takes the promise `createCompression()` returns, which `createChannel()` waits for alongside its first session, so a channel created at module scope needs no top-level await. The channel becomes ready once both are done, so calls started meanwhile wait and are compressed, and `channel.compression` is `undefined` until the promise settles. If it rejects, the channel goes on uncompressed, as against a server that lacks the dictionaries, and reports the error as `compressionError` in its next state change to `"ready"`, or to `"closed"` if it closes first (to `reportError()` without `onStateChange`, and once the channel is closed). The channel asks each new session's server which dictionaries it holds, so a message whose dictionary the server lacks travels uncompressed, and request messages are compressed once the answer arrives. A transport other than a `Channel` compresses when it has a `compression` property with these settings.

The same settings enable [stream compression](Compression.md#stream-compression) on methods marked `COMPRESSION_STREAM`, even without dictionaries (`createCompression()`), in the directions that stream; message types with a field marked `debug_redact` are left out. The `streamCompressionMemory` connect option bounds the memory those contexts hold, and the requests an [optimistic](Protocol-and-Wire-Format.md#optimistic-stream-compression) call keeps until the server accepts it (64 MiB by default; 0 turns it off). Requests are compressed optimistically, without waiting for the server's answer; a call the server refuses is replayed transparently, so callers see neither.

They also enable [compression without a dictionary](Compression.md#compression-without-a-dictionary) on methods marked `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM`, except for message types with a field marked `debug_redact`. A session's calls carry a 2-byte query entry until the server answers.

[Field compression](Compression.md#field-compression) needs none of these settings: on methods marked `COMPRESSION_STREAM`, a channel encodes streamed messages field by field without loading the zstd module, and adds zstd behind it when compression is configured. It shares the `streamCompressionMemory` budget, and the `fieldCompression: false` connect option turns it off.

### Errors, cancellation, and streams

- Failed calls throw `TrevRpcError` with a `code` (compare with `Code.NotFound`, ...), `statusMessage`, `metadata`, and `details`, the status's [details](Protocol-and-Wire-Format.md#status-message) still encoded as `{ type, value }`. `error.findDetails(ViolationsSchema)` decodes those of one message type, such as the `buf.validate.Violations` of a request that broke its validation rules. `error.retryDelayMs` is how long the server told the client to wait before it retries, in milliseconds, from the status's standard `google.rpc.RetryInfo` detail, such as that of a call a server's [rate limit](Operations-Limits-and-Security.md#rate-limiting) rejected with `Code.ResourceExhausted`, or `undefined` without one, so a UI can say "try again in 40 s". A deadline surfaces as `Code.DeadlineExceeded`, a cancelled call as `Code.Cancelled` (with the abort reason as `cause`), and a lost connection as `Code.Unavailable`. Chromium refuses a new WebTransport stream at once while the server's stream credit is used up, where the WebTransport specification has it wait; a call opens its stream again, waiting from 1 ms up to 64 ms between attempts, for up to 2 seconds before it fails with `Code.Unavailable`. Nothing reaches the server until the stream opens, so this never runs a handler twice.
- Streaming responses end with the server's final status: iteration finishes after `OK` and throws the `TrevRpcError` otherwise. `stream.status` settles with the same outcome and carries trailing metadata. Leaving a `for await` loop early, or calling `close()`, cancels the call. Calling `close()` after the call finished keeps its outcome and only releases a response stream the server has not ended yet.
- The server's response decides the outcome of a call, and a call reports it as soon as the final status arrives. If the server ends a call before the upload is done (client-streaming and bidirectional calls), the upload is cancelled and `send()` rejects at once, without waiting for the server to stop reading and whether or not the caller receives:
  - with the server's `TrevRpcError` if its status is not `OK`, and the same error is the call's outcome (`closeAndRecv()`, `recv()`, `status`);
  - with `Code.Cancelled` ("the server completed the call before the request stream ended") if its status is `OK`, for instance a server that answers after the first messages. The call itself succeeded: `closeAndRecv()` returns the response, and `recv()` and `status` end with `OK`;
  - with the failure of the response stream, for instance `Code.Unavailable` for a lost connection, if the server stopped reading the request and the response then failed. A bare "stream closed" error from the transport is used only when the response gives no other explanation.

  `send()` calls that are blocked on backpressure fail the same way, and so do all sends of a call that is cancelled or whose deadline expires. A deadline or abort that fires after the final status arrived does not change the outcome, even if the server has not finished the response stream yet. `closeSend()` then resolves, and the response side reports the outcome. Its final status wins over errors from sending the rest of the request.

  `sendAll(requests)` sends every message of an iterable or async iterable and then closes the request stream. When the server ends the call first it stops and resolves, so `closeAndRecv()`, `recv()`, or `status` report the server's outcome instead of an upload error. Requests that throw cancel the call.

- The `onResponseHeaders(headers)` and `onResponseMetadata(metadata)` call options receive the response headers, as soon as the headers, the first message or the final status arrives (`{}` when the server sent none), and the trailing metadata of a successful call, before its result is returned or its stream ends. A failed call carries its metadata on the `TrevRpcError`; a callback that throws fails the call.

  ```js
  let trailers;
  const reply = await client.sayHello(request, { onResponseMetadata: (m) => (trailers = m) });
  ```

- Server-streaming and bidirectional calls have a `headers` promise that resolves once the headers, the first message or the final status arrives (to `{}` when the server sent none) and rejects with the call error if the call fails first.
- To find the final status while the caller only sends, a client-streaming or bidirectional call reads the response ahead of `recv()` while its request side is open: at most 32 frames or 1 MiB (plus one frame of at most `maxFrameSize`) are held; beyond that reading pauses and flow control applies until `recv()` takes messages. Responses read ahead are delivered in order, including before an error that ended the stream.
- Frames follow the [wire format](Protocol-and-Wire-Format.md#frame-encoding). The client skips frame types it does not know, and `maxFrameSize` limits every frame, unknown ones included ([Frame Size](Protocol-and-Wire-Format.md#frame-size)).
- `recvAvailable()` and `batches()` receive in batches: every response message that is available without waiting comes as one array, which is the queued read-ahead plus the messages whose frames the transport has delivered in full, up to 1 MiB (plus one frame). An array is never empty, and a final error status comes after the array of the messages before it. `stream.batches()` is an async iterator of these arrays; use it where each message would cost a promise turn or a UI update of its own, see [Rendering long streams](#rendering-long-streams). It reads the same stream as `recv()` and `for await`, in the same order, and leaving its loop early cancels the call too.

### Rendering long streams

Once response messages are buffered, `for await` hands them over without returning to the event loop: each `next()` resolves as a microtask, as with any async iterator over a `fetch` body. When the network delivers faster than the page consumes, which is always the case on localhost, a loop over a long stream runs to its end before the browser renders anything, timers fire, or input is handled. The client does not yield on its own, because a timer-based yield would slow streams in hidden tabs and add latency for consumers that do not render.

A page that renders a stream should batch messages per animation frame and, after a time budget, yield with a timer so that frame can render:

```js
let batch = [];
let frame;
const flush = () => {
  frame = undefined;
  store.append(batch);
  batch = [];
};

let sliceStart = performance.now();
try {
  for await (const row of stream) {
    batch.push(row);
    frame ??= requestAnimationFrame(flush);
    if (performance.now() - sliceStart > 8) {
      if (document.hidden) {
        cancelAnimationFrame(frame);
        flush();
      } else {
        await new Promise((resolve) => setTimeout(resolve));
      }
      sliceStart = performance.now();
    }
  }
} finally {
  if (frame !== undefined) {
    cancelAnimationFrame(frame);
    flush();
  }
}
```

- `scheduler.yield()` does not help: Chromium resumes its continuation before rendering, so every message still lands in one frame.
- Hidden tabs run no animation frames and throttle timers to about one per second, so while `document.hidden` the loop applies the batch itself after each time budget instead of yielding. It holds at most one budget's worth of messages, and a stream in a background tab keeps its speed.
- If the stream fails or the loop is left early, which cancels the call, the `finally` still applies the messages received before.

`stream.batches()` does the first part of this for you: its arrays hold the messages that arrived in the same network reads, so one array is one natural unit of work, and a loop over it costs one promise turn per array rather than per message. Several thousand small messages from a single read come out as one array that the page can append at once. The loop still returns to the event loop only when it waits for the network, so a page that renders a long stream still applies each array on an animation frame and yields after its time budget as above.

```js
for await (const rows of stream.batches()) {
  store.append(rows);
}
```

### Authorization metadata

```js
const reply = await client.sayHello(request, {
  metadata: { authorization: "Bearer expected-token" },
});
```

`bearerMetadata(token)` builds that metadata for a bearer token, matching what the servers' `BearerToken` and `bearer_token` parse. It throws a `TrevRpcError` with `Code.InvalidArgument` for a token that is not an RFC 6750 `b64token` (ASCII letters, digits and `-._~+/`, then any number of `=`), such as an empty one or one with whitespace, so that a client bug, or a token read back from edited `localStorage`, is not mistaken for an expired session, which a server reports as `Unauthenticated`. It works for a call's `metadata`, an interceptor's `call.metadata` (`Object.assign(call.metadata, bearerMetadata(token))`) and connection metadata:

```js
import { bearerMetadata } from "@trevrpc/trevrpc-js";

const reply = await client.sayHello(request, { metadata: bearerMetadata(token) });
```

Metadata that every call carries can instead be set once on the channel as [connection metadata](Protocol-and-Wire-Format.md#connection-metadata). Each session sends it in full in its first calls, until the server confirms that it stored it, and refers to it by ID after that. The server merges it into each call's metadata before validation and authorization; a call's own `metadata` wins for a key both have.

```js
const channel = await connect(url, { connectionMetadata: bearerMetadata(token) });
channel.setConnectionMetadata(bearerMetadata(refreshed)); // calls started from now on
channel.setConnectionMetadata(); // removes it
```

A call carries the set that is current when it starts, once its interceptors have run, until it ends, like its own `metadata`: a change applies to calls that start after it, and a call still waiting for the channel to connect keeps the set it started with. Keys follow the rules of call metadata, and invalid metadata makes `connect` or `setConnectionMetadata` throw. A changed set, and every new session after a reconnect, start by sending it in full again.

### Interceptors

Interceptors run around every call of a client, for what each call needs, such as reacting to an expired session. Set them on the channel, for every client created on it, or on a client, after the channel's:

```js
const channel = createChannel(url, {
  interceptors: [
    async (call) => {
      // call.method, .service, .name, .kind, .descriptor, .timeoutMs and .signal describe the call.
      Object.assign(call.metadata, bearerMetadata(await session.token()));
      const started = session.id;
      return ({ code }) => {
        if (code === Code.Unauthenticated && session.id === started) {
          session.clear();
          location.assign("/sign-in");
        }
      };
    },
  ],
});
const client = createClient(Greeter, channel, { interceptors: [logCalls] });
```

- An interceptor runs before the call starts, in order with the others, and may wait. It may add, replace and delete entries of `call.metadata`, which is validated after the last interceptor. The call's deadline starts after the interceptors; an interceptor that waits can watch `call.signal`.
- It may return a finish function, which is called once with `{ code, error }` when the call ends: when a unary call settles, and when a streaming call receives its final status or fails, including when it is cancelled, so nothing has to wrap a stream's iterator. `code` is `Code.Ok` on success. Finish functions run innermost first; one that throws is reported and does not affect the call. A streaming call that is neither read to its end nor closed does not end.
- An interceptor that throws fails the call with what it threw before it starts; the finish functions of earlier interceptors still run.
- A client-streaming call has a `status` promise too, like the other streaming calls.
- `call.descriptor` is the method's protobuf-es `DescMethod`, so an interceptor reads per-method policy from the options the application defines on its methods with `getOption` from `@bufbuild/protobuf`, instead of keeping a list of full method names that the server must agree with. Interceptors of channels and of clients get it. A "public method" option, the same one the [Go](Go-Guide.md#server) and [Rust](Rust-Guide.md#request-context-authorization-metrics) servers' authorizers read, tells the interceptor above not to sign the user out when a sign-in form gets a wrong password:

```proto
extend google.protobuf.MethodOptions { bool public = 50001; }

service AuthService {
  rpc Login(LoginRequest) returns (LoginResponse) { option (auth.v1.public) = true; }
}
```

```js
import { getOption } from "@bufbuild/protobuf";
import { public$ } from "./gen/auth/v1/auth_pb.js"; // protoc-gen-es escapes the reserved word

const channel = createChannel(url, {
  interceptors: [
    (call) =>
      ({ code }) => {
        if (code === Code.Unauthenticated && !getOption(call.descriptor, public$)) {
          session.clear();
        }
      },
  ],
});
```

### Request validation

The `validator` option of `createClient()` checks every request message before it is sent. The separate package `@trevrpc/protovalidate` implements it with [protovalidate](https://github.com/bufbuild/protovalidate-es), so TrevRPC itself does not depend on protovalidate or CEL:

```sh
npm install @trevrpc/protovalidate @bufbuild/protovalidate
```

```ts
import { createRequestValidator } from "@trevrpc/protovalidate";
import { ViolationsSchema } from "@bufbuild/protovalidate/gen/buf/validate/validate_pb.js";

const users = createClient(Users, channel, { validator: createRequestValidator() });

try {
  await users.create({ name: "" });
} catch (error) {
  for (const { violations } of error.findDetails(ViolationsSchema)) {
    for (const violation of violations) showError(violation.field, violation.message);
  }
}
```

- A request that breaks its [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules is not sent. It fails with `Code.InvalidArgument` and a `buf.validate.Violations` detail, as a server with [Go](Go-Guide.md#request-validation) or [Rust](Rust-Guide.md#request-validation) request validation reports it, so one handler serves both; the message names the first violation and counts the rest. A rule that cannot be evaluated for a message fails it with `Code.Internal`.
- The request of a unary or server-streaming call fails the call after its interceptors ran, and their finish functions see it. A message passed to `send()` of a client-streaming or bidirectional call rejects that send without sending it, and the call goes on; `sendAll()` rejects with it and leaves the call open. With `@trevrpc/effect`, a rejected request fails the call and cancels it, as a failing request stream does.
- `createClient()` asks the validator once for each method. Methods whose request type has no rules, directly or in a message it holds, are not checked and cost nothing. `@trevrpc/protovalidate` compiles the rules of the others then, and `createClient()` throws a `TrevRpcError` with `Code.Internal` when one cannot compile. A rule that only fails to evaluate for some values, such as a division by a field that is 0 by default, fails only the requests it cannot evaluate, with `Code.Internal`. protovalidate-es reports a rule that names a field the message lacks that way too, so such a rule fails every request of its type. To make it visible when the client is created, `@trevrpc/protovalidate` logs a `console.warn` once for each request type whose rules cannot be evaluated for an empty message; for a rule that only fails on default values, the warning is expected.
- `createRequestValidator(validator?)` takes a protovalidate validator, by default one from `createValidator()`: pass `createValidator({ registry })` for predefined rules, or `createValidator({ failFast: true })` to stop at the first violation.
- Any object with a `validateFunc(schema)` method can be the validator. It returns the function that checks messages of that request type, or nothing to skip them; that function sees only messages that encode, and throws to reject one. A `TrevRpcError` fails the request as it is, and any other error fails it with `Code.InvalidArgument` and the error as `cause`.
- To check one message as the server would, for a test of a form or a handler, call the function `validateFunc` returns for its schema: `createRequestValidator().validateFunc(CreateRequestSchema)?.(message)` throws the `TrevRpcError` the call would fail with, and `validateFunc` returns `undefined` for a type without rules.
- Checking on the client saves a round trip, but servers should still check requests: other clients can skip it. The [Go](Go-Guide.md#request-validation), [Rust](Rust-Guide.md#request-validation), [Python](Python-Guide.md#request-validation) and [Kotlin](Kotlin-Guide.md#request-validation) clients can check requests too.

### Effect

The separate package `@trevrpc/effect` makes clients for [Effect](https://effect.website), so TrevRPC itself does not depend on it:

```sh
npm install @trevrpc/effect effect
```

```ts
import { createEffectClient } from "@trevrpc/effect";

const greeter = createEffectClient(Greeter, channel);

const reply = greeter.sayHello({ name: "Ada" }); // Effect<HelloReply, TrevRpcError>
const updates = greeter.watch({ name: "Ada" }); // Stream<Update, TrevRpcError>
const upload = greeter.upload(chunks); // chunks: Stream<MessageInitShape<typeof UploadRequestSchema>, E, R>
```

- `createEffectClient(service, transport, options)` takes what `createClient()` takes. Unary calls return an `Effect` and server-streaming calls a `Stream`. Client-streaming and bidirectional calls take their requests as a `Stream<Request, E, R>` and return an `Effect` or a `Stream` that keeps the request stream's error `E` and requirements `R`.
- Interrupting an effect or stream cancels its call, which the server sees as `CANCELLED`; so does taking part of a response stream. A `signal` in the call options cancels it too.
- Requests are pulled as the transport accepts them. When the server ends the call first, the rest of the request stream is not pulled and the server's outcome is the result; a request stream that fails cancels the call, which fails with its error, and so does a request that does not encode or that the client's [validator](#request-validation) rejects.
- Calls fail with `TrevRpcError`, whose `_tag` is `"TrevRpcError"` for `Effect.catchTag`. Anything else a call rejects with becomes a `TrevRpcError` with `Code.Unknown`, with the original as `cause`.
- Response streams deliver buffered messages without returning to the event loop, as the client does; see [Rendering long streams](#rendering-long-streams). Each chunk of a response `Stream` holds the messages that arrived together, as `batches()` does, so `Stream.runForEachArray` sees the network's batches and costs one effect per batch rather than per message.

## Channels

`connect(url, options)` opens a session and resolves when it is ready; it rejects if no transport can establish one. It returns a `Channel` with `state` (`"connecting"`, `"ready"`, `"reconnecting"`, or `"closed"`), `transport` (`"webtransport"` or `"websocket"`, undefined before the first session), `createBidirectionalStream()`, `waitUntilReady()`, and `close()`.

`createChannel(url, options)` takes the same options but returns the `Channel` right away, in the `"connecting"` state, so clients can be created before it is connected. Calls started while it connects wait for that first attempt, within their own deadline and signal; if it fails they fail with its error, and the channel goes on reconnecting with backoff. The `signal` option does not apply to it; close the channel to give up.

`connect()` always offers the WebTransport protocol `trevrpc-1` (wire version 1) through the `protocols` constructor option; it cannot be changed. If the server selects any other protocol, that connection attempt fails with `Code.FailedPrecondition` and the channel carries on as after any failed dial: the WebSocket fallback starts, or a reconnect is retried with backoff. An empty or missing selection means version 1, because older browsers cannot negotiate protocols. Create a plain `WebTransport` session that is passed as a client's transport with `new WebTransport(url, { protocols: ["trevrpc-1"] })`, so the server knows the wire version.

A transport that wraps a `Channel` should forward its `createBidirectionalStreamWithSession()`, `compression`, `connectionMetadata`, `streamCompressionBudget` and `interceptors`; without them its calls carry no connection metadata, get a stream compression budget of their own, and skip the channel's interceptors.

After connecting, the channel re-establishes the session in the background with exponential backoff whenever it is lost, racing the transports again as described [below](#websocket-fallback). Calls fail fast with `Unavailable` while it is reconnecting and are never replayed. See [Connection Lifecycle](Connection-Lifecycle.md).

```js
const channel = await connect(url, {
  signal: AbortSignal.timeout(10_000), // cancels the initial connection only
  serverCertificateHashes: [{ algorithm: "sha-256", value: certificateSha256 }],
  onStateChange: ({ state, attempt, error }) => console.log(state, attempt, error),
});
```

| Option                                                   | Meaning                                                                                                                                                                                                                                                                                                                                          |
| -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `transports`                                             | `["webtransport", "websocket"]` by default; one or two of them, first preferred.                                                                                                                                                                                                                                                                 |
| `webSocketUrl`                                           | URL of the QMux over WebSocket endpoint; defaults to `url` with a `wss:` scheme.                                                                                                                                                                                                                                                                 |
| `fallbackDelayMs`                                        | How long WebTransport may take before the WebSocket fallback starts (300).                                                                                                                                                                                                                                                                       |
| `reprobeIntervalMs`                                      | After WebSocket won, how long reconnects keep using it before retrying WebTransport (5 minutes).                                                                                                                                                                                                                                                 |
| `serverCertificateHashes`                                | Trust a self-signed ECDSA certificate valid for at most 14 days by SHA-256 hash. WebTransport only.                                                                                                                                                                                                                                              |
| `fetchServerCertificateHashes`                           | `true` fetches a development server's certificate hashes from the server itself, at the channel URL followed by `/certificate-hashes`, before each WebTransport attempt, and adds them to `serverCertificateHashes`; a 404 adds none. Off by default; for development. See [Development certificates](WebTransport.md#development-certificates). |
| `serverCertificateHashesUrl`                             | Another URL that publishes the hashes, fetched the same way; mutually exclusive with `fetchServerCertificateHashes`.                                                                                                                                                                                                                             |
| `allowPooling`, `congestionControl`, `requireUnreliable` | Passed to the `WebTransport` constructor.                                                                                                                                                                                                                                                                                                        |
| `signal`                                                 | Cancels the initial connection attempt of `connect()` only. The `Code.Cancelled` error says how long the attempt ran and how far it got, such as whether the WebSocket was still opening or the QMux handshake had not finished.                                                                                                                 |
| `onStateChange`                                          | Receives `{ state, previousState, attempt, delayMs, error, transport }` for state changes; `transport` is set when the channel becomes ready.                                                                                                                                                                                                    |
| `WebTransport`, `WebSocket`                              | Implementations to use instead of the globals.                                                                                                                                                                                                                                                                                                   |

See [WebTransport](WebTransport.md) for server-side requirements.

### WebSocket fallback

WebTransport starts first. QMux over WebSocket (subprotocol `qmux-02.trevrpc-1`, on the server's TCP port) starts after `fallbackDelayMs`, or immediately if WebTransport fails or the browser has no `WebTransport` API. The first session to become ready wins and the other is closed. After the WebSocket won, reconnects use it directly until `reprobeIntervalMs` has passed since WebTransport was lost, then race again. A live WebSocket session is never upgraded.

```js
const channel = await connect("https://rpc.example.com/trevrpc", {
  webSocketUrl: "wss://rpc.example.com/trevrpc", // the default for this URL
});
console.log(channel.transport); // "webtransport" or "websocket"
```

- The server must serve the WebSocket on its TCP port with WebTransport enabled and admit the page's `Origin`; see [TCP Fallback](TCP-Fallback.md#admission-and-security).
- `serverCertificateHashes` does not apply to the WebSocket: it needs a certificate the browser trusts.
- The QMux client is the in-tree [`@trevrpc/qmux`](#packages) package (`trevrpc-js/qmux/`), which is published on its own for applications other than TrevRPC. WebSocket backpressure polls `bufferedAmount` against a 1 MiB limit.
- `transports: ["webtransport"]` or `["websocket"]` disables the race and uses one transport only.
- `await channel.connectionStats()` reads a snapshot of the [stats of the current connection](Connection-Lifecycle.md#connection-stats) as a `ConnectionStats`, with RTTs in milliseconds, or `undefined` while the channel is not ready. Over WebTransport it maps what the browser's `WebTransport.getStats()` has (Chromium has the RTTs and the sent and lost counts, without a latest RTT or congestion window); over the WebSocket it has only the transport.

## Development

See [Development](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-js/README.md#development) in `trevrpc-js/README.md` and [Local Development](Local-Development.md).
