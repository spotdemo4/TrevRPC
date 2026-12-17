# Protocol and Wire Format

TrevRPC uses a custom protobuf protocol over native QUIC, ordinary HTTP/3 and HTTP/2, WebTransport, and the QMux TCP fallbacks. It borrows HTTP/3's frame layout: every frame is a QUIC variable-length integer type, a QUIC variable-length integer length, and a payload. A call is one REQUEST frame, raw protobuf MESSAGE frames and any PRIORITY_UPDATE frames from the client, and an optional ANSWER to the request's negotiation, optional response HEADERS, MESSAGE frames and a terminal STATUS from the server. A method may let its streamed messages travel in QUIC or WebTransport datagrams, or each on a unidirectional stream of its own that the sender can abandon (see [Delivery](#delivery)). Any message may travel compressed with zstd and a dictionary both peers hold (see [Compressed Messages](#compressed-messages)). Unknown frame types are skipped, so the protocol can grow without a version bump. The wire format is identical on every transport and in every runtime.

## Compatibility

TrevRPC is not wire-compatible with Connect, gRPC, or gRPC-Web.

ConnectRPC can speak Connect, gRPC, and gRPC-Web protocols. TrevRPC speaks its own protocol even when carried by ordinary HTTP. The similarity is at the developer workflow level: protobuf schema, generated clients, generated server bindings, and typed handlers.

## Native QUIC ALPN

The current ALPN value is:

```text
trevrpc/1
```

Rust exports it as `trevrpc::ALPN`, a byte string, and Go as `trevrpc.ALPN`, a string. Go's `Dial`/`Listen` and Rust's `ChannelConfig::quic_config`/`Server::quic_config` set it for you.

Ordinary HTTP/3 and WebTransport negotiate ALPN `h3` instead (`trevrpc::HTTP3_ALPN` in Rust). A server serving all QUIC transports advertises both and dispatches on the negotiated protocol.

## QMux ALPN and Subprotocol

The TCP fallbacks carry the same frames over QMux, which runs QUIC's stream and flow-control frames over a reliable byte stream. One identifier names both bindings:

```text
qmux-02.trevrpc-1
```

It is the TLS ALPN of native TrevRPC over QMux over TLS (`trevrpc::QMUX_ALPN` in Rust, `trevrpc.QMuxALPN` in Go) and the WebSocket subprotocol of QMux over WebSocket. The `-02` tracks [draft-ietf-quic-qmux-02](https://datatracker.ietf.org/doc/draft-ietf-quic-qmux/) (records with a `Size` prefix) and [draft-lcurley-qmux-websocket-00](https://datatracker.ietf.org/doc/draft-lcurley-qmux-websocket/) (one record per binary message, no `Size`, text messages forbidden). Codepoints are keyed on the draft version, so a future `-03` is one new identifier. The shared vectors are in `testdata/qmux-golden-vectors.txt`. See [TCP Fallback](TCP-Fallback.md).

The TrevRPC frames, one RPC per bidirectional stream, FIN and reset semantics, and cancel code `1` are identical on QMux and on QUIC.

## WebTransport Mapping

WebTransport uses HTTP/3 WebTransport negotiation, not ALPN `trevrpc/1`, and negotiates the TrevRPC version as the WebTransport protocol `trevrpc-1` (see [Wire Version](#wire-version)). Once a session is established, each RPC uses one bidirectional WebTransport stream carrying the frames described below. See [WebTransport](WebTransport.md).

## Ordinary HTTP Mapping

Ordinary HTTP uses ALPN `h3` (HTTP/3) or `h2` (HTTP/2, on the TCP listener) and one full-duplex `POST /trevrpc` request per RPC. Both request and response use `Content-Type: application/trevrpc`, which names wire version 1. DATA payloads contain exactly the TrevRPC frames described below; DATA boundaries are independent of TrevRPC frame boundaries.

Servers send HTTP `200` after HTTP-level admission. RPC failures continue to use the TrevRPC STATUS frame, and TrevRPC HEADERS are carried in the body, not as HTTP headers. HTTP trailers are not part of the mapping. See [HTTP/3 and HTTP/2](HTTP3.md) for configuration and pre-RPC HTTP status handling.

## Frame Encoding

Each TrevRPC frame is:

```text
type    QUIC variable-length integer (RFC 9000, section 16)
length  QUIC variable-length integer: payload length in bytes
payload length bytes
```

| Type          | Name                | Payload                                                                                                       |
| ------------- | ------------------- | ------------------------------------------------------------------------------------------------------------- |
| `0x00`        | MESSAGE             | Raw protobuf-encoded application message                                                                      |
| `0x01`        | REQUEST             | Protobuf `RpcRequest`                                                                                         |
| `0x02`        | HEADERS             | Protobuf `RpcHeaders`                                                                                         |
| `0x03`        | STATUS              | Protobuf `RpcStatus`                                                                                          |
| `0x04`        | ZSTD_MESSAGE        | A message compressed with zstd and a dictionary; see [Compressed Messages](#compressed-messages)              |
| `0x05`        | ZSTD_STREAM_MESSAGE | A message compressed with the call's zstd context; see [Stream Compression](#stream-compression)              |
| `0x06`        | ANSWER              | Protobuf `RpcAnswer`                                                                                          |
| `0x07`        | DATAGRAM_COUNT      | QUIC variable-length integer: datagrams sent in the direction; see [Datagram Count](#datagram-count)          |
| `0x08`        | STREAM_COUNT        | QUIC variable-length integer: message streams opened in the direction; see [Stream Count](#stream-count)      |
| `0x09`        | PRIORITY_UPDATE     | Protobuf `RpcPriority`: the call's new priority; see [Priority Updates](#priority-updates)                    |
| `0x0a`        | FIELD_MESSAGE       | A message encoded field by field against the call's earlier ones; see [Field Compression](#field-compression) |
| `0x0b`        | ZSTD_FIELD_MESSAGE  | A FIELD_MESSAGE payload compressed with the call's zstd context; see [Field Compression](#field-compression)  |
| `0x1f*N+0x21` | grease              | Reserved, never assigned; always ignored                                                                      |
| any other     | unknown             | Reserved for extensions; skipped                                                                              |

Senders encode both integers minimally. Receivers accept any valid encoding of either integer.

MESSAGE payloads are the application message bytes themselves, with no envelope: a receiver decodes the protobuf message directly from the frame payload.

### Frame Size

The default maximum frame size is 4 MiB. It limits the payload length of every frame, unknown frames included, and excludes the frame header. Receivers check the declared length before reading or allocating the payload and reject oversized frames with `ResourceExhausted`. For ZSTD_MESSAGE and ZSTD_STREAM_MESSAGE the limit also applies to the decompressed message. A frame header is at most 16 bytes, so stream receive windows are the maximum frame size plus 16.

### Unknown Frames

Receivers skip frames of unknown type, anywhere on a request or response stream, including after STATUS. Skipped payloads still count toward the frame size limit and, on servers, toward the cumulative request stream byte limit, so unknown frames cannot keep a stream open for free.

The grease types `0x1f*N+0x21` (`0x21`, `0x40`, `0x5f`, …) are never assigned, so peers can send them to check that receivers skip unknown frames.

A known frame type in a position the grammar below does not allow is a protocol error: `InvalidArgument` when it arrives on a request stream, `Internal` when it arrives on a response stream.

## Wire Version

The current wire version is `1`. Frames carry no version: each transport fixes it for the whole connection or request while negotiating, so a mismatch fails before any RPC runs.

| Transport           | Version 1 identifier                | On mismatch                                    |
| ------------------- | ----------------------------------- | ---------------------------------------------- |
| Native QUIC         | ALPN `trevrpc/1`                    | TLS handshake failure                          |
| QMux over TLS       | ALPN `qmux-02.trevrpc-1`            | TLS handshake failure                          |
| QMux over WebSocket | Subprotocol `qmux-02.trevrpc-1`     | `400`                                          |
| HTTP/3 and HTTP/2   | `Content-Type: application/trevrpc` | `415`                                          |
| WebTransport        | WebTransport protocol `trevrpc-1`   | `400`, or the client fails the session (below) |

A later version gets new identifiers (`trevrpc/2`, `qmux-02.trevrpc-2`, a new media type, `trevrpc-2`), and a server can serve several at once.

WebTransport uses the protocol negotiation of [draft-ietf-webtrans-http3](https://datatracker.ietf.org/doc/draft-ietf-webtrans-http3/) (`WT-Available-Protocols` on the CONNECT request, `WT-Protocol` on the response):

- Clients offer `trevrpc-1`. Browsers do this through the `protocols` option of `new WebTransport()`.
- A server rejects a CONNECT whose `WT-Available-Protocols` is present but does not offer `trevrpc-1` with `400`, and treats a CONNECT without it as version 1, because older browsers (Chrome before 143, Firefox before 155) cannot send it. An empty field counts as absent (RFC 9651 represents an empty list by omitting the field), and a malformed field is ignored.
- A server selects `trevrpc-1` in `WT-Protocol` when the client offered it. Every server does.
- A client that receives a selected protocol other than `trevrpc-1` fails the session. An empty or missing selection means version 1.

## Request Message

`RpcRequest` (REQUEST payload) contains:

| Tag  | Field                 | Type                      | Purpose                                                                                                        |
| ---- | --------------------- | ------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `1`  | `method`              | `string`                  | Method path `/package.Service/Method`, such as `/example.greeter.Greeter/SayHello`                             |
| `2`  | `metadata`            | `map<string, bytes>`      | Request metadata map                                                                                           |
| `3`  | `kind`                | `RpcKind`                 | RPC kind enum                                                                                                  |
| `4`  | `timeout_nanos`       | `uint64`                  | Relative RPC timeout in nanoseconds, or `0` when unset                                                         |
| `5`  | `datagram_flow`       | `uint64`                  | Flow ID of this call, or `0` for none; see [Flows](#flows)                                                     |
| `6`  | `accept_dictionaries` | `repeated uint32`         | Dictionary IDs the client accepts on this call's response messages; see [Negotiation](#negotiation)            |
| `7`  | `dictionary_query`    | `repeated DictionaryInfo` | Dictionaries the client asks the server about; see [Negotiation](#negotiation)                                 |
| `8`  | `stream_compression`  | `StreamCompression`       | Whether the client takes part in stream compression; see [Stream Compression](#stream-compression)             |
| `9`  | `connection_metadata` | `ConnectionMetadata`      | An offer of, or a reference to, the connection's metadata set; see [Connection Metadata](#connection-metadata) |
| `10` | `priority`            | `RpcPriority`             | How the client ranks the call against its other calls; see [Priority](#priority)                               |
| `11` | `message_streams`     | `bool`                    | The client takes part in message streams on this call's flow; see [Message Streams](#message-streams)          |
| `12` | `field_compression`   | `bool`                    | Whether the client takes part in field compression; see [Field Compression](#field-compression)                |

RPC kinds:

| Value | Kind                    |
| ----- | ----------------------- |
| `0`   | Unary                   |
| `1`   | Client streaming        |
| `2`   | Server streaming        |
| `3`   | Bidirectional streaming |

The method path is the fully-qualified protobuf service name and the method name, each preceded by `/`. Servers reject a path that is not exactly `/<service>/<method>` with both parts non-empty with `InvalidArgument`, and a well-formed path with no handler with `Unimplemented`.

Unknown `RpcKind` values are rejected with `InvalidArgument`.

`StreamCompression` values:

| Value | Name                            | Meaning                                                                                                              |
| ----- | ------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `0`   | `STREAM_COMPRESSION_NONE`       | The client neither decodes nor sends ZSTD_STREAM_MESSAGE frames                                                      |
| `1`   | `STREAM_COMPRESSION_ENABLED`    | The client decodes ZSTD_STREAM_MESSAGE frames on the response stream, and would send them once answered              |
| `2`   | `STREAM_COMPRESSION_OPTIMISTIC` | As `ENABLED`, and the client already sends them; see [Optimistic Stream Compression](#optimistic-stream-compression) |

Unknown `StreamCompression` values are rejected with `InvalidArgument`.

## Headers Message

`RpcHeaders` (HEADERS payload) contains:

| Tag | Field      | Type                 | Purpose                  |
| --- | ---------- | -------------------- | ------------------------ |
| `1` | `metadata` | `map<string, bytes>` | Response header metadata |

## Answer Message

`RpcAnswer` (ANSWER payload) is the server's answer to the negotiation fields of the REQUEST. It is separate from HEADERS, so negotiation never decides when a handler's header metadata goes out. A field the ANSWER leaves out means no, or none.

| Tag | Field                 | Type                      | Purpose                                                                                                                                  |
| --- | --------------------- | ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `1` | `dictionaries`        | `repeated DictionaryInfo` | The answer to the request's `dictionary_query`; see [Negotiation](#negotiation)                                                          |
| `2` | `stream_compression`  | `bool`                    | The server decodes stream-compressed requests on this call; see [Stream Compression](#stream-compression)                                |
| `3` | `connection_metadata` | `uint32`                  | The ID of the connection metadata set the request offered and the server stored, or `0`; see [Connection Metadata](#connection-metadata) |
| `4` | `message_streams`     | `bool`                    | The server accepts request message streams on this call; see [Message Streams](#message-streams)                                         |
| `5` | `field_compression`   | `bool`                    | The server decodes field-compressed requests on this call; see [Field Compression](#field-compression)                                   |

A server sends ANSWER when it has something to answer: the REQUEST carries a `dictionary_query` (the answer may list no dictionaries), the server stored the REQUEST's connection metadata offer, it decodes the call's stream- or field-compressed requests, or it accepts the call's request message streams. It sends ANSWER before any HEADERS, response message, datagram message or message stream, and on methods whose requests it may stream-compress or take on message streams, at dispatch (see [Stream Negotiation](#stream-negotiation) and [Message Stream Negotiation](#message-stream-negotiation)). A call that ends in a lone STATUS may go unanswered.

`DictionaryInfo` identifies a [dictionary](#dictionaries):

| Tag | Field         | Type     | Purpose                                              |
| --- | ------------- | -------- | ---------------------------------------------------- |
| `1` | `id`          | `uint32` | The dictionary's Dictionary_ID                       |
| `2` | `fingerprint` | `bytes`  | The first 8 bytes of the dictionary's SHA-256 digest |

## Status Message

`RpcStatus` (STATUS payload) contains:

| Tag | Field                        | Type                 | Purpose                                                                                                                                    |
| --- | ---------------------------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `1` | `code`                       | `uint32`             | Numeric status code                                                                                                                        |
| `2` | `message`                    | `string`             | Status message                                                                                                                             |
| `3` | `metadata`                   | `map<string, bytes>` | Trailing metadata                                                                                                                          |
| `4` | `refused_stream_compression` | `bool`               | The server refused an optimistic call before any application code ran; see [Optimistic Stream Compression](#optimistic-stream-compression) |
| `5` | `details`                    | `repeated Detail`    | Protobuf messages that describe a failure in more depth; see below                                                                         |

An OK STATUS with no message or metadata is the two bytes `03 00`.

Each `Detail` carries one protobuf message, encoded, with its full name, so a receiver decodes only the details it reads. The full name has no `type.googleapis.com/` prefix, unlike a `google.protobuf.Any`. Details belong to the error, apart from the application's trailing metadata. A server that validates requests with protovalidate fails a request that breaks its rules with `InvalidArgument` and a `buf.validate.Violations` detail. A server that tells a client when to retry, such as the [rate-limit interceptor](Operations-Limits-and-Security.md#rate-limiting) of a call it rejected, sends the standard `google.rpc.RetryInfo` detail, whose `retry_delay` (a `google.protobuf.Duration`) every runtime reads without depending on googleapis (Go `trevrpc.RetryDelay(err)`, Rust `Status::retry_delay`, JavaScript `error.retryDelayMs`, Kotlin `status.retryDelay`). A delay that is negative or not a valid `Duration`, and a `RetryInfo` that does not decode, are ignored. A STATUS without details encodes exactly as one written before the field existed. A server whose STATUS would exceed the frame size limit sends it without its details, and if it still does not fit, without its trailing metadata and with its message cut to fit, so the call still ends with its code.

| Tag | Field   | Type     | Purpose                                                    |
| --- | ------- | -------- | ---------------------------------------------------------- |
| `1` | `type`  | `string` | The message's full name, such as `buf.validate.Violations` |
| `2` | `value` | `bytes`  | The message, encoded                                       |

## Call Flow

Every RPC uses one full-duplex transport stream: a bidirectional QUIC stream (native), a bidirectional QMux stream (over TLS or WebSocket), a bidirectional WebTransport stream, or an HTTP/3 or HTTP/2 request stream. Transport-level unidirectional streams carry only the [message streams](#message-streams) of droppable methods, although HTTP/3 also needs its control and QPACK streams.

All four RPC kinds share one grammar (unknown frames may appear anywhere and are skipped). Here MESSAGE stands for a MESSAGE, ZSTD_MESSAGE or ZSTD_STREAM_MESSAGE frame; each carries one message:

```text
request stream:  REQUEST (MESSAGE | PRIORITY_UPDATE)* [DATAGRAM_COUNT] [STREAM_COUNT] FIN
response stream: [ANSWER] [HEADERS] MESSAGE* [DATAGRAM_COUNT] [STREAM_COUNT] STATUS FIN
```

| Kind             | Request messages | Successful response messages |
| ---------------- | ---------------- | ---------------------------- |
| Unary            | exactly one      | exactly one                  |
| Client streaming | zero or more     | exactly one                  |
| Server streaming | exactly one      | zero or more                 |
| Bidirectional    | zero or more     | zero or more                 |

A unary call is therefore `REQUEST MESSAGE FIN` from the client and `[ANSWER] [HEADERS] MESSAGE STATUS FIN` from the server. Clients write REQUEST and the first MESSAGE together so they share a packet.

### Request Stream

- REQUEST is the first known frame, and the only one besides the MESSAGE and PRIORITY_UPDATE frames and a DATAGRAM_COUNT and STREAM_COUNT right before FIN. ANSWER, HEADERS and STATUS are not allowed on a request stream.
- Unary and server-streaming requests carry exactly one MESSAGE. A second MESSAGE is a protocol error, which fails the call even once it runs.
- A server dispatches a server-streaming call once its MESSAGE arrives, without waiting for FIN, and reads the rest of the request stream while the call runs, so that a client can hold back its FIN to send [priority updates](#priority-updates). The initial request timeout covers the REQUEST and the MESSAGE, not the FIN. A unary client sends FIN with the MESSAGE, and a server may read a unary request to FIN before it dispatches the call.
- Client-streaming and bidirectional requests carry zero or more MESSAGE frames, then FIN. FIN means the client has sent every request; a client that abandons the call resets its send side instead (see [Termination](#termination)).

### Response Stream

- ANSWER is optional and appears at most once, before any other known frame. It answers the REQUEST's negotiation fields (see [Answer Message](#answer-message)) and is not response header metadata: clients do not report it as the call's headers.
- HEADERS is optional and appears at most once, after any ANSWER and before any MESSAGE or STATUS. Absent HEADERS means empty headers. Servers send HEADERS as soon as the handler supplies them, before the first response message, so streaming clients see them immediately.
- DATAGRAM_COUNT and STREAM_COUNT are optional, and each appears at most once, in that order, right before STATUS (see [Datagram Count](#datagram-count) and [Stream Count](#stream-count)).
- Every response stream ends with exactly one STATUS. `OK` means success; a non-OK status becomes the call's error. EOF before STATUS is an `Internal` protocol error, as is a known frame after STATUS. A client may report the call's outcome as soon as STATUS arrives; if a known frame then follows, it aborts the stream instead of changing the reported outcome.
- Unary and client-streaming responses are `[ANSWER] [HEADERS] MESSAGE STATUS(OK)` on success or `[ANSWER] [HEADERS] STATUS(non-OK)` on failure.
- Failures before dispatch (a malformed REQUEST, an unknown method, overload) are a lone STATUS for every kind.

### Termination

- A client that cancels a call, or abandons its upload, resets its send side (QUIC `RESET_STREAM`, or the transport's equivalent) with stream error code `1` (cancelled), and stops reading the response (QUIC `STOP_SENDING`) with the same code. The server reports the request stream as `Cancelled`: a handler waiting for the next request message gets `Cancelled`, and so does the call, whatever the code of the reset, since a client that resets its request side before its end has abandoned the call.
- If a terminal status arrives while the client is still uploading, the client cancels the upload. A non-OK terminal status is reported as the stream error.
- A server that ends a call before reading the whole request stream stops the request side (QUIC `STOP_SENDING`, or the transport's equivalent) after writing its STATUS, so a client blocked on flow control is released even before it sees the STATUS. That includes a server-streaming call whose client held back its FIN: the client takes it as the end of its priority updates, not as an error.
- A server releases a call's concurrency slots (the per-connection stream limit and the server-wide request limit) before writing its terminal STATUS. A client that keeps at most the limit's number of calls in flight on a connection is therefore never rejected for exceeding it, even when it starts the next call the moment the previous one's STATUS arrives.
- Closing a response stream early does not drain it: the client releases local resources, stops the receive side, and aborts the send side where the transport allows, with stream error code `1` (cancelled). In Rust, dropping a response stream cancels the call; in Go, `Close()`; in JavaScript, leaving the `for await` loop or `close()`; in Kotlin, ending `Flow` collection or `close()`.

### Backpressure

Streams are pull-based at the runtime API, and QUIC (or QMux, HTTP/2, or WebTransport) flow control applies underneath. Server receive windows are derived from the frame size, stream concurrency, and cumulative body limits (see [Operations, Limits, and Security](Operations-Limits-and-Security.md#receive-memory)). Avoid buffering unbounded numbers of messages before returning a stream. Datagram messages are not flow-controlled; see below.

## Delivery

A method can choose how the messages of each streamed direction travel, with the `request_delivery` and `response_delivery` fields of the `trevrpc.method` option from [`proto/trevrpc/options.proto`](https://trev.zip/llc/TrevRPC/src/branch/main/proto/trevrpc/options.proto):

```proto
import "trevrpc/options.proto";

service Telemetry {
  rpc Track(stream Position) returns (stream Position) {
    option (trevrpc.method) = {request_delivery: DELIVERY_UNRELIABLE, response_delivery: DELIVERY_UNRELIABLE};
  }
}
```

| Value                  | Messages travel                                                                                              | Lost under packet loss | Reordered |
| ---------------------- | ------------------------------------------------------------------------------------------------------------ | ---------------------- | --------- |
| `DELIVERY_UNSPECIFIED` | Reliably, in order on the call's stream (the default)                                                        | No                     | No        |
| `DELIVERY_DROPPABLE`   | Each on a [message stream](#message-streams) of its own, which the sender can abandon once it has gone stale | Only if abandoned      | Yes       |
| `DELIVERY_UNRELIABLE`  | In a [datagram](#datagram-messages) when it fits, otherwise as `DELIVERY_DROPPABLE`                          | Yes                    | Yes       |

- `request_delivery` other than `DELIVERY_UNSPECIFIED` requires a client-streaming or bidirectional method, and `response_delivery` a server-streaming or bidirectional one; generators reject anything else. Generators treat unknown values as `DELIVERY_UNSPECIFIED`.
- Messages of a droppable or unreliable direction are never duplicated or corrupted, but can be dropped and can arrive in another order, relative to each other and to the messages on the call's stream. Applications that need ordering add their own sequence numbers.
- Everything else (REQUEST, ANSWER, HEADERS, STATUS, and the single message of a non-streaming direction) always travels on the call's stream.
- Datagrams and message streams exist only on native QUIC and WebTransport. QMux, HTTP/3 and HTTP/2 request streams, Cronet, and peers that do not implement message streams keep every message they cannot send another way on the call's stream, reliable and in order, at no extra cost.

## Datagram Messages

The messages of an unreliable direction may travel in datagrams instead of MESSAGE frames. Datagrams are used only on native QUIC, where the peer advertised the `max_datagram_frame_size` transport parameter (RFC 9221), and on WebTransport.

### Flows

The sender of each message decides whether it travels as a datagram; there is no per-call handshake. Receiving datagram messages is always safe, because a lost or reordered message is indistinguishable from a peer that sent fewer messages or sent them in another order.

A flow ties a call's datagrams and [message streams](#message-streams) to the call; they arrive apart from its stream and name its flow ID.

- A client gives a call a flow by setting `RpcRequest.datagram_flow` to a non-zero ID. It does so only when its schema marks at least one direction of the method unreliable or droppable, on native QUIC or WebTransport. The flow means the client accepts the server's datagram messages for this call and may send its own.
- Clients allocate flow IDs per connection (per WebTransport session), increasing from `1` and never reused on that connection.
- A server receiving a REQUEST whose `datagram_flow` is already in use on the connection fails the call with `InvalidArgument`. Servers ignore `datagram_flow` on transports with neither datagrams nor unidirectional streams (QMux, HTTP/3 and HTTP/2 request streams). A flow on a native QUIC connection whose peer did not advertise datagrams carries only message streams.
- Each side sends the messages of a direction as datagrams only if its own schema marks that direction unreliable. Every receiver accepts datagram messages on any call with a flow.

### Datagram Payload

```text
flow    QUIC variable-length integer: the call's datagram_flow
frames  one or more TrevRPC frames (see Frame Encoding), to the end of the datagram
```

Native QUIC carries this as the payload of a DATAGRAM frame. WebTransport carries it as a session datagram, after the session's quarter stream ID.

Each MESSAGE or ZSTD_MESSAGE frame in a datagram is one message of the call. Receivers skip every other frame type, known or not, so later versions can add datagram frames, except ZSTD_STREAM_MESSAGE, which needs the ordered delivery of a stream. A datagram whose frames do not exactly fill it (a truncated frame, a length past the end), that holds a ZSTD_MESSAGE the receiver must reject (see [Receiving compressed messages](#receiving-compressed-messages)), or that holds a ZSTD_STREAM_MESSAGE, is dropped whole; a malformed datagram never fails the call or the connection.

### Sending

- Each message of an unreliable direction is sent exactly once, in a datagram, on a [message stream](#message-streams), or as a MESSAGE frame on the call's stream, chosen per message. Runtimes send it on a message stream when the message alone does not fit the current maximum datagram size, when datagrams are unavailable, or when a datagram send fails, and on the call's stream where the call has no message streams.
- Senders pack the messages already queued for a call into as few datagrams as fit, in order, without waiting for more. A lost datagram loses every message in it.
- A datagram message may be compressed under the same rules as a stream message (see [Compressed Messages](#compressed-messages)); size checks use the frame actually sent.
- A sender that sent datagrams in a direction ends it with DATAGRAM_COUNT, so the receiver waits for those still on their way instead of dropping them (see [Datagram Count](#datagram-count)).
- A client may send datagram messages only after it has flushed REQUEST to the transport, and stops when it finishes the request side.
- A server flushes HEADERS (`02 00` if it has no header metadata), after any ANSWER, before its first datagram message, and sends none after STATUS.
- Datagrams are congestion-controlled but not flow-controlled. A sender may wait for datagram send-buffer space, but the wait honours the call's cancellation and deadline; otherwise it drops the message.

### Receiving

- Datagram messages are merged with the direction's MESSAGE frames in arrival order and count toward the same per-call message and byte limits. A datagram delivery counts as call activity for idle timeouts.
- A client delivers datagram messages only after it has read HEADERS; ones that arrive earlier wait in the call's bounded receive queue.
- A receiver drops datagram messages for a direction that has ended (request FIN, RESET_STREAM, or STOP_SENDING on the server; response STATUS or a reset on the client, in each case after any wait for the datagrams that DATAGRAM_COUNT announced), for a direction that does not stream, for unknown or ended flows, and whenever it cannot buffer them. Receive queues never block the connection's datagram reader.
- Datagrams usually overtake their REQUEST (QUIC packs DATAGRAM frames ahead of stream data), so servers hold datagrams for flows they have not seen yet: at most 64 datagrams and 64 KiB per connection, each for at most 500 ms. A server remembers recently ended flows (twice the per-connection stream limit) and drops their late datagrams at once, so they do not fill that holding area.

### Datagram Count

A direction's last datagrams and its end (the request FIN, the response STATUS) leave the sender together, but the datagrams can reach the receiving code after the end. The sender's QUIC stack may still hold them when the terminal frame goes out, the network may reorder packets, and some stacks hand datagrams over on a path of their own (quic-go's HTTP/3 layer moves each to its WebTransport session on a separate goroutine). DATAGRAM_COUNT tells the receiver how many datagrams to expect, so it can tell a datagram that is late from one that is lost.

The payload of DATAGRAM_COUNT is one QUIC variable-length integer: how many datagrams the sender sent on the call's flow in this direction.

- A sender that sent one or more datagrams in a direction writes DATAGRAM_COUNT right before it ends the direction normally: a client before the request FIN, a server before STATUS, in the same write. A sender that sent none leaves it out, and a direction that ends with a reset carries none.
- The count is of datagrams the sender's QUIC stack accepted; one that a send error turned back, whose messages then went on the stream, does not count. A sender sends no datagram in the direction after the count.
- DATAGRAM_COUNT appears at most once on a stream, and nothing but a STREAM_COUNT and the end of its direction follows it: FIN on a request stream, STATUS on a response stream. Any other known frame after it is a protocol error, as is a payload that is not exactly one variable-length integer.
- A receiver counts every datagram it receives for the call's flow in the direction: those it holds before the REQUEST, and those it drops whole as malformed or for lack of room. Before the REQUEST, a server counts a datagram that finds its holding area full only when it holds another datagram of the same flow, and none of those that expired; a call that loses its count that way waits the full 10 ms.
- When a streaming direction of a call with a flow ends with a count above the datagrams received so far, the receiver keeps the direction open, delivering datagram messages as before, until it has received that many or 10 ms have passed. The call's cancellation, its deadline, or a reset ends the wait early; a client that stops reading the response stream at STATUS, as the browser client does, cannot see a reset then, and waits out the 10 ms. Only then does the direction end: a server's handler sees the end of the requests, and a client reports the end of the responses and the STATUS. A datagram still missing is lost, and is dropped if it arrives later.
- A receiver ignores the count in a direction that does not stream, on a call without a flow, and on transports without datagrams.

A call whose datagrams all arrived therefore ends at once, wherever its stack queued them, and a call that lost a datagram waits at most 10 ms.

## Message Streams

A datagram helps only a message that fits in one. Live media frames and large state snapshots do not, yet they go stale: once a newer one is queued, the older ones are worthless. On the call's stream every byte of them must still arrive first, and a lost packet in one holds back every later one.

Each message of a droppable direction, and each message of an unreliable direction that does not travel in a datagram, may instead travel on a unidirectional stream of its own, a message stream. It is reliable on its own, but independent of the direction's other messages, and the sender can abandon it once it has gone stale. Message streams are used only on native QUIC and WebTransport, on calls that negotiated them.

### Message Stream Negotiation

| Field                        | Sent                                                   | Meaning                                                        |
| ---------------------------- | ------------------------------------------------------ | -------------------------------------------------------------- |
| `RpcRequest.message_streams` | By a client that implements message streams            | The client accepts response message streams on the call's flow |
| `RpcAnswer.message_streams`  | In answer, by a server that implements message streams | The client may send request message streams on the call's flow |

1. A client sets `message_streams` on a call that has a [flow](#flows), to a method whose schema marks a direction droppable or unreliable.
2. A server sends response message streams only on calls whose REQUEST set `message_streams`, and only in a direction its own schema marks droppable or unreliable.
3. A server that implements message streams answers a REQUEST that set `message_streams` with `message_streams` set in ANSWER, at dispatch, when the method's requests stream and the call has a flow. A client sends request message streams only after that ANSWER, and only when its own schema marks the requests droppable or unreliable; until then its request messages go on the call's stream. Servers that predate message streams ignore the field and never answer it, so their clients keep every message on the stream.
4. ZSTD_STREAM_MESSAGE never travels on a message stream, and runtimes do not stream-compress a droppable direction, whose messages mostly travel on message streams, any more than an unreliable one. A call with message streams has a flow, so it is not [optimistic](#optimistic-stream-compression).

### Message Stream Format

```text
type    QUIC variable-length integer: 0x00, a message stream
flow    QUIC variable-length integer: the call's flow ID
frames  TrevRPC frames (see Frame Encoding), to FIN
```

- On native QUIC the stream starts with `type`. On WebTransport `type` follows the session's unidirectional stream header (the WebTransport stream type and the session ID).
- `frames` hold exactly one MESSAGE or ZSTD_MESSAGE frame, which carries the message, and unknown frames, which are skipped. A message stream that ends with FIN without exactly one message frame, or holds any other known frame (ZSTD_STREAM_MESSAGE included), is a protocol error that fails the call: `InvalidArgument` on a request message stream, `Internal` on a response one.
- A stream that ends before its flow ID, or names flow `0`, belongs to no call, and the receiver ignores it.
- Other stream types are reserved. A receiver stops a unidirectional stream of unknown type (QUIC `STOP_SENDING`) with code `1` and ignores it. The types `0x1f*N+0x21` are never assigned, so peers can send them to check that receivers ignore unknown streams.

### Sending Message Streams

- Each message of a droppable direction is sent exactly once: on a message stream, or as a MESSAGE frame on the call's stream when message streams were not negotiated on the call. Unreliable directions follow the rules of [Sending](#sending) datagrams first.
- A sender writes the frame and FIN together. When the transport has no stream credit to open a message stream (the peer's `MAX_STREAMS`), or the call already has as many message streams open as its sender allows, the sender waits for one, and the wait honours the call's cancellation and deadline.
- **Abandoning.** A sender abandons a message by resetting its stream (QUIC `RESET_STREAM`, or the transport's equivalent) with code `1`. Runtimes do so when the application supersedes the direction's earlier messages, which abandons the message streams of the direction that the sender is still writing (not yet reset, and not yet ended with FIN): every one of them, or only those the supersede selects by the tags the application sent their messages with, a group (such as a group of pictures) and a layer (0 for messages others depend on, higher for messages fewer others need). A supersede of the groups below one also drops the messages of those groups that the sender takes afterwards, without opening a stream for them. Tags stay with the sender and are never sent: the receiver sees only the streams that were reset. A sender never abandons a stream it has ended with FIN, even before the peer acknowledges it, since the receiver may already have read and counted its message.
- A client opens request message streams only after the call's ANSWER accepted them, and none after it finishes the request side.
- A server flushes HEADERS (`02 00` if it has no header metadata), after any ANSWER, before its first message stream, and opens none after STATUS.
- A message stream takes the call's [priority](#priority), unless the application gives its message an urgency of its own, which the stream then takes with the call's incremental flag (incremental for a call without a priority). That too is sender-local: nothing of it is sent, and a change of the call's priority leaves such a stream alone. Among the message streams of a call, older ones should go first where the stack can order the streams of one priority; a receiver must not rely on any order, as the streams of a call may arrive in any order anyway.
- A sender that ended one or more message streams with FIN in a direction ends the direction with STREAM_COUNT, so the receiver waits for those still on their way (see [Stream Count](#stream-count)).

### Receiving Message Streams

- A message stream's message is delivered once the stream ends with FIN. It is merged with the direction's other messages in arrival order and counts toward the same limits as a message on the call's stream, with the same errors: the frame size, the per-call message count and the cumulative body limits. A receiver checks the frame's declared length against them before reading its payload. Toward a cumulative limit, a message counts its size and each unknown frame it skips its header and payload, as on the call's stream, so a message stream cannot make the receiver skip without bound. The message streams of a call share the call's limits. Reading a message stream counts as call activity for idle timeouts.
- A message stream that is reset is dropped silently; the call goes on.
- A client delivers response message stream messages only after it has read HEADERS; ones that arrive earlier wait in the call's bounded receive queue. Message streams are flow-controlled, so a receiver whose queue is full stops reading them until it has room instead of dropping them.
- A receiver stops message streams with code `1`, and ignores them, for unknown or ended flows, for a direction that has ended (after any wait for the streams that STREAM_COUNT announced), for a direction that does not stream, and for a call that did not negotiate them in that direction. The peer's stream credit (`MAX_STREAMS`) and flow-control windows bound how many message streams it can have open and how much they hold.
- A server never holds a request message stream for a flow it has not seen. Clients open request message streams only after the ANSWER, so the REQUEST always comes first.

### Stream Count

A direction's last message streams and its end (the request FIN, the response STATUS) leave the sender together, but the message streams can reach the receiving code after the end, behind the sender's scheduling, packet loss, or a stack that hands each stream over on a path of its own. STREAM_COUNT tells the receiver how many messages to wait for.

The payload of STREAM_COUNT is one QUIC variable-length integer: how many message streams the sender ended with FIN and did not abandon in this direction.

- A sender that ended one or more message streams with FIN in a direction writes STREAM_COUNT right before it ends the direction normally: a client before the request FIN, a server before STATUS, after any DATAGRAM_COUNT, in the same write. A sender with none leaves it out, and a direction that ends with a reset carries none.
- A sender finishes every message stream of the direction before it writes the count, and abandons none and opens none in the direction after it.
- STREAM_COUNT appears at most once on a stream, and nothing but the end of its direction follows it. Any other known frame after it is a protocol error, as is a payload that is not exactly one variable-length integer.
- A receiver counts the message streams of the call's flow in the direction that it read to FIN, and those it stopped after reading their flow ID.
- When a streaming direction of a call with message streams ends with a count above the streams counted so far, the receiver keeps the direction open, delivering messages as before, until it has counted that many. There is no time limit, since each counted stream is reliable: the call's cancellation, its deadline, or a reset ends the wait early. Only then does the direction end. A message stream that arrives later is stopped.
- A receiver ignores the count in a direction that does not stream, and on a call without message streams.

A stream reset before its flow ID arrived cannot be told apart from another call's, and on WebTransport the session may never hand it over at all, so the count leaves out abandoned streams instead of asking the receiver to count their resets. Since a sender abandons only streams it has not ended with FIN, which the receiver cannot have read to FIN, every stream the receiver counts is one the sender counts too: the receiver never ends the direction while a counted message is still on its way, and never waits for a message that will not come.

## Compressed Messages

Messages can travel compressed with zstd ([RFC 8878](https://www.rfc-editor.org/rfc/rfc8878)) in two ways. TrevRPC messages are typically small, and a small message compresses only against something both peers already have:

- **A ZSTD_MESSAGE** is one message in its own zstd frame, compressed with a trained dictionary both peers hold, or without a dictionary on methods that allow it. It works anywhere a MESSAGE does, including datagrams and unary calls.
- **A ZSTD_STREAM_MESSAGE** is one message compressed with a zstd context that lasts for one direction of a call, so it compresses against the call's earlier messages, with or without a dictionary. It works only on a stream; see [Stream Compression](#stream-compression).

REQUEST, ANSWER, HEADERS and STATUS are never compressed. Both kinds are negotiated, and a peer that has not agreed to one receives MESSAGE frames instead. The three frames are interchangeable: each carries one message of the call, and counts toward every message limit at its decompressed size.

Dictionaries are configured on both sides at runtime and negotiated per connection. A peer that does not hold a message's dictionary receives that message as a MESSAGE frame. A ZSTD_MESSAGE without a dictionary is negotiated the same way, as the dictionary with ID 0; see [Compression Without a Dictionary](#compression-without-a-dictionary).

### Dictionaries

A dictionary is a zstd dictionary in the format of RFC 8878, section 5, as written by `zstd --train`, and is identified by the Dictionary_ID in its header.

- An ID is any value from 1 to 2³² - 1. Raw-content dictionaries have no ID and cannot be used. RFC 8878 reserves some ranges for registered dictionaries in public use; TrevRPC dictionaries are private, so the reservation does not apply.
- An ID names the same dictionary on every peer that holds it. A retrained dictionary is a new dictionary and needs a new ID. IDs below 256 take one byte in each compressed message, IDs below 65536 two, others four.
- A dictionary's fingerprint is the first 8 bytes of the SHA-256 digest of the whole dictionary. Peers compare fingerprints when negotiating, so a reused ID disables that dictionary instead of corrupting messages.

### Negotiation

| Field                            | Sent                                   | Meaning                                                                             |
| -------------------------------- | -------------------------------------- | ----------------------------------------------------------------------------------- |
| `RpcRequest.dictionary_query`    | Until the client has an answer         | The dictionaries the client wants to use on the connection, with their fingerprints |
| `RpcAnswer.dictionaries`         | In answer to a query                   | The queried dictionaries the server holds with the same fingerprint                 |
| `RpcRequest.accept_dictionaries` | On every call that accepts compression | The dictionaries the client accepts on this call's response messages                |

1. A client with dictionaries sets `dictionary_query` on its calls on a connection (a WebTransport session, for WebTransport) until it has an answer, then stops for the rest of the connection. It may list only the dictionaries it would use. A client that cannot tell whether two calls share a connection, such as one using Cronet's HTTP stack, queries on every call.
2. The server answers in the call's `RpcAnswer.dictionaries` with each queried dictionary it holds whose ID and fingerprint both match. An ANSWER on a call that queried answers the whole query, so the dictionaries it leaves out are not shared. A call that ends in a lone STATUS may go unanswered; the client then asks again. Servers keep no negotiation state: every answer comes from the server's configuration.
3. The answer is the connection's shared set. A server keeps every dictionary it has confirmed on a connection for the rest of that connection.
4. Request messages are compressed only with dictionaries in the shared set. A client sends uncompressed request messages until it has the answer, and a request stream may switch to compressed messages mid-call, as soon as its ANSWER arrives.
5. Response messages are compressed only with dictionaries in the call's `accept_dictionaries`. Clients list shared dictionaries there; runtimes list those configured for the method's response type. On a call that queries, the client may list dictionaries it has just queried, and the server uses only the ones its answer confirms.

A client that holds no dictionaries and does not offer [compression without a dictionary](#compression-without-a-dictionary) sends neither request field and receives only MESSAGE frames.

### Compression Without a Dictionary

A message of a few hundred bytes or more compresses on its own: a 315-byte JSON record shrinks to 177 bytes. Such a message may travel as a ZSTD_MESSAGE without a Dictionary_ID, on methods whose schema allows it. The negotiation treats it as the dictionary with ID 0, which no trained dictionary can have:

1. A client that decodes such messages lists 0 in `accept_dictionaries` on the calls whose responses may use it, and lists `{}` (ID 0, without a fingerprint) in `dictionary_query` when it would compress requests so. Receivers treat an explicit ID of 0 like an absent one, in the negotiation and in frame headers.
2. A server that decodes them answers that query entry with `{id: 0}`, and accepts them on every call. Peers without this feature ignore ID 0, as any dictionary they do not hold, so mixed deployments keep working.
3. With 0 in the connection's shared set, a client may send request messages without a dictionary; with 0 in a call's `accept_dictionaries`, the server may send its response messages so.
4. A sender compresses a message without a dictionary only on methods whose [schema options](Getting-Started.md#schema-options) set `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM`, and only when no dictionary the receiver accepts in that direction applies to its type: a type whose dictionary the receiver lacks still compresses without one. Runtimes do it from 256 bytes, never for message types containing a field marked `debug_redact`, and, as always, only when the frame is shorter than the message.

### ZSTD_MESSAGE Payload

The payload is exactly one zstd frame in the magicless format: RFC 8878's frame without the 4-byte Magic_Number, starting at the Frame_Header_Descriptor (libzstd's `ZSTD_f_zstd1_magicless`). In that frame:

- Dictionary_ID is present and names a dictionary the receiver accepts in this direction, or, for a message [without a dictionary](#compression-without-a-dictionary), absent or zero where the receiver accepts ID 0.
- Frame_Content_Size is present, and is at most the max frame size. It is the size of the message.
- Content_Checksum_flag is unset by senders, since the transport already protects the bytes. Receivers accept a checksum and may verify it.
- No bytes follow the frame.

A message under 256 bytes in a single-segment frame (what libzstd writes for small messages) with a dictionary ID under 256 costs 6 bytes on top of the compressed data: 1 for the descriptor, 1 for the ID, 1 for the content size and 3 for the block header.

### Sending Compressed Messages

- A sender chooses each message's dictionary from its configuration (runtimes choose by the message's protobuf type), within the negotiated limits above.
- It sends a ZSTD_MESSAGE only when its payload is shorter than the message, and a MESSAGE otherwise. The choice is per message, so a call can mix both.
- The compression level is the sender's choice; runtimes default to level 1.

### Receiving Compressed Messages

- A receiver checks Frame_Content_Size against the max frame size before decompressing, then decompresses with the dictionary named by Dictionary_ID into a buffer of exactly that size.
- A server accepts any dictionary it holds, and ID 0 if it decodes messages without a dictionary. A client accepts the dictionaries it listed in the call's `accept_dictionaries`, including 0.
- It rejects a payload that is not one frame as described above, names a dictionary it does not accept, fails to decompress, or decompresses to a size other than Frame_Content_Size. On a request stream that is `InvalidArgument`, and on a response stream `Internal`; a content size above the max frame size is `ResourceExhausted` on either. A datagram holding such a payload is dropped whole.
- Decompressed sizes count toward the same limits as MESSAGE payloads: per-call message counts, unary and cumulative body limits, stream read-ahead and datagram queues. Compression therefore never lets more message bytes past a limit than MESSAGE frames would.

### Stream Compression

Each direction of a call may compress its messages with one zstd context that lasts as long as the call, so each message compresses against the direction's earlier ones. On a long stream of similar messages this approaches or beats a trained dictionary without one, and does better still when the context starts from a dictionary. It costs memory for as long as the call lasts, and it lets the compressed size of one message depend on the content of earlier ones, which matters for confidentiality (see [Guards](#stream-compression-guards)).

The messages a direction sends as ZSTD_STREAM_MESSAGE frames, in order, are chunks of a sequence of zstd frames. Other message frames of the direction (MESSAGE, ZSTD_MESSAGE, and datagram messages) do not take part, so a direction can mix them freely. Streams are reliable and ordered, so a receiver always sees chunks in the order they were produced; datagrams are not, so ZSTD_STREAM_MESSAGE never travels in one.

#### Stream Negotiation

| Field                           | Sent                                                    | Meaning                                                                                         |
| ------------------------------- | ------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `RpcRequest.stream_compression` | By a client that implements stream compression          | `ENABLED` or `OPTIMISTIC`: the client decodes ZSTD_STREAM_MESSAGE frames on the response stream |
| `RpcAnswer.stream_compression`  | In answer, by a server that decodes compressed requests | The client may send ZSTD_STREAM_MESSAGE frames on the request stream                            |

1. A client that implements stream compression sets `stream_compression` on its calls to methods that allow it. If the method's responses stream, the server may then send stream-compressed responses, or may not, for instance when short of memory.
2. A server answers only a REQUEST that carries `stream_compression`, so it never holds memory for a client that cannot use it. If the method's requests stream and the server decodes stream-compressed requests on this call, it answers with `stream_compression` set in ANSWER. Unless the call is [optimistic](#optimistic-stream-compression), the client may send stream-compressed requests only after it has received that ANSWER.
3. On a method whose requests the server may stream-compress (its schema sets `COMPRESSION_STREAM` and its requests stream), the server sends any ANSWER it has for the call at dispatch, before the handler runs. A client-streaming handler sends its only response after reading every request, so this is what lets the client learn the answer while it is still uploading. Response headers are unaffected: the handler sends them whenever it would on any other method.
4. A peer never sends ZSTD_STREAM_MESSAGE frames in a direction the other side did not enable on that call.
5. Runtimes enable stream compression only on methods whose schema sets [`COMPRESSION_STREAM`](Getting-Started.md#schema-options). The negotiation is per call; servers keep no state between calls.

The window is fixed: every receiver decodes frames with a window of up to 64 KiB, and no sender uses a larger one.

#### Optimistic Stream Compression

Waiting for the answer costs a round trip, and a client that writes a burst of requests encodes them all before the answer arrives. An optimistic call compresses its requests without waiting: the server either accepts it or refuses it before any application code runs, and the client replays a refused call without stream compression.

1. A client may set `stream_compression` to `OPTIMISTIC` on a call whose method's requests it may stream-compress (step 3 above). It may then send stream-compressed requests from the start of the call, starting frames only from dictionaries in the connection's shared set.
2. After authorizing the REQUEST and finding its route, and before anything else runs for the call (the handler in particular), the server decides. Authorization comes first so that unauthenticated callers can neither probe which methods exist nor make the server reserve memory; it sees only the REQUEST, so it runs again for a replayed call and must have no side effects. Admission checks of the transport itself, such as an HTTP request's, happen before the REQUEST is read and also see a replayed call as a new request. If it decodes stream-compressed requests on this call, it accepts: it sends ANSWER at dispatch with `stream_compression` set, and decodes the call's requests from the start.
3. Otherwise it refuses: a lone STATUS with code `ResourceExhausted` and `refused_stream_compression` set, sent before any ANSWER, after which it processes no request message of the call. It may discard the rest of the request stream rather than stop it, since some peers (Firefox) discard an unread response when their request side is stopped. Every server understands `OPTIMISTIC`, including servers that never decode stream-compressed requests, which refuse every optimistic call. A server rejecting the REQUEST for another reason first (failed authorization, an invalid method path, an unknown method) sends that status instead.
4. A client keeps every request it sends on an optimistic call, before compression, until the call's ANSWER arrives. On a refusal it opens a new call with the same REQUEST, with `stream_compression` set to `ENABLED`, and sends the kept requests and then the rest. `refused_stream_compression` proves that the handler never ran, so this replay never repeats one. It replays a call at most once. A response to an optimistic call that starts with anything other than an ANSWER with `stream_compression` set, or a STATUS, is an `Internal` protocol error.
5. `refused_stream_compression` means nothing on any other STATUS; clients treat such a STATUS as its code alone.

Runtimes:

- **From the first call.** Clients are optimistic on every call to a method whose requests may be stream-compressed, unless they have stopped toward that server. After a refusal, they stop until a later call to the same server gets a `stream_compression` answer; native and browser clients track this per connection, Kotlin per origin.
- **Copies.** A call keeps at most 1 MiB of requests, counted against the client's stream compression budget; a send that would exceed the cap, or finds no room in the budget, waits for the ANSWER. The compressing context is created from the third message as on other calls, and a call without room for it sends per-message frames.
- **Deadlines.** A replayed call has the time remaining from the original deadline, and cancelling either cancels the call.
- **Datagram flows.** A call with a datagram flow is not optimistic, since its replay would need a flow of its own.
- **Budget.** A client whose stream compression is off, or whose budget has no room for a compressing context when the call starts, is not optimistic.

#### ZSTD_STREAM_MESSAGE Payload

```text
size   QUIC variable-length integer: the size of the message
chunk  the zstd data that decompresses to the message
```

- **Message size first.** Unlike a ZSTD_MESSAGE, a chunk declares no content size, so `size` comes first. Receivers check it against every limit before decompressing.
- **Frames.** The chunks of a direction, concatenated in order, are a sequence of magicless zstd frames (`ZSTD_f_zstd1_magicless`). A frame header appears only at the start of a chunk; the direction's first non-empty chunk starts a frame, and so does the first non-empty chunk after one that ended a frame.
- **Frame header.** Single_Segment_flag, Frame_Content_Size_flag and Content_Checksum_flag are unset, so the header is a descriptor, a Window_Descriptor, and an optional Dictionary_ID. The window is at most 64 KiB. A Dictionary_ID, if present, names the dictionary the frame starts from, and must be one the receiver accepts in this direction (as for a [ZSTD_MESSAGE](#receiving-compressed-messages)); a client starts request frames only from dictionaries in the connection's shared set.
- **Whole blocks.** A chunk is whole zstd blocks after any frame header: senders flush after each message (`ZSTD_e_flush`). A block marked Last_Block ends both the chunk and the frame. An empty chunk is an empty message, whatever the frame state: libzstd writes nothing at all for an empty message, not even a frame header.
- **Exactness.** A chunk decompresses to exactly `size` bytes.

#### Sending Stream-Compressed Messages

- A sender may send any message of an enabled direction as a ZSTD_STREAM_MESSAGE, or as one of the other frames. Once a message has passed through the context it cannot be taken back, so there is no free fallback when it does not shrink: incompressible data costs a few bytes per message.
- A sender may end the frame after any message (`ZSTD_e_end`) and start a new one with the next, which forgets the context's history.
- The runtimes end a frame with the message that brings it to 60 KiB of messages. libzstd's streaming buffer wraps once a 64 KiB window has filled, and from then on matches the history in two pieces, which costs a quarter more CPU per message; ending the frame first costs less than 1% in size. A frame started from a dictionary is followed by another started from the same dictionary.
- Runtimes use the full 64 KiB window, and start a direction's context from its negotiated dictionary, if there is one.
- Runtimes do not stream-compress a direction the schema marks unreliable or droppable: its messages mostly travel as datagrams or on message streams, which never use the context, so they neither offer, answer nor compress for it.
- Runtimes allocate a direction's context only from its third message, so short streams cost nothing, and only within a memory budget; see [Operations](Operations-Limits-and-Security.md). On an optimistic call, the server reserves the request direction's decompressing context when it accepts.

#### Receiving Stream-Compressed Messages

- A receiver checks `size` against the max frame size and its other limits before decompressing. It validates the frame header of a chunk that starts a frame, and walks the block headers of every chunk to check that it is whole blocks and to learn whether it ends the frame.
- It then decompresses the chunk with the direction's context and checks that exactly `size` bytes come out. libzstd holds back output that does not fit, so receivers decompress into room for one byte more than `size` and treat that byte appearing as a mismatch.
- A ZSTD_STREAM_MESSAGE in a direction that was not enabled on the call, including the request message of a unary call, is invalid.
- It rejects a payload that breaks any rule above, or that fails to decompress, with `InvalidArgument` on a request stream and `Internal` on a response stream; a `size` above the max frame size is `ResourceExhausted` on either. The context cannot continue after a failure, so a rejected chunk always ends the call.

#### Stream Compression Guards

Compression can leak information through sizes: an attacker who can put chosen data into a compression context and observe compressed sizes can test guesses about a secret in the same context, one byte at a time (the CRIME and BREACH attacks). Metadata, where authorization tokens live, is never compressed, and a context never spans two calls, so different callers never share one. What remains is a single stream that carries attacker-influenced data together with a secret.

- Stream compression is off unless the method's schema sets `COMPRESSION_STREAM`, so the schema author decides which streams it suits.
- Runtimes never send messages whose type contains a field marked `debug_redact` (directly or in a nested message) as ZSTD_STREAM_MESSAGE, FIELD_MESSAGE or ZSTD_FIELD_MESSAGE. Field compression reveals more than zstd does: a reference to a stored value says the field repeats one sent before, so the same guard applies to it.

### Field Compression

Each direction of a call may also encode its messages field by field against the direction's earlier messages. A FIELD_MESSAGE carries one message as its fields' values, each encoded by what the same field held before: an integer as a delta from its previous value, a price as a delta of decimal integers, a repeated string or nested message as a reference to a value sent before. Small structured messages that zstd barely shrinks, such as telemetry, quotes or positions, typically shrink two to three times, for a fraction of zstd's CPU, and the state is small: the limits below bound what a receiver holds to about 250 KiB per direction, and it usually holds a few KiB.

A ZSTD_FIELD_MESSAGE is a FIELD_MESSAGE payload compressed with the direction's zstd context, for messages whose text still compresses after the field encoding. A direction's FIELD_MESSAGE and ZSTD_FIELD_MESSAGE frames share one field state, in order, and its ZSTD_FIELD_MESSAGE and ZSTD_STREAM_MESSAGE frames share one zstd context, in order. Neither frame ever travels in a datagram or on a message stream: a receiver drops a datagram that holds one, and fails a message stream that holds one, as for ZSTD_STREAM_MESSAGE.

The format needs no schema. A message's layout, sent once and referred to after that, says which fields it has and what kind each is, and the receiver numbers fields and nested message types in the order layouts introduce them. The sender decides how each field is encoded and announces every change, so receivers keep no statistics: what they must do is fixed below, and how a sender chooses is up to it.

#### Field Negotiation

| Field                          | Sent                                                          | Meaning                                                                                                                                                                 |
| ------------------------------ | ------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RpcRequest.field_compression` | By a client that implements field compression                 | The client decodes FIELD_MESSAGE frames on the response stream, and ZSTD_FIELD_MESSAGE frames when it also sets `stream_compression`, and would send them once answered |
| `RpcAnswer.field_compression`  | In answer, by a server that decodes field-compressed requests | The client may send FIELD_MESSAGE frames on the request stream, and ZSTD_FIELD_MESSAGE frames when the ANSWER also sets `stream_compression`                            |

1. A client that implements field compression sets `field_compression` on its calls to methods that allow stream compression. If the method's responses stream, the server may then send FIELD_MESSAGE responses from the first, and ZSTD_FIELD_MESSAGE responses when the REQUEST also offers stream compression.
2. A server answers only a REQUEST that carries `field_compression`. If the method's requests stream and the server decodes field-compressed requests on this call, it answers with `field_compression` set in ANSWER, at dispatch as for [stream compression](#stream-negotiation).
3. Field-compressed requests are never optimistic: a client sends them only after an ANSWER with `field_compression` set, since a server that predates field compression would skip the unknown frames. Requests sent before it travel as on any other call, optimistic stream compression included.
4. A peer never sends a FIELD_MESSAGE or ZSTD_FIELD_MESSAGE in a direction the other side did not enable on that call.
5. Runtimes use field compression only on the directions they would stream-compress: methods whose schema sets [`COMPRESSION_STREAM`](Getting-Started.md#schema-options), reliable directions, and message types without a field marked `debug_redact` (see [Guards](#stream-compression-guards)).

#### FIELD_MESSAGE Payload

Integers in a payload are protobuf varints (unsigned LEB128), which receivers accept in any encoding of at most 10 bytes whose value fits 64 bits. `zigzag` maps a 64-bit two's complement integer `n` to `(n << 1) ^ (n >> 63)`; arithmetic on values wraps at 64 bits.

```text
message(t, top) = reference [layout] [announcements] field*
```

- **Reference.** In the direction's message (`top`), the reference's lowest bit says whether announcements follow, and the rest, shifted right by one, is the layout reference `r`; in a nested message the whole varint is `r`. `r = 0` means a new layout of type `t` follows. Otherwise the message has layout `r - 1` of the [layout table](#field-state), which must be of type `t`.
- **Layout.** A count, at most 128, then each field's tag (field number and wire type, as protobuf writes it) in order, repeated fields once per value. The field number is at least 1 and the wire type is 0 (varint), 1 (64-bit), 5 (32-bit) or 2 (length-delimited); a tag of wire type 2 is followed by one byte: 0 for a string, bytes or packed field, 1 for a nested message. Reading a layout introduces its fields' slots and types, then adds it to the layout table.
- **Announcements.** A count, then each announcement's slot number and one byte, the slot's new encoding. They apply in order, after the layout and before the fields. An announcement that names no slot, or an encoding the slot's kind lacks, is invalid.
- **Fields.** Each field of the layout in order: the receiver writes the field's tag, then its value as the field's slot decodes it below, so the message comes out exactly as protobuf wrote it.

The message ends with its last field; a FIELD_MESSAGE payload holds exactly one message and nothing after it.

#### Field State

A direction's state starts empty with its first FIELD_MESSAGE or ZSTD_FIELD_MESSAGE, and is the same on both sides:

- **Types.** Type 0 is the direction's message. A slot of kind message introduces the next type number for its nested messages. At most 64 types.
- **Slots.** A layout entry's slot is the slot of the same type, tag and kind, or else a new one, numbered next. At most 256 slots. A slot has a kind, from its wire type and kind byte (varint, 64-bit, 32-bit, bytes or message), an encoding, and values.
- **Layout table.** The 32 most recent layouts, each with its type. A new layout takes the next position, wrapping around to replace the oldest.
- **Storing.** A new bytes or message slot starts in the stored encoding if fewer than 16 slots store, and in the literal one otherwise. Announcing that a 17th slot stores is invalid.
- **Value tables.** A storing slot keeps its recent values, oldest first, at most 128 values and 4096 bytes. Storing a value first drops the oldest values until both limits leave room for it. A reference names a value by its age: 0 is the newest.

| Kind    | Encodings (announced byte)                                                  | Initial |
| ------- | --------------------------------------------------------------------------- | ------- |
| varint  | 0 raw, 1 delta, 2 delta of deltas, 3 zigzag delta, 4 zigzag delta of deltas | raw     |
| 64-bit  | 0 raw, 1 XOR, `2 + e` decimal with exponent `e`, 0 to 9                     | raw     |
| 32-bit  | as 64-bit                                                                   | raw     |
| bytes   | 0 literal, 1 stored                                                         | above   |
| message | 0 literal, 1 stored                                                         | above   |

An announcement that changes a slot's encoding resets its decimal integer to 0 (64-bit and 32-bit) and empties its value table (bytes and message). An announcement of the encoding the slot already has changes nothing.

#### Field Values

Each slot remembers its previous value `p`, starting at 0, and for varints the previous delta `d` and zigzag delta `z`, starting at 0.

- **Varint.** A varint `c`. Raw: the value is `c`. Delta: `p + unzigzag(c)`. Delta of deltas: `p + d + unzigzag(c)`. Zigzag delta and zigzag delta of deltas: as delta and delta of deltas on `unzigzag` of the values, with `z`, then zigzagged back, for `sint32` and `sint64` fields. After each value `v`, `d = v - p`, `z = unzigzag(v) - unzigzag(p)` and `p = v`, whatever the encoding. The receiver writes `v` as a minimal varint.
- **64-bit and 32-bit.** Raw: the value's 8 or 4 bytes, little-endian. XOR: a control byte, whose high nibble is the count of leading zero bytes and low nibble the count of trailing zero bytes of `x`, then the remaining bytes of `x`, big-endian; the value is `p ^ x`. A control byte of `0x80` (`0x40` for 32-bit) means `x = 0`; leading and trailing counts that leave no byte otherwise, or exceed the width, are invalid. Decimal with exponent `e`: a varint `c`. `c = 1` is followed by the raw value. An even `c` gives the slot's decimal integer `n = n + unzigzag(c >> 1)`, and the value is `n` converted to a binary64, divided by `10^e` in binary64 and, for 32-bit, converted to binary32, every step rounding to the nearest, ties to even. An odd `c` other than 1 is invalid. The receiver writes the value's bytes, little-endian.
- **Bytes.** Literal: a length and that many bytes. Stored: a varint `c`; an odd `c` is followed by `c >> 1` bytes, which the slot stores if there are at most 64; an even `c` is the value of age `c >> 1`. The receiver writes the length as a minimal varint, then the bytes.
- **Message.** Literal: the nested message, `message(type, false)`. Stored: a varint `c`; `c = 0` is followed by the nested message, which the slot stores if it decodes to at most 128 bytes; any other `c` is the value of age `c - 1`. The receiver writes the nested message's length as a minimal varint, then its bytes.

A reference to a value or layout that does not exist is invalid. Messages nest at most 32 deep below the direction's message.

#### ZSTD_FIELD_MESSAGE Payload

The payload of a [ZSTD_STREAM_MESSAGE](#zstd_stream_message-payload), whose chunk decompresses to a FIELD_MESSAGE payload, which then decodes as above. `size` is the size of that FIELD_MESSAGE payload.

#### Sending Field-Compressed Messages

- A sender may send any message of an enabled direction as a FIELD_MESSAGE or ZSTD_FIELD_MESSAGE, or as one of the other frames, which leave the field state as it is. A message that is not exactly as protobuf writes it, with minimal varints and no groups, cannot be reproduced field by field and goes in another frame.
- How a sender chooses its encodings, when it stores, and when it adds zstd is its own decision; it must only stay within the limits above, which it knows as well as the receiver does.
- The runtimes classify length-delimited fields from their values: text is a string, a value that parses as a message is a nested message, and anything else is bytes. They choose a slot's encoding from what each would have cost its recent values, stop storing a slot after 32 misses in a row and start again when its recent values would have hit, and send ZSTD_FIELD_MESSAGE while zstd has been saving bytes, trying again every 32 messages when it has not.

#### Receiving Field-Compressed Messages

- A receiver decodes FIELD_MESSAGE and ZSTD_FIELD_MESSAGE frames in order, as they arrive. Decoded sizes count toward the same limits as MESSAGE payloads.
- Its output is limited to the max frame size: a message that would be larger is rejected as `ResourceExhausted` as soon as decoding passes that size, so a small payload cannot expand without bound.
- It rejects a payload that breaks any rule above with `InvalidArgument` on a request stream and `Internal` on a response stream, as for stream compression, and a frame in a direction that was not enabled the same way. The state cannot continue after a failure, so a rejected payload always ends the call.

## Metadata

Metadata is a map from lowercase ASCII string keys to arbitrary byte values. It appears in three places: request metadata (`RpcRequest.metadata`), response headers (`RpcHeaders.metadata`), and trailing metadata (`RpcStatus.metadata`). Runtime APIs that say "response metadata" mean trailing metadata; response headers have their own API in every runtime.

Limits, applied to each map separately:

| Limit        | Value     |
| ------------ | --------- |
| Entries      | 64        |
| Key length   | 128 bytes |
| Value length | 8 KiB     |
| Total size   | 64 KiB    |

Key rules:

- Keys are normalized to lowercase by call option helpers.
- Keys must use lowercase ASCII letters, digits, `.`, `_`, or `-`.
- Empty keys are invalid.
- The `trevrpc-` prefix is reserved for protocol use.

Metadata is validated by senders, by servers before route lookup, and by clients on receipt. Servers validate request metadata after merging in the [connection metadata](#connection-metadata), so the limits apply to the merged map.

Metadata map ordering is not semantically meaningful. Implementations must not depend on map entry order.

### Connection Metadata

Connection metadata is request metadata that a client sets once for all its calls, such as a bearer token. It crosses each connection in its first calls instead of in every REQUEST, much as HPACK and QPACK keep repeated headers off the wire for gRPC. Neither applies to TrevRPC, whose metadata travels inside the frame stream on every transport.

`ConnectionMetadata` (`RpcRequest.connection_metadata`):

| Tag | Field      | Type                 | Purpose                                             |
| --- | ---------- | -------------------- | --------------------------------------------------- |
| `1` | `id`       | `uint32`             | The set's ID, which the client chooses; never `0`   |
| `2` | `metadata` | `map<string, bytes>` | The set's entries in an offer; empty in a reference |

- **Offer.** `metadata` is not empty. The REQUEST carries the whole of set `id`.
- **Reference.** `metadata` is empty. The call uses set `id`, which the server confirmed on this connection.
- In both, `RpcRequest.metadata` carries only the call's own entries.

Servers keep connection metadata per native QUIC connection, per QMux session (over TLS or WebSocket) and per WebTransport session:

1. On an offer, the server validates the set like request metadata, and stores it. It keeps at most 4 sets per connection: storing a fifth drops the oldest, and storing an ID it holds replaces that set.
2. On an offer or a reference, the server merges the set into the call's metadata. The call's own entry wins for a key both have. Everything after that sees the merged map: validation, the [authorizer](Operations-Limits-and-Security.md#request-metadata-authorization), route lookup, handlers and metrics.
3. A reference to a set the connection does not hold fails the call with `InvalidArgument`.
4. The server confirms a stored offer with `RpcAnswer.connection_metadata` set to its ID, in the call's ANSWER. A call that fails before any response message may end with a lone STATUS, so its offer goes unconfirmed.

On the [ordinary HTTP mapping](#ordinary-http-mapping), servers keep nothing. A proxy may carry many clients' requests on one HTTP connection, so a set stored for it would not belong to one client. An offer there serves its own call and is never confirmed, and every reference is unknown.

Clients:

- A client offers the set on every call until an ANSWER on the same connection confirms it, then refers to it. Calls on different streams reach the server in any order, even over QMux, so a later call's reference could otherwise arrive before the first call's offer. Until the confirmation, each call costs what per-call metadata costs.
- Changing the set gives it a new ID, and the client offers it again. Runtimes number a channel's sets from 1.
- A call carries the set that was current when it started for its whole life, including the replay of a refused optimistic call. It refers to that set only while the set is still the channel's current one: the server may have dropped a replaced set, so a call whose set was replaced since it started offers it in full, and that offer's confirmation does not count.
- A new connection starts with nothing confirmed: after a reconnect, and on each of the connections a Rust channel spreads its calls over.
- A client that cannot tell which calls share a connection offers on every call. The Kotlin client over Cronet does.

Connection metadata is never compressed, like all metadata.

## Status Codes

TrevRPC uses canonical status codes with numeric values matching gRPC:

| Code                 | Value |
| -------------------- | ----- |
| `Ok`                 | 0     |
| `Cancelled`          | 1     |
| `Unknown`            | 2     |
| `InvalidArgument`    | 3     |
| `DeadlineExceeded`   | 4     |
| `NotFound`           | 5     |
| `AlreadyExists`      | 6     |
| `PermissionDenied`   | 7     |
| `ResourceExhausted`  | 8     |
| `FailedPrecondition` | 9     |
| `Aborted`            | 10    |
| `OutOfRange`         | 11    |
| `Unimplemented`      | 12    |
| `Internal`           | 13    |
| `Unavailable`        | 14    |
| `DataLoss`           | 15    |
| `Unauthenticated`    | 16    |

Unknown numeric status codes map to `Unknown`.

## Timeouts

Clients can set per-call timeouts. The runtime sends the relative timeout in `RpcRequest.timeout_nanos` and also enforces the local timeout.

`timeout_nanos = 0` means no wire timeout. Non-zero values are relative durations measured from the server receiving the request. Servers derive request context deadlines from that duration. Locally exceeded deadlines map to `DeadlineExceeded`.

Implementations must reject timeout values that cannot be represented by their local deadline type instead of wrapping or truncating them.

## Priority

Every call has its own stream, and a sender schedules the data of its streams by priority. `RpcPriority` (`RpcRequest.priority`) carries how the client ranks the call against its other calls on the connection, with the meaning of the urgency and incremental parameters of [RFC 9218](https://www.rfc-editor.org/rfc/rfc9218#section-4):

| Tag | Field         | Type              | Purpose                                                                                                  |
| --- | ------------- | ----------------- | -------------------------------------------------------------------------------------------------------- |
| `1` | `urgency`     | `optional uint32` | From `0`, most urgent, to `7`, least urgent; absent means `3`. Receivers treat values above `7` as `7`   |
| `2` | `incremental` | `bool`            | The call's messages are useful as they arrive, so it shares bandwidth with incremental calls of its rank |

- Priority is advisory. It only orders data a sender has queued: it never holds data back while a connection has room, and never changes flow control. A peer may ignore it.
- Senders write `urgency` whenever they write `priority`, even when it is `3`.
- A call without `priority` is scheduled as urgency `3`, incremental, which is round robin with the other calls of that rank. A call that sets `priority` and leaves `incremental` out is not incremental, as in RFC 9218.
- The client applies the priority to its request stream, and the server to its response stream. A server handler may change its response priority while it runs, and the client may change the call's priority with [priority updates](#priority-updates); either change applies to data not yet sent.
- At one urgency, a sender sends non-incremental calls one at a time, ahead of the incremental calls, which share what is left in turns. Non-incremental calls go in the order the sender prioritised them, or in stream order where its QUIC stack decides, which comes to the same for calls that keep their first priority.
- A server without a priority in the REQUEST may apply its method's schema default to the response stream.
- Schemas can give a method a default priority with the `priority` field of `trevrpc.method`; see `proto/trevrpc/options.proto`. A per-call option overrides it.

Mapping onto transports:

- **Native QUIC, HTTP/3 and WebTransport:** the sender sets its QUIC stream's priority, where its QUIC stack has one. A stack whose stream priority is a single integer sent highest first, such as quinn or a browser's WebTransport `sendOrder`, takes `(3 - urgency) × 2^24` for an incremental call. A non-incremental call adds a value from `1` to `2^24 - 1` that decreases with each non-incremental call the sender prioritises on the connection, wrapping after `2^24 - 1` of them. A stream left at the stack's default of `0` therefore ranks as urgency `3`, incremental.
- **QMux:** the QMux sender chooses which stream's STREAM frames go next by the same rules. Over TCP this is the only scheduling there is.
- **HTTP/3 clients without access to their stream**, such as Cronet, also send RFC 9218's `Priority` request header, which the server's HTTP/3 stack may apply before it reads the REQUEST.
- **The ordinary HTTP mapping over HTTP/1.1 and HTTP/2** ignores priority.

### Priority Updates

A client changes the priority of a call while it runs with a PRIORITY_UPDATE frame on the request stream. Its payload is an `RpcPriority`, read as `RpcRequest.priority` is: an absent `urgency` is `3`, urgencies above `7` count as `7`, and an absent `incremental` makes the call not incremental. To return a call to the default of a call without `priority`, a client sends urgency `3`, incremental.

- A client sends PRIORITY_UPDATE at any point after REQUEST until it ends the request side, before any DATAGRAM_COUNT or STREAM_COUNT, and applies the new priority to its own request stream and request message streams as it sends the frame.
- A server applies it to the response stream and the call's response message streams as it reads the frame, to the data not yet sent. It reads the frame in order with the request messages, so on a call whose requests stream, an update can wait behind request messages the handler has not read yet. Like a skipped frame, a PRIORITY_UPDATE counts toward the cumulative request stream byte limit, header and payload, so updates cannot keep a request stream busy for free.
- The latest change wins. A PRIORITY_UPDATE replaces the priority that the REQUEST carried, or the route's default, and the priority a handler set, and a handler's later change replaces the client's. A handler that reads the client's priority gets the latest one the server read.
- A server-streaming call has nothing left to send after its MESSAGE but updates. A client that may reprioritize one holds back the request FIN and sends it when the response ends; the server dispatches the call at its MESSAGE and stops the request side after its STATUS (see [Request Stream](#request-stream) and [Termination](#termination)). A unary client sends FIN with the MESSAGE and no updates, since its response is a single message. On a client-streaming or bidirectional call, updates end with the request side.
- Clients send updates only where the server schedules the response stream itself: native QUIC, WebTransport and QMux. On the ordinary HTTP mapping a client sends FIN with the MESSAGE of a server-streaming call, as the server's HTTP stack schedules the stream there.
- Updates are advisory: a server may ignore them, and one that cannot reach its stream's priority does. A PRIORITY_UPDATE whose payload does not decode is a protocol error, `InvalidArgument`, as is one after a DATAGRAM_COUNT or STREAM_COUNT. On a response stream PRIORITY_UPDATE is not allowed.

## Extensions

Unknown frames are skipped and unknown protobuf fields are ignored, so purely advisory additions need no coordination. Anything else that changes how a peer must interpret the stream (a new frame that carries data, a different message encoding) must be negotiated per RPC, the way compression and connection metadata are:

1. The client announces the feature in a new `RpcRequest` field. Servers that predate it ignore the field.
2. A server that accepts it says so in a new `RpcAnswer` field, which makes it send ANSWER. Clients that predate it never asked, so never see one.
3. A peer uses the feature only after the other side announced or accepted it.

[Datagram messages](#datagram-messages), [compressed messages](#compressed-messages), [stream compression](#stream-compression) and [connection metadata](#connection-metadata) are part of wire version 1, which every receiver implements. [Message streams](#message-streams) and [field compression](#field-compression) are negotiated per call, so a runtime may implement them later than the rest.

## Golden Vectors

Shared golden vectors live in `testdata/wire-golden-vectors.txt`. The Go, JavaScript, Kotlin, Python, and Rust runtime tests consume this fixture to lock payload and frame bytes for every frame type, and to check that each runtime's frame reader yields the same known frames from shared byte streams, including grease, unknown types, and non-minimal varints.

The fixture format is intentionally simple (values are hex; an empty value is zero bytes):

```text
name.payload = frame payload
name.frame   = complete frame as a conforming sender writes it
name.stream  = byte stream a conforming receiver must accept
name.frames  = known frames read from name.stream, as type:payload, comma separated
```

Compression entries (`zstd-golden-vectors.txt`) hold a dictionary and its fingerprint, the negotiation fields of REQUEST and ANSWER, ZSTD_MESSAGE payloads with the messages they decode to, sequences of ZSTD_STREAM_MESSAGE payloads with theirs, and payloads a conforming receiver must reject. They lock decoding only: encoders may produce different, equally valid frames, so senders are not checked against fixed compressed bytes.

Field compression entries (`fields-golden-vectors.txt`) hold sequences of FIELD_MESSAGE payloads, each one direction of a call, with the messages they decode to; sequences of ZSTD_FIELD_MESSAGE payloads with theirs; and directions whose last payload a conforming receiver must reject. Like the compression entries, they lock decoding only.

DATAGRAM_COUNT entries (`datagram_count.*`) are frames like the others, and the streams `stream.datagram_count_request` and `stream.datagram_count_response` place one where the grammar allows it, with a non-minimal count in the latter. Receivers yield DATAGRAM_COUNT in `name.frames` as `7:` and its payload, whether or not they surface it to their callers. STREAM_COUNT entries (`stream_count.*`, `stream.stream_count_*`) are the same, as `8:`. PRIORITY_UPDATE entries (`priority_update.*`) are frames like the others, and the streams `stream.priority_update_*` place them on a server-streaming and a bidirectional request stream, as `9:`.

Message stream entries (`message_stream.*`) are not frames either; each is a whole unidirectional stream from the stream type to FIN. `name.flow` is the flow ID as a hex integer and `name.message` the message, and `name.charge`, also a hex integer, what the stream costs against the call's cumulative limit: a receiver must accept it with exactly that much of the limit left and, unless it is 0, reject it with `ResourceExhausted` with one byte less. `name.stream` is the message stream a conforming sender writes for them, and `name.received` one a conforming receiver must decode to them, with unknown frames and non-minimal varints. `name.invalid` is a message stream a conforming receiver must reject as a protocol error, and `name.ignored` a unidirectional stream it must ignore. The Go, JavaScript, Python, Rust and Erlang tests check them; Kotlin skips them, since Cronet has no unidirectional streams.

Datagram entries (`datagram.*`) are not frames. `name.flow` is the flow ID as a hex integer and `name.messages` the messages, comma separated (an empty value means none). `name.datagram` is the datagram payload a conforming sender writes for them, and `name.received` a payload a conforming receiver must decode to them. The Go, JavaScript, Rust and Erlang tests check both.

## Compatibility Policy

Wire compatibility is defined by frame type numbers, the frame header encoding, protobuf field numbers, protobuf wire types, enum numeric values, and the semantics documented here.

Compatible changes may add advisory frame types, add optional fields with new tag numbers, add new status codes that old peers safely map to `Unknown`, or add negotiated extensions. Every feature described here, including datagram messages, compressed messages, connection metadata and the ANSWER frame, belongs to version 1 as first released. Before that release required features could be added and field numbers changed without a new version; after it they cannot. Incompatible changes include reusing frame types or tags, changing existing field types, changing existing enum values, changing the frame header encoding, changing `timeout_nanos` semantics, or requiring peers to understand a new frame or field without negotiating it.

Servers of TrevRPC 1.14 and earlier read the FIN of a server-streaming call before they dispatch it, so a call whose client holds back its FIN to send [priority updates](#priority-updates) waits there until their initial request timeout fails it. Clients that send priority updates need servers that implement them.

Incompatible changes require a new wire version, which means new negotiation identifiers (see [Wire Version](#wire-version)). Rolling upgrades should introduce additive changes first, deploy readers that tolerate the new fields, and only then deploy writers that depend on them.
