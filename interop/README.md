# Interop

Cross-runtime interoperability tests. Every server is exercised by every client
over every transport that client speaks. QUIC is the primary transport; each
client also has a TCP fallback for networks that block UDP.

| Client                   | Primary transport | TCP fallback        | Servers          |
| ------------------------ | ----------------- | ------------------- | ---------------- |
| Go                       | native QUIC       | QMux over TLS       | Go, Rust, Erlang |
| Rust                     | native QUIC       | QMux over TLS       | Go, Rust, Erlang |
| Erlang                   | native QUIC       | QMux over TLS       | Go, Rust, Erlang |
| JavaScript (Chromium)    | WebTransport      | QMux over WebSocket | Go, Rust, Erlang |
| JavaScript (Firefox)     | WebTransport      | QMux over WebSocket | Go, Rust, Erlang |
| Python                   | native QUIC       | QMux over TLS       | Go, Rust, Erlang |
| Swift                    | native QUIC       | QMux over TLS       | Go, Rust, Erlang |
| Swift (iOS Simulator)    | native QUIC       | QMux over TLS       | Go, Rust, Erlang |
| Kotlin (Cronet, Android) | HTTP/3            | HTTP/2              | Go, Rust, Erlang |
| JavaScript (Safari)      | WebTransport      | QMux over WebSocket | Go, Rust, Erlang |

The Erlang runtime serves native QUIC, QMux over TLS, WebTransport, QMux over WebSocket and the
HTTP mapping over HTTP/3 and HTTP/2, and calls native QUIC and QMux over TLS, as the Go and Rust
runtimes do. Browsers reach it over every lane, the app lanes' page coming from its HTTP fallback,
and the Android client over HTTP/3 and HTTP/2. Its server runs every scenario but
`editions` and `early-data`, `validation` included, with `trevrpc_protovalidate`, and its client
runs every scenario but `editions`: gpb cannot represent editions files, so the Erlang generator
refuses `editions.proto`, and erlang_quic drops some 0-RTT datagrams (see
[Partial runtimes](#partial-runtimes)).

The Python client calls native QUIC and QMux over TLS, falling back from one to the other, and runs
every scenario.

The Swift client calls native QUIC and QMux over TLS, falling back from one to the other, and runs
every scenario: on Linux in the packaged matrix, and in the iOS Simulator in the `ios` workflow.

`run.py` drives the desktop matrix. `nix run .#trevrpc-interop` runs it with the
packaged Go, Rust and Erlang servers and clients and, on Linux, Chromium and Firefox,
unless the command line names any `--server`, `--client`, or `--browser`, which
then replace all three. `nix flake check` runs that default matrix. CI runs the Android client on an emulator because it needs
KVM (once over HTTP/3 and once over HTTP/2 with QUIC disabled), runs Safari
on macOS through `safaridriver` (not Playwright's WebKit, whose builds decide on
their own whether to expose WebTransport), and runs the Swift client, built by Xcode, in the
iOS Simulator through `simctl spawn` as the `ios` client. Every Safari and iOS cell must pass
against every server.

Each cell's output is printed as it finishes and kept in `CELL.log` under
`--out`. A run that fails ends with a summary of every failed cell and the lines
that explain it (its `fail` lines, browser errors, timeouts, or whatever a
crashing client printed), so the reason survives logs cut to their last lines,
as CI and Nix print them.

### Partial runtimes

A runtime that does not implement every transport or scenario yet takes part in
what it does, and what it skips is reported, never counted as passed:

- A server leaves the ports of the transports it does not serve out of its
  readiness line, and `run.py` skips the cells that need them.
- A server that supports only some scenarios lists them in its readiness line,
  and `run.py` passes that list to native and browser clients as `--scenarios`,
  so they skip the rest.
- A client given a transport it does not speak exits `77`, and its cell is
  skipped.
- A client prints `skip <name>: <reason>` for each scenario it does not run.

Only the cells of runtimes named with `--may-skip` (a client, browser or server
name) may skip; a skipped cell or scenario anywhere else fails the run, so a
regression in a complete runtime cannot pass as a skip. Neither the packaged matrix nor the
`safari`, `ios` and `android` workflows pass it, as every runtime runs every cell. The Android
runner takes a `--may-skip` of its own, which lets it skip only the scenarios the server leaves
out of its readiness line.

One exemption holds without `--may-skip`, for as long as it is listed in `SCENARIO_EXEMPTIONS` in
[`harness.py`](harness.py): the Erlang runtime may skip the `editions` scenario, as a server or as
a client, because gpb cannot represent editions files, so `protoc-gen-trevrpc-erlang` refuses
[`editions.proto`](proto/editions.proto) ([#1111](https://trev.zip/llc/TrevRPC/issues/1111)). Its server leaves `editions` out of the scenarios in its
readiness line, so every client skips it against that server, and its client prints
`skip editions: <reason>`. The exemption is exactly that: the cells whose client or server is named
`erlang` may skip `editions` and no other scenario, and every other runtime skipping `editions`, in
any cell, fails the run. Its skips never count as passed silently: the run's summary marks each
as `(exempt)` and states the exemption with its reason, and the runner's closing line says so.
The Android runner applies the same exemption when it is given the server's runtime with
`--server-runtime erlang`, as the `android` workflow does for every server; without it, or for any
other runtime, a scenario the server leaves out fails the run. Removing the exemption takes
deleting its entry in `harness.py`, once the Erlang runtime serves and calls `EditionsEcho`, and
then putting `editions` back in `server_scenarios` of the Erlang server and replacing its
client's `unsupported` entry with the scenario.

A second exemption is narrower: Erlang servers, but not the Erlang client, may skip `early-data`.
erlang_quic 3.4.0 drops a 0-RTT datagram that arrives right behind the connection's Initial
([#1181](https://trev.zip/llc/TrevRPC/issues/1181)), as quic-go sends one now and then, so an early
call can reach an Erlang server only after the handshake, and the cell fails at random. The Erlang
server serves `EarlyDataEcho` but leaves `early-data` out of its readiness line, so every client
skips it against that server, while the Erlang client runs it against the other servers. A
readiness line lists scenarios for every lane at once, so this also skips the Erlang server's
QMux, fallback, browser and Android cells, whose `late` call would pass. Removing
the exemption takes a release of erlang_quic that fixes #1181, then deleting the entry in
`harness.py` and putting `early-data` back in `server_scenarios` of the Erlang server.

Every run that skipped
anything ends with a summary of the skipped cells and of the passing cells that
skipped scenarios, and says which runtimes those skips were allowed for, and which exempt skips
there were, instead of that every cell passed.

## Cells

`run.py` runs one cell per client, server, and transport (`X` is a native client: Go, Rust,
Erlang, Python or Swift; `B` a browser; `S` a server):

| Cell                      | Client  | Transport                                                                                       |
| ------------------------- | ------- | ----------------------------------------------------------------------------------------------- |
| `X-to-S`                  | Native  | QUIC, compressing with the interop dictionary, `early-data` resuming through the relay          |
| `X-qmux-to-S`             | Native  | QMux over TLS on the server's TCP port, compressing with the interop dictionary                 |
| `X-fallback-to-S`         | Native  | `auto`, with the QUIC address pointing at UDP port 24999, which nothing answers: must fall back |
| `B-webtransport-to-S`     | Browser | WebTransport                                                                                    |
| `B-websocket-to-S`        | Browser | QMux over WebSocket (`wss://`)                                                                  |
| `B-fallback-to-S`         | Browser | `auto`, with the WebTransport URL pointing at UDP port 24999: must fall back to WebSocket       |
| `B-app-webtransport-to-S` | Browser | WebTransport, from a page the server serves through its HTTP fallback (over HTTP/3 in Chromium) |
| `B-app-websocket-to-S`    | Browser | QMux over WebSocket, from a page the server serves through its HTTP fallback over HTTP/2        |

Every server holds the interop compression dictionary: the `dict.d1` dictionary of
[`testdata/zstd-golden-vectors.txt`](../testdata/zstd-golden-vectors.txt), which `run.py` writes to a
file and passes as `--dictionary`, for the message types `trevrpc.interop.v1.EchoRequest` and
`trevrpc.interop.v1.EchoResponse`. The native QUIC and QMux cells, the browser webtransport,
websocket and app-webtransport cells, and the Android client pass it to the client too, so their
calls negotiate it and compress every message that shrinks (see
[Compressed Messages](../wiki/Protocol-and-Wire-Format.md#compressed-messages)). The native
fallback cells and the browser fallback and app-websocket cells hold no dictionary and get
uncompressed messages from the same servers.

`--browser-lanes webtransport,websocket,fallback,app-webtransport,app-websocket` selects
which browser lanes run (default: all five); each browser cell is named after its
lane, `B-<lane>-to-S`. Each cell asserts the transport it actually used
(`--expect-transport`), so a cell fails if it connects over the wrong
transport.

The app lanes check that one port serves both a web application and TrevRPC.
`run.py` writes the interop page with `trevrpc-interop-browser --write-page`,
starts each server with `--web-root` on that directory, and has the browser load
the page from the server. The scenarios then run from the server's own origin, to
its WebTransport or WebSocket endpoint.

`B-app-webtransport-to-S` loads the page over HTTP/3 from the server's UDP port in
Chromium, and `B-app-websocket-to-S` over HTTP/2 from its TCP port, as on a network that blocks
UDP. Both assert the protocol (`--page-protocol`). Chromium uses HTTP/3 only when
it trusts the certificate by its public key and is forced to use QUIC for the
origin: it ignores `Alt-Svc` from a connection with certificate errors. Firefox
does not use HTTP/3 with an overridden certificate, so both of its app lanes load
over HTTP/2. Safari's app lanes do not assert a protocol.

## Service

[`proto/interop.proto`](proto/interop.proto) defines `trevrpc.interop.v1.Echo`.
Servers implement it exactly as follows.

| Method         | Behavior                                                                                                                                                                                                                     |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Unary`        | If `fail_code != 0`, fail with status `fail_code` / `fail_message`. Otherwise respond `{message: request.message + suffix, index: 0}`, where `suffix` is the UTF-8 value of request metadata key `interop-suffix`, or empty. |
| `ClientStream` | Read requests until EOF. If a request has `fail_code != 0`, fail immediately with that status. At EOF respond `{message: concatenation of every request.message, index: number of requests}`.                                |
| `ServerStream` | Send `count` responses `{message: request.message, index: i}` for `i` in `0..count`. Then end with status `fail_code` / `fail_message` if `fail_code != 0`, otherwise `OK`.                                                  |
| `Bidi`         | For the `i`-th request: if `fail_code != 0`, end with that status; otherwise send `max(count, 1)` responses `{message: request.message, index: i}`. End with `OK` at request EOF.                                            |

Every failure of `Echo` with `fail_code` 8 (`RESOURCE_EXHAUSTED`) also carries a
[`google.rpc.RetryInfo`](../wiki/Operations-Limits-and-Security.md#rate-limiting) status detail
whose `retry_delay` is `{seconds: 1, nanos: 500000000}`, so that every client reads a retry delay
from every server. A failure with any other code has no details.

[`proto/unreliable.proto`](proto/unreliable.proto) defines
`trevrpc.interop.v1.UnreliableEcho`, whose one method marks both directions
`DELIVERY_UNRELIABLE` (see [Delivery](../wiki/Protocol-and-Wire-Format.md#delivery)),
and `trevrpc.interop.v1.DroppableEcho`, whose one method marks both directions
`DELIVERY_DROPPABLE`, so that its messages travel on
[message streams](../wiki/Protocol-and-Wire-Format.md#message-streams).
It is a separate file so the gRPC baseline, which compiles only `interop.proto`,
needs no TrevRPC options. Both files import from the include roots
`interop/proto` and `proto`.

| Method                | Behavior                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `UnreliableEcho.Bidi` | For each request, send `count` responses `{message: request.message, index: i}` for `i` in `0..count`, as the request arrives. At request EOF end with `OK` and trailing metadata `interop-received` (the number of requests received) and `interop-datagrams-received` (how many of them arrived as datagrams), both as decimal strings.                                                                                                                                                                                                                                                                                                                                                                                                          |
| `DroppableEcho.Bidi`  | For each request, if `supersede` is set, first supersede the responses still being written: only those whose group is below `supersede_before_group`, or whose layer is `supersede_from_layer` or higher, when either is non-zero, and every one otherwise; then send `count` responses `{message: request.message, index: i}` for `i` in `0..count`, as the request arrives, each with the message options `{group: request.group, layer: request.layer}`, and with `request.urgency` as their own urgency when it is set. At request EOF end with `OK` and trailing metadata `interop-received` (the number of requests received) and `interop-message-streams-received` (how many of them arrived on message streams), both as decimal strings. |

[`proto/compressed.proto`](proto/compressed.proto) defines
`trevrpc.interop.v1.CompressedEcho`, whose methods allow
[stream compression](../wiki/Protocol-and-Wire-Format.md#stream-compression)
(`COMPRESSION_STREAM`) or
[compression without a dictionary](../wiki/Protocol-and-Wire-Format.md#compression-without-a-dictionary)
(`COMPRESSION_MESSAGE`), in a separate file for the same reason, and
`trevrpc.interop.v1.RefusingEcho`, whose schema allows it too but which servers
register by hand without stream compression, as a server built from a schema
without `COMPRESSION_STREAM` would. Servers therefore refuse every
[optimistic](../wiki/Protocol-and-Wire-Format.md#optimistic-stream-compression)
call to it, and clients must replay the call.

| Method                        | Behavior                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CompressedEcho.Bidi`         | As `Echo.Bidi`, and its `OK` status carries trailing metadata `interop-stream-compressed-received`: how many requests arrived as ZSTD_STREAM_MESSAGE, FIELD_MESSAGE or ZSTD_FIELD_MESSAGE frames, as a decimal string. A server that implements [field compression](../wiki/Protocol-and-Wire-Format.md#field-compression) also sends `interop-field-compressed-received`: how many of them were FIELD_MESSAGE or ZSTD_FIELD_MESSAGE frames. |
| `CompressedEcho.ClientStream` | As `Echo.ClientStream`, and its `OK` status carries trailing metadata `interop-stream-compressed-received` as `CompressedEcho.Bidi`'s does.                                                                                                                                                                                                                                                                                                  |
| `CompressedEcho.Unary`        | As `Echo.Unary`, allowing compression without a dictionary, for the load benchmarks.                                                                                                                                                                                                                                                                                                                                                         |
| `CompressedEcho.Plain`        | Echo `{text}` back, ending with `OK` and trailing metadata `interop-plain-compressed-received`: `1` if the request arrived as a ZSTD_MESSAGE without a dictionary, `0` otherwise.                                                                                                                                                                                                                                                            |
| `RefusingEcho.ClientStream`   | As `Echo.ClientStream`, registered without stream compression.                                                                                                                                                                                                                                                                                                                                                                               |

[`proto/validated.proto`](proto/validated.proto) defines
`trevrpc.interop.v1.ValidatedEcho`, whose request type carries
[`buf.validate`](https://github.com/bufbuild/protovalidate) rules: `message` must not be empty
(`string.min_len`), and a CEL rule, `message.not_forbidden`, rejects the message `"forbidden"`. It
imports `buf/validate/validate.proto`, of which `proto/buf/validate` holds a copy (protovalidate
v1.2.2). Servers check its requests with protovalidate before the handler runs (see
[Request Validation](../wiki/Go-Guide.md#request-validation)), so a request that breaks a rule
fails with `InvalidArgument` and a `buf.validate.Violations` status detail. It is a separate file
for the same reason as `unreliable.proto`.

| Method                       | Behavior                                                                                                              |
| ---------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `ValidatedEcho.Unary`        | Respond `{message: request.message, index: 0}`.                                                                       |
| `ValidatedEcho.ClientStream` | Read requests until EOF, then respond `{message: concatenation of every request.message, index: number of requests}`. |

[`proto/validation_bench.proto`](proto/validation_bench.proto) defines
`trevrpc.interop.v1.ValidationBench`, which the load benchmarks call to measure what validation
costs (see [`bench/README.md`](../bench/README.md#validation)). Its request types `BenchRequest`,
`StandardBenchRequest` and `CelBenchRequest` have the same fields; the first has no rules, the
second standard rules, and the third the same standard rules and two CEL rules. Servers check
them as they check `ValidatedEcho`'s, and answer every method as the `ValidatedEcho` method of
its shape: its unary methods (`Unary`, `StandardUnary`, `CelUnary`) as `ValidatedEcho.Unary`, and
its client-streaming methods (`ClientStream`, `StandardClientStream`, `CelClientStream`) as
`ValidatedEcho.ClientStream`. No interop scenario calls it.

[`proto/editions.proto`](proto/editions.proto) defines `trevrpc.interop.v1.EditionsEcho`, in an
edition 2024 file, so that every runtime reads and writes the wire format editions give: a string
with explicit presence (the editions default), an `int32` with implicit presence, a message field
and a repeated message field with delimited (group) encoding, a packed and an expanded repeated
`int32`, and an open and a closed enum. The enums hold only numbers they declare. Open and closed
enums differ in decoding a number the enum doesn't declare, which a closed enum keeps out of its
field, as an unknown field, but protobuf-go, whose messages the Go runtime uses, treats every enum
as open ([Enum Behavior](https://protobuf.dev/programming-guides/enum/#go)), so this is left to
each runtime's own tests, such as `Closeds` in the JavaScript plugin's `codec_editions.proto`. It is a separate file for the same reason as
`unreliable.proto`. The Erlang runtime, whose gpb messages cannot represent editions yet, neither
serves nor calls it (see [Partial runtimes](#partial-runtimes)).

| Method               | Behavior                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `EditionsEcho.Unary` | Respond with what the request held, changed so that a field the server failed to read cannot come back unchanged: `text_present` whether `text` was present; `text` the request's `text`, set only when it was present; `count` the request's `count` plus one; `point` the request's `point` with `x` and `y` swapped, set only when it was present; `packed` the request's `expanded` values and `expanded` its `packed` values; `open_level` and `closed_level` the request's, each set only when present; `points` the request's `points` in reverse order. |

[`proto/early_data.proto`](proto/early_data.proto) defines `trevrpc.interop.v1.EarlyDataEcho`, whose
one method sets the [`early_data`](../wiki/Connection-Lifecycle.md#tls-resumption-and-0-rtt) method
option, so that it may run from 0-RTT early data. Servers accept early data on native QUIC for it,
and every other call waits for the handshake, as always. It is a separate file for the same reason as
`unreliable.proto`.

| Method                | Behavior                                                                                                                                                                                                                                                             |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `EarlyDataEcho.Unary` | Respond `{message: request.message, index: 0}`, ending with `OK` and trailing metadata `interop-early-data`: `1` if the call ran from 0-RTT early data, before the handshake of its connection completed, as the server's handler context reports it, `0` otherwise. |

Every method also handles headers: when request metadata key `interop-header`
is present with value `v`, the server sends response headers
`{interop-header: v}` before its first response message, and its `OK` status
carries trailing metadata `{interop-trailer: v}`. Without that key the server
sends no headers and no trailing metadata.

`Echo.Unary` also names the transport the call arrived over: when request
metadata key `interop-transport` is present, with any value, its `OK` status
carries trailing metadata `interop-transport` with the transport's name, as the
server's handler context reports it: `quic` (native QUIC), `qmux` (QMux over
TLS), `http3`, `http2`, `webtransport`, or `websocket` (QMux over WebSocket).

`Echo.Unary` also reads back the call's [priority](../wiki/Protocol-and-Wire-Format.md#priority):
when request metadata key `interop-priority` is present, with any value, its `OK` status carries
trailing metadata `interop-priority` with the priority the REQUEST carries, as the server's handler
context reports it: `u=<urgency>`, followed by `, i` when the call is incremental, or `none` for a
request without a priority.

`Echo.ServerStream` and `Echo.Bidi` also read back [priority updates](../wiki/Protocol-and-Wire-Format.md#priority-updates):
when request metadata key `interop-priority-update` is present with value `T`, they report the
call's priority as the handler reads it, in the same form, which is the latest priority the client
sent, in its REQUEST or in a PRIORITY_UPDATE. `Echo.ServerStream` then ignores its request's fields:
it sends `{message: <the priority>, index: 0}`, waits until the priority reads `T`, for at most 5
seconds, and sends `{message: <the priority then>, index: 1}` and `OK`. `Echo.Bidi` also ignores its
requests' fields, and answers each request with one `{message: <the priority as it read the request>, index: <the request's position>}`,
without waiting, since a PRIORITY_UPDATE arrives in order with the requests, and ends with `OK` once
the requests end.

## Scenarios

Clients run these in order, each with a 10 second deadline. `run.py` gives a
client run 120 seconds in all; one still running then gets `SIGQUIT`, on which a
Go client prints every goroutine's stack to its log, and its process group is
killed 5 seconds later.

| Name                    | Call                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Expected                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `unary`                 | `Unary {message: "hello"}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | `{message: "hello", index: 0}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `unary-metadata`        | `Unary {message: "hello"}` with metadata `interop-suffix: "!"`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `{message: "hello!"}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `unary-error`           | `Unary {fail_code: 5, fail_message: "missing"}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | status `NotFound` (5), message `"missing"`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `unary-retry-delay`     | `Unary {fail_code: 8, fail_message: "slow down"}`, then `Unary {fail_code: 5, fail_message: "missing"}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `ResourceExhausted` (8) `"slow down"` whose retry delay is 1.5 s; then `NotFound` (5) `"missing"` with no retry delay                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `unary-large`           | `Unary {message: "x" × 1048576}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | same 1 MiB message echoed                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `client-stream`         | `ClientStream` sending `"a"`, `"b"`, `"c"`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | `{message: "abc", index: 3}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `server-stream`         | `ServerStream {message: "s", count: 3}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `("s", 0)`, `("s", 1)`, `("s", 2)`, then `OK`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `server-stream-error`   | `ServerStream {message: "s", count: 2, fail_code: 9, fail_message: "stop"}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `("s", 0)`, `("s", 1)`, then `FailedPrecondition` (9) `"stop"`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `bidi`                  | `Bidi` sending `"1"`, `"2"`, `"3"`, awaiting each echo before the next send, then closing the send side                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `("1", 0)`, `("2", 1)`, `("3", 2)`, then `OK`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `bidi-error`            | `Bidi` sending `"1"` (await its echo), then `{fail_code: 10, fail_message: "abort"}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `("1", 0)`, then `Aborted` (10) `"abort"`; the second send may fail with the same status, since the server can end the call first                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `unary-headers`         | `Unary {message: "hello"}` with metadata `interop-header: "h"`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `{message: "hello"}`, headers `{interop-header: "h"}`, trailing metadata `{interop-trailer: "h"}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `server-stream-headers` | `ServerStream {message: "s", count: 2}` with metadata `interop-header: "h"`; read headers before the first message                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | headers `{interop-header: "h"}`, `("s", 0)`, `("s", 1)`, then `OK` with trailing metadata `{interop-trailer: "h"}`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `unreliable`            | `UnreliableEcho.Bidi` sending `{message: "0", count: 1}` … `{message: "49", count: 1}` without waiting, then, once the first response arrived, `{message: <4096 characters>, count: 1}`, then closing the send side; read every response until the status                                                                                                                                                                                                                                                                                                                                                                                                                           | `OK`; every response message is one that was sent, at most once; the 4096-byte echo is present. On a reliable transport (QMux, WebSocket, HTTP/3 and HTTP/2 from Cronet): all 51 responses, `interop-received: 51`, `interop-datagrams-received: 0`. On native QUIC and WebTransport: `interop-received` between 1 and 51 and `interop-datagrams-received` at least 1                                                                                                                                                                                                                                                                                                                                                                                                  |
| `droppable`             | `DroppableEcho.Bidi` sending `{message: "first", count: 1}` and awaiting its response; then `{message: <16384 characters>, count: 1}` twenty times without waiting; then superseding the requests; then `{message: "last", count: 3, supersede: true}`, then closing the send side; read every response until the status                                                                                                                                                                                                                                                                                                                                                            | `OK`; every response is one that was sent (its message one of the requests', its index below that request's `count`), at most once; `("first", 0)` and `("last", 0)`, `("last", 1)`, `("last", 2)` are present, since the server sends those after the supersede that could drop them. On a reliable transport (QMux, WebSocket, HTTP/3 and HTTP/2 from Cronet): all 24 responses, `interop-received: 22`, `interop-message-streams-received: 0`. On native QUIC and WebTransport: `interop-received` between 2 and 22 and `interop-message-streams-received` at least 1                                                                                                                                                                                               |
| `droppable-tagged`      | `DroppableEcho.Bidi` sending `{message: "first", count: 1}` and awaiting its response; then twenty `{message: <16384 characters>, count: 1, group: 1, layer: 1}` without waiting, each sent with the message options group 1, layer 1; then `{message: <16384 characters>, count: 1, group: 2, urgency: 0}` sent with group 2, layer 0 and urgency 0 (the key); then superseding the requests whose group is below 2; then `{message: "late", count: 1, group: 1, layer: 1}` sent with group 1, layer 1; then `{message: "last", count: 3, group: 2, supersede: true, supersede_from_layer: 1}` sent with group 2, then closing the send side; read every response until the status | `OK`; every response is one that was sent, at most once; `("first", 0)`, the key's response and `("last", 0)`, `("last", 1)`, `("last", 2)` are present: neither supersede selects the key, which is of group 2 and layer 0, on either side. On a reliable transport (QMux, WebSocket, HTTP/3 and HTTP/2 from Cronet): all 26 responses, `("late", 0)` included, `interop-received: 24`, `interop-message-streams-received: 0`. On native QUIC and WebTransport: no `("late", 0)`, since the client drops a message of a group below one it superseded even when it is sent afterwards; `interop-received` between 3 and 23 and `interop-message-streams-received` at least 1                                                                                          |
| `compressed`            | `Unary` twice with messages like `{"service":"search","region":"us-east-1","status":404,"latency_ms":100}` (`latency_ms` 100, 101), then `Bidi` sending three such messages (100 … 102) without waiting, then closing the send side                                                                                                                                                                                                                                                                                                                                                                                                                                                 | each message echoed, the stream ones with index 0, 1, 2, then `OK`. With the interop dictionary on both sides the messages travel compressed                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `compressed-stream`     | `CompressedEcho.Bidi` sending eight messages like those of `compressed` (`latency_ms` 100 … 107), awaiting each echo before the next send, then closing the send side, with metadata `interop-header: "h"`; then `CompressedEcho.ClientStream` sending the same eight messages without waiting and closing the send side                                                                                                                                                                                                                                                                                                                                                            | headers `{interop-header: "h"}`, the bidi messages echoed with index 0 … 7, then `OK` with trailing metadata `interop-trailer: "h"`, since a handler of a method whose requests are stream-compressed sends headers like any other; then `{message: <the eight messages concatenated>, index: 8}` and `OK`. Each `OK` carries trailing metadata `interop-stream-compressed-received` of at least 6: the server received the third message and every later one stream-compressed. A client that implements field compression also checks, when the bidi call's `OK` carries `interop-field-compressed-received`, that it is at least 7: every message after the first, which goes before the server's answer, arrived field-compressed, more than zstd alone could have |
| `refused-stream`        | `RefusingEcho.ClientStream` sending the eight messages of `compressed-stream` without waiting and closing the send side; then `compressed-stream`'s `CompressedEcho.Bidi` call; then its `CompressedEcho.ClientStream` call                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `{message: <the eight messages concatenated>, index: 8}` and `OK`, each message received once: the server refused the optimistic call and the client replayed it. Then the bidi messages echoed with index 0 … 7 and `OK` with `interop-stream-compressed-received` of at least 1, since that call is not optimistic and compresses once the answer arrives; then the client-stream echo and `OK` with `interop-stream-compressed-received` of at least 6, since the answer made the client optimistic again                                                                                                                                                                                                                                                           |
| `compressed-plain`      | `CompressedEcho.Plain` twice with `text` the 315-byte JSON record of `plain.records` in [`zstd-golden-vectors.txt`](../testdata/zstd-golden-vectors.txt), twice over (630 characters)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `{text}` echoed and `OK` both times. The second call's `interop-plain-compressed-received` is `1`: the first call's answer let the client compress without a dictionary. The Kotlin client, which never compresses unary requests, sees `0`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `connection-metadata`   | On a new channel whose connection metadata is `interop-suffix: "!"`: `Unary` with messages `"a"`, `"b"`, `"c"`, awaiting each before the next; then `"d"` with call metadata `interop-suffix: "?"`; then, after replacing the connection metadata with `interop-suffix: "#"`, `"e"`                                                                                                                                                                                                                                                                                                                                                                                                 | `{message: "a!"}`, `{message: "b!"}`, `{message: "c!"}`, `{message: "d?"}`, `{message: "e#"}`: the server merges the connection metadata into every call, the later ones referring to the set it confirmed (a client that cannot tell which calls share a connection, such as Kotlin over Cronet, offers it on every call), and the call's own entry wins                                                                                                                                                                                                                                                                                                                                                                                                              |
| `validation`            | `ValidatedEcho.Unary {message: "hello"}`, then `{message: ""}`, then `{message: "forbidden"}`; then `ValidatedEcho.ClientStream` sending `"a"`, then `""`, and closing the send side (the second send may fail with the call's status)                                                                                                                                                                                                                                                                                                                                                                                                                                              | `{message: "hello", index: 0}`; then each of the three calls fails with `InvalidArgument` and a `buf.validate.Violations` detail holding one violation: rule `string.min_len` on the field path `message`, rule `message.not_forbidden` with an empty field path, and rule `string.min_len` on `message`. Go and Rust servers report the same violations, CEL ones included. The Android and Swift clients then make the same calls on a channel that checks requests with protovalidate-javalite and protovalidate-swift, and expect the same results, the three violations from their own check. On Swift's checking channel the stream's second send fails, the call goes on, and the response is `{message: "a", index: 1}`                                        |
| `transport`             | `Unary {message: "t"}` with metadata `interop-transport: "1"`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | `{message: "t"}` and trailing metadata `{interop-transport: T}`, where `T` is the transport the client reports for the call: the native clients' channel transport (`quic` or `qmux`), the browser channel's (`webtransport` or `websocket`), or the protocol the Android client's call went over (`http3` or `http2`)                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `priority`              | `Unary {message: "p"}` three times with metadata `interop-priority: "1"`: with priority urgency 6, incremental; with urgency 1, not incremental; and with no priority                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `{message: "p"}` each time, with trailing metadata `{interop-priority: "u=6, i"}`, `{interop-priority: "u=1"}` and `{interop-priority: "none"}`: every client's priority reaches every server, over every transport, in the REQUEST                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `priority-update`       | `ServerStream` with priority urgency 6, incremental, priority updates enabled for the call, and metadata `interop-priority-update: "u=1"`; after the first response, change the call's priority to urgency 1, not incremental. Then `Bidi` with the same priority and metadata: send `"a"` and await its answer, change the priority to urgency 1, not incremental, send `"b"` and await its answer, then close the send side                                                                                                                                                                                                                                                       | `("u=6, i", 0)`, `("u=1", 1)`, then `OK`; then `("u=6, i", 0)`, `("u=1", 1)`, then `OK`: every client's priority update reaches every server, over every transport, the server-streaming call's with the request FIN held back. The Android client, whose HTTP mapping sends no updates, makes the same calls with `interop-priority-update: "u=6, i"` and no change, and expects `"u=6, i"` in every response                                                                                                                                                                                                                                                                                                                                                         |
| `editions`              | `EditionsEcho.Unary {text: "", count: 41, point: {x: -1, y: 2}, packed: [1, 2, 300], expanded: [4, 5, 70000], open_level: OPEN_LEVEL_HIGH, closed_level: CLOSED_LEVEL_HIGH, points: [{x: 1, y: 2}, {x: 3, y: 4}]}`, then `EditionsEcho.Unary {}`                                                                                                                                                                                                                                                                                                                                                                                                                                    | `{text_present: true, text: "" (present), count: 42, point: {x: 2, y: -1}, packed: [4, 5, 70000], expanded: [1, 2, 300], open_level: OPEN_LEVEL_HIGH, closed_level: CLOSED_LEVEL_HIGH, points: [{x: 3, y: 4}, {x: 1, y: 2}]}`; then `{text_present: false, count: 1}`, with `text`, `point`, `open_level` and `closed_level` absent and no repeated values. Erlang servers do not list it and the Erlang client skips it                                                                                                                                                                                                                                                                                                                                               |
| `early-data`            | With `--early-addr`: on a new QUIC channel with early data to that address and a session cache of the scenario's own, `EarlyDataEcho.Unary {message: "prime"}`, then, once the cache holds the session ticket, on another such channel that resumes the session, `EarlyDataEcho.Unary {message: "early"}` at once. Without it, and in clients that never send 0-RTT, `EarlyDataEcho.Unary {message: "late"}`                                                                                                                                                                                                                                                                        | `{message: <the request's>, index: 0}` with trailing metadata `{interop-early-data: "1"}` for `early` and `"0"` for `prime` and `late`. Erlang servers do not list it                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |

Every client runs `compressed-stream`, `refused-stream`, and `compressed-plain`
and holds compression settings for them, so it stream-compresses, and compresses
without a dictionary, on every lane. Clients compress their
requests optimistically from the first call, so nothing waits for the server's
answer; after the refusal in `refused-stream` they stop until a call is answered,
which the bidi call of that scenario is, through the ANSWER the server sends at
dispatch.

The 4096-character message of `unreliable` must not fit a datagram, so it must
not compress below about 1200 bytes either: the Go, Rust and browser clients
send 4096 base64 digits from a fixed xorshift generator. The Android client,
whose Cronet transport has no datagrams, may send `"x"` × 4096.

`unreliable` waits for the first response before the rest, so that at least
one request datagram is known to have arrived before the request ends. The
stream can overtake the datagrams the client still has queued (QUIC stacks send
a DATAGRAM frame only where it fits, and stream data goes ahead of it), and the
server waits for those its DATAGRAM_COUNT announced for at most 10 ms, which a
loaded machine can outlast. The Android client, which has no datagrams to lose,
may send every request at once.

`droppable` sends its twenty large requests without waiting, so that some are
still being written when the client supersedes them, and the server echoes them
as large responses, some still being written when it supersedes those: which
ones are dropped depends on timing, so the scenario checks only what holds
whatever is dropped. It therefore does not prove that a supersede drops anything:
it would pass if supersede did nothing. What it proves is that message streams
interoperate, that supersede on either side never drops a message sent after it,
and that a STREAM_COUNT stays exact when streams are reset. The twenty messages differ from each other, so that a
repeated response cannot pass for another request's, and compression cannot
shrink them: each is the request's index as two decimal digits (`00` … `19`)
followed by 16382 base64 digits from `unreliable`'s xorshift generator. The
Android client, whose Cronet transport has no message streams, may pad its
index with `"x"` instead. The `last` request goes on a message stream on native QUIC and
WebTransport, since the server's ANSWER accepted message streams before the
`first` response, which proves the request direction there. The response
direction has no count of its own: the `last` responses, which the server sends
after superseding, arrive only if STREAM_COUNT counted exactly the streams it
ended. The Erlang server sends its responses on the call's stream over
WebTransport (see [Current Limitations](../wiki/Current-Limitations.md#message-delivery)).

`droppable-tagged` is `droppable` with message options: it builds its large
requests the same way, the key's with index 20 (`20` followed by 16382 digits).
Like `droppable`, it cannot prove that a supersede drops anything, but it
proves that a supersede by tag spares what it does not select, on either side:
the key is as large as the requests the client supersedes, and its response as
large as those the server supersedes, so either may still be being written,
yet it must arrive. The `late` request checks the other half of a supersede
by group: the client keeps dropping the messages of the groups below the one it
superseded, so `late` never reaches a message stream. Messages sent on a
transport without message streams take their options and ignore them, as the
Android client does, so `late` arrives there. The key, and the server's response to it, go
with an urgency of their own, which exercises per-message priority on every
stack; the scenario cannot check what it does to the order of arrival.

`early-data` checks that a call really went as 0-RTT early data, between every pair of runtimes
that can send and accept it: a fallback to a full handshake, a rejection of 0-RTT, or 0-RTT data
that arrives late, after the handshake, all report `0` instead of `1`. On loopback a client gets the
server's first flight a fraction of a millisecond after it sends its own, too soon for most to put
the call in 0-RTT packets, as they would on a real network, so `run.py` puts a UDP relay
([`relay.py`](relay.py)) in front of each server's QUIC port and passes its address to the
`X-to-S` cells as `--early-addr`. The relay forwards every datagram, but holds back the server's
datagrams to each new connection for 250 ms after the client's first Initial packet, so that the
client cannot complete the handshake before its call goes out. The Go, Rust, Erlang and Python
clients resume a session; the QMux and fallback lanes, which get no `--early-addr`, and the Swift,
browser and Android clients, which never send 0-RTT (see
[TLS Resumption and 0-RTT](../wiki/Connection-Lifecycle.md#tls-resumption-and-0-rtt)), make the
`late` call, which checks that a method that takes early data works on every transport and never
claims early data it did not get.

Native clients running `unreliable` over `--transport quic` also check that
their connection received QUIC DATAGRAM frames, which proves the
server-to-client datagram path; `interop-datagrams-received` proves the other
direction for every client.

## Command-line contract

Each runtime ships one interop executable. The browser and Android clients
have their own entry points but follow the same output contract.

### Server

```text
<binary> server --cert <cert.pem> --key <key.pem> [--host 127.0.0.1] [--port 0]
                [--web-root <dir>] [--dictionary <file>]
```

- Serves `Echo` over native QUIC (ALPN `trevrpc/1`), ordinary HTTP/3
  (`POST /trevrpc`), and WebTransport (`/trevrpc`) on a UDP port, and over QMux
  over TLS (ALPN `qmux-02.trevrpc-1`), HTTP/2 (`POST /trevrpc`), and QMux over
  WebSocket (`/trevrpc`, subprotocol `qmux-02.trevrpc-1`) on a TCP port.
- Accepts 0-RTT early data on native QUIC, which only `EarlyDataEcho` runs from.
- Once every listener is accepting, prints exactly one JSON line to stdout
  and flushes it:
  `{"native":<P>,"http3":<P>,"webtransport":<P>,"qmux":<T>,"http2":<T>,"websocket":<T>}`.
  `P` is the UDP port and `T` the TCP port. The ports within each group are
  equal when one socket serves several protocols. The Go server uses the same
  number for `P` and `T`; the Rust server may use different ones.
- A server that does not serve a transport yet leaves its port out, and one
  that supports only some scenarios lists them under `scenarios`, such as
  `{"native":<P>,"scenarios":["unary","bidi"]}` (see
  [Partial runtimes](#partial-runtimes)). It accepts every flag above even when
  it cannot use one yet.
- With `--dictionary`, holds that zstd dictionary for compressed messages of
  the types `trevrpc.interop.v1.EchoRequest` and
  `trevrpc.interop.v1.EchoResponse`.
- With `--web-root`, serves the files in that directory to every other HTTP
  request, over HTTP/3, HTTP/2 and HTTP/1.1, through the HTTP fallback
  (`/` serves `index.html`).
- Runs until stdin reaches EOF or it receives `SIGTERM`/`SIGINT`, then shuts
  down gracefully and exits `0`. `run.py` closes stdin after the server's cells
  and fails the run unless the server exits `0` within 10 seconds. A server that
  has not exited by then gets `SIGQUIT`, on which a Go server prints every
  goroutine's stack, and is killed 5 seconds later.
- Diagnostics go to stderr: at least the server's warnings and errors, such as
  handlers that outlive their calls, and a line for each failed TLS handshake
  on the TCP listener and each WebSocket upgrade, so that a browser that cannot
  connect shows how far it got. The Rust server also logs when each connection
  opens, what it negotiates, when it closes, and when shutdown starts and
  finishes draining. A connection that held up a shutdown shows as one that
  never closed. A failed cell lists what the server logged while it ran, and a
  server that does not exit cleanly prints the end of its log.

### Client

```text
<binary> client --addr <host:port> --ca <cert.pem> [--server-name localhost]
                [--transport quic|tcp|auto] [--tcp-addr <host:port>]
                [--expect-transport quic|qmux] [--dictionary <file>]
                [--scenarios <name,...>] [--early-addr <host:port>]
```

- `--transport` selects QUIC only (`quic`, the default), QMux over TLS only
  (`tcp`), or QUIC with a QMux fallback (`auto`). `--tcp-addr` is the server's
  TCP address and defaults to `--addr`.
- `--expect-transport` fails the run unless the channel connected over that
  transport.
- `--dictionary` holds that zstd dictionary for compressed messages, as the
  server's flag does.
- `--early-addr` is the UDP address of the relay through which `early-data`
  resumes a session over QUIC (see [Scenarios](#scenarios)). Clients that never
  send 0-RTT accept and ignore it.
- Runs every scenario above in order, or with `--scenarios`, only the ones it
  names; an unknown name is a usage error.
- Prints `ok <name>` or `fail <name>: <reason>` per scenario it runs to stdout,
  and `skip <name>: <reason>` for the others, those left out of `--scenarios`
  and those the client does not implement yet.
- Exits `0` only if every scenario it ran passed, and `77` when it does not
  support the `--transport` it was given.

### Browser client

```text
trevrpc-interop-browser --browser chromium|firefox|safari --url <https://host:port/trevrpc>
                        --cert-hash <hex sha256> [--transport webtransport|websocket|auto]
                        [--ws-url <wss://host:port/trevrpc>]
                        [--expect-transport webtransport|websocket] [--dictionary <file>]
                        [--page-url <https://host:port/> --cert <cert.pem> --key <key.pem>
                         [--page-protocol h2|h3]] [--scenarios <name,...>]
trevrpc-interop-browser --write-page <dir>
```

It follows the same output contract. `--transport` defaults to `webtransport`;
`--ws-url` defaults to `--url` with the `wss:` scheme. `--expect-transport`
fails the run unless the channel connected over that transport. `--dictionary`
makes the channel compress Echo messages with that zstd dictionary. `--scenarios` runs only the
scenarios it names, as the native clients' flag does. Chromium and
Firefox ignore certificate errors, because WSS cannot pin a certificate hash.
Safari is driven through `safaridriver`, which needs `sudo safaridriver --enable`
once, and cannot ignore certificate errors (see [Certificates](#certificates)).

The CLI normally serves the page itself from a loopback origin. `--write-page`
writes it to a directory (`index.html` and `page.js`) instead and exits.
`--page-url` then opens it from a server that serves that directory. The page
reports to the CLI at the origin in its `report` query parameter, and the CLI
serves that origin over HTTPS with `--cert` and `--key`, and answers cross-origin
requests from the page. HTTPS keeps an HTTPS page's reports from being blocked as
mixed content. `--page-protocol` has the browser load the page over that HTTP
version and fails every scenario unless the page and its script arrived over it
(their `nextHopProtocol`). Chromium supports `h2` and `h3`, Firefox only `h2`, and
Safari neither.

### Android client

`trevrpc-interop-android` accepts `--transport http3|http2` (default `http3`).
`http2` runs with Cronet's QUIC disabled, so the scenarios use the server's
HTTP/2 mapping on its TCP port. Over either, the server holds the interop
dictionary, which the runner reads from the test APK's golden vectors, and the
instrumented test compresses with it. A server that lists its scenarios has the
instrumented test skip the others (`-e scenarios`), each printed as
`skip <name>: <reason>`. Skips fail the run unless `--may-skip` is given, or `--server-runtime` names a runtime
that [may skip](#partial-runtimes) that scenario, as `erlang` may skip `editions`, and
even then a skip of a scenario the server lists, or a run in which every
scenario was skipped, fails.

### Certificates

`run.py` generates an ECDSA P-256 CA and a server certificate it issues, both
valid for 10 days. The server certificate has SANs `DNS:localhost` and
`IP:127.0.0.1`, `CA:FALSE` (rustls rejects a CA certificate as a server identity)
and the `serverAuth` extended key usage (macOS requires it of TLS server
certificates). Native clients trust the CA (`--ca`): swift-certificates, which the
Swift client verifies with over QUIC, rejects a self-signed certificate that is not
a CA as a trust root, so the server certificate cannot be its own. Over QMux the
Swift client verifies with swift-nio-ssl (BoringSSL), against the same CA. Browsers trust the
server certificate through WebTransport `serverCertificateHashes`, which
requires ECDSA and at most 14 days validity. The WSS lanes cannot pin a hash, so
Chromium and Firefox ignore certificate errors instead. Safari cannot, so with
`--browser safari` `run.py` adds the CA to the macOS System keychain as a
trusted root through `sudo` and deletes it when the run ends. It never prompts: `sudo` must not need a password,
as on CI runners, or must already be authenticated (`sudo -v`). Since macOS 15, adding the
trust also asks for an admin password in a dialog unless System Integrity Protection is
disabled, as on the CI Mac; the run fails after 30 seconds rather than wait for it. The CA's
admin trust settings stay behind, because macOS asks for an admin password in a
dialog before it removes them, even under `sudo`, and nobody answers it on a CI
runner. They are harmless: the CA's private key is deleted with the run's scratch
directory.
