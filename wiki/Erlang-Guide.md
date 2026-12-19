# Erlang, Gleam, and Elixir Guide

The BEAM runtime is one Hex package, `trevrpc`, for Erlang, Gleam and Elixir projects: the runtime itself is written in Erlang, and a typed [Gleam binding](#gleam) sits on top of it in the same package. It is pure Erlang, built on TrevRPC's forks of [erlang_quic](https://trev.zip/forks/erlang_quic) (and its HTTP/3, `quic_h3`), [erlang-webtransport](https://trev.zip/forks/erlang-webtransport) and [erlang_h2](https://trev.zip/forks/erlang_h2) (the Hex packages `trevrpc_quic`, `trevrpc_webtransport` and `trevrpc_h2`, whose applications and modules keep the upstream names, and whose READMEs list what each fork fixes beyond upstream), [erlang_h1](https://github.com/benoitc/erlang_h1), [erlang_ws](https://github.com/benoitc/erlang_ws) and OTP's `ssl` and `zstd`. Nothing native is needed, though erlang_quic can build an optional crypto NIF that makes QUIC faster ([below](#crypto-nif)). It needs Erlang/OTP 29 or later, for `zstd:flush/1`, which stream compression uses.

Since the forks keep the upstream application names, a project that depends on `trevrpc` can't also depend on the upstream Hex packages `quic`, `webtransport` or `h2`: rebar3 and Gleam would fetch two packages that provide the same application. Call the forks' modules instead, which keep the API of the upstream release each is based on.

- **Client:** `trevrpc_channel` speaks native QUIC (ALPN `trevrpc/1`) and QMux over TLS (ALPN `qmux-02.trevrpc-1`), racing them when the network may block UDP, and reconnects on its own. It has no HTTP/3 or WebTransport client.
- **Server:** `trevrpc_server` serves native QUIC and, on a TCP listener that is on by default, QMux over TLS. The HTTP mapping over HTTP/3 and HTTP/2 (for the [Kotlin client](Kotlin-Guide.md)) and WebTransport with QMux over WebSocket (for the [browser client](JavaScript-Guide.md)) are opt-in.
- **Codegen:** `protoc-gen-trevrpc-erlang` generates [gpb](https://github.com/tomas-abrahamsson/gpb) message modules and, per service, a behaviour, its routes and client functions; `protoc-gen-trevrpc-gleam` generates Gleam types for the messages and a module per service over the Gleam binding; `protoc-gen-trevrpc-elixir` generates gpb message modules and, per service, an Elixir module with a behaviour, its routes and client functions.

The package is on Hex as [`trevrpc`](https://hex.pm/packages/trevrpc): add `trevrpc` to the `deps` in `rebar.config`, or run `gleam add trevrpc`. The `trevrpc-erlang` Nix package provides all three plugins.

`gleam publish` builds the package: it ships the runtime's Erlang modules, the binding's Gleam sources, and the Erlang that Gleam compiles them to, so rebar3 and mix build it without Gleam. Erlang projects get the binding's modules (`trevrpc@*`, `trevrpc_gleam_ffi`) and its one dependency, `gleam_stdlib`, too; the runtime's own modules use neither.

The runtime works on bytes and depends on no protobuf library. A route or a call takes a `codec` (`#{encode := fun((Message) -> iodata()), decode := fun((binary()) -> Message)}`, see `trevrpc_codec`), with which handlers and callers get and give decoded messages; without one, they get and give the messages' bytes. Generated code sets one on every route and call. Elixir projects can use [`protoc-gen-trevrpc-elixir`](#elixir), or pass protox's encoders and decoders.

The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other; see [Releases](Current-Limitations.md#releases).

## Packages

| Package                                                                          | Install                                                                                                                                                                                                                         | Purpose                                                                                                        |
| -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| [`trevrpc`](https://hex.pm/packages/trevrpc)                                     | rebar.config: `{trevrpc, "~> 1.12"}`; `gleam add trevrpc`; mix.exs: `{:trevrpc, "~> 1.12"}`                                                                                                                                     | Client and server runtime, with the [Gleam binding](#gleam)                                                    |
| [`qmux`](https://hex.pm/packages/qmux)                                           | rebar.config: `{qmux, "~> 1.12"}`; `gleam add qmux`; mix.exs: `{:qmux, "~> 1.12"}`                                                                                                                                              | Standalone [QMux](TCP-Fallback.md) (draft-ietf-quic-qmux-02): QUIC streams and datagrams over TLS or WebSocket |
| [`trevrpc_opentelemetry`](https://hex.pm/packages/trevrpc_opentelemetry)         | rebar.config: `{trevrpc_opentelemetry, "~> 0.1"}`; `gleam add trevrpc_opentelemetry`; mix.exs: `{:trevrpc_opentelemetry, "~> 0.1"}`                                                                                             | [OpenTelemetry](#opentelemetry) server spans, metrics and propagation                                          |
| [`autocert`](https://hex.pm/packages/autocert)                                   | rebar.config: `{autocert, "~> 0.1"}`; `gleam add autocert`; mix.exs: `{:autocert, "~> 0.1"}`                                                                                                                                    | [ACME certificates](#autocert) through TLS-ALPN-01, for any TLS server                                         |
| [`trevrpc_protovalidate`](https://hex.pm/packages/trevrpc_protovalidate)         | rebar.config: `{trevrpc_protovalidate, "~> 0.1"}`; `gleam add trevrpc_protovalidate`; mix.exs: `{:trevrpc_protovalidate, "~> 0.1"}`                                                                                             | [Request validation](#request-validation) with `buf.validate` and CEL rules                                    |
| [`protoc_gen_trevrpc_erlang`](https://hex.pm/packages/protoc_gen_trevrpc_erlang) | escript `protoc-gen-trevrpc-erlang`: `mix escript.install hex protoc_gen_trevrpc_erlang`, the Nix package below, or `rebar3 escriptize` in `trevrpc-erlang/protoc-gen-trevrpc-erlang/`                                          | `protoc` plugin: [gpb message modules and service behaviours, routes and clients](#generated-code)             |
| [`protoc_gen_trevrpc_gleam`](https://hex.pm/packages/protoc_gen_trevrpc_gleam)   | `gleam add --dev protoc_gen_trevrpc_gleam`, run as `gleam run -m protoc_gen_trevrpc_gleam/run`; escript `protoc-gen-trevrpc-gleam`: the Nix package below, or `rebar3 escriptize` in `trevrpc-erlang/protoc-gen-trevrpc-gleam/` | `protoc` plugin: [Gleam types and a module per service](#generated-gleam-code)                                 |
| [`protoc_gen_trevrpc_elixir`](https://hex.pm/packages/protoc_gen_trevrpc_elixir) | escript `protoc-gen-trevrpc-elixir`: `mix escript.install hex protoc_gen_trevrpc_elixir`, the Nix package below, or `rebar3 escriptize` in `trevrpc-erlang/protoc-gen-trevrpc-elixir/`                                          | `protoc` plugin: [an Elixir module per service](#elixir)                                                       |

The `trevrpc-erlang` Nix package provides all three plugins: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-erlang`.

## Generated Code

`protoc-gen-trevrpc-erlang` is a protoc plugin, an escript that carries gpb. Run it with protoc or buf, with TrevRPC's `proto/` on the include path for `trevrpc/options.proto` (see [Schema options](Getting-Started.md#schema-options)):

```sh
protoc --plugin=protoc-gen-trevrpc-erlang=path/to/protoc-gen-trevrpc-erlang \
    -I proto -I path/to/TrevRPC/proto --trevrpc-erlang_out=src/generated example/greeter/v1/greeter.proto
```

`mix escript.install hex protoc_gen_trevrpc_erlang` installs it in `~/.mix/escripts`, and the `trevrpc-erlang` Nix package puts it on `PATH`; from a checkout, `rebar3 escriptize` in `trevrpc-erlang/protoc-gen-trevrpc-erlang` builds `_build/default/bin/protoc-gen-trevrpc-erlang`. For service `example.greeter.v1.Greeter` in `greeter.proto`, it writes:

- `greeter_pb.erl`, gpb's module that encodes and decodes the file's messages, and those they use from other files, but not the definitions behind custom options (descriptor.proto).
- `example_greeter_v1_greeter.erl`, the service module: a behaviour with one callback per method, `routes/1`, and one client function per method, and, when `greeter.proto` imports `buf/validate/validate.proto`, however indirectly, `descriptor_set/0` for [request validation](#request-validation).

Details:

- A method's callback and client function are named in snake case (`SayHello` is `say_hello`). Client functions take the channel, then the request unless the client streams, then, optionally, [call options](#call-options), which win over those of the schema.
- `routes/1` takes a module that implements the behaviour, or a map of handler funs by method name. A method left out of the map is not routed, and a name that is no method fails with `{unknown_method, Name, Methods}`. Several services' routes merge with `maps:merge/2`.
- Routes and calls carry each method's message types, which pick its [compression dictionaries](#compressed-messages), what its `trevrpc.method` option allows (compression without a dictionary or of the stream, never on a side whose message type has a field marked `debug_redact`, and its [delivery](#delivery)), and its codec.
- Messages are gpb maps, or records with `msg_format=records` (defined in the message module's `.hrl`). Strings are binaries, message names carry their package (`'example.greeter.v1.HelloRequest'`), a oneof is `{Field, Value}`, and an unset optional field is left out.
- `descriptor_set/0` returns the encoded `google.protobuf.FileDescriptorSet` of the proto file and every file it imports, with their options, the `buf.validate` rules among them, and without source code info. A method named `DescriptorSet` is refused, as is one named `Routes`.
- Options (`--trevrpc-erlang_opt=name=value,...`): `msg_format` (`maps` or `records`), `module_prefix`, `pb_suffix` (`_pb`), and `service_suffix`.
- Editions files are refused.
- gpb's modules export functions without specs and carry `-compile([nowarn_missing_spec])`; xref's `locals_not_used` check needs them in `xref_ignores`, as gpb leaves functions they do not use.

The generated modules need nothing but the runtime. The escript carries gpb, which is LGPL-2.1-or-later; the code gpb generates is not covered by that license.

## Server

```erlang
-module(greeter).
-behaviour(example_greeter_v1_greeter).
-export([say_hello/2, chat/1]).

say_hello(#{name := Name}, _Call) ->
    {ok, #{message => <<"hello ", Name/binary>>}}.

chat(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, #{name := Name}} ->
            ok = trevrpc_call:send(Call, #{message => <<"hello ", Name/binary>>}),
            chat(Call);
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.
```

```erlang
{ok, Server} = trevrpc_server:start_link(#{
    port => 4433,
    certfile => "cert.pem",
    keyfile => "key.pem",
    routes => example_greeter_v1_greeter:routes(greeter)
}),
{ok, Port} = trevrpc_server:port(Server).
```

Without generated code, routes map method paths to a kind and a handler:

```erlang
Routes = #{
    <<"/example.greeter.Greeter/SayHello">> => #{
        kind => unary,
        handler => fun(Request, _Call) -> {ok, Request} end
    },
    <<"/example.greeter.Greeter/Chat">> => #{
        kind => bidirectional_streaming,
        handler => fun chat/1
    }
}.
```

- **Handlers.** Unary and server-streaming handlers take `(Request, Call)`, client-streaming and bidirectional ones `(Call)`. They return `{ok, Response}` (single responses), `ok` (streamed responses) or `{error, Status}`.
- **The call.** `trevrpc_call` reads requests (`recv/1` returns `{ok, Message}`, `eof` once the client sent them all, or `{error, Status}`), sends responses (`send/2`; over QUIC a message that does not end the stream may be queued without waiting for the connection, up to 4 KiB and 50 ms at a time, so a handler learns that the client stopped reading, or that the connection ended, at the next write that waits), sends response headers before the first message (`send_headers/2`), sets trailing metadata for the final status (`set_trailers/2`), and gives the method, the request metadata, with the client's [connection metadata](Protocol-and-Wire-Format.md#connection-metadata) merged in, the deadline, the client's address (`peer/1`), the [transport](TCP-Fallback.md#which-transport-is-in-use) the call arrived over (`transport/1`: `quic`, `qmux`, `http3`, `http2`, `webtransport` or `websocket`), whether it runs from [0-RTT early data](Connection-Lifecycle.md#tls-resumption-and-0-rtt) (`early_data/1`: true only for a call of a route with `early_data => true`, on a server with `early_data => true`, that arrived before the handshake of its native QUIC connection completed, so it could be a replay; false for a held call, a call after the handshake and a call on any other transport), a snapshot of the [stats of its connection](Connection-Lifecycle.md#connection-stats) (`connection_stats/1`: a map of the RTTs in microseconds, the congestion window, and the bytes and packets sent and lost, without the fields the transport does not know; over QUIC each read calls into the connection's process twice, so read it on a timer rather than per message), and what the [authorizer and interceptors](#authorization-and-interceptors) passed on (`context/1`). `compressed_received/1`, `datagrams_received/1` and `message_streams_received/1` say how many requests arrived compressed (with a dictionary, without one, with the call's stream context, and [field by field](Compression.md#field-compression)), as datagrams or on [message streams](#message-streams), `supersede/1` abandons the responses still being written on message streams, and `request_priority/1` and `set_priority/2` read the call's [priority](#call-priority) and change its response's.
- **Processes.** Each call runs in a process of its own, which the server stops when the call's deadline passes, when the client cancels it, and on shutdown, whether or not the handler cooperates. Only that process can read and write the call.
- **Stream idle timeout.** With `stream_idle_timeout`, as in Go and Rust, a streaming call fails with `unavailable` when one of its sides is quiet for longer while the server waits on it. On the request side, `recv/1` waits that long for the next message, then returns `request stream idle timeout`, as it does from then on. On the response side, a handler that sends no message for that long, counting from when it started, from its last message, or from the last request it read, is stopped like one past its deadline, and the client gets `response stream idle timeout`. Neither the time a message spends waiting for a client that reads slowly nor the time the handler waits in `recv/1` counts there, as the request side bounds that wait: a bidirectional handler waiting for a quiet client gets the request side's status and ends the call itself, and one that answers only once the requests ended is not stopped while they keep coming. A subscription that waits longer than the timeout between events therefore needs a longer one, or none.
- **Failures.** A handler that crashes, or returns an `internal` status, ends its call with `internal server error`; the cause goes to the logger (see [Statuses and Errors](#statuses-and-errors)).
- **Codecs.** A request the route's codec cannot decode ends the call with `invalid_argument` (`trevrpc_call:recv/1` returns that status to a streaming handler), and a response it cannot encode with `internal`, which `trevrpc_call:send/2` returns to the handler. A codec that cannot encode is logged as an error, being a bug of this side, and one that cannot decode at debug level, being more likely a bad peer; the log has the exception's class, its reason's tag and where it was raised, never the message.
- **Validation.** With a `validator`, request messages are checked after they are decoded and before a handler sees them (`trevrpc_validator`). The validator gets each request type of the routes (its full name) once, when the server starts, and answers `none`, which costs the route nothing, or `{ok, Validate}`; `Validate(Request, Encoded)` gets the decoded message and its encoding and answers `ok` or `{error, Status}`. A unary or server-streaming call whose request is invalid fails with that status before its handler runs, and on a streaming call `trevrpc_call:recv/1` returns it, as for a request the codec cannot decode. `trevrpc_violations:status/1` builds the status the Go and Rust servers send for broken rules: `invalid_argument`, with a message naming the first violation and a `buf.validate.Violations` detail listing up to 100. A validator that raises or answers anything else fails the start, and a `Validate` that does fails the call with `internal`. The `trevrpc_protovalidate` package makes a validator that enforces `buf.validate` rules: see [Request validation](#request-validation).
- **Shutdown.** `trevrpc_server:stop/1` shuts the server down gracefully: it stops taking connections and calls, cancels the calls in flight, gives their handlers up to `graceful_shutdown_timeout` to exit, closes every connection, and returns once the server is down. `start_link/1` links the server to the caller; `start/1` does not.

### Server options

`trevrpc_server:start_link/1` takes a map with `routes` and the TLS credentials (`certfile` and `keyfile`, `cert`, `cert_chain` and `key`, a [`certificate` resolver](#certificate-resolvers-and-acme), or a [`development_certificate`](#development-certificates)), plus these options. The limits and their defaults match the Go and Rust servers' ([Server Defaults](Operations-Limits-and-Security.md#server-defaults)):

| Option                                                          | Default                   | Purpose                                                                                                                                                                                              |
| --------------------------------------------------------------- | ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `port`, `ip`                                                    | 0 (any), `0.0.0.0`        | The UDP socket                                                                                                                                                                                       |
| `tcp`, `tcp_port`                                               | `true`, as UDP            | The [TCP listener](#tcp-fallback)                                                                                                                                                                    |
| `trusted_tcp_proxies`                                           | `[]`                      | TCP load balancers whose connections start with a PROXY header ([details](#tcp-fallback))                                                                                                            |
| `trusted_udp_proxies`                                           | `[]`                      | UDP load balancers whose datagrams start with a PROXY header ([details](#udp-load-balancers))                                                                                                        |
| `max_frame_size`                                                | 4 MiB                     | Largest frame                                                                                                                                                                                        |
| `max_stream_messages`, `max_stream_body_size`                   | `infinity`                | Messages and bytes per request stream                                                                                                                                                                |
| `max_connections`                                               | 256                       | Connections over every transport                                                                                                                                                                     |
| `quic_listeners`                                                | 4 on `socket`, else 1     | QUIC listeners sharing the UDP port, at most one per scheduler ([below](#quic-listeners))                                                                                                            |
| `validate_all_addresses`                                        | `false`                   | QUIC clients prove their address with a Retry ([details](Operations-Limits-and-Security.md#client-addresses))                                                                                        |
| `address_validation_rate`                                       | none                      | Only attempts past this many a second (1 to 1,000,000,000) prove their address with a Retry; `validate_all_addresses` wins ([details](Operations-Limits-and-Security.md#client-addresses))           |
| `early_data`                                                    | `false`                   | Run native QUIC calls of routes with `early_data => true` as they arrive in 0-RTT early data; every other call waits for the handshake ([details](Connection-Lifecycle.md#tls-resumption-and-0-rtt)) |
| `max_streams_per_connection`                                    | 64                        | Calls in flight per connection (a client gets four times as much stream credit)                                                                                                                      |
| `max_concurrent_requests`                                       | 1024                      | Calls in flight on the server                                                                                                                                                                        |
| `initial_request_timeout`                                       | 10 s                      | Time a new stream has to send its REQUEST                                                                                                                                                            |
| `stream_idle_timeout`                                           | `infinity`                | A [streaming call](#server) whose request or response side is quiet for longer fails with `unavailable`                                                                                              |
| `connection_idle_timeout`                                       | 30 s                      | Idle connections close                                                                                                                                                                               |
| `graceful_shutdown_timeout`                                     | 30 s                      | What handlers get on shutdown                                                                                                                                                                        |
| `tls_handshake_timeout`, `max_tls_handshakes`                   | 10 s, 256                 | TLS handshakes on the TCP listener                                                                                                                                                                   |
| `tcp_user_timeout`                                              | `connection_idle_timeout` | TCP connections whose sent data stays unacknowledged that long are dropped (`TCP_USER_TIMEOUT`, Linux only)                                                                                          |
| `compression`, `stream_compression_memory`, `field_compression` | none, 256 MiB, `true`     | [Compressed messages](#compressed-messages)                                                                                                                                                          |
| `http`, `http_admission`                                        | `false`, admit all        | [The HTTP mapping](#android-http3-and-http2)                                                                                                                                                         |
| `webtransport`, `webtransport_admission`                        | `false`, no origin        | [Browsers](#browsers)                                                                                                                                                                                |
| `http_path`                                                     | `/trevrpc`                | The path of the HTTP mapping and browser sessions                                                                                                                                                    |
| `http_fallback`                                                 | none                      | The [HTTP fallback](#http-fallback) for every other HTTP request                                                                                                                                     |
| `development_certificate`                                       | none                      | A [development certificate](#development-certificates) to present and publish, in place of the TLS credentials                                                                                       |
| `certificate`, `acme_tls_alpn`                                  | none, `false`             | A [resolver](#certificate-resolvers-and-acme) for each handshake's certificate, and the ACME TLS-ALPN-01 challenge                                                                                   |
| `misdirected_request_check`                                     | `true`                    | Answer `421` to HTTP requests for another name than their connection's SNI ([details](HTTP3.md#misdirected-requests))                                                                                |
| `validator`                                                     | none                      | Checks request messages before handlers see them (see [Validation](#server))                                                                                                                         |
| `authorizer`, `interceptors`                                    | none, `[]`                | [Authorization and interceptors](#authorization-and-interceptors)                                                                                                                                    |

Timeouts are in milliseconds.

#### QUIC listeners

On Linux, where erlang_quic runs on OTP's `socket` module, a listener sends the packets of all its connections from one process, since concurrent sends on one socket contend in the NIF. With a few busy connections, that process is the limit. So the server runs 4 listeners on its UDP port by default (at most one per scheduler), each with a socket of its own (`SO_REUSEPORT`) and its own sender. The kernel keeps each connection with one listener, and the listeners share their connection IDs and session tickets, so a client whose address changes keeps its connection, and one that resumes needs no full handshake.

On the bench host, 4 listeners streamed 1.8 to 2.5 times as many 4 KiB messages to 4 or 8 connections as one listener did. A single connection gains nothing, since it stays with one listener, and calls whose data mostly flows to the server ran up to 8% slower with 4 or 8 connections. `quic_listeners => 1` keeps one listener. Where erlang_quic runs on `gen_udp` instead, on other systems or where it finds no `socket` support, connections send through the socket themselves, so the default is 1. More than one listener has only been tried on Linux: erlang_quic opens a pool's sockets with `reuseport` and `reuseport_lb`, which not every OS accepts, and where `SO_REUSEPORT` doesn't balance load, the connections may all land on one listener.

### Authorization and interceptors

An `authorizer` authorizes every call that passed the protocol's checks, once the server admitted it and before it looks up the call's method, so a caller it rejects cannot probe which methods exist, as on the Go and Rust servers ([Request Metadata Authorization](Operations-Limits-and-Security.md#request-metadata-authorization)). `interceptors` run in order immediately before the handler of every call that was authorized and whose method the server has, so once per handler invocation, for what each call needs once: a log line, a trace span, a rate limit. Neither sees messages.

```erlang
Authorizer = fun(#{metadata := Metadata}) ->
    maybe
        {ok, Token} ?= trevrpc_bearer:token(Metadata),
        {ok, User} ?= sessions:lookup(Token),
        {ok, #{user => User}}
    else
        {error, #{code := _} = Status} -> {error, Status};
        {error, not_found} -> {error, trevrpc_status:new(unauthenticated, <<"session expired">>)}
    end
end,
Logger = fun(#{method := Method}) ->
    {ok, fun(#{status := Status, elapsed := Micros}) ->
        logger:info("~ts ended ~p after ~b us", [Method, trevrpc_status:code(Status), Micros])
    end}
end,
{ok, Server} = trevrpc_server:start_link(#{
    ..., authorizer => Authorizer, interceptors => [Logger]
}).
```

- **What they see.** Both get the call's `method` (its path), `service` and `method_name`, `kind`, request `metadata` with the connection metadata merged in, the client's `peer` address (`undefined` where the transport does not know it), the call's `transport`, whether it runs from 0-RTT `early_data`, and its `deadline`; interceptors also get the `context` so far.
- **Authorizers.** `ok` or `{ok, Context}` authorizes the call, and `{error, Status}` rejects it with that status, usually `unauthenticated` or `permission_denied`. A context, such as the user a session lookup found, reaches the interceptors and the handler (`trevrpc_call:context/1`), so the handler needs no second lookup. `trevrpc_authorizer` has ready-made ones: `bearer(Token)` and `metadata_value(Key, Value)` accept one fixed value, compared in constant time, and `chain(Authorizers)` runs several in order, merging their contexts and stopping at the first error. A call the server refuses for [optimistic stream compression](Protocol-and-Wire-Format.md#optimistic-stream-compression) is refused before it is authorized, and authorized when the client replays it, but an authorizer should still have no side effects: put those in an interceptor.
- **Interceptors.** `ok` lets the call go on, `{ok, Finish}` also registers a function the server calls once with how the call ended (`undefined` for none), and `{ok, Finish, Context}` adds to the context. `{error, Status}` ends the call with that status instead, without running the handler or later interceptors; the finish functions of the earlier ones still run.
- **Finish functions** get the call's method, as above, its `status` and `elapsed` microseconds since its stream opened, once, however the call ended: after its STATUS went out, or when its deadline (`deadline_exceeded`), the client (`cancelled`), the server's shutdown (`unavailable`) or the end of the connection stopped it. The status is the one the client got, except that an `internal` one keeps the message the client does not see, and an end that could not be written makes it `cancelled`: over native QUIC, that of a call whose client stopped reading before the call wrote its end (QMux drops such a write without telling the call, which then reports the status it wrote). They run the last registered first, in a process of their own, so that one cannot hold the connection back: capture what they need, such as a span, rather than read the call's process dictionary. Each call that registered any starts such a process when it ends, so a finish function must not block: one that waits on the network, such as an exporter, would let a process pile up for every call under load. Hand slow work to a process of your own, which can bound and batch it.
- **Processes and failures.** Authorizers and interceptors run in the call's process, so its deadline, cancellation and the server's shutdown stop them as they stop a handler, and an interceptor may set the process's logger metadata or trace context for the handler. One that crashes, or returns anything else, fails the call with `internal`, and the cause goes to the logger by its shape (the exception's class, its reason's tag and where it was raised, or the returned term's tag), never the call's metadata, which may hold credentials; a finish function that crashes is logged and the others still run.

### Rate limiting

`trevrpc_rate_limit` is the [rate-limit interceptor](Operations-Limits-and-Security.md#rate-limiting) that the Go and Rust servers have: a token bucket for each method and client. A policy `#{requests => N, window => Milliseconds}` is a bucket of `N` tokens that refills at `N` per window. A limiter is a process that owns its buckets' ETS table, so start it in your supervision tree, before the server:

```erlang
{ok, _} = trevrpc_rate_limit:start_link(api_limiter, #{
    %% Policies are by method path.
    policies => #{<<"/example.auth.Auth/Login">> => #{requests => 5, window => 60000}},
    %% Every other method; without it, they are unlimited.
    default => #{requests => 100, window => 1000}
}),
{ok, Server} = trevrpc_server:start_link(#{
    ..., interceptors => [trevrpc_rate_limit:interceptor(api_limiter)]
}).
```

- **Buckets.** Each method has a bucket of its own for every client, even when methods share a policy. A client starts with a full bucket, so it may burst `N` calls.
- **Clients.** A client is the call's `peer`: IPv4 addresses (and IPv4-mapped IPv6 addresses) singly, IPv6 addresses grouped by their first `ipv6_prefix` bits (64 by default). Calls whose address is not known share one bucket per method. `key => fun(CallInfo) -> Key end` names the client instead, with any term: it gets the call's context too, such as the user the authorizer found. Behind a TCP load balancer, [`trusted_tcp_proxies`](#tcp-fallback) makes the client the one its PROXY header names. Behind a UDP load balancer, [`trusted_udp_proxies`](#udp-load-balancers) does the same for QUIC.
- **Cost.** Each call updates its bucket itself, with one atomic `ets:update_counter/4`, without a message to the limiter's process: about 0.3 µs on the benchmark host, and 20 ns for a method without a policy when there is no default.
- **Memory.** At most `max_buckets` buckets (10,000 by default) are kept. Once there are more, the limiter's process drops the buckets that are full, which forgets nothing, then, down to nine tenths of the bound, those closest to full, where Go and Rust replace the least recently used. Until the process gets to it, the table may hold a few buckets beyond the bound.
- **Rejections.** A call that finds its bucket empty fails with `resource_exhausted`, without running the handler or later interceptors, and a `google.rpc.RetryInfo` detail holding the time until a token is available, rounded up to a millisecond, which `trevrpc_status:retry_delay/1` reads. Put the limiter before interceptors whose work a rejected call should not cost, and after one, such as a tracing interceptor, that should see the rejection.
- **Restarts.** `start_link(Name, Options)` registers the limiter as `Name` and names its table `Name`, so an interceptor made from it goes on working when a supervisor restarts it, with empty buckets. An interceptor made from a limiter started with `start_link(Options)` fails the calls it limits with `internal` once the limiter is gone. Options that cannot work, such as a policy for something that is not a method path, fail the start with `{error, {invalid_option, Name}}`; `clock` injects a clock for tests.

### Metrics and diagnostics

A server started with `telemetry => true` emits two [`telemetry`](https://hex.pm/packages/telemetry) events for every call whose REQUEST arrived, whatever becomes of it, so calls that the protocol's checks, the admission, the authorizer or an unknown method rejected before a handler ran count too, as in the Go and Rust servers' metrics (`trevrpc_telemetry`):

- `[trevrpc, server, call, start]`, with the measurements `monotonic_time` and `system_time` of when the stream opened.
- `[trevrpc, server, call, stop]`, with `duration` (native units since the stream opened), `monotonic_time`, and `request_body_len` and `response_body_len`, the bytes of a call's single request and response messages (0 for a direction that streams).

Both have the metadata `method`, `service`, `method_name`, `kind`, `registered`, `peer`, `transport` (the [transport](TCP-Fallback.md#which-transport-is-in-use) the call arrived over, always known) and `telemetry_span_context`, a reference a call's two events share; the stop event also has the `status` the call ended with, which is what the client got, except that an `internal` one keeps its message. `registered` is false for a method the server does not have, whose names are then whatever the client sent, so do not use them as labels. A call that its deadline, the client, shutdown or the end of its connection stopped still emits its stop, with `deadline_exceeded`, `cancelled` or `unavailable`. Each call's events are emitted once and in pairs: an admitted call's by its connection's process, which alone learns how the call ended, however it ended, and a call rejected before admission by its own process. Handlers run inline there, so they must not block; neither event holds the request's metadata or messages. The events are off by default, as Go's and Rust's metrics are until set: building and emitting them took 7% of small unary calls' throughput over QMux on the benchmark host even with no handler attached (streams and QUIC calls lost none measurable), and they cost nothing when off.

```erlang
{ok, Server} = trevrpc_server:start(#{..., telemetry => true}),
telemetry:attach(rpc_durations, [trevrpc, server, call, stop],
    fun(_, #{duration := Duration}, #{registered := true, method := Method, status := Status}, _) ->
            my_metrics:observe(rpc_duration, Method, trevrpc_status:code(Status), Duration);
        (_, _, _, _) ->
            ok
    end, []).
```

The runtime's diagnostics are structured `logger` reports (`trevrpc_log`): a map with a `phase`, named as the [Go server's diagnostic phases](Go-Guide.md#observability) are where one matches (`handler_panic`, `authorizer_panic`, `interceptor_panic`, `admission_panic`, `invalid_response`, `internal_error`, `shutdown_incomplete`, `tls_handshake_failed`, `misdirected_request`, `session_admission`, `session_upgrade`, `session_upgrade_success`, ...), and the fields that describe it, such as the call's `method`, under the logger domain `[trevrpc, server]` (`[trevrpc, client]`, `[trevrpc, codec]` and `[trevrpc, validator]` for the others). Levels follow Go's: `error` for crashes, internal errors, invalid responses and incomplete shutdowns, `warning` for connections the server refused, and `debug` for what clients cause, such as failed TLS handshakes, browser session events and misdirected requests. Reports never hold messages, metadata or HTTP headers: an exception is reported by its `class`, its `reason`'s tag, its `location` and its `stack`, without arguments, and a value a callback returned by its shape. Route or filter them with ordinary logger handlers:

```erlang
logger:add_handler(trevrpc_diagnostics, logger_std_h, #{
    config => #{file => "trevrpc.log"},
    filters => [{trevrpc, {fun logger_filters:domain/2, {log, sub, [trevrpc]}}}],
    filter_default => stop
}).
```

### OpenTelemetry

The Hex package `trevrpc_opentelemetry` instruments servers and clients with OpenTelemetry, following its semantic conventions for RPC with `rpc.system.name` `trevrpc`, so `trevrpc` itself does not depend on OpenTelemetry. It works as Go's [`oteltrevrpc`](Go-Guide.md#opentelemetry) and Rust's [`trevrpc-opentelemetry`](Rust-Guide.md#observability) do:

- `trevrpc_opentelemetry:attach_metrics()` attaches a `telemetry` handler to the [stop event](#metrics-and-diagnostics) that records `rpc.server.call.duration` and the `rpc.server.request.size` and `rpc.server.response.size` histograms of body sizes for every call of every server in the node started with `telemetry => true`, by `rpc.method` (`_OTHER` for unregistered methods), `rpc.response.status_code` (such as `NOT_FOUND`), and the call's transport: `network.transport` (`quic` over QUIC, HTTP/3 and WebTransport, `tcp` over the [TCP fallbacks](TCP-Fallback.md)) and `trevrpc.transport` (such as `http2`). `detach_metrics()` stops it.
- `trevrpc_opentelemetry:interceptor()` traces each call a handler serves in a server span named after the method, with the same transport attributes, the current span of the call's process, so the spans the handler starts belong to it, and the `logger` reports of a handler's crash carry its trace and span IDs. It extracts the client's trace context from request metadata, but only continues it with `trust_remote => true`; otherwise, as suits a public API, the span links to the client's span, keeping the span of an earlier interceptor as its parent if there is one, and the client's baggage is dropped. Calls with `UNKNOWN`, `DEADLINE_EXCEEDED`, `UNIMPLEMENTED`, `INTERNAL`, `UNAVAILABLE` or `DATA_LOSS` get an error status, and the status's message, which an `internal` status keeps although the client is not told it, is recorded on the span as an exception event. A crashing handler's status only says "internal server error"; its cause is in the `handler_panic` report.
- `trevrpc_opentelemetry:propagate(CallOptions)` adds the trace context and baggage of the current context to a call's `metadata`.

```erlang
ok = trevrpc_opentelemetry:attach_metrics(),
{ok, Server} = trevrpc_server:start(#{
    %% ...
    telemetry => true,
    %% First, so that its span covers the interceptors after it.
    interceptors => [trevrpc_opentelemetry:interceptor(), ...]
}),

{ok, Reply, _} = example_greeter_v1_greeter:say_hello(Channel, Request,
    trevrpc_opentelemetry:propagate(#{timeout => 5000})).
```

Each uses the package's tracer and meter from the global providers, and the global propagator, unless the `tracer`, `meter` or `propagator` option gives another; the SDK's default propagators are trace context and baggage. The metrics use `opentelemetry_api_experimental`, as OpenTelemetry for Erlang has no stable metrics API yet, so an application that exports them adds the `opentelemetry_experimental` SDK beside `opentelemetry`. Start both SDKs before a server takes calls and before `attach_metrics` runs, as an application that depends on them does: the API caches the tracer and meter it finds, which do nothing without an SDK. The Gleam module `trevrpc/opentelemetry` in the same package has `attach_metrics`, `interceptor(options)` and `propagate(client_options)`.

### Request validation

The Hex package `trevrpc_protovalidate` checks requests against their [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules, CEL rules included, with the [`protovalidate`](https://hex.pm/packages/protovalidate) package, so `trevrpc` itself does not depend on protovalidate or CEL. It works as Go's [`protovalidatetrevrpc`](Go-Guide.md#request-validation) and Rust's `trevrpc-protovalidate` do. `trevrpc_protovalidate:new(DescriptorSets)` makes a [validator](#server) of the request types of the encoded `FileDescriptorSet`s it is given, such as the `descriptor_set/0` of the [service modules](#generated-code) of proto files that import `buf/validate/validate.proto`, for a server and for channels:

```erlang
{ok, Validator} = trevrpc_protovalidate:new([example_greeter_v1_greeter:descriptor_set()]),
{ok, Server} = trevrpc_server:start(#{
    %% ...
    routes => example_greeter_v1_greeter:routes(greeter_handler),
    validator => Validator
}),
{ok, Channel} = trevrpc_channel:start(#{
    %% ...
    validator => Validator
}).
```

- A request that breaks its rules fails with `invalid_argument`, a message naming the first violation, and a `buf.validate.Violations` detail listing up to 100, as on Go and Rust servers, which `trevrpc_violations:from_status/1` reads. A request whose rules cannot be evaluated for its values, such as a division by a field that is 0, or that does not decode, fails with `internal` and the reason.
- A server compiles the rules of each request type of its routes when it starts, and a rule that cannot compile, such as a CEL expression that does not parse, fails the start with `{validator, Type, Reason}`. A channel compiles a type's rules when its first call of the type starts, and fails each call of a type whose rules cannot compile with `internal`. A rule that only fails to evaluate for some values is left to each request's check, and logged as a `rules_not_evaluated` warning when it fails for the empty message, as a rule that fails for every message would.
- It checks the encoded request, decoding only the fields the rules read, so it works whatever the route's codec is. Routes and calls whose request type has no rules, directly or in a message it holds, are not checked and cost nothing, as the validator answers `none` for them. Nor is a type the descriptor sets do not have checked, so give it the `descriptor_set/0` of every service whose request types carry rules. `new/1` takes several, and keeps each file once. A type's compiled rules are kept in `persistent_term`, once per descriptor set, `regex` option and type, for as long as the node runs, so a server copies a few words into each call's process rather than the rules: make validators at startup, not of descriptor sets that keep changing.
- `string.pattern` rules and `matches()` calls run on OTP's `re`, which refuses patterns it would run with another meaning than RE2's and fails matches that backtrack too far. `trevrpc_protovalidate:new(DescriptorSets, #{regex => re2})` runs them on RE2 itself, in time linear in the subject, through the NIF of the [`re2`](https://hex.pm/packages/re2) package, which the application then depends on.

The Gleam module `trevrpc/protovalidate` in the same package has `new(descriptor_sets)` and `new_with_regex(descriptor_sets, regex)`, which make a `validator.Validator` for [`server.Config` and `channel.Config`](#gleam-server) from the `descriptor_set()` of the [generated Gleam service modules](#generated-gleam-code). Elixir calls `:trevrpc_protovalidate.new/1` with the `descriptor_set/0` of the [generated Elixir modules](#elixir).

### TCP fallback

The server listens on TCP for QMux over TLS by default, on the same port number as QUIC, or on any free port if that one is taken. `tcp_port => P` picks the port, `tcp => false` turns TCP off, and `trevrpc_server:tcp_port/1` returns it. Connections over either transport share the server's limits. A TLS client has `tls_handshake_timeout` for its TLS handshake and again for its QMux parameters, at most `max_tls_handshakes` handshakes run at once, and a QMux client that stops reading is dropped after the connection idle timeout. The listener dispatches on ALPN like the Go and Rust servers' ([TCP Fallback](TCP-Fallback.md#ports-and-alpn-dispatch)): `qmux-02.trevrpc-1` always, `h2` with `http => true` or an [HTTP fallback](#http-fallback), and `http/1.1` with `webtransport => true` or a fallback. HTTP/2 and HTTP/1.1 connections count against `max_connections` from their TLS handshake on, and an HTTP/1.1 client has `tls_handshake_timeout` to start each request and send its head.

Behind a TCP load balancer that passes TLS through, `trusted_tcp_proxies` lists its networks, as `{Address, PrefixLength}` tuples or in CIDR notation (`[<<"10.0.0.0/8">>, <<"fd00::/8">>]`). A connection from one of them must begin with a PROXY protocol header, version 1 or 2, within `tls_handshake_timeout`, and the client the header names becomes the `peer` of its calls, admission requests and fallback requests. A header that names no client, such as the `LOCAL` header of a health check, leaves the load balancer's address. A connection without a valid header is closed and logged as a `proxy_header_failed` warning. Connections from other networks are never read for a header ([Client Addresses](Operations-Limits-and-Security.md#client-addresses)).

### UDP load balancers

A UDP load balancer cannot open a connection with a PROXY header, so one in front of the QUIC port puts a version 2 header in front of every datagram it forwards. `trusted_udp_proxies` lists its networks, in the notation of `trusted_tcp_proxies`. The server strips the header before QUIC reads the datagram, so QUIC keeps talking to the load balancer, whose address is where replies go, and the client the header names becomes the `peer` of the connection's calls, admission requests and fallback requests, over native QUIC, HTTP/3 and WebTransport. The peer is read the first time a call asks for it, so a header forged later does not move the connection to another client. A `LOCAL` header, or one for another address family than UDP over IPv4 or IPv6, leaves the load balancer's address. A datagram with nothing after its header, as a health check sends, is dropped without a report, and the client it names is not kept (the Go and Rust servers keep it). Datagrams from other networks are never read for a header, so clients cannot claim another address.

A datagram from a trusted network without a valid header is dropped, and the datagrams dropped are logged as a `proxy_header_failed` warning at most once every 10 seconds. The server remembers each load balancer address for a minute after its last datagram, and up to 262144 of them; datagrams from further addresses are dropped. UDP source addresses can be spoofed, so trust only networks that the internet cannot send packets from.

The header takes 28 bytes (IPv4) or 52 bytes (IPv6) of every datagram. erlang_quic's receive buffers are far larger than a datagram (64 KiB on `gen_udp`, 8 KiB on `socket`), so a client packet that fills the path's MTU is read whole. Every listener of the pool runs the filter, and a listener on the `socket` backend that has fallen behind no longer sheds the datagrams of unknown connections early with it, as it cannot tell which they are before the filter has run.

### Android (HTTP/3 and HTTP/2)

With `http => true`, the server also serves the [HTTP mapping](HTTP3.md) that the Kotlin Cronet client uses: each call is a `POST` to the HTTP path with media type `application/trevrpc`. The UDP socket then also offers ALPN `h3` and the TCP listener `h2`, and HTTP/2 responses advertise HTTP/3 with `Alt-Svc`.

```erlang
{ok, Server} = trevrpc_server:start_link(#{
    ...,
    http => true,
    http_admission => fun(#{authority := Authority}) -> Authority =:= <<"rpc.example.com">> end
}).
```

Before a call is accepted, a request off the HTTP path gets `404`, another method `405`, another media type `415`, one that `http_admission` refuses `403` (`500` if the admission fails), and one past `max_streams_per_connection`, or on a server shutting down, `503`. The admission is optional, gets the same request map as the [browser admission](#browsers) with `protocol` `<<"HTTP/3.0">>` or `<<"HTTP/2.0">>`, and runs in the connection's process, so keep it quick. After the `200`, a call has the deadlines and limits it has over native QUIC, its request stream is credited as its handler reads, and, as over native QUIC, a stream receives one frame ahead of its handler. A client cancels a call by resetting its stream, and the server cancels with `H3_REQUEST_CANCELLED` or `CANCEL`. On shutdown, clients get a `GOAWAY` at once, and a request already on its way gets `503`. An HTTP/2 connection without a call for the `connection_idle_timeout` is closed. Requests for other paths go to the [HTTP fallback](#http-fallback), when there is one.

### Browsers

With `webtransport => true`, the server also serves the [browser client](JavaScript-Guide.md) at the HTTP path: [WebTransport](WebTransport.md) over HTTP/3 on the UDP socket, which then also offers ALPN `h3`, and its fallback, QMux over WebSocket, on the TCP listener, which then also offers `http/1.1`.

```erlang
{ok, Server} = trevrpc_server:start_link(#{
    ...,
    webtransport => true,
    webtransport_admission => trevrpc_admission:same_origin([<<"https://app.example.com">>])
}).
```

The admission is a fun that gets the request, a map with `method`, `protocol`, `path`, `authority`, `origin` when present, `secure`, `headers` and `peer`, and returns whether to admit it. The default, `trevrpc_admission:no_origin/1`, refuses every request with an `Origin`, which browsers always send, so configure one before serving browsers: the `Origin` check is the defence against cross-site WebSocket hijacking. `trevrpc_admission:same_origin/1` admits like Go's `SameOriginAdmission`: requests without an `Origin`, the server's own origin, and the listed origins.

A WebSocket session needs a `GET` upgrade that offers the subprotocol `qmux-02.trevrpc-1` (else `400`), and a WebTransport session a `CONNECT` that offers the WebTransport protocol `trevrpc-1`, if it offers any (else `400`). Both need the admission to accept them (else `403`, or `500` if the admission fails). Over HTTP/1.1, a request at the HTTP path that is not a WebSocket upgrade gets `505`, as TrevRPC over HTTP needs HTTP/2 or HTTP/3, and a stopping server answers `503`. Requests off the HTTP path go to the [HTTP fallback](#http-fallback), or get `404` without one.

An HTTP/3 connection carries one WebTransport session (a second `CONNECT` gets `503`), whose calls count against `max_streams_per_connection` as a connection's do, and WebSocket sessions count as connections. The server accepts Chrome's and Firefox's WebTransport draft, Safari's, and the latest drafts. The messages of unreliable directions travel as session datagrams. The server reads the [message streams](#message-streams) of requests, which the client opens as unidirectional streams of the session, and sends its own for droppable responses, each with the call's priority or its message's own urgency, and abandoned by `supersede` while it is still being written, as over native QUIC. On shutdown a session is drained (`WT_DRAIN_SESSION`), its calls get the graceful shutdown timeout, and it is closed.

A session holds each stream to about a window ahead of its call, as the other transports do: erlang-webtransport returns a stream's credit to the client as the call reads it, so a call that reads slowly holds back its own client only, and the session's other calls go on. The window is the QUIC stream window, and the session's bytes count against the connection's window, as over native QUIC. A call that writes without reading is held back at its window and does not fail.

### HTTP fallback

With `http_fallback => Handler`, every HTTP request TrevRPC does not claim goes to `Handler`, over HTTP/3, HTTP/2 and HTTP/1.1, such as the static content of the web application that calls the server, from the same port ([Serving Other HTTP Content](HTTP3.md#serving-other-http-content)). TrevRPC claims the HTTP path while `http` or `webtransport` is on; a fallback alone serves every path, and turns on `h3` on the UDP socket and `h2` and `http/1.1` on the TCP listener. The handler is a fun of one argument, run in a process of its own for each request, which answers through `trevrpc_http_request`, in the manner of Cowboy's `cowboy_req`:

```erlang
Fallback = fun(Req) ->
    case trevrpc_http_request:path(Req) of
        <<"/">> -> trevrpc_http_request:reply(Req, 200, [{<<"content-type">>, <<"text/html">>}], Html);
        _ -> trevrpc_http_request:reply(Req, 404, [], <<>>)
    end
end,
{ok, Server} = trevrpc_server:start_link(#{..., http => true, http_fallback => Fallback}).
```

| Function                                                                         | Purpose                                                                                                                 |
| -------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `method/1`, `path/1`, `qs/1`, `headers/1`, `header/2,3`, `authority/1`, `peer/1` | The request; header names are in lower case                                                                             |
| `protocol/1`                                                                     | `<<"HTTP/3.0">>`, `<<"HTTP/2.0">>` or `<<"HTTP/1.1">>`                                                                  |
| `read_body/1,2`                                                                  | The body as it arrives: `{more, Data, Req}` until `{ok, Data, Req}`; the client is held a window ahead of what was read |
| `reply/4`                                                                        | A whole response                                                                                                        |
| `stream_reply/3`, `stream_body/3`                                                | A streamed response, whose writes wait for a client that reads slowly                                                   |

In Gleam, `server.Config`'s `http_fallback` takes a function over the same functions, in `trevrpc/http_request`:

```gleam
import gleam/bytes_tree
import gleam/option.{Some}
import trevrpc/http_request.{type Request}
import trevrpc/server

fn serve(request: Request) -> Nil {
  let _ = case http_request.path(request) {
    "/" -> http_request.reply(request, 200, [#("content-type", "text/html")], bytes_tree.from_string(html))
    _ -> http_request.reply(request, 404, [], bytes_tree.new())
  }
  Nil
}

let config = server.Config(..server.config(4433, "cert.pem", "key.pem", routes), http: True, http_fallback: Some(serve))
```

Headers are `List(#(String, String))`, `header` returns a `Result`, and `peer` a `Peer(address:, port:)` with the address as text. `read_body(request, http_request.read_options())` returns `Ok(More(data, request))` until `Ok(Last(data, request))`, or `Error(Nil)` if nothing arrived in time; `ReadOptions` sets `length` and `timeout`. Response bodies are `BytesTree`s, `stream_body` ends the body with `fin: True`, and the responses return `Error(Nil)` once the client is gone. A handler that panics is one that fails.

- A handler that returns without answering gets `204`, one that fails before it answered `500`, and one that fails while it streams has its stream reset (over HTTP/1.1, the connection closed). A client that resets the stream stops the handler's process.
- HTTP/2 and HTTP/1.1 responses advertise HTTP/3 with `Alt-Svc` unless the handler set it. HTTP/2 and HTTP/3 responses drop the HTTP/1.1 connection headers.
- A request takes a stream slot of its connection, so one past `max_streams_per_connection` gets `503`, as does one on a server shutting down. It does not count toward `max_concurrent_requests`, and the admissions do not apply to it.
- On shutdown, a request in flight gets the graceful shutdown timeout to finish, then its process is killed and its stream reset.
- Writes wait as long as it takes for a client that reads slowly. A client that stops reading its TCP connection altogether is dropped after `tcp_user_timeout` (`connection_idle_timeout` by default; `TCP_USER_TIMEOUT`, Linux only), as on every TCP connection of the server; over HTTP/1.1, which has no flow control of its own, that is what ends a write to it, which then fails, or the handler's process is stopped. An HTTP/1.1 connection with no request in flight is closed after `tls_handshake_timeout`, which never cuts off a request in flight.
- Over HTTP/3, a `CONNECT` off the HTTP path goes to the fallback too, as on the Go server. quic_h3 itself refuses a plain `CONNECT` from a client that did not advertise extended `CONNECT`.

### Development certificates

`trevrpc_dev_certificate` is the rotating self-signed certificate of the Go and Rust runtimes, for local development: an ECDSA P-256 certificate for `localhost`, `127.0.0.1` and `::1` by default, valid for 13 days and presented for 6 before the next one replaces it, which browsers trust by hash for WebTransport ([Development certificates](WebTransport.md#development-certificates)). It is a process that holds its certificates, so it starts before the servers that present it:

```erlang
{ok, Certificate} = trevrpc_dev_certificate:start_link(), % or (#{hosts => [...], name => Name})
{ok, Server} = trevrpc_server:start_link(#{
    port => 4433,
    development_certificate => Certificate,
    webtransport => true,
    webtransport_admission => trevrpc_admission:same_origin([<<"http://localhost:3000">>]),
    routes => Routes
}),
ok = file:write_file("trevrpc-cert.pem", trevrpc_dev_certificate:pem(Certificate)).
```

- **Presenting it.** The server presents the certificate over QUIC and TCP, asking it for the certificate of each handshake, so a rotation needs no restart. It takes no other TLS credentials: `cert`, `certfile` and the others with it fail the start with `{invalid_option, development_certificate}`, as the published hashes would not match another certificate, and so does a certificate that is not running.
- **The hashes.** The server answers `GET` and `HEAD` requests for its HTTP path followed by `/certificate-hashes` (`/trevrpc/certificate-hashes` by default) with the hashes of the current and the next certificate as JSON, over HTTP/3, HTTP/2 and HTTP/1.1, for the JavaScript client's `fetchServerCertificateHashes`. That path is TrevRPC's whenever the server speaks HTTP (`http`, `webtransport` or `http_fallback`): without a development certificate it answers `404` rather than going to the fallback. Both answers allow any origin to read them. A request for another name than the connection's SNI gets `421` first.
- **Elsewhere.** `trevrpc_dev_certificate:handler/1` is an [HTTP fallback](#http-fallback) handler with the same answers, for publishing the hashes from another server, and `hashes/1` returns them as binaries.
- **Native clients.** `pem/1` returns the current and the next certificate, for a client to trust as roots across one rotation: an Erlang channel's `cacerts` or `cacertfile` takes them, as it takes any self-signed server certificate.
- **Lifetime.** `start_link` links the certificate to the caller, and `start` does not. A server that presents one that stopped fails its handshakes, and keeps running. `credentials/1` returns the certificate and key of the moment, for presenting it elsewhere.

### Certificate resolvers and ACME

With `certificate => Resolver`, every QUIC and TCP handshake asks `Resolver` for its certificate, as Go's `GetCertificate` and Rust's `ResolvesServerCert` do, so a renewed certificate, or one per server name, is served from the next handshake on, without a restart. It excludes the other TLS credentials.

```erlang
{ok, Server} = trevrpc_server:start_link(#{
    certificate => fun
        (#{acme_challenge := true, server_name := Name}) -> my_acme:challenge_certificate(Name);
        (#{server_name := Name}) -> my_acme:certificate(Name)
    end,
    acme_tls_alpn => true,
    routes => Routes
}).
```

- **The hello.** The resolver gets a map with the `server_name` (SNI) the client sent, a binary or `undefined`, the `transport`, `quic` or `tcp`, and `acme_challenge`. It returns `{ok, #{cert => Der, key => Key}}`, with a `cert_chain` if there is one, as the `cert`, `key` and `cert_chain` options take them, or `{error, Reason}`, which fails the handshake, as when there is no certificate yet.
- **Where it runs.** It runs in a process of its own, after the ClientHello, once per handshake, so it must return quickly, from what it holds: an ACME client orders and renews certificates on its own. One that takes longer than `tls_handshake_timeout` (over TCP, what is left of it after the ClientHello) is killed, so that a resolver that stalls cannot hold the TCP listener's handshake slots. A resolver that runs out of time, crashes, or returns anything else, such as a key that is not a decoded private key, fails the handshake too, and is logged as an error (`certificate_timeout`, `certificate_panic`, `invalid_certificate`).
- **TLS-ALPN-01.** With `acme_tls_alpn => true`, the TCP listener also offers `acme-tls/1` ([RFC 8737](https://www.rfc-editor.org/rfc/rfc8737)), last. A handshake that offers it and none of the protocols the listener serves is an ACME certificate authority's challenge: the resolver gets `acme_challenge => true` and returns the challenge certificate, and the connection is closed once the handshake completed. QUIC never offers it, as certificate authorities validate the challenge over TCP only, so it needs the TCP listener, and a resolver. See [Certificates from ACME](Operations-Limits-and-Security.md#certificates-from-acme) for what the deployment needs.

#### autocert

The [`autocert`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/autocert) package gets certificates from an ACME certificate authority, Let's Encrypt by default, through TLS-ALPN-01, and renews them, as Go's `autocert` and Rust's `rustls-acme` do. It needs only OTP and works with any TLS server, so it does not depend on TrevRPC; its resolver is what the `certificate` option takes:

```erlang
{ok, Manager} = autocert:start_link(#{
    domains => [<<"api.example.com">>],
    contact => [<<"mailto:ops@example.com">>],
    cache_dir => "/var/lib/myapp/acme",
    accept_tos => true
}),
%% UDP and TCP port 443: the certificate authority validates over TCP on 443.
{ok, Server} = trevrpc_server:start_link(#{
    port => 443,
    certificate => autocert:resolver(Manager),
    acme_tls_alpn => true,
    routes => Routes
}).
```

- **One certificate.** A manager orders one certificate for all its `domains`, and serves it to handshakes for any of them, or without a server name. It keeps the certificate and the account key in its `cache_dir`, so that a restart serves the certificate at once, and neither registers a new account nor orders a new certificate, which count against the certificate authority's rate limits. Until the first certificate is issued or loaded, handshakes other than the challenge's fail.
- **Renewal.** It renews the certificate in the window the certificate authority suggests through ACME Renewal Information ([RFC 9773](https://www.rfc-editor.org/rfc/rfc9773)), which Let's Encrypt offers, or `renew_before` (30 days, or a third of the certificate's lifetime if that is less) before it expires. It looks at the certificate at least once a day, and tries a failed order again after 10 seconds, then twice as long each time, up to an hour, logging each failure as a warning under the `[autocert]` logger domain.
- **Other options.** `directory` names another certificate authority, such as Let's Encrypt's staging one (`https://acme-staging-v02.api.letsencrypt.org/directory`), `contact` the account's contact URIs, and `ssl` the options of the connections to the directory, which verify it against the OS's trusted certificates by default. `accept_tos => true` agrees to the certificate authority's terms of service, and is required.
- **Elsewhere.** `autocert:ssl_handshake/3` completes the handshakes of an `ssl` listener with a resolver's certificates, and `certificate/2` and `challenge_certificate/2`, which call the manager, serve any other server.

With several replicas behind a name, the certificate authority may reach any of them, so one must get the certificate and share it: managers do not share their pending challenges. See [Certificates from ACME](Operations-Limits-and-Security.md#certificates-from-acme) for the rest of what the deployment needs.

## Client

```erlang
{ok, Channel} = trevrpc_channel:connect(#{host => "localhost", port => 4433, cacertfile => "ca.pem"}, 5000),

{ok, #{message := Message}, _} = example_greeter_v1_greeter:say_hello(Channel, #{name => <<"you">>}),

{ok, Call} = example_greeter_v1_greeter:chat(Channel, #{timeout => 5000}),
ok = trevrpc_client:send(Call, #{name => <<"you">>}),
{ok, #{message := Reply}} = trevrpc_client:recv(Call),
ok = trevrpc_client:close_send(Call),
{eof, Trailers} = trevrpc_client:recv(Call).
```

### Connecting

`trevrpc_channel:connect(Options, Timeout)` starts a channel linked to the caller and waits until its first connection is ready; `start_link/1` and `start/1` return at once, and `wait_until_ready/2` waits later. `close/1` closes it.

| Option                                                                                                                                                             | Default                                | Purpose                                                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `host`, `port`                                                                                                                                                     | required                               | The server's QUIC address                                                                                                                                                   |
| `tcp_host`, `tcp_port`                                                                                                                                             | as `host`, `port`                      | The server's TCP listener                                                                                                                                                   |
| `transport`                                                                                                                                                        | `auto`                                 | `quic`, `tcp` (QMux over TLS) or `auto`, which races them ([below](#tcp-fallback-1))                                                                                        |
| `fallback_delay`                                                                                                                                                   | 300 ms                                 | How long `auto` gives QUIC before racing TCP                                                                                                                                |
| `reprobe_interval`                                                                                                                                                 | 5 minutes                              | How long reconnects go straight to TCP after it won                                                                                                                         |
| `cacertfile`, `cacerts`                                                                                                                                            | the OS trust store                     | Trusted certificates; may be the server's own self-signed one                                                                                                               |
| `server_name`, `verify`                                                                                                                                            | `host`, `true`                         | The name to verify and to send in SNI, and whether to verify at all                                                                                                         |
| `connect_timeout`, `idle_timeout`                                                                                                                                  | 10 s, 30 s                             | Handshake timeout, and how long a connection may sit idle                                                                                                                   |
| `tcp_user_timeout`                                                                                                                                                 | `idle_timeout`                         | The QMux connection is dropped when its sent data stays unacknowledged that long (`TCP_USER_TIMEOUT`, Linux only)                                                           |
| `max_frame_size`                                                                                                                                                   | 4 MiB                                  | Largest frame                                                                                                                                                               |
| `min_quic_connections`, `max_quic_connections`, `quic_connection_call_rate`, `quic_connection_byte_rate`, `quic_crowded_dial_wait`, `quic_connection_idle_timeout` | see [below](#several-quic-connections) | The QUIC connection pool                                                                                                                                                    |
| `compression`, `stream_compression_memory`, `field_compression`                                                                                                    | none, 64 MiB, `true`                   | [Compressed messages](#compressed-messages)                                                                                                                                 |
| `connection_metadata`                                                                                                                                              | none                                   | Metadata for every call; see [below](#connection-metadata)                                                                                                                  |
| `early_data`                                                                                                                                                       | `false`                                | Send the calls of methods with the `early_data` method option as 0-RTT early data on resumed QUIC connections ([details](Connection-Lifecycle.md#tls-resumption-and-0-rtt)) |
| `validator`                                                                                                                                                        | none                                   | Checks the requests of calls before they are sent; see [Calls](#calls)                                                                                                      |

A channel follows the [connection lifecycle](Connection-Lifecycle.md) of the other runtimes: each connection is a generation, calls never move between generations, calls made while it reconnects fail at once with `unavailable`, and reconnects back off from 100 ms to 30 s with jitter. `trevrpc_channel:subscribe/1` sends the calling process `{trevrpc_channel, Channel, State}` messages with the channel's state, `{ready, Generation}`, `connecting` or, last, `closed`, now and after every change, until `unsubscribe/1` or the process exits. `generation/1` and `transport/1` say which generation is current and over which transport, and `datagram_stats/1` gives the connection's datagram counters. `connection_stats/1` reads a snapshot of the [stats of the current connection](Connection-Lifecycle.md#connection-stats) as the client sees them, the same map `trevrpc_call:connection_stats/1` gives a handler, or `none` while connecting and once closed; over QUIC, sample it on a timer.

### Several QUIC connections

A QUIC connection's packets all go through one erlang_quic process, so one connection's calls share one core, and that process slows down as many streams queue data on it. Like the [Rust channel](Rust-Guide.md#several-quic-connections), a channel therefore spreads its native QUIC calls over a pool of connections:

- The pool starts with `min_quic_connections` (default 1) and grows under load up to `max_quic_connections` (default the schedulers online, from one to four). Once a generation's own connection is up, the channel dials the rest of the minimum in parallel and measures the round trip, and `wait_until_ready/2` and `connect/2` return once none is being dialled any more: each has joined, or failed and is dialled again later.
- While the channel starts calls faster than `quic_connection_call_rate` (5,000 a second per connection) or moves bytes faster than `quic_connection_byte_rate` (20 MB/s per connection), each call goes to the connection with the fewest in flight, and the channel dials another connection when every one carries that rate and two calls.
- Streaming calls stay on the connection they start on. A streaming call that finds its connection crowded waits up to `quic_crowded_dial_wait` (100 ms) for the connection the channel dials, and a burst of streams waits for as many as it needs. On a slow link many streams fit in a round trip without crowding it, so such a channel keeps one connection.
- Below both rates every call goes to the generation's own connection, and a connection the pool added closes once it went unused for `quic_connection_idle_timeout` (30 s). A call with a datagram flow always goes to the generation's own connection.
- A lost connection fails only its own calls. One of the minimum is dialled again, backing off as the channel does to reconnect; one the pool added is not. The generation lives as long as its own connection.

Each connection counts against the server's connection limit and has its own congestion controller, which takes a larger share of a slow or lossy link than one connection would. QMux over TLS always uses one connection.

### TCP fallback

With `transport => auto`, the default, a channel starts QUIC and, if it has not connected after `fallback_delay` or fails before, races QMux over TLS against it; the first to connect wins. Once QMux won, reconnects go straight to it for `reprobe_interval` before trying QUIC again. This is the policy of the Go, Rust and JavaScript channels ([TCP Fallback](TCP-Fallback.md#racing-and-memory)).

### Connection metadata

Metadata that every call carries, such as a bearer token, can be set once on the channel as [connection metadata](Protocol-and-Wire-Format.md#connection-metadata). Each connection carries it in full until the server confirms it stored it, and later calls refer to it by ID; each connection of the [pool](#several-quic-connections) and each new generation starts with nothing confirmed. The server merges it into each call's metadata before validation; a call's own `metadata` wins for a key both have.

```erlang
{ok, Authorization} = trevrpc_bearer:metadata(Token),
{ok, Channel} = trevrpc_channel:connect(#{
    host => "localhost", port => 4433, cacertfile => "ca.pem",
    connection_metadata => Authorization
}, 5000),
{ok, Refreshed} = trevrpc_bearer:metadata(RefreshedToken),
ok = trevrpc_channel:set_connection_metadata(Channel, Refreshed).
```

`trevrpc_bearer:metadata(Token)` builds the `authorization` metadata of a bearer token (`Bearer <Token>`), matching what `trevrpc_bearer:token/1` and the Go and Rust servers parse; it works in a call's `metadata` option too. It returns an `invalid_argument` status for a token that is not an RFC 6750 `b64token`, which a server would reject as `unauthenticated`: a client bug that looks like an expired session. A handler reads the token with `trevrpc_bearer:token(trevrpc_call:metadata(Call))`, which returns `{ok, Token}`, or an `unauthenticated` status whose message tells missing credentials from malformed ones.

`set_connection_metadata/2` replaces it for the calls that start afterwards, and an empty map removes it; calls already running keep the set they started with, the replay of a refused [optimistic call](Protocol-and-Wire-Format.md#optimistic-stream-compression) included. Metadata that breaks the [key rules and limits](#statuses-and-errors) fails `connect/2` and `set_connection_metadata/2` with `invalid_argument`.

Servers keep at most 4 sets per native QUIC connection, QMux session and WebTransport session, and none over the HTTP mapping. A connection's sets live in an ETS table its connection process owns, which call processes read directly, so references do not wait on that process.

### Calls

`trevrpc_client` makes calls on a channel; generated client functions call it with the method's path, codec and schema options.

| Function                                         | Returns                                                               |
| ------------------------------------------------ | --------------------------------------------------------------------- |
| `unary(Channel, Path, Request, Options)`         | `{ok, Response, #{headers := H, trailers := T}}` or `{error, Status}` |
| `server_stream(Channel, Path, Request, Options)` | `{ok, Call}`; read with `recv/1`                                      |
| `client_stream(Channel, Path, Options)`          | `{ok, Call}`; write with `send/2`, then `close_and_recv/1`            |
| `bidi(Channel, Path, Options)`                   | `{ok, Call}`; `send/2`, `recv/1` and `close_send/1` in any order      |

- `recv/1` returns `{ok, Response}`, `{eof, Trailers}` once the call ended with OK, or `{error, Status}`. `recv(Call, Milliseconds)` waits at most that long and returns `timeout` if no response arrived, leaving the call open, so that a process can also send on a schedule; the call's deadline still ends it.
- `headers/1` waits for the response headers. `cancel/1` cancels the call.
- Over native QUIC, `send/2` may queue a request without waiting for the connection, up to 4 KiB and 50 ms at a time, as a server's `trevrpc_call:send/2` does with responses. A client learns that the server stopped reading, or that the connection ended, at the next `send/2` that waits, and at the latest at `close_send/1` (or `close_and_recv/1`).
- `recv_timed/1` and `recv_timed/2` read like `recv/1,2`, but return `{ok, Response, Timing}`: on a server-streaming or bidirectional call started with the `message_timing` option, `Timing` is a map of when the response's first and last bytes arrived and how many bytes it took (see [Message arrival timing](#message-arrival-timing)), and `none` on other calls.
- A call belongs to the process that started it, which opens its stream and is the only one that reads and writes it; if that process exits, the channel cancels the call. The process opens the stream on the channel's connection itself, then registers it with the channel. One killed between the two leaves the stream unused, which over native QUIC keeps one of the connection's stream credits until the connection closes (a QMux server ends such a stream, and the channel cancels it). A call is finished once `recv/1` returns `{eof, Trailers}` or `{error, Status}`, or after `cancel/1`.
- A request the codec cannot encode and a response it cannot decode end the call with an `internal` status, the first before anything is sent when it is the call's only request.
- A channel with a `validator`, which takes the server's [form](#server), checks the requests of the calls that name their `request_type`, as generated client functions do, after encoding them and before sending them, as the Go, Rust, browser and Python clients can. A unary or server-streaming call whose request breaks its rules fails with the validator's status, normally `invalid_argument` with the `buf.validate.Violations` detail the server would send, without opening a stream. `send/2` returns `{invalid, Status}` for such a streamed request, which is not sent, and the call goes on; `{error, Status}` still always means the call ended. The channel asks its validator about each request type once, when the first call of the type starts, and keeps the answer; a type it raises or answers anything else for fails each call of the type with `internal` as it starts, before it opens a stream, whatever its kind. Without a validator, calls pay nothing. Calls find the validator by the channel's pid in a `persistent_term`, and closing a channel that has one erases it, which makes the VM scan every process: nothing for a channel that lives as long as its connection to the server, but a node that opens and closes many channels with validators pays it each time. Servers should still check requests: other clients can skip it.

### Call options

| Option                                                   | Purpose                                                                                                                                                  |
| -------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `timeout`, `deadline`                                    | The call's deadline, in milliseconds from now or in `erlang:monotonic_time(millisecond)`; sent to the server and enforced locally                        |
| `metadata`                                               | Request metadata, a map of lowercase binary keys to binary values                                                                                        |
| `codec`                                                  | Encodes requests and decodes responses                                                                                                                   |
| `request_type`, `response_type`, `compression`           | The method's protobuf message names and how its messages may be compressed ([below](#compressed-messages))                                               |
| `delivery`                                               | How each direction's messages travel, `reliable`, `droppable` or `unreliable` ([below](#delivery))                                                       |
| `priority`                                               | The call's [priority](#call-priority) against the other calls on its connection                                                                          |
| `priority_updates`                                       | `true` lets a server-streaming call change its priority while it runs, holding its request stream open ([Call priority](#call-priority)). Off by default |
| `max_response_messages`, `max_response_stream_body_size` | The most response messages, and (decompressed) bytes, the call takes; past them it fails with `resource_exhausted`. None by default                      |
| `stream_idle_timeout`                                    | How long the call waits for its next response frame before it fails with `unavailable`; the waits of `recv/2` add up. None by default                    |
| `message_timing`                                         | `true` records when each response message of a server-streaming or bidirectional call arrives, for `recv_timed/1,2`. Off by default                      |

Generated client functions fill in the codec and the schema's options; options passed to them win. The response limits match the Rust client's call options ([Client Defaults](Operations-Limits-and-Security.md#client-defaults)), and a call that passes one cancels its stream.

### Message arrival timing

A server-streaming or bidirectional call started with `message_timing => true` records how its response messages arrive, and `recv_timed/1,2` returns the timing of each one as `#{first_byte_at, last_byte_at, wire_size, later_bytes}`, with the times in `erlang:monotonic_time(microsecond)`, the units of the [connection stats](Connection-Lifecycle.md#connection-stats). See [Message Arrival Timing](Connection-Lifecycle.md#message-arrival-timing) for what the fields mean. Unary and client-streaming calls ignore the option, and `recv/1,2` drops the timing.

The channel process stamps each piece of the call's response as it routes it to the calling process, so the times are when the channel got the bytes from erlang_quic's connection process (or its QMux connection), one hop after the socket. A caller that falls behind does not squeeze them together, but a channel busy with other calls' traffic stamps later. It stamps datagrams and message streams the same way, only for calls that asked.

### Delivery

A method's schema chooses how the messages of each streamed direction travel with `request_delivery` and `response_delivery` in `trevrpc.method` (see [Delivery](Protocol-and-Wire-Format.md#delivery)). The runtime takes the choice as the `delivery` option of routes and calls, `#{requests => Delivery, responses => Delivery}`, where `Delivery` is `reliable` (the default), `droppable` or `unreliable`; a direction the map leaves out is `reliable`. Generated routes and client calls carry `delivery => #{requests => unreliable, responses => droppable}` as the schema has it, and leave it out when both directions are reliable. Hand-written routes and calls can set it too, and an option that is not such a map is refused: `trevrpc_server:start_link/1` returns `{invalid_delivery, Option}` for a route, and a call fails with `invalid_argument`. A setting for a direction that does not stream has no effect, and the generators reject it.

Neither a `droppable` nor an `unreliable` direction is stream-compressed: a call offers [stream compression](Compression.md#stream-compression) and a server answers it only for the directions that are `reliable`, and the others compress their messages one by one, as ZSTD_MESSAGE. Both sides decide by their own schema, so they must agree on it. A `droppable` direction sends every message on a [message stream](#message-streams) of its own, and an `unreliable` one sends them as datagrams, and on message streams those that do not fit one.

A method with a `droppable` or `unreliable` streaming direction gets a flow, which ties the call's datagrams and message streams to it: a client gives such a call one when its connection is native QUIC and the server takes datagrams or unidirectional streams; a browser does over WebTransport, whose session datagrams the server reads and writes like QUIC's. A method with an `unreliable` streaming direction can send that direction's messages as [datagram messages](Protocol-and-Wire-Format.md#datagram-messages).

The call hands them to a process of its own, which packs the messages that queued while its last datagram went into as few datagrams as fit, without waiting for more, so a call that keeps up still sends each message at once; a call with 128 messages or 64 KiB queued waits for them to go, and drops the message if its deadline comes first. A message goes on a message stream (on the call's stream, where the call has none) instead when it does not fit the largest datagram the connection takes now, or when its datagram's send fails, as when the congestion window is full: erlang_quic refuses such a datagram at once rather than queue it, so the message arrives late but arrives. Servers and channels set erlang_quic's `min_recovery_duration` to 0, which turns its minimum off, so the window grows again a round trip after a loss, as RFC 9002 has it, instead of 100 ms after; with the default, paced datagrams on a lossy link found the window full far more often ([#623](https://trev.zip/llc/TrevRPC/issues/623)). A direction that sent datagrams ends with DATAGRAM_COUNT, for whose missing datagrams the receiver waits 10 ms. Datagram messages can be lost or reordered, but are never duplicated, and count towards the same limits as the stream's. Over QMux and HTTP, every message stays on the stream. A server holds the datagrams that overtake their REQUEST (64 datagrams, 64 KiB, 500 ms per connection), and a call queues at most 128 received datagram messages, or 64 KiB, dropping the rest.

### Message streams

A call with a flow, on native QUIC or WebTransport, sends each message of a `droppable` direction, and each message of an `unreliable` one that does not go in a datagram, on a [message stream](Protocol-and-Wire-Format.md#message-streams): a unidirectional stream that carries the call's flow ID and one message, written and finished together. A message stream is reliable alone and independent of the call's other messages, so it is not held back by the loss of the packets before it, arrives in any order relative to them, and can be abandoned while it is being written.

The client asks for them in its REQUEST (`message_streams`, set on every call with a flow), the server answers at dispatch, in an ANSWER, that it accepts request message streams when the client asked and the method's requests stream, and until that ANSWER arrives a client's request messages go on the call's stream: a call takes the ANSWER as it sends its next request. A server sends response message streams only to a client that asked, and flushes the call's HEADERS before its first. Neither side sends one after its direction ended. Over QMux, HTTP/3 request streams and HTTP/2 everything stays on the call's stream.

A direction has a process that opens and writes its streams, and takes up to 16 messages at a time: it waits for the peer's stream credit (`MAX_STREAMS`) to open one, for the connection's send queue to write it, and for the peer to acknowledge enough of the call's earlier streams, and the call, which hands each message to it, waits for a free one, within its deadline, rather than fall back to the call's stream. Each stream takes the call's [priority](#call-priority); erlang_quic takes turns among the incremental streams of one urgency, so among a call's streams, older ones do not always go first (it sends a non-incremental call's oldest first). A message's slot frees once the connection took its stream with its FIN, and it takes that only while the call's streams that the peer has not acknowledged, with this one, fit in two congestion windows of the connection (the first goes whatever its size, so a message larger than that still goes, alone). The process asks erlang_quic to tell it when the peer has acknowledged a stream (`quic:notify_stream_acked/2`, which TrevRPC's `trevrpc_quic` package has), and a stream the peer stopped counts as acknowledged. Over WebTransport the session's handler asks for it when it opens the stream, with the `notify_acked` option of erlang-webtransport's `open_stream` action (TrevRPC's `trevrpc_webtransport` package has it), and passes on what the session tells it, and the window is that of the QUIC connection under the session: a call over WebTransport is held back as one over native QUIC is. erlang_quic queues a stream's data with its FIN at once, up to 16 MiB for the connection, and a stream it took can no longer be abandoned, so without the budget the messages that a loss holds up would all have been taken already, where a supersede cannot reach them. What bounds the streams a peer holds open is the budget and its own `MAX_STREAMS`. The budget is the call's, but the window is the connection's: another call's data in flight does not count against it. The frames of a datagram that failed are the exception: the process that sends a call's datagrams hands them to the message streams without waiting for a free slot, which would hold back the messages behind them that fit a datagram. Up to 64 such frames, or 64 KiB of them (the bound of the datagram queue they come from), wait for one, and a frame past that is dropped, as the datagram it came from was lost: the messages of an `unreliable` direction can be lost, and Go and Rust make the caller wait here instead. A message the call itself sends, which does not fit a datagram or belongs to a `droppable` direction, always waits for its slot. A direction that finished one or more streams ends with a STREAM_COUNT of them, after any DATAGRAM_COUNT, right before the request FIN or the STATUS, and the receiving call waits, with no time limit, until it has read that many (a deadline, the call's cancellation or a reset ends the wait early).

A server lets each QUIC connection open up to 4 times `max_streams_per_connection` unidirectional streams plus 8 (room for HTTP/3's control, QPACK and grease streams), and each WebTransport session whose draft has flow control 4 times `max_streams_per_connection`; a channel lets its server open 72. The credit comes back as streams end, and each stream has a stream window that holds one frame. A call reads at most 16 of its streams at a time, as many as a sender keeps unfinished; the bytes of the others wait unread, and so does the credit for them, until a stream ends and its message is taken, so a call that does not read its messages holds its peer back through flow control, and nothing is dropped. Their messages are merged with the call's other messages in the order they arrive, and count towards the same limits as the messages on its stream (`max_frame_size`, `max_stream_messages` and `max_stream_body_size`, and a channel's `max_response_messages` and `max_response_stream_body_size`). A stream that breaks the format fails the call: `invalid_argument` on a server, `internal` on a client, even while the end of the requests waits for the streams it announced. Streams of unknown types, of flow 0, of flows no call has, of a direction that ended, of a direction that does not stream, and of calls that did not negotiate them are stopped (`STOP_SENDING` with code 1) and ignored, and so are those that are still being read when their direction ends. A client delivers the response's message streams only after its HEADERS, and a server never holds a stream for a flow it has not seen. A reset stream is dropped silently.

A handler abandons the responses that are still being written when a newer one makes them stale, such as the next video frame or a fresh snapshot of state, and a client its requests the same way:

```erlang
%% In a handler, before sending the newest response:
ok = trevrpc_call:supersede(Call),
ok = trevrpc_call:send(Call, Snapshot).

%% On a client's bidirectional or client-streaming call:
ok = trevrpc_client:supersede(Call),
ok = trevrpc_client:send(Call, Snapshot).
```

They reset (QUIC `RESET_STREAM`, code 1) every message stream of the direction that is still being written, which is a stream waiting for the connection's send queue, and drop the messages still waiting for stream credit or for the budget, which have no stream yet. A stream the connection took, its FIN included, is never reset, even before the peer acknowledged it, so its message still arrives, and the STREAM_COUNT always matches the streams the receiver can read in full, so the receiving call never ends before the newest message. They affect only the messages already handed to the runtime, never those sent afterwards, and do nothing where the call has no message streams: a method whose direction is not `droppable` or `unreliable`, a client that did not ask or a server whose ANSWER did not accept them, and transports other than native QUIC and WebTransport. `supersede/1` of a client call raises `badarg` for a call that does not stream requests. `trevrpc_call:message_streams_received/1` counts the request messages that arrived on message streams.

A message can carry options, a `group` (a non-negative integer below 2^64) and a `layer` (0 to 255), which stay with the sender and let a supersede abandon only some of the unfinished messages: the filter `{before_group, G}` selects the messages of the groups below `G`, and `{from_layer, L}` those of layer `L` and above, in every group. `supersede/2` abandons what any filter in its list selects, and with an empty list, everything, as `supersede/1` does. Messages are group 0 and layer 0 unless `send/3` is given others. A `{before_group, G}` filter, unlike `{from_layer, L}`, lasts: the sender also drops every message of a group below `G` that it takes for a message stream afterwards, whether the runtime had already taken it from the application before the supersede or it is sent later, so a call that supersedes by group should tag every message (an untagged one is group 0). A later supersede before a lower group does not lower it. The options also take an `urgency`, a priority of the message's own (an integer from 0, larger values counting as 7), which its message stream takes instead of the call's, with the call's incremental flag (incremental for a call without a priority); erlang_quic ranks streams by urgency first. A message without one follows the call's priority, and one with it keeps it when `set_priority/2` changes the call's, which moves the call's other open message streams. Out-of-range options and unknown filters raise `badarg` before anything is sent or abandoned:

```erlang
ok = trevrpc_call:send(Call, Frame, #{group => Gop, layer => 1}),
ok = trevrpc_call:send(Call, Keyframe, #{group => Gop + 1, urgency => 2}),
ok = trevrpc_call:supersede(Call, [{from_layer, 1}]),

ok = trevrpc_client:send(Call, Frame, #{group => Gop}),
ok = trevrpc_client:supersede(Call, [{before_group, Gop}]).
```

The Gleam binding has the same as `message_options.MessageOptions(group:, layer:, urgency:)` and `message_options.BeforeGroup` / `FromLayer`, with `send_with` and `supersede_matching` in `trevrpc/handler` and `trevrpc/client`, which return `InvalidArgument` for out-of-range values.

### Call priority

A call's [priority](Protocol-and-Wire-Format.md#priority) ranks it against the other calls on its connection, with the meaning of RFC 9218's urgency (0, most urgent, to 7; larger values count as 7) and incremental flag. At one urgency, calls that are not incremental go one at a time ahead of the incremental ones, which share what is left in turns. A call without one ranks as urgency 3, incremental, so a bulk call at a lower urgency stops taking bandwidth from the interactive calls beside it:

```proto
rpc Upload(stream Chunk) returns (UploadResult) {
  option (trevrpc.method) = {priority: {urgency: 6}};
}
```

Generated routes and client functions carry the schema's default as `priority => #{urgency => 6, incremental => false}`, which hand-written ones can set too, and a call overrides it with its own `priority` option, a map whose `urgency` is 3 and `incremental` `false` when left out. The client gives the call's stream its priority as the stream opens, and the server gives the response stream the request's, or else the route's. In a handler, `trevrpc_call:request_priority(Call)` returns the client's, or `undefined`, and `trevrpc_call:set_priority(Call, #{urgency => 0})` changes the response's for the data written after it. The client may change the call's priority while it runs with [priority updates](Protocol-and-Wire-Format.md#priority-updates), which the server applies as it reads them: `request_priority/1` then returns the latest, and the latest change of the response's priority wins, the client's or the handler's. A server-streaming call runs as soon as its request message arrives; when the client holds back the end of its request stream, a process of its own reads the rest while the handler runs:

```erlang
%% A client call, at urgency 7 rather than the schema's 6:
{ok, Upload} = example_greeter_v1_greeter:upload(Channel, #{priority => #{urgency => 7}}),

%% In a handler, the response's from now on:
ok = trevrpc_call:set_priority(Call, #{urgency => 1, incremental => true}).
```

A client changes the priority of a running server-streaming, client-streaming or bidirectional call with `trevrpc_client:set_priority(Call, #{urgency => 1})`, in the calling process: the call's own streams take it at once, and a PRIORITY_UPDATE carries it to the server, in order with the requests. It returns `ok` without waiting for the connection; an update the send queue has no room for waits for the call's next write or read, and only the latest one is sent. Once the call ended its requests (`close_send/1`) or ended, it does nothing. Client-streaming and bidirectional calls take changes with no option. A server-streaming call takes them only when it starts with `priority_updates => true` (Gleam's `priority_updates: True`): it then holds back the end of its request stream, and ends it once it read the STATUS, or resets it when it is cancelled or fails. That costs an open request stream for the whole call, and a process on the server that reads it. Without the option, the call ends its request stream with its message, and `set_priority/2` does nothing for it. Servers of TrevRPC 1.14 and earlier wait for the end of the request stream before they run the call, so do not set the option for calls to them ([Compatibility Policy](Protocol-and-Wire-Format.md#compatibility-policy)).

Native QUIC, HTTP/3 and WebTransport set erlang_quic's stream priority, which orders streams by urgency and shares each urgency among its streams by the `incremental` flag ([Current Limitations](Current-Limitations.md#call-priority)), and QMux sessions schedule their streams by both parameters too, as Go's do. HTTP/2 ignores priorities. A call or route with a priority that is not such a map fails with `invalid_argument` or fails the server's start, and `set_priority/2` raises `badarg` for one.

### Compressed messages

Messages can travel compressed with zstd and a dictionary trained on your own messages, negotiated per connection as in the other runtimes ([Compression](Compression.md)). Servers and channels take the same settings:

```erlang
{ok, Dictionary} = file:read_file("metrics.dict"),
Compression = #{
    dictionaries => [#{data => Dictionary, messages => [<<"example.v1.MetricSample">>]}],
    level => 1
},
{ok, Server} = trevrpc_server:start_link(#{..., compression => Compression}),
{ok, Channel} = trevrpc_channel:connect(#{..., compression => Compression}, 5000).
```

Messages are opaque binaries to the runtime, so it learns their protobuf types from the route (`request_type`, `response_type`) and from the call options of the same names, which generated code sets, and picks each direction's dictionary from them. A message travels compressed only when that makes it smaller. A channel's first call on a connection asks which dictionaries the server shares, so its request messages go uncompressed until the answer arrives; a request stream starts compressing as soon as it has. Decompressed sizes count towards the frame size and body limits.

- `compression => message` (the schema's `COMPRESSION_MESSAGE`) on a route or in a call's options lets messages of 256 bytes or more travel [compressed without a dictionary](Compression.md#compression-without-a-dictionary) where none applies; `#{requests => message, responses => none}` sets the directions apart, for a type with a field marked `debug_redact`.
- `compression => stream` (`COMPRESSION_STREAM`) also lets each direction a method streams compress with one zstd context for the whole call, from its third message ([Stream Compression](Compression.md#stream-compression)). Channels compress requests [optimistically](Protocol-and-Wire-Format.md#optimistic-stream-compression): a call keeps a copy of up to 1 MiB of its requests until the server answers, and replays itself without stream compression, transparently, if the server refuses it before its handler runs. After a refusal, the connection's calls wait for the answer until one is answered again. Contexts take about 0.6 MiB to compress and 0.35 MiB to decompress for as long as the call lasts, within `stream_compression_memory` (256 MiB per server, 64 MiB per channel; 0 turns stream compression off); calls beyond it compress per message. Between peers that implement it, each direction is also [compressed field by field](Compression.md#field-compression), requests once the server answers and responses from the first, from the same budget; `field_compression => false` on the server or the channel turns that off, leaving zstd alone.
- Without settings, servers and channels still compress without a dictionary, or of the stream, where methods allow it.

## Statuses and Errors

A status is a map: `trevrpc_status:new(not_found, <<"missing">>)` is `#{code => not_found, message => <<"missing">>}`, and it can also carry `metadata` (trailing metadata) and `details` (a list of `#{type => FullName, value => Bytes}`: a message's full name, such as `<<"google.rpc.RetryInfo">>`, without a `type.googleapis.com/` prefix, and the encoded message). Codes are atoms named after the canonical codes (`cancelled`, `invalid_argument`, `deadline_exceeded`, `resource_exhausted`, `unavailable`, ...), whose numbers match gRPC's (`trevrpc_status:to_int/1`, `from_int/1`).

`internal` messages never reach clients: a call that ends with an `internal` status, or whose handler crashes, is answered with `internal` and the message `internal server error`, and the original goes to the logger, as on the Go and Rust servers. A call past its deadline ends with `deadline_exceeded`, and calls on a channel that is reconnecting fail with `unavailable`. `trevrpc_status:find_details(Status, Type)` returns the encoded details of a type, for the caller to decode. The runtime decodes two kinds itself.

The standard `google.rpc.RetryInfo` detail, which tells a client when to retry, needs no googleapis bindings: `trevrpc_status:with_retry_delay(Status, Milliseconds)` attaches it (replacing any `RetryInfo` the status had and keeping its other details), and `trevrpc_status:retry_delay(Status)` returns `{ok, Milliseconds}` from a failed call's status, such as one a server's [rate limit](#rate-limiting) rejected, or `error` when it has none. `with_retry_delay/3` and `retry_delay/2` take an `erlang:time_unit()` for other units; a delay is rounded down to a whole unit.

```erlang
{error, trevrpc_status:with_retry_delay(trevrpc_status:new(unavailable, <<"busy">>), 5000)}.

case example_greeter_v1_greeter:say_hello(Channel, Request) of
    {error, #{code := resource_exhausted} = Status} ->
        case trevrpc_status:retry_delay(Status) of
            {ok, Delay} -> timer:sleep(Delay);
            error -> ok
        end;
    Result ->
        Result
end.
```

And `trevrpc_violations:from_status/1` returns the violations of a `buf.validate.Violations` detail, which a server sends for a request that broke its [validation rules](Go-Guide.md#request-validation), as the maps gpb decodes `buf.validate.Violation` into (`#{rule_id => <<"string.min_len">>, field => #{elements => [#{field_name => <<"message">>, ...}]}, ...}`), so no bindings of `buf/validate/validate.proto` are needed.

Metadata keys are lowercase ASCII (letters, digits, `.`, `_` and `-`), at most 128 bytes, and do not start with `trevrpc-`; a map holds at most 64 entries, each value at most 8 KiB, and 64 KiB in all (`trevrpc_metadata`).

## Modules

The runtime's Erlang modules; the public ones are:

| Module                    | Purpose                                                                                        |
| ------------------------- | ---------------------------------------------------------------------------------------------- |
| `trevrpc_server`          | The server: listener, connection limit, graceful shutdown                                      |
| `trevrpc_admission`       | Admission of browser sessions and HTTP requests                                                |
| `trevrpc_call`            | The handler API                                                                                |
| `trevrpc_channel`         | The client channel: reconnects, generations, stream credit                                     |
| `trevrpc_client`          | Client calls                                                                                   |
| `trevrpc_codec`           | The codecs of routes and calls                                                                 |
| `trevrpc_status`          | Status codes and statuses, and `google.rpc.RetryInfo` details                                  |
| `trevrpc_bearer`          | Bearer credentials in the `authorization` metadata                                             |
| `trevrpc_authorizer`      | Ready-made [authorizers](#authorization-and-interceptors)                                      |
| `trevrpc_rate_limit`      | The [rate-limit interceptor](#rate-limiting)                                                   |
| `trevrpc_telemetry`       | The [call metrics](#metrics-and-diagnostics)' `telemetry` events                               |
| `trevrpc_log`             | The [diagnostics](#metrics-and-diagnostics): structured `logger` reports                       |
| `trevrpc_validator`       | The server's [request validation](#server)                                                     |
| `trevrpc_violations`      | `buf.validate.Violations` status details, encoded by hand                                      |
| `trevrpc_metadata`        | Metadata key rules and size limits                                                             |
| `trevrpc`                 | Protocol identifiers and the default frame size limit                                          |
| `trevrpc_frame`           | Frame encoding, and an incremental reader with the frame size and cumulative byte limits       |
| `trevrpc_wire`            | The control messages `RpcRequest`, `RpcHeaders`, `RpcAnswer` and `RpcStatus`, encoded by hand  |
| `trevrpc_datagram`        | Datagram payloads, the `delivery` option, and sending and receiving datagram messages          |
| `trevrpc_message_stream`  | The bytes of a message stream, and an incremental reader for one with a cumulative byte budget |
| `trevrpc_zstd`            | Compression settings, their negotiation, and ZSTD_MESSAGE payloads                             |
| `trevrpc_zstd_stream`     | Stream compression: ZSTD_STREAM_MESSAGE payloads and the memory budget                         |
| `trevrpc_pb`              | The protobuf wire primitives                                                                   |
| `trevrpc_http_request`    | The request of an [HTTP fallback](#http-fallback) handler                                      |
| `trevrpc_dev_certificate` | A rotating [development certificate](#development-certificates)                                |

The rest (`trevrpc_server_conn`, `trevrpc_server_call`, `trevrpc_stream`, `trevrpc_datagram_flows`, `trevrpc_message_streams` (the router of a connection's unidirectional streams), `trevrpc_message_stream_reader` and `trevrpc_message_stream_sender`, `trevrpc_quic`, `trevrpc_transport`, `trevrpc_qmux_websocket`, `trevrpc_tcp_listener`, `trevrpc_http`, `trevrpc_http1`, `trevrpc_webtransport`) is internal, as is `trevrpc_gleam_ffi`, the Gleam binding's calls into the runtime. The QMux implementation is the [`qmux`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/qmux) package, which `trevrpc` depends on, with QUIC varints (`qmux_varint`) that TrevRPC's frames use too; it is checked against the shared golden vectors in `testdata/qmux-golden-vectors.txt`, and `trevrpc_qmux_websocket` carries its records in WebSocket messages. The zstd codecs, `trevrpc_zstd` and `trevrpc_zstd_stream`, against `testdata/zstd-golden-vectors.txt`; the codecs write the bytes they hold.

## Gleam

The Gleam binding, `trevrpc/*` in the same `trevrpc` package, gives Gleam servers and clients typed calls over the runtime: native QUIC, QMux over TLS where UDP is blocked, the HTTP mapping for Android clients, WebTransport and QMux over WebSocket for browsers, and an [HTTP fallback](#http-fallback) for other HTTP requests. It holds no protocol logic of its own.

| Module                    | Purpose                                                                           |
| ------------------------- | --------------------------------------------------------------------------------- |
| `trevrpc/channel`         | Channels: connecting, transports, reconnects                                      |
| `trevrpc/client`          | Calls on a channel                                                                |
| `trevrpc/server`          | Servers and routes                                                                |
| `trevrpc/handler`         | A server call, as its handler sees it                                             |
| `trevrpc/http_request`    | A request of the [HTTP fallback](#http-fallback)                                  |
| `trevrpc/schema`          | Methods: their paths, codecs and schema options, as generated code describes them |
| `trevrpc/status`          | Status codes and statuses, and `google.rpc.RetryInfo` details                     |
| `trevrpc/metadata`        | Request and response metadata                                                     |
| `trevrpc/bearer`          | Bearer credentials in the `authorization` metadata                                |
| `trevrpc/rate_limit`      | The [rate-limit interceptor](#rate-limiting)                                      |
| `trevrpc/dev_certificate` | A rotating [development certificate](#development-certificates)                   |
| `trevrpc/opentelemetry`   | [OpenTelemetry](#opentelemetry), in the separate `trevrpc_opentelemetry` package  |
| `trevrpc/validator`       | The validators of servers and channels, which check requests                      |
| `trevrpc/violations`      | `buf.validate.Violations`: the violations of a request that broke its rules       |

### Generated Gleam code

`protoc-gen-trevrpc-gleam` is a protoc plugin built on `protoc-gen-trevrpc-erlang`. It generates Gleam types for a proto file's messages, which gpb encodes and decodes, so Gleam needs no protobuf runtime of its own, and a module per service over the binding. A Gleam project adds it as a dev dependency, `gleam add --dev protoc_gen_trevrpc_gleam`, and runs it as `gleam run -m protoc_gen_trevrpc_gleam/run`, as [`trevrpc generate --gleam`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) does; the `trevrpc-erlang` Nix package provides it as an escript, and from a checkout, `rebar3 escriptize` in `trevrpc-erlang/protoc-gen-trevrpc-gleam` builds it. The escript carries the Erlang plugin's modules and gpb, which is LGPL-2.1-or-later. Gleam's custom types compile to tagged tuples (`Point(x: 1, y: 2)` is `{point, 1, 2}`), which are gpb's records once they take the Gleam constructors' names. Generate into a Gleam project's `src/`, with every proto file the ones you generate import, `google/protobuf/*.proto` included:

```sh
protoc --plugin=protoc-gen-trevrpc-gleam=path/to/protoc-gen-trevrpc-gleam \
    -I proto -I path/to/TrevRPC/proto --trevrpc-gleam_out=src greet/v1/greeter.proto
```

For `greet/v1/greeter.proto` it writes the module `greet/v1/greeter.gleam`, beside it gpb's module `greet@v1@greeter_pb.erl` (with its `.hrl`) and `greet@v1@greeter_shim.erl`, which converts the fields whose representations differ, and for its service `Greeter`, `greet/v1/greeter_trevrpc.gleam`.

```gleam
import example/shapes/v1/shapes.{Corner, Shape}
import gleam/option.{Some}

let shape = Shape(..shapes.new_shape(), name: "square", kind: Some(Corner(shapes.Point(1, 2))))
let bytes = shapes.encode_shape(shape)
let assert Ok(decoded) = shapes.decode_shape(bytes)
```

- A message is a type with one constructor, its fields labelled with their names in snake case (a Gleam keyword gets an underscore after it, `type_`). Nested types take their parents' names: `Shape.Style` is `ShapeStyle`.
- proto3 `optional` fields, message fields and oneofs are `Option`s, so a field set to its default stays apart from an unset one. A repeated field is a `List`, a map a `Dict`, bytes a `BitArray`, and every integer an `Int`.
- An enum is a type with a constructor per value (`COLOR_RED` is `ColorRed`, prefixed with the enum's name where the value is not), and `ColorUnrecognized(Int)` for a value the schema does not know.
- A oneof is a type with a constructor per field, named after the field (`Corner(Point)`), or after the oneof and the field (`ShapeKindCorner`) where the short name is taken.
- `new_*` gives a message with every field at its default, since Gleam constructors list every field. `encode_*` and `decode_*` use the wire format; `decode_*` returns `Error(Nil)` for malformed data, for a string that is not UTF-8, and for a float that is infinite or NaN, which a Gleam `Float` cannot hold. `encode_*` panics on a `BitArray` field that does not hold whole bytes.
- Unknown fields are dropped. An extension's field is a field of the message it extends only when the message's own file declares the extension: one another file declares, such as `(trevrpc.method)` on `google.protobuf.MethodOptions`, is left out, as the Gleam module of the message's file cannot import that of the file that imports it. Groups and editions files are refused, as are names Gleam cannot take or tell apart: module paths that are not lower-case, types or constructors that would collide or hide Gleam's own (`Result`, `Ok`), and two messages one file uses that would share a constructor name in gpb's module (`a.v1.Point` and `b.v1.Point`).
- A message whose fields all match gpb's representation goes to gpb untouched; the shim converts the others, and checks their strings, in a pass over the message on each encode or decode.
- The service module has a `Handlers` record with a function per method (with no fields for a service without methods, whose `routes(Handlers)` gives no routes), `routes(handlers)`, a client function per method, and `say_hello_method()` and the like, each method's `schema.Method`, with the compression and delivery options its `trevrpc.method` option allows and its default `priority`. When the proto file imports `buf/validate/validate.proto`, however indirectly, it also has `descriptor_set()`, the descriptors of the file and every file it imports, which the shim module holds once for all the file's services, for [request validation](#request-validation).

### Gleam server

```gleam
import greet/v1/greeter.{HelloReply}
import greet/v1/greeter_trevrpc
import trevrpc/server

pub fn main() {
  let routes =
    greeter_trevrpc.routes(greeter_trevrpc.Handlers(
      say_hello: fn(request, _call) {
        Ok(HelloReply(..greeter.new_hello_reply(), message: "hello " <> request.name))
      },
      chat: chat,
    ))
  let assert Ok(srv) = server.start(server.config(4433, "cert.pem", "key.pem", routes))
}
```

- A unary or client-streaming handler returns `Ok(response)`, a streaming one `Ok(Nil)`, and any of them `Error(status.new(status.NotFound, "missing"))` to end the call with that status.
- `trevrpc/handler` reads requests (`handler.recv` returns `Ok(Some(request))`, then `Ok(None)` once the client sent them all), sends responses, headers and trailers, and gives the request metadata and the call's `transport.Transport` (`handler.transport`; `transport.name` gives the [shared name](TCP-Fallback.md#which-transport-is-in-use), such as `"http2"`), which `CallInfo` has as `transport` too. `handler.early_data` says whether the call runs from [0-RTT early data](Connection-Lifecycle.md#tls-resumption-and-0-rtt). `handler.connection_stats` reads the [stats of the call's connection](Connection-Lifecycle.md#connection-stats) as a `connection_stats.ConnectionStats`, with an `Option(Int)` per field. `handler.request_priority` returns the call's [priority](#call-priority), and `handler.set_priority(call, schema.Priority(urgency: 1, incremental: True))` changes its response's. `handler.message_streams_received` counts the requests that arrived on [message streams](#message-streams), and `handler.supersede(call)` abandons the responses still being written on them.
- Each call runs in a process of its own, which the server stops when the call's deadline passes, when the client cancels it, and on shutdown. A unary or server-streaming request that does not decode fails the call with `InvalidArgument` before the handler runs; on a streaming request side, `handler.recv` returns that status to the handler.
- `server.start` links the server to the calling process, so it stops when that process exits, and returns an error for credentials it cannot read, a port in use, or two routes for one path. `server.port` and `server.tcp_port` are errors once it has stopped, and `server.stop` does nothing then.
- `server.Config` takes the runtime's main options: `development_certificate` for a [development certificate](#development-certificates), or `certificate`, a [certificate resolver](#certificate-resolvers-and-acme) `fn(server.Hello) -> Result(server.Certificate, Nil)`, with `acme_tls_alpn`, in place of `cert_file` and `key_file`, which must then be empty, as `server.development_config(port, certificate, routes)` leaves them (`server.certificate_from_pem(cert, key)` makes a `Certificate`, and fails for an encrypted key or one that is not the certificate's, and `Hello` has the `server_name`, the `transport` and `acme_challenge`), `tcp`, `tcp_port` and `trusted_tcp_proxies` for the TCP listener, `trusted_udp_proxies` for [UDP load balancers](#udp-load-balancers), `http` for the Android client's HTTP/3 and HTTP/2, `webtransport` for browsers, with `webtransport_origins` the pages besides the server's own that may call it, `http_fallback` for the [HTTP fallback](#http-fallback), `misdirected_request_check` for the [`421` to misdirected requests](HTTP3.md#misdirected-requests), `validate_all_addresses` and `address_validation_rate` (an `Option(Int)`, 1 to 1,000,000,000) for [address validation](Operations-Limits-and-Security.md#client-addresses), the limits (`max_frame_size`, `max_streams_per_connection`, `max_concurrent_requests`, `graceful_shutdown_timeout`, `stream_idle_timeout`), `validator`, and `authorizer` and `interceptors`.
- **Authorization and interceptors.** A `server.Authorizer` is `fn(server.CallInfo) -> Result(Nil, Status)`, and `server.interceptor(intercept)` makes a `server.Interceptor` of a `fn(server.CallInfo) -> Result(Option(fn(server.Finished) -> Nil), Status)`; they work as the [Erlang ones](#authorization-and-interceptors) do. `CallInfo` has the method's path, service and method names and the request metadata, and `Finished` the same with the `status` the call ended with and the `elapsed` microseconds. The binding passes no context on to handlers, and gives neither the client's address nor the call's deadline.
- **ACME.** The `autocert` package's `autocert/manager` module starts a [manager](#autocert) from a `manager.Config`; `manager.certificate(manager, hello.server_name, hello.acme_challenge)` returns a `Dynamic` certificate, which `server.certificate_from_dynamic` turns into a `server.Certificate` for the `certificate` resolver.
- **Development certificates.** `dev_certificate.start()` (or `start_for_hosts(hosts)`) starts a [development certificate](#development-certificates), linked to the calling process; `hashes`, `pem` and `handler` work as the Erlang functions do.
- **Rate limiting.** `rate_limit.start(options)` starts a [rate limit](#rate-limiting), linked to the calling process, and `rate_limit.interceptor(limit)` is its interceptor. `rate_limit.Options` has the `policies` by method path, each a `rate_limit.Policy(requests, window)` with the window in milliseconds, a `default`, and `key`, a `fn(server.CallInfo) -> String` that names the client in place of its address, as well as `ipv6_prefix` and `max_buckets`; `rate_limit.options()` limits nothing.
- **Validation.** A `validator.Validator` is `fn(String) -> Option(validator.Check)`: given a request type's full name, such as `"greet.v1.HelloRequest"`, it answers `None` or the check of its messages, a `fn(Dynamic, BitArray) -> Result(Nil, Status)` that gets the message, as the route's codec decoded it, and its encoding. It works as the [Erlang validator](#server) does: an invalid unary or server-streaming request fails the call before the handler runs, and `handler.recv` returns the status of an invalid streamed one. `violations.status` builds the status for broken rules from `violations.Violation`s, typed as the Erlang maps are, with unset fields at their zero values. `trevrpc/protovalidate.new([greeter_trevrpc.descriptor_set()])`, from the `trevrpc_protovalidate` package, makes a validator that enforces `buf.validate` rules (see [Request validation](#request-validation)).

### Gleam client

```gleam
import gleam/option.{Some}
import greet/v1/greeter.{HelloRequest}
import greet/v1/greeter_trevrpc
import trevrpc/channel
import trevrpc/client

pub fn main() {
  let config = channel.Config(..channel.config("localhost", 4433), ca_file: Some("ca.pem"))
  let assert Ok(ch) = channel.connect(config, 5000)
  let assert Ok(reply) =
    greeter_trevrpc.say_hello(ch, HelloRequest(..greeter.new_hello_request(), name: "gleam"), client.options())

  let assert Ok(call) = greeter_trevrpc.chat(ch, client.options())
  let assert Ok(Nil) = client.send(call, greeter.new_hello_request())
  let assert Ok(client.Message(response)) = client.recv(call)
  let assert Ok(Nil) = client.close_send(call)
  let assert Ok(client.End(trailers)) = client.recv(call)
}
```

- `channel.transport(ch)` returns `Some(transport.Quic)` or `Some(transport.Qmux)` while the channel is connected, and `None` while it reconnects. `channel.connection_stats(ch)` reads the [stats of its current connection](Connection-Lifecycle.md#connection-stats) as a `connection_stats.ConnectionStats`, the type `handler.connection_stats` returns too, or `None` while it reconnects.
- `channel.Config` sets the address, `tcp_port`, the `transport` (`Auto`, `Quic` or `Tcp`), `server_name`, `ca_file` and `verify`, the frame size and timeouts, the QUIC pool's `min_quic_connections` and `max_quic_connections`, `connection_metadata`, which `channel.set_connection_metadata` replaces (see [Connection metadata](#connection-metadata)), and a `validator`, as the server takes, which checks the requests of calls before they are sent, as the [Erlang channel's](#calls) does. `channel.connect` links the channel to the calling process, which closes it by exiting; `channel.close` closes it earlier. A channel reconnects on its own, and its calls never move between connections.
- A unary call returns a `client.Reply` with the message, headers and trailers. `client.recv` returns `client.Message(response)` or, once the call ended with OK, `client.End(trailers)`. `client.recv_within(call, within: milliseconds)` returns `Ok(None)` if nothing arrived in time, leaving the call open. With `message_timing: True` in its `client.Options`, a server-streaming or bidirectional call records how its responses arrive: `client.recv_timed` and `client.recv_timed_within` return each `client.Received` with an `Option(message_timing.MessageTiming)` (times in microseconds of the monotonic clock), `None` for the end of the call and on calls without the option; see [Message arrival timing](#message-arrival-timing).
- A call belongs to the process that started it, and is finished once it ends (`End` or an error) or is cancelled (`client.cancel`): reading or writing it then, or from another process, is an error with code `FailedPrecondition`. A response that does not decode ends the call with `Internal`, and a call past its timeout with `DeadlineExceeded`.
- `client.send` fails with `client.Ended(status)` when the call ended, and with `client.Invalid(status)` when the channel's validator rejected the request, which was not sent, while the call goes on.
- `violations.from_status(status)` reads the violations of a call that failed for broken rules, such as a Go or Rust server's or a channel validator's.
- `status.retry_delay(status)` reads the milliseconds a `google.rpc.RetryInfo` detail asks the client to wait, such as a rate limit's, and `status.with_retry_delay(status, milliseconds)` attaches one to a handler's status.
- `bearer.metadata(token)` builds the `authorization` metadata of a bearer token, for `client.Options` or `connection_metadata`, and `bearer.token(handler.metadata(call))` reads it back in a handler, as the Erlang functions do ([Connection metadata](#connection-metadata)).
- `client.Options` sets the call's `timeout`, request `metadata` (`metadata.from_list`, `metadata.insert`), the limits on its responses (`max_response_messages`, `max_response_stream_body_size`, `stream_idle_timeout`), and its `priority`, a `schema.Priority` over the method's, whose urgencies outside 0 to 7 count as the nearest, as the [Erlang call options](#call-options) do. `client.set_priority(call, priority)` changes it while the call runs, as `trevrpc_client:set_priority/2` does: a server-streaming call takes changes only when its options set `priority_updates: True` ([Call priority](#call-priority)).
- Methods whose schema makes a direction `DELIVERY_UNRELIABLE` send its messages as datagrams over native QUIC, and on the stream elsewhere. `schema.Method` has the choice as `request_delivery` and `response_delivery`, each `schema.Reliable`, `schema.Droppable` or `schema.Unreliable`; `Droppable` sends each message on a [message stream](#message-streams), which `client.supersede(call)` abandons while the call is still writing it: it returns `Ok(Nil)`, and an error for a call that does not stream requests or is finished.

The binding exposes only part of the runtime's options. It has no compression settings: methods compress as their schema allows without a dictionary, but dictionaries, `stream_compression_memory` and `field_compression` cannot be set from Gleam, so field compression stays on. It has no `http_admission`, and `webtransport_origins` always admits as `trevrpc_admission:same_origin/1` does, which also admits requests without an `Origin`.

## Elixir

Elixir projects take the same `trevrpc` Hex package (`{:trevrpc, "~> 1.12"}`) and call the runtime's Erlang modules directly: `:trevrpc_server`, `:trevrpc_channel`, `:trevrpc_client` and `:trevrpc_call`, with maps for their options. `protoc-gen-trevrpc-elixir`, a protoc plugin built on `protoc-gen-trevrpc-erlang`, generates their typed layer. `mix escript.install hex protoc_gen_trevrpc_elixir` installs it in `~/.mix/escripts`, and the `trevrpc-erlang` Nix package provides it; from a checkout, `rebar3 escriptize` in `trevrpc-erlang/protoc-gen-trevrpc-elixir` builds it. The generated code is laid out for reading, not as `mix format` would lay it out, so it goes in a directory of its own, `gen/`, which the formatter's default inputs (`{config,lib,test}/**/*.{ex,exs}`) leave out, and which Mix compiles both Elixir and Erlang from:

```sh
protoc --plugin=protoc-gen-trevrpc-elixir=path/to/protoc-gen-trevrpc-elixir \
    -I proto -I path/to/TrevRPC/proto --trevrpc-elixir_out=gen example/greeter/v1/greeter.proto
```

```elixir
# mix.exs: gpb's modules are Erlang
def project do
  [
    ...,
    elixirc_paths: ["lib", "gen"],
    erlc_paths: ["src", "gen"],
    deps: [{:trevrpc, "~> 1.12"}]
  ]
end
```

Like the Gleam plugin, the escript carries the Erlang plugin's modules and gpb, which is LGPL-2.1-or-later; the code gpb generates is not covered by that license.

For service `example.greeter.v1.Greeter` in `greeter.proto`, it writes `greeter_pb.erl`, gpb's module as the Erlang plugin makes it with `msg_format=maps`, at the root of the output directory as Erlang modules share one namespace, and `example/greeter/v1/greeter.ex`, the module `Example.Greeter.V1.Greeter`: a behaviour with one callback per method, `routes/1`, and one client function per method, with the same routes and call options as the [Erlang service module](#generated-code).

```elixir
defmodule Greeter do
  @behaviour Example.Greeter.V1.Greeter

  @impl true
  def say_hello(%{name: name}, _call), do: {:ok, %{message: "hello " <> name}}

  @impl true
  def chat(call) do
    case :trevrpc_call.recv(call) do
      {:ok, %{name: name}} ->
        :ok = :trevrpc_call.send(call, %{message: "hello " <> name})
        chat(call)

      :eof ->
        :ok

      {:error, status} ->
        {:error, status}
    end
  end
end

{:ok, _server} =
  :trevrpc_server.start_link(%{
    port: 4433, certfile: ~c"cert.pem", keyfile: ~c"key.pem",
    routes: Example.Greeter.V1.Greeter.routes(Greeter)
  })

{:ok, channel} =
  :trevrpc_channel.connect(%{host: ~c"localhost", port: 4433, cacertfile: ~c"ca.pem"}, 5000)

{:ok, %{message: message}, _} = Example.Greeter.V1.Greeter.say_hello(channel, %{name: "you"})
{:ok, call} = Example.Greeter.V1.Greeter.chat(channel, %{timeout: 5000})
:ok = :trevrpc_client.send(call, %{name: "you"})
{:ok, %{message: reply}} = :trevrpc_client.recv(call)
```

Details:

- The module is named after the service's package and name, each part camelized (`foo_bar` is `FooBar`), at the path Mix's conventions give it. Callbacks and client functions are named in snake case; client functions take the channel, then the request unless the client streams, then optional [call options](#call-options), which win over the schema's.
- `routes/1` takes a module that implements the behaviour, or a map of handler funs by method name, as in Erlang.
- When the proto file imports `buf/validate/validate.proto`, however indirectly, the module has `descriptor_set/0`, as the Erlang service module does, for [request validation](#request-validation).
- Messages are gpb's maps with atom keys, strings are binaries, message names carry their package (`:"example.greeter.v1.HelloRequest"`), a oneof is `{field, value}`, and an unset optional field is left out. The specs use gpb's types.
- Options (`--trevrpc-elixir_opt=name=value,...`): `module_prefix`, an alias put before every service module (`MyApp.Rpc`), and `pb_prefix` and `pb_suffix` (`_pb`) around gpb's module names. Records are not offered: Elixir would need `Record.extract/2` for them.
- A method whose name Elixir reserves is defined through `unquote` (`End` is `unquote(:end)`, called as `Greeter.end(channel, request)`); `When` is refused, as no function can take that name, and so are service modules or files that two services would share. Editions files are refused.
- `protoc-gen-trevrpc-elixir/test/elixir` is a Mix project that runs the generated code; see [Development](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/README.md#development).

## Performance

erlang_quic is pure Erlang, and one connection's packets go through one process, so the Erlang runtime runs well behind quic-go and Quinn on loopback; see [Benchmarks](Benchmarks.md#erlang).

Channels and servers run their QUIC connections and listeners on OTP's `socket` module wherever erlang_quic finds it, which is Linux. There erlang_quic sends packets in GSO batches and receives them with GRO, where its default backend, `gen_udp`, sends every packet on its own: over one connection, a Go client's 4 KiB streams to and from an Erlang server run at 2.1-2.4 times what they do on `gen_udp` ([Benchmarks](Benchmarks.md#erlang)). Other platforms keep `gen_udp`. erlang_quic's `socket` backend sends every connection's batches of a listener through one process, and it does not take a server's preferred address, which TrevRPC does not use.

<a id="crypto-nif"></a>erlang_quic can seal packets with a crypto NIF of its own, which keeps an OpenSSL cipher context per key, instead of OTP's `crypto`, which sets the key up again for every packet. It builds the NIF only when `QUIC_BUILD_NIF=1` is set while the `quic` dependency compiles, which needs CMake, a C compiler and the OpenSSL headers:

```sh
rm -rf _build/default/lib/quic && QUIC_BUILD_NIF=1 rebar3 compile  # rebar3
rm -rf build/dev/erlang/quic && QUIC_BUILD_NIF=1 gleam build         # Gleam
```

Neither rebuilds a dependency it already compiled, hence the `rm`. `quic_crypto_nif:is_loaded()` says whether it loaded. Without it erlang_quic runs on OTP's `crypto`, with the same behaviour. An Erlang server streaming 4 KiB messages over one connection ran 15-36% faster with it ([#629](https://trev.zip/llc/TrevRPC/issues/629)). TrevRPC's Nix packages build it.

## Development

See [Development](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/README.md#development) in `trevrpc-erlang/README.md` and [Local Development](Local-Development.md).
