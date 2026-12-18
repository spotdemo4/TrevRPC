-module(trevrpc_server).
-moduledoc """
A TrevRPC server over native QUIC (ALPN `trevrpc/1`), with QMux over
TLS on a TCP listener for clients that cannot reach UDP.

```erlang
Routes = #{
    <<"/example.greeter.Greeter/SayHello">> => #{
        kind => unary,
        handler => fun(Request, _Call) -> {ok, reply(Request)} end
    }
},
{ok, Server} = trevrpc_server:start_link(#{
    port => 4433, certfile => "cert.pem", keyfile => "key.pem", routes => Routes
}),
{ok, Port} = trevrpc_server:port(Server).
```

With `http => true`, the server also serves the HTTP mapping, for
clients such as Cronet: a `POST` to the HTTP path (`http_path`,
`/trevrpc` by default) over HTTP/3 on the UDP socket and over HTTP/2 on
the TCP listener, for the requests that `http_admission` accepts (all of
them by default).

With `webtransport => true`, the server also serves browsers, at the
HTTP path, for the sessions that `webtransport_admission` accepts (see
`m:trevrpc_admission`): WebTransport over HTTP/3 on the UDP socket,
and QMux over WebSocket on the TCP listener. Each HTTP/3 connection
carries at most one WebTransport session, whose calls count against
`max_streams_per_connection` as a connection's would. A session handles
its streams' data one chunk at a time, and holds back the chunks of its
other calls while one call is a window behind on reading its own (see
`m:trevrpc_webtransport`).

With `http_fallback => Handler`, every other HTTP request on the same
sockets goes to `Handler`, over HTTP/3, HTTP/2 and HTTP/1.1, such as the
static content of a web application: see `m:trevrpc_http_request`.
TrevRPC claims the HTTP path while `http` or `webtransport` is on, and
setting a fallback serves those HTTP versions even with both off. HTTP/2
and HTTP/1.1 responses advertise HTTP/3 through `Alt-Svc`.

With `development_certificate => Certificate` (see `m:trevrpc_dev_certificate`), the server presents that rotating self-signed
certificate over QUIC and TCP, in place of `cert` or `certfile`, which it
excludes, as the hashes it publishes would not match another
certificate. It answers `GET` and `HEAD` requests for its HTTP path
followed by `/certificate-hashes` with the certificate's hashes as JSON,
over every HTTP version it speaks, for the JavaScript client's
`fetchServerCertificateHashes` option. That path is claimed whenever the
server speaks HTTP: without a development certificate it answers `404`,
which tells the client that the browser trusts the certificate already,
instead of passing the request to the fallback. Both responses allow any
origin to read them.

With `certificate => Resolver`, every QUIC and TCP handshake asks
`Resolver` for its certificate, as Go's `GetCertificate` does, so a
certificate that renews, or one per server name, is served from the next
handshake on: an ACME client's, for one. It gets a `t:tls_hello/0`:
the server name (SNI) the client sent, if any, the transport, and
whether the handshake is the TLS-ALPN-01 challenge of an ACME
certificate authority. It returns `{ok, #{cert, key}}`, with a
`cert_chain` if the certificate has one, as the `cert`, `key` and
`cert_chain` options take them, or `{error, Reason}`, which fails the
handshake, as when it has no certificate yet; one that crashes or
returns anything else fails it too, and is logged as an error. It runs
in a process of its own, once per handshake, so it must return quickly:
from what it holds, not from a certificate authority. One that takes
longer than `tls_handshake_timeout` (over TCP, what is left of it after
the ClientHello) is killed, which fails the handshake and is logged as
an error, so that a resolver that stalls cannot hold the TCP listener's
handshake slots. It excludes the other TLS credentials.

With `acme_tls_alpn => true`, which takes a `certificate` resolver and
the TCP listener, the TCP listener also offers `acme-tls/1`, for the
TLS-ALPN-01 challenge (RFC 8737): a handshake that offers it and none of
the protocols served is one, which asks the resolver with
`acme_challenge => true` for the challenge certificate, and the
connection is closed once the handshake completed. QUIC never offers it,
as certificate authorities validate that challenge over TCP only.

With `validate_all_addresses => true`, every connection attempt over
QUIC from an address QUIC has not validated must first prove it: the
UDP socket answers its Initial packet with a Retry, and keeps no state
for the connection until the client sends it back with the Retry's
token, which costs the client a round trip. This protects against a
flood of handshakes from spoofed addresses. A client that kept the
address validation token (NEW_TOKEN) of an earlier connection to the
address skips the round trip. It is off by default. Once a connection
has completed its handshake, its address is proven either way, so the
client's address in `t:call_info/0` is a sound key for per-client
limits, except for the calls that run from 0-RTT early data
(`early_data`), which a replay can send from any address.

With `address_validation_rate => Rate`, as the Go and Rust servers have,
only the attempts that arrive faster than that many a second must prove
their address, so that no client pays the round trip while the server is
not under a flood. The rate is a token bucket over the attempts from
addresses that have not validated: the first `Rate` attempts of a second
go through, and bursts of up to a second's worth, and the bucket refills
at `Rate` a second. `Rate` is from 1 to 1,000,000,000. An attempt that carries a token of an earlier
connection never takes one from it. The listeners of the pool share the
bucket. `validate_all_addresses` wins when both are set. Neither is on by
default, and `max_unvalidated_connections` of erlang_quic (1024) still
forces a Retry while that many connections wait for their handshake, as
it does with either.

With `trusted_tcp_proxies`, the networks of TCP load balancers that pass
TLS through (`{Address, PrefixLength}`, or CIDR notation as
`<<"10.0.0.0/8">>`), a TCP connection from one of them must begin with a
PROXY protocol header, version 1 or 2, before its TLS handshake and
within its timeout. The client the header names is the connection's
peer: in `t:call_info/0`, admission requests and the HTTP fallback's
requests. A version 2 `LOCAL` header, as health checks send, a version 1
`UNKNOWN` one, or one for another address family than TCP over IPv4 or
IPv6 leaves the load balancer's own address. A connection without a
valid header is closed and logged as `proxy_header_failed`, at warning
level. Connections from anywhere else are never read for a header, so
clients cannot claim another address. IPv4 networks also match the
IPv4-mapped peers of a dual-stack socket. There are none by default.

With `trusted_udp_proxies`, the networks (in the same notation) of UDP
load balancers, every datagram from one of them must begin with a PROXY
protocol header, version 2, as the Go and Rust servers read. The server
strips it before QUIC reads the datagram, so QUIC keeps talking to the
load balancer, whose address is where replies go, and the client the
header names is the peer of the connection's calls, admission requests
and fallback requests, like a TCP proxy's. The load balancer's address
is kept for a minute after its last datagram, and up to 262144 of them.
A datagram without a valid header, or from an address past that bound,
is dropped, and the datagrams dropped are logged as `proxy_header_failed`
at warning level, at most once every 10 seconds. A datagram with nothing
after its header, as a health check sends, is dropped without a report,
and the client it names is not kept, unlike in the Go and Rust servers.
A `LOCAL` header, or one for another address family than UDP over IPv4
or IPv6, leaves the load balancer's own address. Datagrams from anywhere
else are never read for a header, so clients cannot claim another
address. Every listener of the pool calls the filter of erlang_quic's
`datagram_filter`, and under overload the listener no longer sheds the
datagrams of unknown connections early, as it cannot tell which they are
before the filter has run. There are none by default.

An HTTP request whose host is another name than the TLS server name (SNI)
its client sent for the connection is answered `421 Misdirected Request`,
over every HTTP version and whatever its path, before admission, RPCs,
browser sessions or the fallback see it. Browsers send such requests
when the certificate covers both names (connection coalescing), and
retry them on a new connection after a `421`, which a proxy that routes
by SNI then sends to the right server. The port, a trailing dot and case
do not count, and a connection without SNI, as a client opens to an IP
address, or a request for an IP address is always served; an SNI that
is an IP address counts as none. Each `421` is logged at debug level,
and comes before the certificate hashes too.
`misdirected_request_check => false` serves every host, as a server
whose clients reach it through a proxy that terminates TLS and sends a
server name of its own needs.

Messages are opaque binaries here: a handler decodes its request and
encodes its response, usually through generated code. See
`m:trevrpc_call` for the handler API.

With a `validator`, request messages are checked after they are decoded
and before a handler sees them, so that a request that breaks its rules,
such as its `buf.validate` ones, fails with `invalid_argument` and a
`buf.validate.Violations` detail: see `m:trevrpc_validator`. Without
one, requests are not checked.

With an `authorizer`, every call that passed the protocol's checks is
authorized before the server looks up its method, so that a caller the
authorizer rejects learns nothing about which methods exist. With
`interceptors`, each runs around the handler of every call that reached
it, once per handler invocation, and can register a function the server
calls once with how the call ended. See `t:authorizer/0` and `t:interceptor/0`, and `m:trevrpc_authorizer` for ready-made
authorizers.

With `telemetry` set to `true`, every call emits the `telemetry` events
of `m:trevrpc_telemetry`. They are off by default, as a server that
nothing listens to should not pay for them: each call then builds and
emits nothing.

Every connection is owned by a `trevrpc_server_conn` process, which
reads each stream's REQUEST, checks it and runs its handler in a call
process of its own. That process can be stopped at any moment, which is
how deadlines, cancellation and shutdown end a handler, whether or not it
cooperates.
""".

-behaviour(gen_server).

-ifdef(TEST).
-export([tcp_listener_options/2, proxy_clients/1]).
-endif.

-export([start_link/1, start/1, port/1, tcp_port/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-export_type([options/0, routes/0, route/0, handler/0, result/0, config/0]).
-export_type([authorizer/0, interceptor/0, finish/0, call_info/0, finished/0]).
-export_type([certificate_resolver/0, tls_hello/0]).

%% A handler's outcome. `ok` (streaming responses) and `{ok, Response}`
%% (single responses) end the call with OK; `{error, Status}` with that
%% status. A response is the message's bytes, or a term the route's codec
%% encodes.
-type result() :: ok | {ok, term()} | {error, trevrpc_status:status()}.

%% What an authorizer and the interceptors know of a call: its method path
%% (`/package.Service/Method`), split into its service and method names,
%% its kind, its request metadata (the connection metadata merged in), the
%% client's address if the transport knows it, the transport it travelled
%% over (see `t:trevrpc:transport/0`), whether it runs from 0-RTT early
%% data (`early_data`, see `trevrpc_call:early_data/1`), and its deadline in
%% `erlang:monotonic_time(millisecond)` units. Interceptors also get the
%% `context` that the authorizer and the interceptors before them passed
%% on.
-type call_info() :: #{
    method := binary(),
    service := binary(),
    method_name := binary(),
    kind := trevrpc_wire:kind(),
    metadata := trevrpc_metadata:metadata(),
    peer := {inet:ip_address(), inet:port_number()} | undefined,
    transport := trevrpc:transport(),
    early_data := boolean(),
    deadline := trevrpc_stream:deadline(),
    context => map()
}.

%% Authorizes a call, after the protocol's checks and before the server
%% looks up the call's method, so that it treats a method the server does
%% not have like every other: a caller it rejects learns nothing about
%% which methods exist. It does not see request messages. `ok` and `{ok,
%% Context}` authorize the call; a context is what the authorizer passes on
%% to the interceptors and the handler (`trevrpc_call:context/1`),
%% such as the user it found for the request's credentials, so that the
%% handler need not look it up again. `{error, Status}` rejects the call
%% with that status, usually `unauthenticated` or `permission_denied`.
%%
%% It runs in the call's process, once the server admitted the call, so the
%% call's deadline, its cancellation and the server's shutdown stop it as
%% they stop a handler. One that crashes, or returns anything else, fails
%% the call with `internal`, and the cause goes to the logger. A call that
%% the server refuses for optimistic stream compression is replayed by the
%% client and authorized again, so an authorizer must not have side effects
%% that a second authorization of the same call would repeat: put those,
%% such as counting calls against a rate limit, in an interceptor, which
%% runs once per handler invocation.
-type authorizer() ::
    fun((call_info()) -> ok | {ok, map()} | {error, trevrpc_status:status()}).

%% Runs around the handler of every call that the authorizer accepted and
%% whose method the server has, for what each call needs once, such as a
%% log line, a trace span or a rate limit. Interceptors run in order, in
%% the call's process, immediately before the handler, so once per handler
%% invocation: a call replayed after a refusal of optimistic stream
%% compression reaches them once. They do not see messages.
%%
%% `ok` lets the call go on; `{ok, Finish}` also registers a function the
%% server calls once when the call ends, with how it ended (`undefined` for
%% none), and `{ok, Finish, Context}` adds to the context the handler gets,
%% as an authorizer's does. `{error, Status}` ends the call with that status
%% instead, without running the handler or later interceptors; the finish
%% functions of the earlier ones still run. One that crashes, or returns
%% anything else, ends the call with `internal`, and the cause goes to the
%% logger.
-type interceptor() ::
    fun(
        (call_info()) ->
            ok
            | {ok, finish() | undefined}
            | {ok, finish() | undefined, map()}
            | {error, trevrpc_status:status()}
    ).

%% Called once when a call that registered it ends, however it ends: after
%% its terminal status went out, or when its deadline, the client, the
%% server's shutdown or the connection's end stopped it. The finish
%% functions of a call run in a process of their own, the last registered
%% first, so a function cannot hold the connection back, and must capture
%% what it needs, such as a trace span, rather than read the call's process
%% dictionary. One that crashes is logged, and the others still run.
%%
%% Each call that registered any starts such a process when it ends, so
%% finish functions must not block: one that waits on the network, such as
%% an exporter, would let a process pile up for every call under load. Hand
%% slow work to a process of the application's own, which can bound and
%% batch it.
-type finish() :: fun((finished()) -> term()).

%% How a call ended: its method, as in `t:call_info/0`, the status it
%% ended with, and the microseconds since its stream opened. The status is
%% the one the server decided on, which is what the client got, except that
%% an `internal` status keeps the message the client does not see.
-type finished() :: #{
    method := binary(),
    service := binary(),
    method_name := binary(),
    kind := trevrpc_wire:kind(),
    status := trevrpc_status:status(),
    elapsed := non_neg_integer()
}.

%% Unary and server-streaming handlers get the request message;
%% client-streaming and bidirectional ones read requests from the call.
-type handler() ::
    fun((term(), trevrpc_call:call()) -> result())
    | fun((trevrpc_call:call()) -> result()).

%% `request_type` and `response_type` are the protobuf full names of the
%% method's messages, which pick their compression dictionaries, and
%% `compression` how its messages may be compressed without one (see
%% `t:trevrpc_zstd:directions/0`). With a `codec`, handlers get and give
%% decoded messages; without one, their bytes.
%%
%% `delivery` (see `t:trevrpc_datagram:directions/0`) lets the
%% responses of a server-streaming or bidirectional method travel as
%% datagrams when it makes them `unreliable`, on calls whose client gave
%% them a flow over native QUIC: they can be lost or reordered, but are never
%% duplicated. Each goes on a message stream of its own instead when it does
%% not fit a datagram, if the client's REQUEST asked for message streams, and
%% else on the call's stream. `droppable` responses all go on message streams
%% so, where the client asks for them, which a handler may abandon once they
%% are stale with `trevrpc_call:supersede/1,2`. Message streams are
%% opened on native QUIC only: on WebTransport the responses stay on the
%% call's stream. Request datagrams and request message streams are
%% accepted on every call with a flow, so `requests` only turns the route's
%% stream compression of requests into per-message compression, as the
%% client compresses them.
%%
%% `priority` (see `t:trevrpc_priority:spec/0`) is the default priority
%% of the route's responses, for calls whose request carries none; a handler
%% can change its call's with `trevrpc_call:set_priority/2`.
%%
%% `early_data => true` lets the route's calls run from 0-RTT early data,
%% where a replay can run them again, on a server with `early_data => true`;
%% only unary and server-streaming routes can take it. Generated routes
%% carry the method's schema options.
-type route() :: #{
    kind := trevrpc_wire:kind(),
    handler := handler(),
    request_type => binary(),
    response_type => binary(),
    compression => trevrpc_zstd:directions(),
    codec => trevrpc_codec:codec(),
    delivery => trevrpc_datagram:directions(),
    priority => trevrpc_priority:spec(),
    early_data => boolean()
}.

%% What a TLS handshake tells of the certificate it wants: the server name
%% (SNI) the client sent, if any, the transport, and whether it is the
%% TLS-ALPN-01 challenge of an ACME certificate authority, which offers
%% only `acme-tls/1` (RFC 8737), over TCP.
-type tls_hello() :: #{
    server_name := binary() | undefined,
    transport := quic | tcp,
    acme_challenge := boolean()
}.

%% Returns the certificate a handshake presents, which may have a chain but
%% needs none, or why it has none, which fails the handshake.
-type certificate_resolver() :: fun(
    (tls_hello()) ->
        {ok, #{
            cert := public_key:der_encoded(),
            key := term(),
            cert_chain => [public_key:der_encoded()]
        }}
        | {error, term()}
).

%% Method paths (`/package.Service/Method`) to their routes.
-type routes() :: #{binary() => route()}.

-type options() :: #{
    routes := routes(),
    port => inet:port_number(),
    ip => inet:ip_address(),
    cert => public_key:der_encoded(),
    cert_chain => [public_key:der_encoded()],
    key => term(),
    certfile => file:filename_all(),
    keyfile => file:filename_all(),
    development_certificate => trevrpc_dev_certificate:certificate(),
    certificate => certificate_resolver(),
    acme_tls_alpn => boolean(),
    tcp => boolean(),
    tcp_port => inet:port_number(),
    trusted_tcp_proxies => [trevrpc_proxy_protocol:prefix()],
    trusted_udp_proxies => [trevrpc_proxy_protocol:prefix()],
    tls_handshake_timeout => pos_integer(),
    max_tls_handshakes => pos_integer(),
    max_frame_size => pos_integer(),
    max_connections => pos_integer(),
    quic_listeners => pos_integer(),
    validate_all_addresses => boolean(),
    %% 1 to 1,000,000,000.
    address_validation_rate => pos_integer(),
    max_streams_per_connection => pos_integer(),
    max_concurrent_requests => pos_integer(),
    max_stream_messages => pos_integer() | infinity,
    max_stream_body_size => pos_integer() | infinity,
    initial_request_timeout => timeout(),
    %% How long a streaming call's request side may go without a message
    %% while its handler waits for one, and its handler without sending a
    %% response message, not counting those waits; the call then fails with
    %% `unavailable`. None by default.
    stream_idle_timeout => pos_integer() | infinity,
    connection_idle_timeout => pos_integer() | infinity,
    %% How long data sent on a TCP connection may stay unacknowledged before
    %% the kernel drops it (TCP_USER_TIMEOUT, Linux only), so that a client
    %% that vanishes is let go; connection_idle_timeout by default.
    tcp_user_timeout => pos_integer() | infinity,
    graceful_shutdown_timeout => non_neg_integer(),
    compression => trevrpc_zstd:settings(),
    %% What stream compression contexts and field compression state may hold
    %% on the whole server, in bytes (256 MiB by default); zero turns both off.
    stream_compression_memory => non_neg_integer(),
    %% Whether the server takes part in field compression (on by default):
    %% it decodes field-compressed requests and field-compresses responses
    %% where its routes allow stream compression and the client asked for it.
    %% Field compression shares the stream compression memory.
    field_compression => boolean(),
    %% Whether native QUIC calls of routes with `early_data => true` run
    %% as they arrive in 0-RTT early data, a round trip before the handshake
    %% completes (off by default). Off, the server's session tickets leave
    %% 0-RTT out, so clients send nothing early, and early data a client
    %% offers anyway, with a ticket from before, is rejected: the client
    %% sends the calls again once the handshake completes. On, erlang_quic
    %% accepts early data on every resumed connection, so the server holds
    %% every call of a route without `early_data => true` until the
    %% handshake completes, which a replay never does.
    %% A call that runs from early data can be replayed, from any source
    %% address: do not key its rate limits or authorization on the peer in
    %% `t:call_info/0`. erlang_quic sends no response before the handshake
    %% completes, so the gain is the handler's run overlapping it.
    early_data => boolean(),
    http => boolean(),
    http_admission => trevrpc_admission:admission(),
    webtransport => boolean(),
    webtransport_admission => trevrpc_admission:admission(),
    http_path => binary(),
    http_fallback => trevrpc_http_request:handler(),
    misdirected_request_check => boolean(),
    validator => trevrpc_validator:validator(),
    authorizer => authorizer(),
    interceptors => [interceptor()],
    telemetry => boolean()
}.

%% What each connection process needs, shared by all of them.
-type config() :: #{
    server := pid(),
    routes := routes(),
    %% What checks the decoded requests of each route that has a check, by
    %% method path; see trevrpc_validator.
    validators := #{binary() => trevrpc_validator:validate()},
    max_frame_size := pos_integer(),
    max_streams_per_connection := pos_integer(),
    max_concurrent_requests := pos_integer(),
    max_stream_messages := pos_integer() | infinity,
    max_stream_body_size := pos_integer() | infinity,
    initial_request_timeout := timeout(),
    stream_idle_timeout := pos_integer() | infinity,
    graceful_shutdown_timeout := non_neg_integer(),
    %% Index 1: requests running on the whole server.
    requests := counters:counters_ref(),
    compression := trevrpc_zstd:config(),
    %% What stream compression contexts and field compression state may hold
    %% on the whole server, and whether field compression is on.
    stream_budget := trevrpc_zstd_stream:budget() | undefined,
    field_compression := boolean(),
    %% Whether routes marked early_data run from 0-RTT early data.
    early_data := boolean(),
    %% The options of QMux sessions.
    qmux := qmux:options(),
    %% The HTTP mapping's options, unless HTTP is off.
    http := trevrpc_http:options() | undefined,
    %% How long an HTTP/2 or HTTP/1.1 connection may go without a request.
    idle_timeout := timeout(),
    %% How WebTransport sessions are admitted, the limits each session
    %% grants its client, and erlang-webtransport's HTTP/3 options for them,
    %% unless WebTransport is off.
    webtransport :=
        #{
            path := binary(),
            admission := trevrpc_admission:admission(),
            session := map(),
            h3 := map()
        }
        | undefined,
    %% The clients the PROXY headers of the datagrams of trusted UDP proxies
    %% name, unless there are none.
    udp_clients := trevrpc_udp_proxy:clients() | undefined,
    %% The HTTP path TrevRPC claims, while it serves the HTTP mapping or
    %% browsers: other paths go to the fallback.
    http_path := binary() | undefined,
    %% The handler of the requests TrevRPC does not claim.
    fallback := trevrpc_http_request:handler() | undefined,
    %% The path of the development certificate's hashes, which TrevRPC
    %% claims whenever it serves HTTP, and the certificate, if any.
    certificate_hashes := {binary(), trevrpc_dev_certificate:certificate() | undefined},
    %% The `Alt-Svc` value HTTP/2 and HTTP/1.1 responses advertise HTTP/3
    %% with, while HTTP/2 is served.
    alt_svc := binary() | undefined,
    %% erlang_h1's options for HTTP/1.1 connections, and how long one may
    %% go without a request in flight.
    h1 := map(),
    h1_idle_timeout := timeout(),
    %% Whether HTTP requests for another name than their connection's TLS
    %% server name are answered `421`.
    misdirected_request_check := boolean(),
    authorizer := authorizer() | undefined,
    interceptors := [interceptor()],
    %% Whether calls emit their telemetry events.
    telemetry := boolean()
}.

-record(state, {
    name :: atom(),
    config :: config(),
    %% Index 1: connections; index 2: 1 once shutdown started.
    counters :: counters:counters_ref(),
    connections = #{} :: #{reference() => pid()},
    %% The TCP listener, unless TCP is off.
    tcp :: pid() | undefined
}).

-define(CONNECTIONS, 1).
-define(STOPPING, 2).
-define(TLS_HANDSHAKE_TIMEOUT, 10000).
-define(STREAM_COMPRESSION_MEMORY, 268435456).
-define(HTTP_PATH, <<"/trevrpc">>).
-define(H3, <<"h3">>).
%% How long a stopping server waits at most for its QUIC connections to
%% drain before it closes the listener's socket; see close_quic/2.
-define(QUIC_DRAIN_WAIT, 2000).

-doc "Starts a server linked to the caller, listening once it returns.".
-spec start_link(options()) -> {ok, pid()} | ignore | {error, term()}.
start_link(Opts) ->
    gen_server:start_link(?MODULE, Opts, []).

-doc "Starts a server, listening once it returns.".
-spec start(options()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    gen_server:start(?MODULE, Opts, []).

-doc """
The UDP port the server listens on. Like every call to the server,
it exits (`noproc`) once the server is down, and with the server's exit
reason when the server goes down while it waits, as during a stop.
""".
-spec port(pid()) -> {ok, inet:port_number()} | {error, term()}.
port(Server) ->
    gen_server:call(Server, port).

-doc """
The TCP port the server listens on for QMux over TLS, or `{error,
disabled}` with TCP off. It exits once the server is down, as port/1
does.
""".
-spec tcp_port(pid()) -> {ok, inet:port_number()} | {error, term()}.
tcp_port(Server) ->
    gen_server:call(Server, tcp_port).

-doc """
Shuts the server down gracefully: it stops taking connections and
calls, cancels the calls in flight, gives their handlers up to the
graceful shutdown timeout to exit, then closes every connection, and
exits `normal`. Returns once the server is down; exits (`noproc`) if it
already is, as gen_server:stop/1 does, so a server is stopped once.
""".
-spec stop(pid()) -> ok.
stop(Server) ->
    gen_server:call(Server, stop, infinity).

%%% gen_server

%% A failed start returns its error without taking a linked caller down.
%% The server traps exits so that the TCP listener's exit is a message; see
%% handle_info/2 for the others.
-spec init(options()) -> {ok, #state{}} | {error, term()}.
init(Opts) ->
    process_flag(trap_exit, true),
    _ = application:ensure_all_started(quic),
    _ = application:ensure_all_started(ssl),
    _ = application:ensure_all_started(h1),
    _ = application:ensure_all_started(h2),
    %% Calls emit telemetry events, whose handlers live in its table.
    _ = application:ensure_all_started(telemetry),
    maybe
        {ok, Credentials} ?= trevrpc_quic:credentials(Opts),
        {ok, Compression} ?= compression(Opts),
        ok ?= check_routes(maps:get(routes, Opts)),
        ok ?= check_browsers(Opts),
        ok ?= check_hooks(Opts),
        ok ?= check_field_compression(Opts),
        ok ?= check_listeners(Opts),
        ok ?= check_address_validation(Opts),
        ok ?= trevrpc_socket:check_user_timeout(Opts),
        {ok, Validators} ?= validators(Opts),
        ok = webtransport_routers(Opts),
        listen(Opts, Credentials, Compression, Validators)
    else
        {error, Reason} -> {error, Reason}
    end.

compression(Opts) ->
    case trevrpc_zstd:config(maps:get(compression, Opts, #{})) of
        {ok, Compression} -> {ok, Compression};
        {error, Message} -> {error, {compression, Message}}
    end.

%% A route's options are checked once, so that a mistake fails
%% the start rather than every call.
check_routes(Routes) ->
    Invalid = [
        {route, Method, Reason}
     || Method := Route <- Routes,
        Reason <- route_errors(Route)
    ],
    case Invalid of
        [] -> ok;
        [Error | _] -> {error, Error}
    end.

%% Each route's check is bound once, so that rules that cannot be enforced
%% fail the start rather than every call.
validators(Opts) ->
    Validator = maps:get(validator, Opts, undefined),
    case trevrpc_validator:check(Validator) of
        ok -> trevrpc_validator:bind(Validator, maps:get(routes, Opts));
        error -> {error, {invalid_option, validator}}
    end.

check_browsers(Opts) ->
    case Opts of
        #{http := Enabled} when not is_boolean(Enabled) ->
            {error, {invalid_option, http}};
        #{http_admission := Admission} when not is_function(Admission, 1) ->
            {error, {invalid_option, http_admission}};
        #{webtransport := Enabled} when not is_boolean(Enabled) ->
            {error, {invalid_option, webtransport}};
        #{webtransport_admission := Admission} when not is_function(Admission, 1) ->
            {error, {invalid_option, webtransport_admission}};
        #{http_fallback := Fallback} when not is_function(Fallback, 1) ->
            {error, {invalid_option, http_fallback}};
        #{misdirected_request_check := Enabled} when not is_boolean(Enabled) ->
            {error, {invalid_option, misdirected_request_check}};
        #{http_path := <<"/", _/binary>>} ->
            ok;
        #{http_path := _} ->
            {error, {invalid_option, http_path}};
        #{} ->
            ok
    end.

check_hooks(Opts) ->
    case Opts of
        #{authorizer := Authorizer} when not is_function(Authorizer, 1) ->
            {error, {invalid_option, authorizer}};
        #{telemetry := Telemetry} when not is_boolean(Telemetry) ->
            {error, {invalid_option, telemetry}};
        #{interceptors := Interceptors} when not is_list(Interceptors) ->
            {error, {invalid_option, interceptors}};
        #{interceptors := Interceptors} ->
            case lists:all(fun(I) -> is_function(I, 1) end, Interceptors) of
                true -> ok;
                false -> {error, {invalid_option, interceptors}}
            end;
        #{} ->
            ok
    end.

check_field_compression(#{field_compression := Enabled}) when not is_boolean(Enabled) ->
    {error, {invalid_option, field_compression}};
check_field_compression(#{early_data := Enabled}) when not is_boolean(Enabled) ->
    {error, {invalid_option, early_data}};
check_field_compression(_Opts) ->
    ok.

check_listeners(Opts) ->
    case Opts of
        #{quic_listeners := N} when not is_integer(N); N < 1 ->
            {error, {invalid_option, quic_listeners}};
        #{validate_all_addresses := Enabled} when not is_boolean(Enabled) ->
            {error, {invalid_option, validate_all_addresses}};
        #{} ->
            Invalid = [
                Option
             || Option <- [trusted_tcp_proxies, trusted_udp_proxies],
                trevrpc_proxy_protocol:prefixes(maps:get(Option, Opts, [])) =:= error
            ],
            case Invalid of
                [] -> check_acme(Opts);
                [Option | _] -> {error, {invalid_option, Option}}
            end
    end.

check_address_validation(#{address_validation_rate := Rate}) ->
    case trevrpc_retry_limiter:valid_rate(Rate) of
        true -> ok;
        false -> {error, {invalid_option, address_validation_rate}}
    end;
check_address_validation(#{}) ->
    ok.

check_acme(Opts) ->
    case Opts of
        #{acme_tls_alpn := Enabled} when not is_boolean(Enabled) ->
            {error, {invalid_option, acme_tls_alpn}};
        %% Only a resolver can present the challenge certificate, and only
        %% the TCP listener can be asked for it.
        #{acme_tls_alpn := true, certificate := _, tcp := false} ->
            {error, {invalid_option, acme_tls_alpn}};
        #{acme_tls_alpn := true, certificate := _} ->
            ok;
        #{acme_tls_alpn := true} ->
            {error, {invalid_option, acme_tls_alpn}};
        #{} ->
            ok
    end.

route_errors(Route) ->
    Directions =
        try trevrpc_zstd:directions(maps:get(compression, Route, none)) of
            _ -> []
        catch
            error:_ -> [{invalid_compression, maps:get(compression, Route)}]
        end,
    Types = [
        {invalid_type, Key}
     || Key <- [request_type, response_type],
        not is_binary(maps:get(Key, Route, <<>>))
    ],
    Codec =
        case trevrpc_codec:check(maps:get(codec, Route, undefined)) of
            ok -> [];
            error -> [{invalid_codec, maps:get(codec, Route)}]
        end,
    Delivery =
        case trevrpc_datagram:check_delivery(maps:get(delivery, Route, #{})) of
            ok -> [];
            error -> [{invalid_delivery, maps:get(delivery, Route)}]
        end,
    Priority =
        case Route of
            #{priority := Spec} ->
                case trevrpc_priority:new(Spec) of
                    {ok, _} -> [];
                    error -> [{invalid_priority, Spec}]
                end;
            #{} ->
                []
        end,
    EarlyData =
        case Route of
            #{early_data := false} ->
                [];
            #{early_data := true, kind := Kind} when Kind =:= unary; Kind =:= server_streaming ->
                [];
            #{early_data := Value} ->
                [{invalid_early_data, Value}];
            #{} ->
                []
        end,
    Directions ++ Types ++ Codec ++ Delivery ++ Priority ++ EarlyData.

%% erlang-webtransport finds the stream router of each HTTP/3 connection in
%% a named table, which the first process that needs it creates, and which
%% goes with that process: here it is a process of its own, which outlives
%% every server of the node.
webtransport_routers(#{webtransport := true}) ->
    case ets:whereis(webtransport_routers) of
        undefined ->
            Parent = self(),
            {Pid, Monitor} = spawn_monitor(fun() -> own_webtransport_routers(Parent) end),
            receive
                {Pid, ready} -> demonitor(Monitor, [flush]);
                {'DOWN', Monitor, process, Pid, _} -> ok
            end,
            ok;
        _ ->
            ok
    end;
webtransport_routers(#{}) ->
    ok.

own_webtransport_routers(Parent) ->
    try ets:new(webtransport_routers, [named_table, public, set]) of
        _ ->
            Parent ! {self(), ready},
            receive
            after infinity -> ok
            end
    catch
        %% Created by another process meanwhile.
        error:badarg -> ok
    end.

%% Directions that are droppable or unreliable are never stream-compressed,
%% which needs a stream's ordered delivery: their messages are compressed
%% one by one instead.
datagram_route(#{delivery := Delivery, kind := Kind} = Route) ->
    Directions = trevrpc_zstd:directions(maps:get(compression, Route, none)),
    {Requests, Responses} = trevrpc_datagram:compression(
        Directions, trevrpc_datagram:unordered(Delivery, Kind)
    ),
    Route#{compression => #{requests => Requests, responses => Responses}};
datagram_route(Route) ->
    Route.

%% A route's priority, normalized once (check_routes/1 checked it), for
%% trevrpc_server_call to apply as it is.
priority_route(#{priority := Spec} = Route) ->
    {ok, Priority} = trevrpc_priority:new(Spec),
    Route#{priority := Priority};
priority_route(Route) ->
    Route.

listen(Opts, Credentials, Compression, Validators) ->
    Counters = counters:new(2, [write_concurrency]),
    Config = config(Opts, Compression, Validators),
    MaxConnections = maps:get(max_connections, Opts, 256),
    Streams = maps:get(max_streams_per_connection, Config),
    Start = fun(Conn) ->
        admit(
            fun() -> trevrpc_server_conn:start(Conn, Config) end, Config, Counters, MaxConnections
        )
    end,
    QuicOpts0 = maps:merge(
        trevrpc_quic:transport_opts(
            maps:get(max_frame_size, Config),
            %% Stream credit comes back to a client about two round trips after
            %% it opened the stream, so QUIC allows four times the limit, which
            %% the server enforces itself.
            4 * Streams,
            maps:get(connection_idle_timeout, Opts, 30000)
        ),
        trevrpc_quic:static_credentials(Credentials)
    ),
    QuicOpts = maps:merge(
        maps:merge(
            QuicOpts0#{
                extra_socket_opts => [{ip, maps:get(ip, Opts, {0, 0, 0, 0})}],
                address_validation => address_validation(Opts),
                %% Without early_data, the tickets the listener issues
                %% leave 0-RTT out, and it rejects early data a client
                %% offers anyway, still resuming the session.
                early_data => maps:get(early_data, Config)
            },
            webtransport_quic(Config)
        ),
        maps:merge(
            quic_handlers(Start, Credentials, handshake_timeout(Opts), Config),
            datagram_filter(Opts, Config)
        )
    ),
    Listeners = trevrpc_quic:listeners(maps:get(quic_listeners, Opts, default)),
    case start_listeners(maps:get(port, Opts, 0), Listeners, QuicOpts) of
        {ok, Name} ->
            {ok, UdpPort} = quic:get_server_port(Name),
            State = #state{name = Name, config = alt_svc(Config, UdpPort), counters = Counters},
            schedule_udp_sweep(Config),
            case listen_tcp(Opts, Credentials, State, MaxConnections) of
                {ok, Tcp} ->
                    {ok, State#state{tcp = Tcp}};
                {error, Reason} ->
                    _ = quic:stop_server(Name),
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

%% erlang_quic's policy for Initial packets without a valid address
%% validation token: `always` answers each with a Retry, and a function
%% answers per Initial, which the rate limit uses. The tokens that Retry and
%% NEW_TOKEN frames carry are keyed with the listener's stateless reset
%% secret, which the listeners of a pool share, so a token one of them
%% issued is accepted by the others. The function's bucket is shared the
%% same way: the listeners all call the one function.
address_validation(#{validate_all_addresses := true}) ->
    always;
address_validation(#{address_validation_rate := Rate} = Opts) ->
    trevrpc_retry_limiter:decision(retry_limiter(Rate, Opts));
address_validation(#{}) ->
    never.

%% A test can freeze the limiter's clock with `address_validation_clock`, a
%% function that returns nanoseconds, so that its bucket does not refill
%% while calls take their time. Test builds only: other builds ignore the
%% option, as they do every option they do not know, so it is not part of
%% the server's options, its docs or its validation.
-ifdef(TEST).
retry_limiter(Rate, #{address_validation_clock := Clock}) ->
    trevrpc_retry_limiter:new(Rate, Clock);
retry_limiter(Rate, #{}) ->
    trevrpc_retry_limiter:new(Rate).
-else.
retry_limiter(Rate, #{}) ->
    trevrpc_retry_limiter:new(Rate).
-endif.

%% The clients of the UDP proxies in `trusted_udp_proxies`, which every
%% QUIC listener of the pool learns from the PROXY headers of their datagrams
%% (see trevrpc_udp_proxy), in a table the server's process owns; or none
%% without proxies, and then the listeners are given no datagram filter, so
%% their receive path does no extra work. check_listeners/1 checked them.
udp_clients(Opts) ->
    case maps:get(trusted_udp_proxies, Opts, []) of
        [] -> undefined;
        _ -> trevrpc_udp_proxy:new()
    end.

datagram_filter(Opts, #{udp_clients := Clients}) when Clients =/= undefined ->
    #{
        datagram_filter => trevrpc_udp_proxy:filter(
            Clients, trusted_proxies(trusted_udp_proxies, Opts)
        )
    };
datagram_filter(_Opts, #{}) ->
    #{}.

%% The server's process forgets the proxies' addresses whose datagrams
%% stopped, now and then.
schedule_udp_sweep(#{udp_clients := Clients}) when Clients =/= undefined ->
    _ = erlang:send_after(trevrpc_udp_proxy:sweep_interval(), self(), sweep_udp_clients),
    ok;
schedule_udp_sweep(#{}) ->
    ok.

%% Starts `Listeners` QUIC listeners on `Port` (see
%% trevrpc_quic:listeners/1). The listeners of erlang_quic's pool share one
%% port, also when started on port 0.
start_listeners(Port, 1, Opts) ->
    start_quic(Port, Opts);
start_listeners(Port, Listeners, Opts) ->
    start_quic(Port, Opts#{pool_size => Listeners}).

%% Starts the QUIC listener under the first name no running listener holds.
%% `quic:start_server/3` registers each listener under an atom, and atoms are
%% never freed, so names are reused: a node makes no more of them than it ever
%% ran servers at once.
start_quic(Port, Opts) ->
    start_quic(1, Port, Opts).

start_quic(N, Port, Opts) ->
    %% Bounded by the servers ever running at once, as above.
    % elp:ignore W0023 (atoms_exhaustion)
    Name = list_to_atom("trevrpc_server_" ++ integer_to_list(N)),
    %% The registry forgets a listener once it has seen it exit, so a name
    %% it no longer holds is free to take. Taken names are skipped here,
    %% cheaply, rather than through the option checks of a start.
    case quic:get_server_info(Name) of
        {ok, _} ->
            start_quic(N + 1, Port, Opts);
        {error, _} ->
            case quic:start_server(Name, Port, Opts) of
                {ok, _} ->
                    {ok, Name};
                %% Taken by a listener starting or stopping meanwhile.
                {error, {already_started, _}} ->
                    start_quic(N + 1, Port, Opts);
                {error, already_present} ->
                    start_quic(N + 1, Port, Opts);
                {error, Reason} ->
                    case start_failure(Reason) of
                        eaddrinuse -> {error, eaddrinuse};
                        _ -> {error, Reason}
                    end
            end
    end.

%% Why erlang_quic's supervisors failed to start a listener: a port that
%% another socket holds comes back as `eaddrinuse` inside a child start
%% failure of each supervisor level.
start_failure({{shutdown, _} = Shutdown, _Child}) ->
    start_failure(Shutdown);
start_failure({shutdown, {failed_to_start_child, _, Reason}}) ->
    start_failure(Reason);
start_failure({failed_to_start_child, _, Reason}) ->
    start_failure(Reason);
start_failure(Reason) ->
    Reason.

%% The QUIC options WebTransport needs (draft-ietf-webtrans-http3 Section
%% 3.1): RESET_STREAM_AT, and resets that carry their stream's final size,
%% which sessions with flow control count. QUIC datagrams are on already.
webtransport_quic(#{webtransport := undefined}) ->
    #{};
webtransport_quic(#{webtransport := _}) ->
    #{reset_stream_at => true, stream_reset_final_size => true}.

%% Who owns each QUIC connection: the process `Start` starts for it. With
%% HTTP, WebTransport or the fallback, a connection that negotiated `h3` is
%% HTTP/3, whose `quic_h3` process the owner hands the connection to in the
%% ALPN hook, which runs in the connection's process.
quic_handlers(Start, Credentials, Timeout, #{
    http := undefined, webtransport := undefined, fallback := undefined
}) when is_function(Credentials, 1) ->
    %% Each handshake presents the certificate the resolver gives it.
    #{
        connection_handler => Start,
        sni_callback => fun(ServerName) ->
            trevrpc_quic:resolve(Credentials, quic_hello(ServerName), Timeout)
        end
    };
quic_handlers(Start, _Credentials, _Timeout, #{
    http := undefined, webtransport := undefined, fallback := undefined
}) ->
    #{connection_handler => Start};
quic_handlers(Start, Credentials, Timeout, Config) ->
    #{
        alpn => [trevrpc:alpn(), ?H3],
        connection_handler => Start,
        %% The ALPN hook gets the server name the client sent, which HTTP/3
        %% requests must name (see trevrpc_http:misdirected/2); it is left
        %% out when the client sent none. The SNI hook only presents the
        %% certificate for it.
        sni_callback => fun(ServerName) ->
            trevrpc_quic:resolve(Credentials, quic_hello(ServerName), Timeout)
        end,
        alpn_handler => fun
            (Conn, ?H3, Owner, Info) ->
                serve_h3(Conn, Owner, maps:get(server_name, Info, undefined), Config);
            (Conn, _Alpn, Owner, _Info) ->
                %% Every stream the client opens starts in manual flow
                %% control (see trevrpc_transport:hold_streams/1).
                ok = trevrpc_transport:hold_streams({quic, Conn}),
                {ok, Owner}
        end
    }.

handshake_timeout(Opts) ->
    maps:get(tls_handshake_timeout, Opts, ?TLS_HANDSHAKE_TIMEOUT).

%% What a QUIC handshake tells a resolver: erlang_quic gives the SNI hook
%% the server name alone. Certificate authorities never send the ACME
%% challenge over QUIC.
quic_hello(ServerName) ->
    #{server_name => ServerName, transport => quic, acme_challenge => false}.

%% Starts HTTP/3 on the QUIC connection `Conn`, whose events go to `Owner`
%% from now on. With WebTransport, they go through the connection's stream
%% router, which keeps those of the sessions' streams and datagrams, and the
%% connection advertises WebTransport in its SETTINGS.
serve_h3(Conn, Owner, ServerName, #{webtransport := undefined}) ->
    %% No handler: the owner answers each request.
    accept_h3(Conn, Owner, ServerName, #{owner => Owner, handler => undefined});
serve_h3(Conn, Owner, ServerName, #{webtransport := #{h3 := H3Settings}}) ->
    #{connection_handler := Routed, settings := Settings} = H3Settings,
    #{owner := Router} = PerConnection = Routed(Conn),
    ok = webtransport_h3_router:set_passthrough(Router, Owner),
    accept_h3(Conn, Owner, ServerName, PerConnection#{
        handler => undefined,
        settings => Settings,
        %% The client's SETTINGS tell its WebTransport draft.
        defer_requests_until_settings => true,
        notify_streams_available => true
    }).

accept_h3(Conn, Owner, ServerName, Opts) ->
    maybe
        {ok, H3} ?= quic_h3:accept(Conn, Opts),
        ok ?= trevrpc_server_conn:serve_h3(Owner, H3, Conn, ServerName),
        {ok, H3}
    end.

%% HTTP/2 and HTTP/1.1 responses advertise HTTP/3 on the UDP socket, while
%% HTTP/2 is served: for the HTTP mapping or the fallback.
alt_svc(#{http := undefined, fallback := undefined} = Config, _UdpPort) ->
    Config;
alt_svc(#{http := Http} = Config, UdpPort) ->
    AltSvc = iolist_to_binary(io_lib:format("h3=\":~b\"; ma=86400", [UdpPort])),
    case Http of
        undefined -> Config#{alt_svc := AltSvc};
        _ -> Config#{alt_svc := AltSvc, http := Http#{alt_svc => AltSvc}}
    end.

%% The TCP listener for QMux over TLS, by default on the UDP socket's port
%% number, or any free port if that one is taken and none was asked for.
listen_tcp(#{tcp := false}, _Credentials, _State, _MaxConnections) ->
    {ok, undefined};
listen_tcp(
    Opts, Credentials, #state{name = Name, config = Config, counters = Counters}, MaxConnections
) ->
    %% Each serves a connection whose TLS handshake completed, which counts
    %% against the server's connections from then on.
    Serve = fun(Start) ->
        fun(Socket, Peer, Tcp) ->
            case admit(fun() -> Start(Socket, Peer, Tcp) end, Config, Counters, MaxConnections) of
                {ok, _Pid} -> ok;
                {error, _} = Error -> Error
            end
        end
    end,
    #{http := Mapping, webtransport := Browsers, fallback := Fallback} = Config,
    %% HTTP/2 carries the HTTP mapping and the fallback, HTTP/1.1 the
    %% WebSocket sessions and the fallback.
    Accept = maps:from_list(
        [
            {qmux,
                Serve(fun(Socket, Peer, Tcp) ->
                    trevrpc_server_conn:start_qmux(Socket, Peer, Tcp, #{}, Config)
                end)}
        ] ++
            [
                {h2,
                    Serve(fun(Socket, Peer, Tcp) ->
                        trevrpc_server_conn:start_http(h2, Socket, Peer, Tcp, Config)
                    end)}
             || Mapping =/= undefined orelse Fallback =/= undefined
            ] ++
            [
                {http1,
                    Serve(fun(Socket, Peer, Tcp) ->
                        trevrpc_server_conn:start_http(h1, Socket, Peer, Tcp, Config)
                    end)}
             || Browsers =/= undefined orelse Fallback =/= undefined
            ]
    ),
    {ok, UdpPort} = quic:get_server_port(Name),
    Listen = tcp_listener_options(Opts, UdpPort),
    case trevrpc_tcp_listener:start_link(Listen, Credentials, Accept) of
        {error, eaddrinuse} when not is_map_key(tcp_port, Opts) ->
            trevrpc_tcp_listener:start_link(Listen#{port => 0}, Credentials, Accept);
        Result ->
            Result
    end.

config(Opts, Compression, Validators) ->
    #{
        validators => Validators,
        compression => Compression,
        stream_budget => trevrpc_zstd_stream:budget(
            maps:get(stream_compression_memory, Opts, ?STREAM_COMPRESSION_MEMORY)
        ),
        field_compression => maps:get(field_compression, Opts, true),
        early_data => maps:get(early_data, Opts, false),
        server => self(),
        routes => maps:map(
            fun(_Method, Route) -> priority_route(datagram_route(Route)) end,
            maps:get(routes, Opts)
        ),
        max_frame_size => maps:get(max_frame_size, Opts, trevrpc:default_max_frame_size()),
        max_streams_per_connection => maps:get(max_streams_per_connection, Opts, 64),
        max_concurrent_requests => maps:get(max_concurrent_requests, Opts, 1024),
        max_stream_messages => maps:get(max_stream_messages, Opts, infinity),
        max_stream_body_size => maps:get(max_stream_body_size, Opts, infinity),
        initial_request_timeout => maps:get(initial_request_timeout, Opts, 10000),
        stream_idle_timeout => maps:get(stream_idle_timeout, Opts, infinity),
        graceful_shutdown_timeout => maps:get(graceful_shutdown_timeout, Opts, 30000),
        requests => counters:new(1, [write_concurrency]),
        qmux => qmux_options(Opts),
        http => http_options(Opts),
        webtransport => webtransport_options(Opts),
        http_path =>
            case Opts of
                #{http := true} -> maps:get(http_path, Opts, ?HTTP_PATH);
                #{webtransport := true} -> maps:get(http_path, Opts, ?HTTP_PATH);
                #{} -> undefined
            end,
        fallback => maps:get(http_fallback, Opts, undefined),
        certificate_hashes => {
            trevrpc_dev_certificate:hashes_path(maps:get(http_path, Opts, ?HTTP_PATH)),
            maps:get(development_certificate, Opts, undefined)
        },
        alt_svc => undefined,
        idle_timeout => maps:get(connection_idle_timeout, Opts, 30000),
        h1 => h1_options(Opts),
        %% An HTTP/1.1 client has the TLS handshake timeout to send a
        %% request's head, after the handshake or the request before, as
        %% from the Rust server.
        h1_idle_timeout => handshake_timeout(Opts),
        misdirected_request_check => maps:get(misdirected_request_check, Opts, true),
        authorizer => maps:get(authorizer, Opts, undefined),
        interceptors => maps:get(interceptors, Opts, []),
        telemetry => maps:get(telemetry, Opts, false),
        udp_clients => udp_clients(Opts)
    }.

http_options(#{http := true} = Opts) ->
    #{
        path => maps:get(http_path, Opts, ?HTTP_PATH),
        admission => maps:get(http_admission, Opts, undefined)
    };
http_options(#{}) ->
    undefined.

%% Request bodies are held to a stream window ahead of the fallback handler
%% that reads them; a body the handler does not read is drained for at
%% most a second after its response. erlang_h1's own timers are off: its
%% idle timer runs while a response goes out to a client that sends
%% nothing, and its request timer while a body pauses, so the connection's
%% process closes an idle connection itself (see h1_idle_timeout).
h1_options(Opts) ->
    MaxFrame = maps:get(max_frame_size, Opts, trevrpc:default_max_frame_size()),
    #{
        request_timeout => infinity,
        idle_timeout => infinity,
        flow_control => manual,
        recv_window => trevrpc_quic:stream_window(MaxFrame),
        max_body_size => infinity,
        early_response_drain => {65536, 1000}
    }.

%% WebTransport sessions grant their clients what QUIC connections do,
%% where their draft has flow control of its own (Safari's, and the latest
%% drafts'), and take the unidirectional streams of message streams.
webtransport_options(#{webtransport := true} = Opts) ->
    MaxFrame = maps:get(max_frame_size, Opts, trevrpc:default_max_frame_size()),
    Streams = 4 * maps:get(max_streams_per_connection, Opts, 64),
    Session = #{
        max_data => trevrpc_quic:connection_window(MaxFrame, Streams),
        max_stream_data => trevrpc_quic:stream_window(MaxFrame),
        max_streams_bidi => Streams,
        max_streams_uni => Streams
    },
    #{
        path => maps:get(http_path, Opts, ?HTTP_PATH),
        admission => maps:get(webtransport_admission, Opts, fun trevrpc_admission:no_origin/1),
        session => Session,
        h3 => webtransport:h3_settings(Session)
    };
webtransport_options(#{}) ->
    undefined.

%% The options of the TCP listener: its address, the TCP_USER_TIMEOUT of its
%% connections (the connection idle timeout unless `tcp_user_timeout` says
%% otherwise), and the bounds on TLS handshakes.
tcp_listener_options(Opts, UdpPort) ->
    #{
        ip => maps:get(ip, Opts, {0, 0, 0, 0}),
        port => maps:get(tcp_port, Opts, UdpPort),
        user_timeout => maps:get(
            tcp_user_timeout, Opts, maps:get(connection_idle_timeout, Opts, 30000)
        ),
        handshake_timeout => handshake_timeout(Opts),
        max_handshakes => maps:get(max_tls_handshakes, Opts, 256),
        acme => maps:get(acme_tls_alpn, Opts, false),
        trusted_proxies => trusted_tcp_proxies(Opts)
    }.

%% check_listeners/1 checked them.
trusted_tcp_proxies(Opts) ->
    trusted_proxies(trusted_tcp_proxies, Opts).

trusted_proxies(Option, Opts) ->
    {ok, Trusted} = trevrpc_proxy_protocol:prefixes(maps:get(Option, Opts, [])),
    Trusted.

%% QMux sessions get the windows and limits of QUIC connections, and
%% keep-alives at half the idle timeout.
qmux_options(Opts) ->
    Streams = 4 * maps:get(max_streams_per_connection, Opts, 64),
    Idle = maps:get(connection_idle_timeout, Opts, 30000),
    #{
        %% The QMux handshake follows the TLS one under the same bound, and a
        %% client that stops reading is lost after the idle timeout.
        handshake_timeout => handshake_timeout(Opts),
        send_timeout =>
            case Idle of
                infinity -> 30000;
                _ -> Idle
            end,
        parameters => trevrpc_quic:qmux_parameters(
            maps:get(max_frame_size, Opts, trevrpc:default_max_frame_size()), Streams, Streams, Idle
        ),
        keep_alive =>
            case Idle of
                infinity -> infinity;
                _ -> max(1, Idle div 2)
            end,
        %% Calls return the credit for what they read.
        stream_flow_control => manual
    }.

%% Runs for every new connection, in the QUIC listener or in a TLS
%% handshake's process: refuses it when the server is full or stopping,
%% otherwise starts the process that will own it.
admit(Start, #{server := Server}, Counters, MaxConnections) ->
    case room(Counters, MaxConnections) of
        ok ->
            counters:add(Counters, ?CONNECTIONS, 1),
            case Start() of
                {ok, Pid} ->
                    gen_server:cast(Server, {connection, Pid}),
                    {ok, Pid};
                Error ->
                    counters:sub(Counters, ?CONNECTIONS, 1),
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

%% Whether the server takes another connection now.
room(Counters, MaxConnections) ->
    case counters:get(Counters, ?STOPPING) of
        1 ->
            {error, shutting_down};
        0 ->
            case counters:get(Counters, ?CONNECTIONS) >= MaxConnections of
                true -> {error, too_many_connections};
                false -> ok
            end
    end.

-spec handle_call(term(), gen_server:from(), #state{}) ->
    {reply, term(), #state{}} | {stop, normal, ok, #state{}}.
handle_call(stop, _From, State) ->
    %% terminate/2 finds the shutdown done; the reply follows it.
    {stop, normal, ok, shutdown(State)};
handle_call(Request, _From, State) ->
    {reply, listening_port(Request, State), State}.

%% The table of the clients that UDP proxies' headers name, for the tests.
-ifdef(TEST).
-spec proxy_clients(pid()) -> trevrpc_udp_proxy:clients() | undefined.
proxy_clients(Server) ->
    #state{config = #{udp_clients := Clients}} = sys:get_state(Server),
    Clients.
-endif.

listening_port(port, #state{name = Name}) ->
    quic:get_server_port(Name);
listening_port(tcp_port, #state{tcp = undefined}) ->
    {error, disabled};
listening_port(tcp_port, #state{tcp = Tcp}) ->
    trevrpc_tcp_listener:port(Tcp).

-spec handle_cast(term(), #state{}) -> {noreply, #state{}}.
handle_cast({connection, Pid}, #state{connections = Connections} = State) ->
    {noreply, State#state{connections = Connections#{monitor(process, Pid) => Pid}}}.

-spec handle_info(term(), #state{}) -> {noreply, #state{}} | {stop, term(), #state{}}.
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, #state{connections = Connections} = State) ->
    case maps:take(Monitor, Connections) of
        {_, Rest} ->
            counters:sub(State#state.counters, ?CONNECTIONS, 1),
            {noreply, State#state{connections = Rest}};
        error ->
            {noreply, State}
    end;
handle_info(sweep_udp_clients, #state{config = #{udp_clients := Clients} = Config} = State) ->
    ok = trevrpc_udp_proxy:sweep(Clients),
    schedule_udp_sweep(Config),
    {noreply, State};
handle_info({'EXIT', Tcp, Reason}, #state{tcp = Tcp} = State) ->
    %% A server that silently stopped serving TCP would strand the clients
    %% QUIC cannot reach: stop it all instead.
    trevrpc_log:log(error, server, listener_exited, #{listener => tcp, reason => Reason}),
    {stop, {tcp_listener, Reason}, State#state{tcp = undefined}};
handle_info({'EXIT', _From, normal}, State) ->
    {noreply, State};
handle_info({'EXIT', _From, Reason}, State) ->
    %% A server started with start/1 is its own parent, so gen_server leaves
    %% every exit signal to it: one that would end a process not trapping
    %% exits ends the server, gracefully, as its parent's would.
    {stop, Reason, State};
handle_info(_Message, State) ->
    {noreply, State}.

-spec terminate(term(), #state{}) -> ok.
terminate(_Reason, State) ->
    _ = shutdown(State),
    ok.

%% Stops new connections, has every connection cancel its calls and close,
%% and waits for them, then for the QUIC connections to drain, and stops
%% the listener.
shutdown(#state{counters = Counters, connections = Connections, name = Name} = State) ->
    case counters:get(Counters, ?STOPPING) of
        1 ->
            State;
        0 ->
            counters:put(Counters, ?STOPPING, 1),
            case State#state.tcp of
                undefined -> ok;
                Tcp -> trevrpc_tcp_listener:stop(Tcp)
            end,
            #{graceful_shutdown_timeout := Grace} = State#state.config,
            _ = [trevrpc_server_conn:shutdown(Pid) || Pid <- maps:values(Connections)],
            %% Each connection gives its handlers the grace period, then kills
            %% them; allow it a little longer to close before giving up.
            Deadline = erlang:monotonic_time(millisecond) + Grace + 5000,
            Left = await_connections(Connections, Deadline),
            _ = [exit(Pid, kill) || Pid <- maps:values(Left)],
            close_quic(Name, Deadline),
            _ = quic:stop_server(Name),
            State#state{connections = #{}, tcp = undefined}
    end.

%% Closes every QUIC connection of the listener and waits for them to end,
%% for up to ?QUIC_DRAIN_WAIT and not past `Deadline`. Stopping the listener
%% stops its connections too, but each then sends one CONNECTION_CLOSE and
%% exits, so a peer whose copy is lost only notices at its idle timeout. A
%% connection closed here stays in the closing state for three probe
%% timeouts before it ends, answering the peer's packets with its close
%% (RFC 9000 Section 10.2.1), so a lost close is sent again. That takes a
%% few round trips on a healthy path; one whose probes went unanswered, as
%% when its peer is gone, backed its timeout off and drains far longer, and
%% is not waited for. A connection that already closed takes the close as a
%% duplicate.
close_quic(Name, Deadline) ->
    case quic:get_server_connections(Name) of
        {ok, Conns} ->
            Monitors = #{monitor(process, Conn) => Conn || Conn <- Conns},
            _ = [quic:close(Conn, 0) || Conn <- Conns],
            Wait = min(Deadline, erlang:monotonic_time(millisecond) + ?QUIC_DRAIN_WAIT),
            Left = await_connections(Monitors, Wait),
            _ = [demonitor(Monitor, [flush]) || Monitor <- maps:keys(Left)],
            ok;
        {error, _} ->
            ok
    end.

await_connections(Connections, _Deadline) when map_size(Connections) =:= 0 ->
    Connections;
await_connections(Connections, Deadline) ->
    Timeout = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {'DOWN', Monitor, process, _Pid, _Reason} when is_map_key(Monitor, Connections) ->
            await_connections(maps:remove(Monitor, Connections), Deadline)
    after Timeout ->
        Connections
    end.
