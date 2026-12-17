-module(trevrpc_bench_baseline_tls_pool).
-moduledoc """
The acceptor pool of the server: grpcbox's own (`grpcbox_pool`) with only
its TLS options replaced. With TLS on, `grpcbox_pool` requires a client
certificate (`verify_peer`, `fail_if_no_peer_cert`), allows only TLS 1.2,
and negotiates HTTP/2 with NPN, which the bench clients have none of; this
pool authenticates only the server, with OTP's default TLS versions, and
negotiates `h2` with ALPN, as every other baseline server does. Each
connection is still accepted by `grpcbox_acceptor` and served by
chatterbox and `grpcbox_stream`, as grpcbox serves it.
""".

-behaviour(acceptor_pool).

-export([start_link/4, init/1]).

-doc """
Starts the pool registered as `Name`, which `grpcbox_socket` hands its
listening socket to, with chatterbox's `Settings` and `ChatterboxOpts` as
`grpcbox_services_sup` makes them, and the server's `SslOpts`.
""".
-spec start_link(atom(), term(), map(), [ssl:tls_server_option()]) ->
    {ok, pid()} | ignore | {error, term()}.
start_link(Name, Settings, ChatterboxOpts, SslOpts) ->
    acceptor_pool:start_link({local, Name}, ?MODULE, [Settings, ChatterboxOpts, SslOpts]).

-doc false.
init([Settings, ChatterboxOpts, SslOpts]) ->
    Acceptor = #{
        id => grpcbox_acceptor,
        start => {grpcbox_acceptor, {ssl, Settings, ChatterboxOpts, SslOpts}, []},
        grace => 5000
    },
    {ok, {#{}, [Acceptor]}}.
