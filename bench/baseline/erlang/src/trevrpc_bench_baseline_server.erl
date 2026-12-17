-module(trevrpc_bench_baseline_server).
-moduledoc """
The `server` subcommand: `trevrpc.interop.v1.Echo` over gRPC with grpcbox,
over HTTP/2 with TLS. It prints `{"grpc":<port>}` once it accepts, and runs
until its stdin reaches EOF.

The server is grpcbox's, with its defaults, started as
`grpcbox:start_server/1` starts one (`grpcbox_services_sup`'s children),
except for the acceptor pool's TLS options: see
`m:trevrpc_bench_baseline_tls_pool`.
""".

-behaviour(supervisor).

-export([run/1, flags/0, start/1, port/1, init/1]).

-doc "The flags `server` takes, without their `--`.".
-spec flags() -> [string()].
flags() ->
    ["cert", "key", "host", "port"].

-doc "Serves until stdin reaches EOF.".
-spec run(#{string() => string()}) -> 0.
run(Flags) ->
    {ok, Server} = start(Flags),
    io:format("~s~n", [json:encode(#{grpc => port(Server)})]),
    wait_for_eof(),
    0.

wait_for_eof() ->
    case io:get_line(standard_io, "") of
        eof -> ok;
        {error, _} -> ok;
        _ -> wait_for_eof()
    end.

-doc """
Starts grpcbox and a server with `--cert` and `--key` on `--host`
(127.0.0.1) and `--port` (0, a free one), returning its supervisor.
""".
-spec start(#{string() => string()}) -> supervisor:startlink_ret().
start(Flags) ->
    Cert = required(Flags, "cert"),
    Key = required(Flags, "key"),
    {ok, Host} = inet:parse_address(maps:get("host", Flags, "127.0.0.1")),
    Port =
        try list_to_integer(maps:get("port", Flags, "0")) of
            P when P >= 0, P =< 65535 -> P;
            _ -> throw({usage, "--port must be between 0 and 65535"})
        catch
            error:badarg -> throw({usage, "--port must be a number"})
        end,
    {ok, _} = application:ensure_all_started([ssl, grpcbox]),
    ListenOpts = #{ip => Host, port => Port},
    GrpcOpts = #{
        service_protos => [interop_pb],
        services => #{'trevrpc.interop.v1.Echo' => trevrpc_bench_baseline_echo}
    },
    SslOpts = [
        {certfile, Cert},
        {keyfile, Key},
        {alpn_preferred_protocols, [<<"h2">>]}
    ],
    supervisor:start_link(?MODULE, {ListenOpts, GrpcOpts, SslOpts}).

required(Flags, Name) ->
    case Flags of
        #{Name := Value} -> Value;
        #{} -> throw({usage, "server needs --cert and --key"})
    end.

-doc "The port the server listens on.".
-spec port(pid()) -> inet:port_number().
port(Server) ->
    [Socket] = [
        Pid
     || {grpcbox_socket, Pid, _, _} <- supervisor:which_children(Server), is_pid(Pid)
    ],
    %% grpcbox_socket keeps its listening socket as its state.
    {Listener, _Monitor} = sys:get_state(Socket),
    {ok, Port} = inet:port(Listener),
    Port.

-doc """
grpcbox_services_sup's children, the services table it makes in this
process, and its socket, with only the acceptor pool replaced.
""".
init({ListenOpts, GrpcOpts, SslOpts}) ->
    Name = grpcbox_services_sup:services_sup_name(ListenOpts),
    {ok, {Flags, Children}} = grpcbox_services_sup:init([
        #{}, GrpcOpts, ListenOpts, #{}, #{}, Name
    ]),
    {ok, {Flags, [tls_pool(Child, SslOpts) || Child <- Children]}}.

tls_pool(#{id := grpcbox_pool, start := {grpcbox_pool, start_link, Args}} = Child, SslOpts) ->
    [Pool, Settings, ChatterboxOpts, _TransportOpts] = Args,
    Child#{
        start =>
            {trevrpc_bench_baseline_tls_pool, start_link, [
                Pool, Settings, ChatterboxOpts, SslOpts
            ]}
    };
tls_pool(Child, _SslOpts) ->
    Child.
