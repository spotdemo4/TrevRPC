%% What the tests that run a server on loopback share: starting the server,
%% a channel to it, and dropping what an earlier test left in the mailbox.
-module(trevrpc_test_support).

-export([start_server/3, connect/2, flush/0]).

%% Starts a server on loopback with `Credentials`' certificate and key, the
%% options in `Defaults`, and `Opts`, which win.
-spec start_server(map(), map(), map()) -> pid().
start_server(#{cert := Cert, key := Key}, Defaults, Opts) ->
    {ok, Server} = trevrpc_server:start(
        maps:merge(maps:merge(#{ip => {127, 0, 0, 1}, cert => Cert, key => Key}, Defaults), Opts)
    ),
    Server.

%% A channel to `Server` over the transport `Credentials` names, once it is
%% ready.
-spec connect(map(), pid()) -> pid().
connect(#{cacerts := CaCerts} = Credentials, Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        tcp_port => TcpPort,
        transport => maps:get(transport, Credentials, quic),
        server_name => "localhost",
        cacerts => CaCerts
    }),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

%% Drops what is in the calling process's mailbox.
-spec flush() -> ok.
flush() ->
    receive
        _ -> flush()
    after 0 -> ok
    end.
