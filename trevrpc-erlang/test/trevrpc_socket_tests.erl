-module(trevrpc_socket_tests).

-include_lib("eunit/include/eunit.hrl").

%% The tests run after warm/0, which no timeout covers, so that none of
%% them is the first of the run to load crypto, ssl and QUIC.
socket_test_() ->
    {setup, fun warm/0, [
        {"TCP_USER_TIMEOUT reaches the sockets", fun user_timeout/0},
        {"TCP_NOTSENT_LOWAT reaches the sockets", fun not_sent_lowat/0},
        {"tcp_user_timeout is checked", fun check_user_timeout/0},
        {"a channel rejects a bad tcp_user_timeout", fun channel_rejects_bad_user_timeout/0},
        {"a server rejects a bad tcp_user_timeout", fun server_rejects_bad_user_timeout/0},
        {"the server's TCP listener options", fun server_listener_options/0},
        {"the listener's and the channel's sockets", fun listener_and_channel_sockets/0}
    ]}.

%% Starts trevrpc's applications and loads all of their modules. Loading
%% them on demand, one at a time, takes about 0.1 s on an idle machine but
%% has taken over 20 s on a loaded one, each load waiting on file reads
%% that wait for a CPU (#925): long enough to time out whichever test
%% came first, or a 5 s wait inside it.
warm() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    {ok, Deps} = application:get_key(trevrpc, applications),
    Modules = lists:append([
        Modules
     || App <- [trevrpc | Deps], {ok, Modules} <- [application:get_key(App, modules)]
    ]),
    ok = code:ensure_modules_loaded(Modules).

%% TCP_USER_TIMEOUT reaches a connected socket, and the sockets a listener
%% accepts, which inherit it; there is none for `infinity` or off Linux.
user_timeout() ->
    ?assertEqual([], trevrpc_socket:user_timeout(infinity)),
    case os:type() of
        {unix, linux} ->
            Local = {ip, {127, 0, 0, 1}},
            {ok, Listen} = gen_tcp:listen(0, [
                binary, {active, false}, Local | trevrpc_socket:user_timeout(7000)
            ]),
            {ok, Port} = inet:port(Listen),
            {ok, Client} = gen_tcp:connect({127, 0, 0, 1}, Port, [
                binary, {active, false} | trevrpc_socket:user_timeout(9000)
            ]),
            {ok, Server} = gen_tcp:accept(Listen, 5000),
            ?assertEqual(7000, user_timeout_of(Server)),
            ?assertEqual(9000, user_timeout_of(Client)),
            [ok = gen_tcp:close(Socket) || Socket <- [Client, Server, Listen]];
        _ ->
            ?assertEqual([], trevrpc_socket:user_timeout(7000))
    end.

user_timeout_of(Socket) ->
    {ok, [{raw, 6, 18, <<Ms:32/native>>}]} = inet:getopts(Socket, [{raw, 6, 18, 4}]),
    Ms.

%% TCP_NOTSENT_LOWAT reaches a connected socket, and the sockets a listener
%% accepts, which inherit it; there is none off Linux and Darwin.
not_sent_lowat() ->
    case os:type() of
        {unix, linux} ->
            Local = {ip, {127, 0, 0, 1}},
            {ok, Listen} = gen_tcp:listen(0, [
                binary, {active, false}, Local | trevrpc_socket:not_sent_lowat()
            ]),
            {ok, Port} = inet:port(Listen),
            {ok, Client} = gen_tcp:connect({127, 0, 0, 1}, Port, [
                binary, {active, false} | trevrpc_socket:not_sent_lowat()
            ]),
            {ok, Server} = gen_tcp:accept(Listen, 5000),
            ?assertEqual(16384, not_sent_lowat_of(inet, Server)),
            ?assertEqual(16384, not_sent_lowat_of(inet, Client)),
            [ok = gen_tcp:close(Socket) || Socket <- [Client, Server, Listen]];
        {unix, darwin} ->
            ?assertMatch([{raw, 6, 16#201, <<_:32>>}], trevrpc_socket:not_sent_lowat());
        _ ->
            ?assertEqual([], trevrpc_socket:not_sent_lowat())
    end.

%% Reads TCP_NOTSENT_LOWAT back from a Linux socket, through inet or ssl.
not_sent_lowat_of(Module, Socket) ->
    {ok, [{raw, 6, 25, <<Bytes:32/native>>}]} = Module:getopts(Socket, [{raw, 6, 25, 4}]),
    Bytes.

%% tcp_user_timeout is infinity or a positive number of milliseconds that
%% fits the socket option.
check_user_timeout() ->
    [
        ?assertEqual(ok, trevrpc_socket:check_user_timeout(Opts))
     || Opts <- [
            #{},
            #{tcp_user_timeout => infinity},
            #{tcp_user_timeout => 1},
            #{tcp_user_timeout => 16#FFFFFFFF}
        ]
    ],
    [
        ?assertEqual(
            {error, {invalid_option, tcp_user_timeout}},
            trevrpc_socket:check_user_timeout(#{tcp_user_timeout => Bad})
        )
     || Bad <- [0, -1, 1.5, 16#100000000, forever]
    ].

%% A channel refuses to start with a bad tcp_user_timeout, rather than
%% crashing when it connects.
channel_rejects_bad_user_timeout() ->
    ?assertEqual(
        {error, {invalid_option, tcp_user_timeout}},
        trevrpc_channel:start(#{host => "localhost", port => 1, tcp_user_timeout => 0})
    ).

%% Nor does a server.
server_rejects_bad_user_timeout() ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:credentials(),
    ?assertEqual(
        {error, {invalid_option, tcp_user_timeout}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1}, cert => Cert, key => Key, routes => #{}, tcp_user_timeout => -1
        })
    ).

%% The server's TCP listener gets the connection idle timeout as its
%% TCP_USER_TIMEOUT unless tcp_user_timeout says otherwise.
server_listener_options() ->
    UserTimeout = fun(Opts) ->
        maps:get(user_timeout, trevrpc_server:tcp_listener_options(Opts, 4433))
    end,
    ?assertEqual(30000, UserTimeout(#{})),
    ?assertEqual(5000, UserTimeout(#{connection_idle_timeout => 5000})),
    ?assertEqual(infinity, UserTimeout(#{connection_idle_timeout => infinity})),
    ?assertEqual(7000, UserTimeout(#{connection_idle_timeout => 5000, tcp_user_timeout => 7000})).

%% The TCP listener sets TCP_USER_TIMEOUT and TCP_NOTSENT_LOWAT on the
%% sockets it accepts, through ssl:listen, and a channel on its QMux
%% connection, through gen_tcp:connect with its TCP options; by default the
%% channel takes its idle timeout.
listener_and_channel_sockets() ->
    case os:type() of
        {unix, linux} ->
            {ok, _} = application:ensure_all_started(ssl),
            Raw = fun(Ms) -> {raw, 6, 18, <<Ms:32/native>>} end,
            ?assert(
                lists:member(
                    Raw(12000),
                    trevrpc_channel:tcp_opts(#{verify => false, idle_timeout => 12000})
                )
            ),
            process_flag(trap_exit, true),
            Self = self(),
            {ok, Listener} = trevrpc_tcp_listener:start_link(
                #{
                    ip => {127, 0, 0, 1},
                    port => 0,
                    handshake_timeout => 5000,
                    max_handshakes => 1,
                    user_timeout => 7000
                },
                trevrpc_test_tls:credentials(),
                #{
                    %% The listener closes the connection once this returns,
                    %% and ssl:getopts fails with einval on a socket whose
                    %% peer closed it, so the connection stays open until
                    %% the test has read the client's option.
                    qmux => fun(Socket, _Peer, _Tcp) ->
                        Self !
                            {accepted, self(), ssl_user_timeout_of(Socket),
                                not_sent_lowat_of(ssl, Socket)},
                        receive
                            done -> ok
                        after 30000 -> ok
                        end
                    end
                }
            ),
            {ok, Port} = trevrpc_tcp_listener:port(Listener),
            ChannelOpts = #{verify => false, tcp_user_timeout => 9000},
            {ok, Client, _Tcp} = trevrpc_channel:connect_tls(
                {127, 0, 0, 1},
                Port,
                trevrpc_channel:tcp_opts(ChannelOpts),
                trevrpc_channel:tls_opts(ChannelOpts, "localhost"),
                5000,
                erlang:monotonic_time(millisecond)
            ),
            Server =
                receive
                    {accepted, Pid, Accepted, AcceptedLowat} ->
                        ?assertEqual(7000, Accepted),
                        ?assertEqual(16384, AcceptedLowat),
                        Pid
                after 5000 -> error(not_accepted)
                end,
            ?assertEqual(9000, ssl_user_timeout_of(Client)),
            ?assertEqual(16384, not_sent_lowat_of(ssl, Client)),
            Server ! done,
            ok = ssl:close(Client),
            ok = trevrpc_tcp_listener:stop(Listener);
        _ ->
            ok
    end.

ssl_user_timeout_of(Socket) ->
    {ok, [{raw, 6, 18, <<Ms:32/native>>}]} = ssl:getopts(Socket, [{raw, 6, 18, 4}]),
    Ms.
