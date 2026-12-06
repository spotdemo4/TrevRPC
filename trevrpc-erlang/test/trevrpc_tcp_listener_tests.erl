%% The TCP listener on its own.
-module(trevrpc_tcp_listener_tests).

-include_lib("eunit/include/eunit.hrl").

-export([log/2]).

-define(IP, {127, 0, 0, 1}).

%% stop/1 returns only once the listening socket is closed, so a server
%% restarted on the same port can bind it at once, however late the
%% listener gets to run: here it is suspended until after stop/1 was
%% called.
stop_waits_for_the_socket_test() ->
    {ok, _} = application:ensure_all_started(ssl),
    %% The listener is linked to the test process and exits on stop/1.
    process_flag(trap_exit, true),
    {ok, Listener} = trevrpc_tcp_listener:start_link(
        #{ip => ?IP, port => 0, handshake_timeout => 1000, max_handshakes => 1},
        trevrpc_test_tls:credentials(),
        #{qmux => fun(_Socket, _Peer, _Tcp) -> ok end}
    ),
    {ok, Port} = trevrpc_tcp_listener:port(Listener),
    true = erlang:suspend_process(Listener),
    Self = self(),
    Stopper = spawn_link(fun() -> Self ! {self(), trevrpc_tcp_listener:stop(Listener)} end),
    try
        %% Waiting in a receive, stop/1 can only be waiting for the
        %% listener; one that returned has exited.
        await_receive(Stopper),
        ?assertMatch(
            {current_function, {trevrpc_tcp_listener, stop, 1}},
            process_info(Stopper, current_function)
        ),
        ?assertMatch({error, eaddrinuse}, listen(Port))
    after
        true = erlang:resume_process(Listener)
    end,
    receive
        {Stopper, Result} -> ?assertEqual(ok, Result)
    end,
    ?assertEqual(ok, listen(Port)).

%% A connection from a trusted proxy that does not start with a PROXY
%% header is closed before its TLS handshake, and logged with the proxy's
%% address.
missing_proxy_header_test() ->
    {ok, _} = application:ensure_all_started(ssl),
    process_flag(trap_exit, true),
    {ok, Trusted} = trevrpc_proxy_protocol:prefixes([<<"127.0.0.0/8">>]),
    Self = self(),
    {ok, Listener} = trevrpc_tcp_listener:start_link(
        #{
            ip => ?IP,
            port => 0,
            handshake_timeout => 5000,
            max_handshakes => 1,
            trusted_proxies => Trusted
        },
        trevrpc_test_tls:credentials(),
        #{qmux => fun(_Socket, Peer, _Tcp) -> Self ! {served, Peer} end}
    ),
    {ok, Port} = trevrpc_tcp_listener:port(Listener),
    Primary = logger:get_primary_config(),
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        config => Self,
        level => all,
        filters => [{trevrpc, {fun logger_filters:domain/2, {log, sub, [trevrpc]}}}],
        filter_default => stop
    }),
    ok = logger:set_primary_config(level, all),
    try
        {ok, Socket} = gen_tcp:connect(?IP, Port, [binary, {active, false}]),
        {ok, Local} = inet:sockname(Socket),
        %% The start of a ClientHello.
        ok = gen_tcp:send(Socket, <<22, 3, 1, 0, 200, 1, 0, 0, 196, 3, 3, 0>>),
        ?assertEqual({error, closed}, gen_tcp:recv(Socket, 0, 5000)),
        Peer = lists:flatten(io_lib:format("127.0.0.1:~b", [element(2, Local)])),
        receive
            {report, #{phase := proxy_header_failed} = Report, Level} ->
                ?assertEqual(warning, Level),
                ?assertMatch(#{reason := invalid_header}, Report),
                ?assertEqual(Peer, lists:flatten(maps:get(peer, Report)))
        after 5000 -> error(no_report)
        end,
        receive
            {served, _} -> error(served)
        after 0 -> ok
        end
    after
        ok = logger:remove_handler(?MODULE),
        ok = logger:set_primary_config(Primary),
        ok = trevrpc_tcp_listener:stop(Listener)
    end.

log(#{level := Level, msg := {report, Report}}, #{config := Pid}) ->
    Pid ! {report, Report, Level};
log(_Event, _Config) ->
    ok.

%% Returns once Pid waits in a receive or has exited.
await_receive(Pid) ->
    case process_info(Pid, status) of
        {status, waiting} ->
            ok;
        undefined ->
            ok;
        _ ->
            erlang:yield(),
            await_receive(Pid)
    end.

%% Binds the port as the server's listener does.
listen(Port) ->
    case gen_tcp:listen(Port, [{ip, ?IP}, {reuseaddr, true}]) of
        {ok, Socket} -> gen_tcp:close(Socket);
        Error -> Error
    end.
