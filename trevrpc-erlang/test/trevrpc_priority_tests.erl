%% Call priority: the priority option of calls, routes and handlers, and the
%% priority the call's streams take on native QUIC and QMux, as erlang_quic
%% and qmux report it.
-module(trevrpc_priority_tests).

-include_lib("eunit/include/eunit.hrl").

-define(REPORT, <<"/test.Priority/Report">>).
-define(DEFAULTED, <<"/test.Priority/Defaulted">>).

%%% Specs

new_test_() ->
    [
        ?_assertEqual({ok, #{urgency => 3, incremental => false}}, trevrpc_priority:new(#{})),
        ?_assertEqual(
            {ok, #{urgency => 0, incremental => true}},
            trevrpc_priority:new(#{urgency => 0, incremental => true})
        ),
        ?_assertEqual(
            {ok, #{urgency => 7, incremental => false}}, trevrpc_priority:new(#{urgency => 9})
        ),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => -1})),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => high})),
        ?_assertEqual(error, trevrpc_priority:new(#{incremental => yes})),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => 1, weight => 2})),
        ?_assertEqual(error, trevrpc_priority:new(3))
    ].

invalid_route_priority_test() ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:credentials(),
    Route = #{
        kind => bidirectional_streaming, handler => fun report/1, priority => #{urgency => -1}
    },
    ?assertEqual(
        {error, {route, ?REPORT, {invalid_priority, #{urgency => -1}}}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => Cert,
            key => Key,
            tcp => false,
            routes => #{?REPORT => Route}
        })
    ).

%%% Calls

priority_test_() ->
    [{atom_to_list(Transport), calls(Transport)} || Transport <- [quic, tcp]].

calls(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"a call's priority reaches both its streams", fun call_priority_test/1},
                {"a route's default applies to calls without one", fun route_default_test/1},
                {"a call's priority wins over its route's", fun call_over_route_test/1},
                {"a replayed call keeps its priority", fun replay_test/1},
                {"a handler changes its response's priority", fun handler_test/1},
                {"invalid priorities are refused", fun invalid_test/1}
            ]
        ]
    end}.

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    Report = #{kind => bidirectional_streaming, handler => fun report/1},
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        cert => Cert,
        key => Key,
        routes => #{
            ?REPORT => Report,
            ?DEFAULTED => Report#{priority => #{urgency => 5, incremental => true}}
        }
    }),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        tcp_port => TcpPort,
        transport => Transport,
        server_name => "localhost",
        cacerts => CaCerts
    }),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    #{server => Server, channel => Channel, transport => Transport}.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

%% Answers each request: `report` with the call's request priority and its
%% response stream's priority, and a priority spec by setting it and
%% answering with what that returned and the stream's priority after.
report(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, <<"report">>} ->
            Stream = trevrpc_test_priority:call_priority(Call),
            ok = trevrpc_call:send(
                Call, term_to_binary({trevrpc_call:request_priority(Call), Stream})
            ),
            report(Call);
        {ok, Spec} ->
            Set =
                try
                    trevrpc_call:set_priority(Call, binary_to_term(Spec))
                catch
                    error:badarg -> badarg
                end,
            Stream = trevrpc_test_priority:call_priority(Call),
            ok = trevrpc_call:send(Call, term_to_binary({Set, Stream})),
            report(Call);
        eof ->
            ok
    end.

%% Sends a request and returns the handler's answer.
ask(Call, Request) ->
    ok = trevrpc_client:send(Call, Request),
    {ok, Answer} = trevrpc_client:recv(Call),
    binary_to_term(Answer).

finish(Call) ->
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({eof, _}, trevrpc_client:recv(Call)).

client_priority(Call) ->
    trevrpc_test_priority:stream_priority(trevrpc_client:stream(Call)).

%% A priority without `incremental` is not incremental, as in RFC 9218.
call_priority_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, #{priority => #{urgency => 6}}),
    ?assertEqual({6, false}, client_priority(Call)),
    ?assertEqual({#{urgency => 6, incremental => false}, {6, false}}, ask(Call, <<"report">>)),
    finish(Call).

%% The client's stream, given no priority, keeps its transport's default:
%% erlang_quic's urgency 3, not incremental (which erlang_quic ignores), or
%% qmux's urgency 3, incremental.
route_default_test(#{channel := Channel, transport := Transport}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?DEFAULTED, #{}),
    Default =
        case Transport of
            quic -> {3, false};
            tcp -> {3, true}
        end,
    ?assertEqual(Default, client_priority(Call)),
    ?assertEqual({undefined, {5, true}}, ask(Call, <<"report">>)),
    finish(Call).

call_over_route_test(#{channel := Channel}) ->
    Priority = #{urgency => 0, incremental => true},
    {ok, Call} = trevrpc_client:bidi(Channel, ?DEFAULTED, #{priority => Priority}),
    ?assertEqual({0, true}, client_priority(Call)),
    ?assertEqual({Priority, {0, true}}, ask(Call, <<"report">>)),
    finish(Call).

%% A call the server refuses for optimistic stream compression, which the
%% route does not decode, is replayed on a new stream, which takes the
%% call's priority, as does its REQUEST.
replay_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, #{
        priority => #{urgency => 4}, compression => stream
    }),
    First = trevrpc_stream:id(trevrpc_client:stream(Call)),
    ?assertEqual({#{urgency => 4, incremental => false}, {4, false}}, ask(Call, <<"report">>)),
    ?assertNotEqual(First, trevrpc_stream:id(trevrpc_client:stream(Call))),
    ?assertEqual({4, false}, client_priority(Call)),
    finish(Call).

handler_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, #{priority => #{urgency => 2}}),
    ?assertEqual({ok, {7, false}}, ask(Call, term_to_binary(#{urgency => 7}))),
    ?assertEqual({ok, {1, true}}, ask(Call, term_to_binary(#{urgency => 1, incremental => true}))),
    ?assertEqual({badarg, {1, true}}, ask(Call, term_to_binary(#{urgency => -1}))),
    %% The request's priority is what the client sent, and the client's
    %% stream keeps it.
    ?assertEqual({#{urgency => 2, incremental => false}, {1, true}}, ask(Call, <<"report">>)),
    ?assertEqual({2, false}, client_priority(Call)),
    finish(Call).

invalid_test(#{channel := Channel}) ->
    ?assertMatch(
        {error, #{code := invalid_argument, message := <<"invalid priority option">>}},
        trevrpc_client:bidi(Channel, ?REPORT, #{priority => #{urgency => -1}})
    ),
    ?assertMatch(
        {error, #{code := invalid_argument, message := <<"invalid priority option">>}},
        trevrpc_client:unary(Channel, ?REPORT, <<>>, #{priority => urgent})
    ),
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, #{priority => #{urgency => 100}}),
    ?assertEqual({7, false}, client_priority(Call)),
    finish(Call).
