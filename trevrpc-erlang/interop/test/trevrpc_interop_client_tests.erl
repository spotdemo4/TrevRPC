%% The interop client against the Erlang interop server, in one VM, over
%% native QUIC and QMux over TLS, for the scenarios of interop/README.md
%% whose server behavior depends on request metadata, and the early-data
%% scenario without an early address, whose call goes on the scenarios'
%% channel, with the scenarios whose calls they share; interop/run.py runs
%% every scenario across the runtimes.
-module(trevrpc_interop_client_tests).

-include_lib("eunit/include/eunit.hrl").

-define(ECHO, trevrpc_interop_v1_echo).
-define(SCENARIOS, ["server-stream", "bidi", "priority", "priority-update", "early-data"]).

client_test_() ->
    {setup, fun trevrpc_interop_test_server:start/0, fun trevrpc_interop_test_server:stop/1,
        fun tests/1}.

tests(Env) ->
    [
        {
            "the scenarios pass over " ++ Transport,
            {timeout, 60, fun() -> scenarios(Env, Transport) end}
        }
     || Transport <- ["quic", "tcp"]
    ] ++
        [
            {"the client skips editions, which the runtime cannot generate, and the server leaves it out",
                {timeout, 60, fun() -> editions_unsupported(Env) end}},
            {"Echo.ServerStream sends the priority it has after 5 s without the update",
                {timeout, 60, fun() -> priority_update_bound(Env) end}},
            {"Echo.Bidi answers each request once with the priority it read",
                {timeout, 60, fun() -> priority_update_bidi(Env) end}}
        ].

%% The client exits 0, passing each selected scenario and skipping the rest.
scenarios(#{flags := Flags}, Transport) ->
    {Status, Output} = captured(fun() ->
        trevrpc_interop_client:run(Flags#{
            "transport" => Transport, "scenarios" => lists:join(",", ?SCENARIOS)
        })
    end),
    Lines = string:split(Output, "\n", all),
    ?assertEqual([], [Line || "fail " ++ _ = Line <- Lines]),
    ?assertEqual(["ok " ++ Name || Name <- ?SCENARIOS], [Line || "ok " ++ _ = Line <- Lines]),
    ?assertEqual(0, Status).

%% The editions scenario is the one skip interop/harness.py allows the Erlang
%% client: it says why it does not run it, even when asked for it. Its server
%% lists every other scenario but that one and early-data, the other skip
%% interop/harness.py allows it.
editions_unsupported(#{flags := Flags}) ->
    {Status, Output} = captured(fun() ->
        trevrpc_interop_client:run(Flags#{"scenarios" => "editions"})
    end),
    Lines = string:split(string:trim(Output), "\n", all),
    ?assertEqual([], [Line || "ok " ++ _ = Line <- Lines]),
    ?assertEqual([], [Line || "fail " ++ _ = Line <- Lines]),
    ?assertMatch(["skip editions: " ++ _], [Line || "skip editions" ++ _ = Line <- Lines]),
    ?assertEqual(0, Status),
    Scenarios = trevrpc_interop:server_scenarios(),
    ?assertNot(lists:member(<<"editions">>, Scenarios)),
    ?assert(lists:member(<<"priority-update">>, Scenarios)),
    ?assertNot(lists:member(<<"early-data">>, Scenarios)).

%% Without a PRIORITY_UPDATE the priority never reads the one
%% interop-priority-update names: the second response comes once the wait
%% bounds out, with the priority of the REQUEST.
priority_update_bound(#{flags := Flags}) ->
    {ok, Channel} = trevrpc_interop_client:connect(Flags, quic),
    try
        Opts = #{
            timeout => 10000,
            metadata => #{<<"interop-priority-update">> => <<"u=1">>},
            priority => #{urgency => 6, incremental => true},
            priority_updates => true
        },
        Start = erlang:monotonic_time(millisecond),
        {ok, Call} = ?ECHO:server_stream(Channel, #{message => <<"p">>, count => 3}, Opts),
        ?assertMatch({ok, #{message := <<"u=6, i">>, index := 0}}, trevrpc_client:recv(Call)),
        ?assertMatch({ok, #{message := <<"u=6, i">>, index := 1}}, trevrpc_client:recv(Call)),
        ?assertMatch({eof, _}, trevrpc_client:recv(Call)),
        ?assert(erlang:monotonic_time(millisecond) - Start >= 5000)
    after
        trevrpc_channel:close(Channel)
    end.

%% With interop-priority-update, Echo.Bidi ignores the request's fields:
%% a request asking for three echoes, or for a failure, gets one response.
priority_update_bidi(#{flags := Flags}) ->
    {ok, Channel} = trevrpc_interop_client:connect(Flags, tcp),
    try
        Opts = #{
            timeout => 10000,
            metadata => #{<<"interop-priority-update">> => <<"u=1">>},
            priority => #{urgency => 2}
        },
        {ok, Call} = ?ECHO:bidi(Channel, Opts),
        ok = trevrpc_client:send(Call, #{message => <<"a">>, count => 3}),
        ?assertMatch({ok, #{message := <<"u=2">>, index := 0}}, trevrpc_client:recv(Call)),
        ok = trevrpc_client:send(Call, #{fail_code => 5, fail_message => <<"no">>}),
        ?assertMatch({ok, #{message := <<"u=2">>, index := 1}}, trevrpc_client:recv(Call)),
        ok = trevrpc_client:close_send(Call),
        ?assertMatch({eof, _}, trevrpc_client:recv(Call))
    after
        trevrpc_channel:close(Channel)
    end.

%% Runs `Fun` with this process's output going to a process that keeps it,
%% returning `Fun`'s result and the output.
captured(Fun) ->
    Leader = group_leader(),
    Capture = spawn_link(fun() -> capture([]) end),
    group_leader(Capture, self()),
    Result =
        try
            Fun()
        after
            group_leader(Leader, self())
        end,
    Capture ! {output, self()},
    receive
        {output, Capture, Output} -> {Result, Output}
    end.

%% A group leader of the I/O protocol's put_chars requests, which keeps
%% their characters until asked for them.
capture(Acc) ->
    receive
        {io_request, From, ReplyAs, {put_chars, Encoding, Chars}} ->
            From ! {io_reply, ReplyAs, ok},
            capture([unicode:characters_to_list(Chars, Encoding) | Acc]);
        {io_request, From, ReplyAs, {put_chars, Encoding, Module, Function, Args}} ->
            From ! {io_reply, ReplyAs, ok},
            Chars = apply(Module, Function, Args),
            capture([unicode:characters_to_list(Chars, Encoding) | Acc]);
        {io_request, From, ReplyAs, _Request} ->
            From ! {io_reply, ReplyAs, {error, enotsup}},
            capture(Acc);
        {output, From} ->
            From ! {output, self(), lists:flatten(lists:reverse(Acc))}
    end.
