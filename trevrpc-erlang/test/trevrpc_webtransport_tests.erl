%% WebTransport over HTTP/3, against erlang-webtransport's client standing
%% in for a browser: sessions, their refusals, and calls on them, among
%% them those that a session's shared process could stall or deadlock (see
%% trevrpc_webtransport).
-module(trevrpc_webtransport_tests).

-include_lib("eunit/include/eunit.hrl").

-define(UNARY, <<"/test.Echo/Unary">>).
-define(BIDI, <<"/test.Echo/Bidi">>).
-define(SLOW, <<"/test.Echo/Slow">>).
-define(STALL, <<"/test.Echo/Stall">>).
%% The name a test registers under to hear from the stalled call.
-define(STALL_HOOK, trevrpc_webtransport_tests_stall).
-define(FAIL, <<"/test.Echo/Fail">>).
-define(STUCK, <<"/test.Echo/Stuck">>).
-define(FLOOD, <<"/test.Echo/Flood">>).
-define(DATAGRAMS, <<"/test.Echo/Datagrams">>).
-define(SLEEP, <<"/test.Echo/Sleep">>).
-define(PEER, <<"/test.Echo/Peer">>).
-define(TRANSPORT, <<"/test.Echo/Transport">>).
-define(STATS, <<"/test.Echo/Stats">>).
-define(PRIORITY, <<"/test.Echo/Priority">>).
-define(STREAMS, <<"/test.Echo/Streams">>).
%% The name a test registers under to hear from the server's interceptor.
-define(HOOKS, trevrpc_webtransport_tests_hooks).
%% Small frames, so that a stream's window is small too: 64 KiB.
-define(MAX_FRAME, 65536).
-define(CHUNK, 16384).

%%% Fixture

webtransport_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 60, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"a draft-02 session carries calls", fun legacy_test/1},
                {"a latest-draft session carries calls", fun latest_test/1},
                {"trevrpc-1 is selected when offered", fun protocol_test/1},
                {"other protocols get 400", fun other_protocol_test/1},
                {"other paths get 404", fun not_found_test/1},
                {"the admission decides", fun admission_test/1},
                {"concurrent calls share a session", fun concurrent_test/1},
                {"a session keeps connection metadata", fun connection_metadata_test/1},
                {"a full-duplex call that writes as it reads finishes", fun duplex_test/1},
                {"a session returns stream credit as its calls read", fun manual_credit_test/1},
                {"a slow reader holds back its own stream only", fun slow_reader_test/1},
                {"a session holds about a window of a slow reader's stream", fun bounded_test/1},
                {"a call that reads nothing ends at its deadline, and holds nothing back",
                    fun deadline_test/1},
                {"a call that writes without reading is held back, not failed", fun flood_test/1},
                {"streams whose calls left them unread leave the session",
                    fun unread_streams_test/1},
                {"a call knows the client's address", fun peer_test/1},
                {"a call knows its transport", fun transport_test/1},
                {"a call reads its connection's stats", fun stats_test/1},
                {"a call's priority applies to its stream", fun priority_test/1},
                {"a stop waits for the client to read the status", fun stop_test/1},
                {"a stop comes after a mebibyte the status left unread", fun stop_limit_test/1},
                {"responses travel as session datagrams", fun datagrams_test/1},
                {"request message streams are read", fun message_streams_test/1},
                {"streams of no call are stopped", fun stopped_streams_test/1},
                {"a connection carries one session", fun second_session_test/1},
                {"a session ends with its connection process", fun conn_exit_test/1},
                {"shutdown cuts a session's calls off and closes it", fun shutdown_test/1}
            ]
        ]
    end}.

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    {ok, _} = application:ensure_all_started(webtransport),
    logger:set_primary_config(level, none),
    #{cert := Cert, key := Key} = trevrpc_test_tls:credentials(),
    Admission = fun
        (#{origin := <<"https://evil.example">>}) -> false;
        (#{}) -> true
    end,
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        cert => Cert,
        key => Key,
        tcp => false,
        max_frame_size => ?MAX_FRAME,
        webtransport => true,
        webtransport_admission => Admission,
        interceptors => [fun interceptor/1],
        routes => #{
            ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end},
            ?BIDI => #{kind => kind(?BIDI), handler => fun echo/1},
            ?SLOW => #{kind => kind(?SLOW), handler => fun slow/1},
            ?STALL => #{kind => kind(?STALL), handler => fun stall/1},
            ?FAIL => #{kind => kind(?FAIL), handler => fun fail/1},
            ?STUCK => #{kind => kind(?STUCK), handler => fun(_Call) -> timer:sleep(infinity) end},
            ?FLOOD => #{kind => kind(?FLOOD), handler => fun flood/1},
            ?PEER => #{
                kind => kind(?PEER),
                handler => fun(_Request, Call) -> {ok, term_to_binary(trevrpc_call:peer(Call))} end
            },
            ?TRANSPORT => #{
                kind => kind(?TRANSPORT),
                handler => fun(_Request, Call) ->
                    {ok, atom_to_binary(trevrpc_call:transport(Call))}
                end
            },
            ?STATS => (trevrpc_test_stats:route())#{kind => kind(?STATS)},
            ?PRIORITY => #{
                kind => kind(?PRIORITY),
                priority => #{urgency => 5},
                handler => fun(_Request, Call) ->
                    {ok, term_to_binary(trevrpc_test_priority:call_priority(Call))}
                end
            },
            ?STREAMS => #{
                kind => kind(?STREAMS),
                delivery => #{requests => droppable},
                handler => fun streams_sink/1
            },
            ?DATAGRAMS => #{
                kind => kind(?DATAGRAMS),
                delivery => #{responses => unreliable},
                handler => fun(_Request, Call) ->
                    _ = [ok = trevrpc_call:send(Call, <<N>>) || N <- lists:seq(1, 5)],
                    ok
                end
            }
        }
    }),
    {ok, Port} = trevrpc_server:port(Server),
    #{server => Server, port => Port}.

kind(?UNARY) -> unary;
kind(?BIDI) -> bidirectional_streaming;
kind(?SLOW) -> client_streaming;
kind(?STALL) -> client_streaming;
kind(?FAIL) -> bidirectional_streaming;
kind(?STUCK) -> client_streaming;
kind(?FLOOD) -> bidirectional_streaming;
kind(?DATAGRAMS) -> server_streaming;
kind(?STREAMS) -> client_streaming;
kind(?SLEEP) -> unary;
kind(?PEER) -> unary;
kind(?TRANSPORT) -> unary;
kind(?STATS) -> unary;
kind(?PRIORITY) -> unary.

%% Tells the test registered as ?HOOKS, if any, how each call ended.
interceptor(#{method := Method}) ->
    case whereis(?HOOKS) of
        undefined -> ok;
        Test -> {ok, fun(#{status := Status}) -> Test ! {finished, Method, Status} end}
    end.

cleanup(#{server := Server}) ->
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

%% Sends each request back as it reads it.
echo(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            echo(Call);
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.

%% Reads its first request and tells the test, which registered as
%% ?STALL_HOOK, then reads nothing until the test sends `release`; it then
%% answers with how many bytes it read, as `slow/1` does.
stall(Call) ->
    {ok, First} = trevrpc_call:recv(Call),
    ?STALL_HOOK ! {stalled, self()},
    receive
        release -> ok
    after 30000 -> exit(not_released)
    end,
    slow(Call, byte_size(First), 0).

%% Takes 20 ms over each request, then answers with how many bytes it read.
slow(Call) ->
    slow(Call, 0, 20).

slow(Call, Bytes, Delay) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            timer:sleep(Delay),
            slow(Call, Bytes + byte_size(Message), Delay);
        eof ->
            {ok, integer_to_binary(Bytes)};
        {error, Status} ->
            {error, Status}
    end.

%% Answers "<requests>:<on message streams>".
streams_sink(Call) ->
    streams_sink(Call, 0).

streams_sink(Call, Received) ->
    case trevrpc_call:recv(Call) of
        {ok, _} ->
            streams_sink(Call, Received + 1);
        eof ->
            Streams = trevrpc_call:message_streams_received(Call),
            {ok, iolist_to_binary(io_lib:format("~b:~b", [Received, Streams]))};
        {error, Status} ->
            {error, Status}
    end.

%% Fails at its first request.
fail(Call) ->
    {ok, _} = trevrpc_call:recv(Call),
    {error, trevrpc_status:new(aborted, <<"abort">>)}.

%% Writes until it cannot, and never reads.
flood(Call) ->
    case trevrpc_call:send(Call, binary:copy(<<0>>, 1024)) of
        ok ->
            timer:sleep(1),
            flood(Call);
        {error, Status} ->
            {error, Status}
    end.

%%% Tests

legacy_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    ?assertEqual({ok, [<<"hello">>]}, call(Session, ?UNARY, [<<"hello">>])),
    ?assertEqual({ok, [<<"a">>, <<"b">>]}, call(Session, ?BIDI, [<<"a">>, <<"b">>])),
    close(Session).

latest_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => latest}),
    ?assertEqual({ok, [<<"hello">>]}, call(Session, ?UNARY, [<<"hello">>])),
    close(Session).

protocol_test(#{port := Port}) ->
    Session = connect(Port, #{protocols => [<<"other">>, <<"trevrpc-1">>]}),
    ?assertEqual({ok, [<<"hello">>]}, call(Session, ?UNARY, [<<"hello">>])),
    close(Session).

other_protocol_test(#{port := Port}) ->
    ?assertMatch({error, _}, try_connect(Port, <<"/trevrpc">>, #{protocols => [<<"trevrpc-2">>]})).

not_found_test(#{port := Port}) ->
    ?assertMatch({error, _}, try_connect(Port, <<"/other">>, #{})),
    %% The query is not part of the path.
    {ok, Session} = try_connect(Port, <<"/trevrpc?x=1">>, #{}),
    close(Session).

admission_test(#{port := Port}) ->
    ?assertMatch(
        {error, _},
        try_connect(Port, <<"/trevrpc">>, #{
            headers => [{<<"origin">>, <<"https://evil.example">>}]
        })
    ),
    {ok, Session} = try_connect(Port, <<"/trevrpc">>, #{
        headers => [{<<"origin">>, <<"https://app.example">>}]
    }),
    close(Session).

concurrent_test(#{port := Port}) ->
    Session = connect(Port, #{}),
    Self = self(),
    Messages = [integer_to_binary(N) || N <- lists:seq(1, 20)],
    Pids = [
        spawn_link(fun() ->
            %% Each call runs in its own process, which gets its stream's
            %% events.
            put(router, Self),
            Self ! {self(), call(Session, ?BIDI, [M, M])}
        end)
     || M <- Messages
    ],
    %% The client's handler sends every event to the session's owner, this
    %% process, which hands each to the call of its stream.
    Results = route(Session, Pids, #{}),
    ?assertEqual([{ok, [M, M]} || M <- Messages], [maps:get(Pid, Results) || Pid <- Pids]),
    close(Session).

connection_metadata_test(#{port := Port}) ->
    Session = connect(Port, #{}),
    Call = fun(Set) ->
        call_frames(Session, #{method => ?UNARY, connection_metadata => Set}, [<<"a">>])
    end,
    Offered = Call(#{id => 1, metadata => #{<<"x">> => <<"y">>}}),
    ?assertMatch(
        [{ok, #{connection_metadata := 1}}],
        [trevrpc_wire:decode_answer(Answer) || {answer, Answer} <- Offered]
    ),
    ?assertMatch(#{code := ok}, status(Call(#{id => 1}))),
    ?assertMatch(
        #{code := invalid_argument, message := <<"unknown connection metadata set 2">>},
        status(Call(#{id => 2}))
    ),
    close(Session).

%% erlang-webtransport's advice of a handler that waits for its worker
%% deadlocks a call like this one: its call process writes while the
%% session would wait for it to read.
duplex_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    Messages = lists:duplicate(64, binary:copy(<<7>>, ?CHUNK)),
    ?assertEqual({ok, Messages}, call(Session, ?BIDI, Messages)),
    close(Session).

%% The session hands the credit of a stream's bytes to the client when its
%% call reads them, not when its handler returns.
manual_credit_test(#{port := Port}) ->
    #{session := Server} = session(Port),
    ?assertMatch({ok, #{flow_control := manual}}, webtransport:session_info(Server)).

%% A call that reads slowly holds back its own stream, not the session's
%% other calls: a short call finishes while the slow one is stuck after its
%% first request, with more than a window of the rest waiting.
slow_reader_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    Self = self(),
    Chunk = binary:copy(<<1>>, ?CHUNK),
    true = register(?STALL_HOOK, Self),
    try
        Slow = spawn_link(fun() ->
            put(router, Self),
            Self ! {self(), call(Session, ?STALL, lists:duplicate(8, Chunk))}
        end),
        %% The handler of the slow call read its first request and waits.
        Handler =
            receive
                {stalled, Pid} -> Pid
            after 10000 -> error(no_stall)
            end,
        Fast = spawn_link(fun() ->
            put(router, Self),
            Self ! {self(), call(Session, ?UNARY, [<<"hi">>])}
        end),
        Fast1 = route(Session, [Fast], #{}),
        ?assertEqual({ok, [<<"hi">>]}, maps:get(Fast, Fast1)),
        %% The slow call is still stuck.
        ?assert(is_process_alive(Handler)),
        receive
            {Slow, Early} -> error({slow_finished, Early})
        after 0 -> ok
        end,
        Handler ! release,
        Results = route(Session, [Slow], #{}),
        ?assertEqual({ok, [integer_to_binary(8 * ?CHUNK)]}, maps:get(Slow, Results))
    after
        unregister(?STALL_HOOK)
    end,
    close(Session).

%% erlang-webtransport returns a chunk's credit as the call reads it, so a
%% session holds about a window beyond what the call read, not the whole
%% upload of a client faster than its call.
bounded_test(#{port := Port}) ->
    #{client := Session, session := Server, conns := Conns} = session(Port),
    Self = self(),
    Count = 128,
    Caller = spawn_link(fun() ->
        put(router, Self),
        Self ! {self(), call(Session, ?SLOW, lists:duplicate(Count, binary:copy(<<1>>, ?CHUNK)))}
    end),
    Sampler = spawn_link(fun() -> sample(Server, Conns, 0) end),
    Results = route(Session, [Caller], #{}),
    ?assertEqual({ok, [integer_to_binary(Count * ?CHUNK)]}, maps:get(Caller, Results)),
    Sampler ! {stop, self()},
    Held =
        receive
            {held, Max} -> Max
        end,
    %% Well under the 2 MiB upload: what is in flight and a window, counted
    %% with the packet buffers its chunks keep alive.
    ?assertMatch(H when H < 1024 * 1024, Held),
    close(Session).

initial_call(Pid) ->
    case proc_lib:initial_call(Pid) of
        {Module, _, _} -> Module;
        false -> undefined
    end.

%% The most binary data the server's session, its connection processes and
%% their call processes ever held at once, sampled every 10 ms.
sample(Session, Conns, Max) ->
    receive
        {stop, Pid} -> Pid ! {held, Max}
    after 10 ->
        Linked = [
            Pid
         || Conn <- Conns,
            {links, Links} <- [process_info(Conn, links)],
            Pid <- Links,
            is_pid(Pid)
        ],
        Held = lists:sum([held(Pid) || Pid <- lists:usort([Session | Conns ++ Linked])]),
        sample(Session, Conns, max(Max, Held))
    end.

held(Pid) ->
    case process_info(Pid, binary) of
        {binary, Binaries} -> lists:sum([Size || {_, Size, _} <- Binaries]);
        undefined -> 0
    end.

%% A call whose handler reads nothing ends at its deadline, and the session's
%% other calls do not wait for it.
deadline_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    {ok, Stream} = webtransport:open_stream(Session, bidi),
    Request = trevrpc_frame:encode(
        request,
        trevrpc_wire:encode_request(#{
            method => ?STUCK, kind => kind(?STUCK), timeout_nanos => 500000000
        })
    ),
    Chunk = trevrpc_frame:encode(message, binary:copy(<<1>>, ?CHUNK)),
    ok = send(Session, Stream, [Request | lists:duplicate(16, Chunk)], nofin),
    Self = self(),
    Unary = spawn_link(fun() ->
        put(router, Self),
        Self ! {self(), call(Session, ?UNARY, [<<"hi">>])}
    end),
    Stuck = spawn_link(fun() ->
        put(router, Self),
        Self !
            {
                self(),
                {status, status(response(Session, Stream, trevrpc_frame:reader(?MAX_FRAME), []))}
            }
    end),
    Self ! {stream, Stuck, Session, Stream},
    Results = route(Session, [Unary, Stuck], #{}),
    ?assertEqual({ok, [<<"hi">>]}, maps:get(Unary, Results)),
    ?assertMatch({status, #{code := deadline_exceeded}}, maps:get(Stuck, Results)),
    close(Session).

%% A call that writes without reading keeps its client held at its window,
%% as over native QUIC, and does not fail. The client queues a mebibyte and
%% the server's call reads none of it: its session takes a stream window and
%% no more, and the call writes 300 responses meanwhile: a session that let
%% the stream run ahead of its call ended it with `resource_exhausted` after
%% a few. Then a call on another stream of the session, the barrier, shows
%% that what the session holds did not grow.
flood_test(#{port := Port}) ->
    #{client := Session, session := Server} = session(Port),
    {ok, Stream} = webtransport:open_stream(Session, bidi),
    Request = trevrpc_frame:encode(
        request, trevrpc_wire:encode_request(#{method => ?FLOOD, kind => kind(?FLOOD)})
    ),
    Chunk = trevrpc_frame:encode(message, binary:copy(<<1>>, ?CHUNK)),
    Window = trevrpc_quic:stream_window(?MAX_FRAME),
    Queued = 64 * (?CHUNK + 5),
    true = register(?HOOKS, self()),
    try
        ok = send(Session, Stream, [Request | lists:duplicate(64, Chunk)], nofin),
        %% The server's session has the whole window, less the few bytes
        %% that its stream's header takes, with more to come.
        ok = wait_until(fun() ->
            {ok, #{bytes_received := Received}} = webtransport:session_info(Server),
            Received > Window - 1024
        end),
        %% The call goes on writing, and has not ended: no status, no stop.
        Frames = read_messages(Session, Stream, trevrpc_frame:reader(?MAX_FRAME), [], 300),
        ?assertEqual([], [Status || {status, Status} <- Frames]),
        ?assertEqual({ok, [<<"hi">>]}, call(Session, ?UNARY, [<<"hi">>])),
        {ok, #{bytes_received := Received, bytes_consumed := Consumed}} =
            webtransport:session_info(Server),
        ?assert(Received < Queued),
        %% What the flood call left unread is the window, and the unary
        %% call's request, whose credit may still be on its way.
        ?assert(Received - Consumed =< Window + 1024),
        %% No end for its interceptor either.
        receive
            {finished, ?FLOOD, Status} -> error({call_ended, Status})
        after 0 -> ok
        end
    after
        unregister(?HOOKS)
    end,
    close(Session).

%% Reads the response stream's frames until `Count` of them are messages.
read_messages(Session, Stream, Reader, Acc, Count) ->
    case length([M || {message, M} <- Acc]) >= Count of
        true ->
            Acc;
        false ->
            receive
                {webtransport, Session, {stream, Stream, bidi, Data}} ->
                    {ok, Frames, Next} = trevrpc_frame:feed(Data, Reader),
                    read_messages(Session, Stream, Next, Acc ++ Frames, Count);
                {webtransport, Session, {stream_closed, Stream, Reason}} ->
                    error({stream_closed, Reason})
            after 30000 -> error(no_messages)
            end
    end.

%% erlang-webtransport keeps a stream until its bytes are all consumed, so
%% the requests no call read are consumed when the call is gone: one that
%% ended at its deadline, its process killed with requests waiting for it,
%% and one that failed at its first request, leave no stream in the session.
unread_streams_test(#{port := Port}) ->
    #{client := Session, session := Server} = session(Port),
    Chunk = trevrpc_frame:encode(message, binary:copy(<<1>>, ?CHUNK)),
    Run = fun(Method, Fields) ->
        {ok, Stream} = webtransport:open_stream(Session, bidi),
        Request = trevrpc_frame:encode(
            request, trevrpc_wire:encode_request(Fields#{method => Method, kind => kind(Method)})
        ),
        ok = send(Session, Stream, [Request | lists:duplicate(3, Chunk)], fin),
        status(response(Session, Stream, trevrpc_frame:reader(?MAX_FRAME), []))
    end,
    ?assertMatch(#{code := deadline_exceeded}, Run(?STUCK, #{timeout_nanos => 200000000})),
    ?assertMatch(#{code := aborted}, Run(?FAIL, #{})),
    ok = wait_until(fun() ->
        {ok, #{stream_count := Count}} = webtransport:session_info(Server),
        Count =:= 0
    end),
    %% Asking for the credit of a stream the session no longer has, and for
    %% more than it ever held, changes nothing.
    ok = trevrpc_webtransport:consume(Server, 0, 1 bsl 62),
    ?assertEqual({ok, [<<"hi">>]}, call(Session, ?UNARY, [<<"hi">>])),
    close(Session).

%% A call can read after its session is gone: consuming is a cast, which
%% neither waits for the session nor fails.
consume_after_session_test() ->
    {Dead, Monitor} = spawn_monitor(fun() -> ok end),
    receive
        {'DOWN', Monitor, process, Dead, _} -> ok
    end,
    ?assertEqual(ok, trevrpc_webtransport:consume(Dead, 4, 100)),
    ?assertEqual(ok, trevrpc_webtransport:consume(Dead, 4, 1 bsl 62)).

peer_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    {ok, [Peer]} = call(Session, ?PEER, [<<>>]),
    ?assertMatch({{127, 0, 0, 1}, _}, binary_to_term(Peer)),
    close(Session).

stats_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    {ok, [Response]} = call(Session, ?STATS, [<<>>]),
    trevrpc_test_stats:check(trevrpc_test_stats:decode(Response), webtransport),
    close(Session).

transport_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    ?assertEqual({ok, [<<"webtransport">>]}, call(Session, ?TRANSPORT, [<<>>])),
    close(Session).

%% The response stream, a stream of the session's QUIC connection, takes the
%% request's priority, or else the route's.
priority_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    Call = fun(Fields) ->
        Frames = call_frames(Session, Fields#{method => ?PRIORITY}, [<<>>]),
        [Priority] = [binary_to_term(M) || {message, M} <- Frames],
        Priority
    end,
    ?assertEqual({1, true}, Call(#{priority => #{urgency => 1, incremental => true}})),
    ?assertEqual({5, false}, Call(#{})),
    close(Session).

%% Firefox tears down a stream it gets STOP_SENDING on, with the status it
%% has not read: a call that ends before the client finished its requests
%% stops them only after a while.
stop_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    {ok, Stream} = webtransport:open_stream(Session, bidi),
    Request = trevrpc_frame:encode(
        request, trevrpc_wire:encode_request(#{method => ?FAIL, kind => kind(?FAIL)})
    ),
    ok = send(Session, Stream, [Request, trevrpc_frame:encode(message, <<"x">>)], nofin),
    Sent = erlang:monotonic_time(millisecond),
    Frames = response(Session, Stream, trevrpc_frame:reader(?MAX_FRAME), []),
    [Status] = [Payload || {status, Payload} <- Frames],
    ?assertMatch({ok, #{code := aborted}}, trevrpc_wire:decode_status(Status)),
    receive
        {webtransport, Session, {stream_closed, Stream, {stop_sending, _}}} ->
            ?assert(erlang:monotonic_time(millisecond) - Sent >= 900)
    after 5000 -> error(no_stop_sending)
    end,
    close(Session).

%% Past a mebibyte of requests after the status, the client is stopped at
%% once: with the second the stop otherwise waits made a minute, any stop
%% the test sees is the mebibyte's.
stop_limit_test(#{port := Port}) ->
    ok = application:set_env(trevrpc, webtransport_stop_timeout, 60000),
    Session =
        try
            connect(Port, #{compat_mode => legacy_browser_compat})
        after
            application:unset_env(trevrpc, webtransport_stop_timeout)
        end,
    {ok, Stream} = webtransport:open_stream(Session, bidi),
    Request = trevrpc_frame:encode(
        request, trevrpc_wire:encode_request(#{method => ?FAIL, kind => kind(?FAIL)})
    ),
    ok = send(Session, Stream, [Request, trevrpc_frame:encode(message, <<"x">>)], nofin),
    Frames = response(Session, Stream, trevrpc_frame:reader(?MAX_FRAME), []),
    ?assertMatch(#{code := aborted}, status(Frames)),
    ok = send(Session, Stream, binary:copy(<<0>>, 2 * 1048576), nofin),
    receive
        {webtransport, Session, {stream_closed, Stream, {stop_sending, _}}} -> ok
    after 30000 -> error(no_stop_sending)
    end,
    close(Session).

datagrams_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    {ok, Stream} = webtransport:open_stream(Session, bidi),
    Request = trevrpc_frame:encode(
        request,
        trevrpc_wire:encode_request(#{
            method => ?DATAGRAMS, kind => kind(?DATAGRAMS), datagram_flow => 1
        })
    ),
    ok = send(Session, Stream, [Request, trevrpc_frame:encode(message, <<>>)], fin),
    Frames = response(Session, Stream, trevrpc_frame:reader(?MAX_FRAME), []),
    ?assertMatch(#{code := ok}, status(Frames)),
    %% Each datagram starts with the call's flow.
    Datagrams = datagrams(Session, []),
    ?assertNotEqual([], Datagrams),
    ?assert(
        lists:all(
            fun
                (<<1, _/binary>>) -> true;
                (_) -> false
            end,
            Datagrams
        )
    ),
    close(Session).

datagrams(Session, Acc) ->
    receive
        {webtransport, Session, {datagram, Payload}} -> datagrams(Session, [Payload | Acc])
    after 500 -> lists:reverse(Acc)
    end.

%% The client's message streams: unidirectional streams of the session, read
%% by the call of their flow once the server's ANSWER accepted them.
message_streams_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => latest}),
    {ok, Stream} = webtransport:open_stream(Session, bidi),
    Request = trevrpc_frame:encode(
        request,
        trevrpc_wire:encode_request(#{
            method => ?STREAMS, kind => kind(?STREAMS), datagram_flow => 1, message_streams => true
        })
    ),
    ok = send(Session, Stream, Request, nofin),
    {answer, Answer} = first_frame(Session, Stream),
    ?assertMatch({ok, #{message_streams := true}}, trevrpc_wire:decode_answer(Answer)),
    Uni = open_uni(Session),
    Whole = trevrpc_message_stream:encode(1, trevrpc_frame:encode(message, <<"streamed">>)),
    ok = send(Session, Uni, Whole, fin),
    ok = send(Session, Stream, trevrpc_frame:encode_stream_count(1), fin),
    Frames = response(Session, Stream, trevrpc_frame:reader(?MAX_FRAME), []),
    ?assertEqual([<<"1:1">>], [M || {message, M} <- Frames]),
    ?assertMatch(#{code := ok}, status(Frames)),
    close(Session).

%% A stream of an unknown type, or of a flow no call has, is stopped with
%% code 1, at once.
stopped_streams_test(#{port := Port}) ->
    Session = connect(Port, #{compat_mode => latest}),
    Header = fun(Type, Flow) -> [qmux_varint:encode(Type), qmux_varint:encode(Flow)] end,
    Unknown = open_uni(Session),
    ok = send(Session, Unknown, [Header(trevrpc_frame:grease_type(0), 1), <<"x">>], nofin),
    NoCall = open_uni(Session),
    ok = send(Session, NoCall, [Header(0, 99), <<"x">>], nofin),
    ?assertEqual([1, 1], lists:sort([stopped(Session, Unknown), stopped(Session, NoCall)])),
    close(Session).

open_uni(Session) ->
    {ok, Stream} = webtransport:open_stream(Session, uni),
    Stream.

%% The code the server stopped our stream `Stream` with.
stopped(Session, Stream) ->
    receive
        {webtransport, Session, {stream_closed, Stream, {stop_sending, Code}}} -> Code
    after 10000 -> error({not_stopped, Stream})
    end.

%% The first frame the server wrote on `Stream`.
first_frame(Session, Stream) ->
    receive
        {webtransport, Session, {stream, Stream, bidi, Data}} ->
            {ok, [Frame | _], _} = trevrpc_frame:feed(Data, trevrpc_frame:reader(?MAX_FRAME)),
            Frame
    after 10000 -> error(no_frame)
    end.

%% erlang-webtransport's client opens one session per connection, so the
%% CONNECTs are sent by hand.
second_session_test(#{port := Port}) ->
    {ok, H3} = quic_h3:connect("127.0.0.1", Port, #{
        settings => wt_h3:client_settings(legacy_browser_compat, #{}),
        sync => true,
        verify => verify_none,
        quic_opts => #{max_datagram_frame_size => 65535, reset_stream_at => true},
        h3_datagram_enabled => true,
        stream_reset_final_size => true
    }),
    Authority = iolist_to_binary(io_lib:format("127.0.0.1:~b", [Port])),
    Connect = fun() ->
        {ok, Id} = wt_h3:request_session(H3, Authority, <<"/trevrpc">>, [], legacy_browser_compat),
        receive
            {quic_h3, H3, {response, Id, Status, _Headers}} -> Status
        after 5000 -> error(no_response)
        end
    end,
    ?assertEqual(200, Connect()),
    ?assertEqual(503, Connect()),
    quic_h3:close(H3).

conn_exit_test(#{port := Port}) ->
    #{client := Session, conn := Conn} = session(Port),
    exit(Conn, kill),
    receive
        {webtransport, Session, closed} -> ok
    after 5000 -> error(not_closed)
    end.

%% A server shutting down cuts a session's calls off, as on every transport
%% (their handlers get the grace period only if they trap exits), and
%% closes the session.
shutdown_test(_Env) ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:credentials(),
    Self = self(),
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        cert => Cert,
        key => Key,
        tcp => false,
        webtransport => true,
        webtransport_admission => fun(_) -> true end,
        graceful_shutdown_timeout => 5000,
        routes => #{
            ?SLEEP => #{
                kind => unary,
                handler => fun(_Request, _Call) ->
                    Self ! started,
                    timer:sleep(infinity)
                end
            }
        }
    }),
    {ok, Port} = trevrpc_server:port(Server),
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    {ok, Stream} = webtransport:open_stream(Session, bidi),
    Request = [
        trevrpc_frame:encode(
            request, trevrpc_wire:encode_request(#{method => ?SLEEP, kind => kind(?SLEEP)})
        ),
        trevrpc_frame:encode(message, <<"bye">>)
    ],
    ok = send(Session, Stream, Request, fin),
    receive
        started -> ok
    after 5000 -> error(not_started)
    end,
    Stopper = spawn_link(fun() -> Self ! {stopped, trevrpc_server:stop(Server)} end),
    %% Whatever of the call arrives before the session closes has no status.
    Events = until_closed(Session, []),
    ?assertEqual([], [Event || {stream_fin, _, _, _} = Event <- Events]),
    receive
        {stopped, Result} -> ?assertEqual(ok, Result)
    after 10000 -> error({not_stopped, Stopper})
    end.

until_closed(Session, Acc) ->
    receive
        {webtransport, Session, closed} -> lists:reverse(Acc);
        {webtransport, Session, Event} -> until_closed(Session, [Event | Acc])
    after 10000 -> error({not_closed, Acc})
    end.

%%% Server processes

%% A new session, and the server's processes for it: the session, the
%% HTTP/3 connection's and the session's connection processes (`conns`),
%% and the latter (`conn`).
session(Port) ->
    Before = processes(),
    Session = connect(Port, #{compat_mode => legacy_browser_compat}),
    Find = fun() ->
        New = processes() -- Before,
        Servers = [P || P <- New, P =/= Session, initial_call(P) =:= webtransport_session],
        Conns = [P || P <- New, initial_call(P) =:= trevrpc_server_conn],
        case {Servers, Conns} of
            {[Server], [_, _]} -> {ok, Server, Conns};
            _ -> false
        end
    end,
    ok = wait_until(fun() -> Find() =/= false end),
    {ok, Server, Conns} = Find(),
    [Conn] = [C || C <- Conns, element(1, element(2, sys:get_state(C))) =:= wt],
    #{client => Session, session => Server, conns => Conns, conn => Conn}.

wait_until(Condition) ->
    wait_until(Condition, 1000).

wait_until(_Condition, 0) ->
    timeout;
wait_until(Condition, Tries) ->
    case Condition() of
        true ->
            ok;
        false ->
            timer:sleep(5),
            wait_until(Condition, Tries - 1)
    end.

%%% Client

connect(Port, Opts) ->
    {ok, Session} = try_connect(Port, <<"/trevrpc">>, Opts),
    Session.

try_connect(Port, Path, Opts) ->
    webtransport:connect(
        "127.0.0.1",
        Port,
        Path,
        maps:merge(
            #{transport => h3, verify => verify_none, timeout => 5000}, Opts
        )
    ).

close(Session) ->
    _ = webtransport:close_session(Session),
    ok.

%% Calls `Method` with `Messages` on a stream of its own, and returns the
%% messages of the response, or the status it ended with. The stream's
%% events come to the calling process: the session's owner, or the process
%% `route/3` hands them to.
call(Session, Method, Messages) ->
    Frames = call_frames(Session, #{method => Method}, Messages),
    case status(Frames) of
        #{code := ok} -> {ok, [M || {message, M} <- Frames]};
        Status -> {error, Status}
    end.

%% The frames of the response to a call whose REQUEST has `Fields`.
call_frames(Session, #{method := Method} = Fields, Messages) ->
    {ok, Stream} = webtransport:open_stream(Session, bidi),
    register_stream(Session, Stream),
    Request = [
        trevrpc_frame:encode(request, trevrpc_wire:encode_request(Fields#{kind => kind(Method)}))
        | [trevrpc_frame:encode(message, M) || M <- Messages]
    ],
    ok = send(Session, Stream, Request, fin),
    response(Session, Stream, trevrpc_frame:reader(?MAX_FRAME), []).

%% The status a response ended with.
status(Frames) ->
    [Payload] = [Payload || {status, Payload} <- Frames],
    {ok, Status} = trevrpc_wire:decode_status(Payload),
    Status.

%% Sends what the session's send buffer takes, waiting for it to drain.
send(Session, Stream, Data, Fin) ->
    send(Session, Stream, iolist_to_binary(Data), Fin, 1000).

send(_Session, _Stream, _Data, _Fin, 0) ->
    {error, send_buffer_full};
send(Session, Stream, Data, Fin, Tries) ->
    case webtransport:send(Session, Stream, Data, Fin) of
        {error, send_buffer_full} ->
            timer:sleep(10),
            send(Session, Stream, Data, Fin, Tries - 1);
        Result ->
            Result
    end.

response(Session, Stream, Reader, Acc) ->
    receive
        {webtransport, Session, {stream, Stream, bidi, Data}} ->
            {ok, Frames, Next} = trevrpc_frame:feed(Data, Reader),
            response(Session, Stream, Next, Acc ++ Frames);
        {webtransport, Session, {stream_fin, Stream, bidi, Data}} ->
            {ok, Frames, _} = trevrpc_frame:feed(Data, Reader),
            Acc ++ Frames;
        {webtransport, Session, {stream_closed, Stream, Reason}} ->
            error({stream_closed, Reason})
    after 30000 -> error(no_response)
    end.

%% Calls from processes other than the session's owner tell it which
%% stream is theirs.
register_stream(Session, Stream) ->
    case get(router) of
        undefined -> ok;
        Router -> Router ! {stream, self(), Session, Stream}
    end.

%% Hands the stream events this process gets to the calls of `Pids`, until
%% each returned.
route(_Session, Pids, Results) when map_size(Results) =:= length(Pids) ->
    Results;
route(Session, Pids, Results) ->
    receive
        {Pid, Result} when is_pid(Pid) ->
            route(Session, Pids, Results#{Pid => Result});
        {webtransport, Session, {_, Stream, _, _}} = Event ->
            case get({stream, Stream}) of
                undefined -> self() ! Event;
                Pid -> Pid ! Event
            end,
            route(Session, Pids, Results);
        {webtransport, Session, {stream_closed, Stream, _}} = Event ->
            case get({stream, Stream}) of
                undefined -> self() ! Event;
                Pid -> Pid ! Event
            end,
            route(Session, Pids, Results);
        {stream, Pid, Session, Stream} ->
            put({stream, Stream}, Pid),
            route(Session, Pids, Results)
    after 30000 -> error({timeout, Results})
    end.

%%% The session's handler, called as erlang-webtransport would

%% A handler whose connection process is this one.
handler() ->
    {ok, State} = trevrpc_webtransport:init(self(), #{}, #{
        conn => self(),
        quic => self(),
        session_id => 0
    }),
    _ = mailbox(),
    State.

%% The messages waiting here, without the handler's own.
mailbox() ->
    receive
        {trevrpc_wt, flush} -> mailbox();
        {trevrpc_wt, {settle, _}} -> mailbox();
        Message -> [Message | mailbox()]
    after 0 -> []
    end.

%% The handler returns at once, however much a stream's calls left unread:
%% the session's other streams would wait behind it.
handle_stream_returns_test_() ->
    {timeout, 5, fun() ->
        Data = binary:copy(<<0>>, 1048576),
        {ok, State} = trevrpc_webtransport:handle_stream(0, bidi, Data, handler()),
        ?assertMatch({ok, _}, trevrpc_webtransport:handle_stream(0, bidi, Data, State)),
        ?assertMatch(
            [{trevrpc_wt, _, {stream_opened, 0}}, {trevrpc_wt, _, {stream_data, 0, _, false}} | _],
            mailbox()
        )
    end}.

%% A stream no call reads any more has the session consume what is left of
%% it, whatever that is.
forget_consumes_test() ->
    {ok, State} = trevrpc_webtransport:handle_stream(0, bidi, <<"x">>, handler()),
    ?assertMatch(
        {ok, _, [{consume, 0, All}]} when All > 1 bsl 40,
        trevrpc_webtransport:handle_info({trevrpc_wt, {forget, 0}}, State)
    ).

%% A write whose writer gave up waiting is dropped while it is queued.
cancel_test() ->
    {ok, State} = trevrpc_webtransport:handle_stream(0, bidi, <<"x">>, handler()),
    _ = mailbox(),
    {ok, Refused} = trevrpc_webtransport:handle_action_failed(
        {send, 0, <<"first">>}, send_queue_full, State
    ),
    Alias = alias(),
    {ok, Queued, []} = trevrpc_webtransport:handle_info(
        {trevrpc_wt, {send, Alias, 0, <<"later">>, false}}, Refused
    ),
    {ok, Cancelled, []} = trevrpc_webtransport:handle_info({trevrpc_wt, {cancel, Alias}}, Queued),
    Retry =
        receive
            {timeout, _, retry} = Timeout -> Timeout
        after 1000 -> error(no_retry)
        end,
    {ok, Retried, Writes} = trevrpc_webtransport:handle_info(Retry, Cancelled),
    ?assertEqual([{send, 0, <<"first">>}], Writes),
    receive
        {trevrpc_wt, flush} -> ok
    after 0 -> error(no_flush)
    end,
    ?assertMatch({ok, _, []}, trevrpc_webtransport:handle_info({trevrpc_wt, flush}, Retried)),
    receive
        {trevrpc_wt_sent, Alias, _} -> error(answered)
    after 0 -> ok
    end,
    unalias(Alias).
