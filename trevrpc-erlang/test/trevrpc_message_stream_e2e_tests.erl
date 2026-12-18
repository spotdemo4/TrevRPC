%% Message streams between an Erlang client and server on loopback: over
%% native QUIC, where the messages of droppable directions travel on
%% unidirectional streams of their own, and over QMux on TLS, where they stay
%% on the call's stream. A raw QUIC connection plays the peer that sends what
%% the client never does, and erlang-webtransport's client stands in for a
%% browser to read the server's message streams over WebTransport.
-module(trevrpc_message_stream_e2e_tests).

-include_lib("eunit/include/eunit.hrl").

-define(BIDI, <<"/test.MessageStreams/Bidi">>).
-define(GATED, <<"/test.MessageStreams/Gated">>).
-define(SINK, <<"/test.MessageStreams/Sink">>).
-define(FLOOD, <<"/test.MessageStreams/Flood">>).
-define(UNRELIABLE_FLOOD, <<"/test.MessageStreams/UnreliableFlood">>).
-define(URGENCIES, <<"/test.MessageStreams/Urgencies">>).
-define(MIXED, <<"/test.MessageStreams/Mixed">>).
-define(UNARY, <<"/test.MessageStreams/Unary">>).
-define(GATE, trevrpc_message_stream_gate).
-define(DROPPABLE, #{requests => droppable, responses => droppable}).
-define(UNRELIABLE, #{requests => unreliable, responses => droppable}).

%%% Fixture

routes() ->
    #{
        %% Echoes each request, and ends with how many arrived, and how many
        %% of them on message streams, in its trailers.
        ?BIDI => #{
            kind => bidirectional_streaming, handler => fun bidi/1, delivery => ?DROPPABLE
        },
        %% The same, once the test lets the call through its interceptor
        %% (see start_server/2), which runs before the call's ANSWER.
        ?GATED => #{
            kind => bidirectional_streaming, handler => fun bidi/1, delivery => ?DROPPABLE
        },
        %% Answers "<requests>:<on message streams>".
        ?SINK => #{
            kind => client_streaming,
            handler => fun(Call) -> sink(Call, 0) end,
            delivery => #{requests => droppable}
        },
        %% "<count>:<size>": sends `count` responses of `size` bytes.
        ?FLOOD => #{
            kind => server_streaming, handler => fun flood/2, delivery => #{responses => droppable}
        },
        %% Three responses: one that takes the call's priority, and two that
        %% have an urgency of their own.
        ?URGENCIES => #{
            kind => server_streaming,
            handler => fun urgencies/2,
            delivery => #{responses => droppable}
        },
        %% The same, with unreliable responses: those that do not fit a
        %% datagram go on message streams.
        ?UNRELIABLE_FLOOD => #{
            kind => server_streaming,
            handler => fun flood/2,
            delivery => #{responses => unreliable}
        },
        %% Echoes as ?BIDI does, with unreliable requests.
        ?MIXED => #{
            kind => bidirectional_streaming,
            handler => fun bidi/1,
            delivery => #{requests => unreliable, responses => droppable}
        },
        ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
    }.

bidi(Call) ->
    bidi(Call, 0).

bidi(Call, Received) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            bidi(Call, Received + 1);
        eof ->
            trevrpc_call:set_trailers(Call, #{
                <<"x-received">> => integer_to_binary(Received),
                <<"x-message-streams">> =>
                    integer_to_binary(trevrpc_call:message_streams_received(Call))
            }),
            ok;
        {error, Status} ->
            {error, Status}
    end.

sink(Call, Received) ->
    case trevrpc_call:recv(Call) of
        {ok, _} ->
            sink(Call, Received + 1);
        eof ->
            Streams = trevrpc_call:message_streams_received(Call),
            {ok, iolist_to_binary(io_lib:format("~b:~b", [Received, Streams]))};
        {error, Status} ->
            {error, Status}
    end.

flood(Request, Call) ->
    [Count, Size] = [binary_to_integer(Part) || Part <- binary:split(Request, <<":">>)],
    lists:foreach(
        fun(N) ->
            Message = <<N:32, (binary:copy(<<"f">>, Size))/binary>>,
            ok = trevrpc_call:send(Call, Message)
        end,
        lists:seq(1, Count)
    ).

urgencies(_Request, Call) ->
    ok = trevrpc_call:send(Call, <<1:32>>),
    ok = trevrpc_call:send(Call, <<2:32>>, #{urgency => 0}),
    ok = trevrpc_call:send(Call, <<3:32>>, #{urgency => 6}).

start_server(Credentials, Opts) ->
    %% The gated method waits for the test before its call goes on, which
    %% registers to hear of it.
    Gate = fun
        (#{method := ?GATED}) ->
            ?GATE ! {gated, self()},
            receive
                go -> ok
            after 10000 ->
                {error, trevrpc_status:new(aborted, <<"the test never opened the gate">>)}
            end;
        (_Info) ->
            ok
    end,
    trevrpc_test_support:start_server(
        Credentials, #{routes => routes(), interceptors => [Gate]}, Opts
    ).

connect(Credentials, Server) ->
    trevrpc_test_support:connect(Credentials, Server).

setup(Transport) ->
    {ok, _} = application:ensure_all_started(quic),
    logger:set_primary_config(level, none),
    Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
    Server = start_server(Credentials, #{}),
    #{
        transport => Transport,
        credentials => Credentials,
        server => Server,
        channel => connect(Credentials, Server)
    }.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

message_stream_test_() ->
    [{atom_to_list(Transport), tests(Transport)} || Transport <- [quic, tcp]].

tests(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 60, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"droppable responses on message streams", fun server_droppable_test/1},
                {"droppable requests, after the ANSWER", fun client_droppable_test/1},
                {"large responses wait for the peer's acknowledgements",
                    fun large_responses_test/1},
                {"a supersede drops what waits for acknowledgements", fun client_supersede_test/1},
                {"an acknowledged stream lets the client's next message go",
                    fun client_acked_test/1},
                {"a stream the server stopped lets the client's next message go",
                    fun client_stopped_test/1},
                {"the server's connection process hears of acknowledged and stopped streams",
                    fun server_events_test/1},
                {"messages with an urgency of their own", fun urgency_test/1},
                {"requests before the ANSWER stay on the stream", fun before_answer_test/1},
                {"large unreliable messages on message streams", fun unreliable_large_test/1}
            ]
        ]
    end}.

%%% Tests

%% The responses of a droppable direction each go on a message stream, and
%% every one of them arrives.
server_droppable_test(#{transport := Transport} = Env) ->
    Counting = count_sends(),
    try
        {ok, Call} = trevrpc_client:server_stream(
            env_channel(Env), ?FLOOD, <<"20:100">>, #{delivery => ?DROPPABLE}
        ),
        {Responses, _Trailers} = drain(Call, []),
        ?assertEqual(20, length(lists:usort(Responses))),
        ?assertEqual(
            [N || N <- lists:seq(1, 20)], lists:sort([N || <<N:32, _/binary>> <- Responses])
        ),
        ?assertEqual(
            case Transport of
                quic -> 20;
                tcp -> 0
            end,
            sends(Counting)
        )
    after
        stop_counting(Counting)
    end.

%% A sender writes the next message once the peer acknowledged enough of the
%% streams before it, which the connection tells the router of: 30 responses
%% of 40,000 bytes are more than the congestion window of a new connection
%% takes, so most wait for an acknowledgement, and every one arrives.
large_responses_test(Env) ->
    {ok, Call} = trevrpc_client:server_stream(
        env_channel(Env), ?FLOOD, <<"30:40000">>, #{delivery => ?DROPPABLE}
    ),
    {Responses, _Trailers} = drain(Call, []),
    ?assertEqual(
        lists:seq(1, 30), lists:sort([N || <<N:32, _/binary>> <- Responses])
    ).

%% While the server's connection is stopped, the peer acknowledges nothing, so
%% the client's messages after the first wait for the budget, with no stream,
%% and a supersede drops them. Without the budget erlang_quic would have taken
%% them all, with their FINs, and they would all arrive. The call has a
%% connection of its own, whose congestion window is its first, which the
%% 400,000-byte messages exceed whatever it grows to meanwhile. The message sent
%% after the supersede goes once the connection runs, and acknowledges it.
client_supersede_test(#{transport := tcp}) ->
    %% The messages stay on the call's stream.
    ok;
client_supersede_test(#{credentials := Credentials, server := Server}) ->
    Before = server_connections(),
    Channel = connect(Credentials, Server),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{delivery => ?DROPPABLE}),
        %% The first response is behind the ANSWER, which the call took by then.
        ok = trevrpc_client:send(Call, <<"first">>),
        ?assertEqual({ok, <<"first">>}, trevrpc_client:recv(Call)),
        [Conn] = server_connections() -- Before,
        true = erlang:suspend_process(Conn),
        try
            Stale = binary:copy(<<"s">>, 400000),
            _ = [ok = trevrpc_client:send(Call, Stale) || _ <- lists:seq(1, 10)],
            ok = trevrpc_client:supersede(Call)
        after
            true = erlang:resume_process(Conn)
        end,
        ok = trevrpc_client:send(Call, <<"last">>),
        ok = trevrpc_client:close_send(Call),
        {Responses, Trailers} = drain(Call, []),
        ?assert(lists:member(<<"last">>, Responses)),
        %% "first" and "last", and the one stale message that went at once.
        Received = binary_to_integer(maps:get(<<"x-received">>, Trailers)),
        ?assert(Received =< 3)
    after
        trevrpc_channel:close(Channel)
    end.

%% The events of erlang_quic about a message stream of the client's call, which
%% the channel gets, release the stream's share of the budget: the next message
%% goes. The server's connection is stopped, so that nothing is acknowledged for
%% real and the second 400,000-byte message waits for the first, and the test
%% gives the channel the event as erlang_quic sends it, for the stream the
%% sender opened, which the calls the sender makes to erlang_quic show.
client_acked_test(Env) ->
    client_released(Env, fun(Id) -> {stream_acked, Id} end).

%% The server stops the stream (STOP_SENDING), which erlang_quic then resets
%% and never reports as acknowledged.
client_stopped_test(Env) ->
    client_released(Env, fun(Id) -> {stop_sending, Id, 1} end).

client_released(#{transport := tcp}, _Event) ->
    %% The messages stay on the call's stream.
    ok;
client_released(#{credentials := Credentials, server := Server}, Event) ->
    Before = server_connections(),
    Channel = connect(Credentials, Server),
    ok = trace_notifications(),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{delivery => ?DROPPABLE}),
        %% Echoes are behind the ANSWER, which the call took by then, and the
        %% server acknowledged what went before them.
        [
            begin
                ok = trevrpc_client:send(Call, Message),
                ?assertEqual({ok, Message}, trevrpc_client:recv(Call))
            end
         || Message <- [<<"first">>, <<"second">>]
        ],
        ok = flush_notifications(),
        [Conn] = server_connections() -- Before,
        true = erlang:suspend_process(Conn),
        try
            Stale = binary:copy(<<"s">>, 400000),
            ok = trevrpc_client:send(Call, Stale),
            ok = trevrpc_client:send(Call, Stale),
            {Sender, ClientConn, First} = next_notification(),
            ok = sync_sender(Sender),
            %% The second waits for the first, which nothing acknowledged.
            ?assertEqual(none, next_notification(0)),
            Channel ! {quic, ClientConn, Event(First)},
            {Sender, ClientConn, Second} = next_notification(),
            ?assertNotEqual(First, Second)
        after
            true = erlang:resume_process(Conn)
        end,
        ok = trevrpc_client:supersede(Call),
        ok = trevrpc_client:close_send(Call),
        {_Responses, _Trailers} = drain(Call, [])
    after
        ok = stop_tracing_notifications(),
        trevrpc_channel:close(Channel)
    end.

%% The connection's process on the server, which routes the server's senders'
%% events, hears the same events about the streams the server sent: a writer
%% that registered a stream is told it no longer counts when the stream was
%% acknowledged, or the client stopped it. A real sender shows the process,
%% from the registration it sends, and the connection erlang_quic names in its
%% events; the writer here is the test, with a stream of its own.
server_events_test(#{transport := tcp}) ->
    ok;
server_events_test(Env) ->
    ok = trace_notifications(),
    {Router, ServerConn} =
        try
            {ok, Call} = trevrpc_client:server_stream(
                env_channel(Env), ?FLOOD, <<"1:100">>, #{delivery => ?DROPPABLE}
            ),
            {_, _} = drain(Call, []),
            registration()
        after
            ok = stop_tracing_notifications()
        end,
    Ref = make_ref(),
    %% Server streams are 3, 7, 11, and so on.
    Id = 400003,
    lists:foreach(
        fun(Event) ->
            Router ! {trevrpc_await_acked, self(), Ref, Id},
            Router ! {quic, ServerConn, Event},
            receive
                {trevrpc_stream, Ref, {released, Id}} -> ok
            after 5000 -> erlang:error({not_released, Event})
            end
        end,
        [{stream_acked, Id}, {stop_sending, Id, 1}]
    ).

%% Once the ANSWER accepted message streams, each request of a droppable
%% direction goes on one.
client_droppable_test(#{transport := Transport} = Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{delivery => ?DROPPABLE}),
    %% The first response is behind the ANSWER, which the call took by then.
    ok = trevrpc_client:send(Call, <<"first">>),
    ?assertEqual({ok, <<"first">>}, trevrpc_client:recv(Call)),
    Requests = [integer_to_binary(N) || N <- lists:seq(1, 30)],
    _ = [ok = trevrpc_client:send(Call, Request) || Request <- Requests],
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    ?assertEqual(lists:sort(Requests), lists:sort(Responses)),
    ?assertEqual(<<"31">>, maps:get(<<"x-received">>, Trailers)),
    ?assertEqual(
        case Transport of
            quic -> <<"30">>;
            tcp -> <<"0">>
        end,
        maps:get(<<"x-message-streams">>, Trailers)
    ).

%% Messages with an urgency of their own, in range or above it, arrive like
%% the others, and one out of range raises before anything is sent. The
%% streams' priorities are the sender's tests'.
urgency_test(Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{
        delivery => ?DROPPABLE, priority => #{urgency => 5}
    }),
    ok = trevrpc_client:send(Call, <<"first">>),
    ?assertEqual({ok, <<"first">>}, trevrpc_client:recv(Call)),
    ok = trevrpc_client:send(Call, <<"own">>, #{urgency => 0}),
    ok = trevrpc_client:send(Call, <<"above">>, #{group => 1, urgency => 9}),
    ?assertError(badarg, trevrpc_client:send(Call, <<"bad">>, #{urgency => -1})),
    ?assertError(badarg, trevrpc_client:send(Call, <<"bad">>, #{urgency => 1.5})),
    ok = trevrpc_client:set_priority(Call, #{urgency => 2}),
    ok = trevrpc_client:send(Call, <<"after">>, #{urgency => 1}),
    ok = trevrpc_client:send(Call, <<"plain">>),
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    ?assertEqual(
        lists:sort([<<"own">>, <<"above">>, <<"after">>, <<"plain">>]), lists:sort(Responses)
    ),
    ?assertEqual(<<"5">>, maps:get(<<"x-received">>, Trailers)).

%% The server's ANSWER, which waits for its interceptor here, comes after the
%% requests the client sent meanwhile, which therefore travel on the call's
%% stream.
before_answer_test(Env) ->
    true = register(?GATE, self()),
    try
        gated(Env)
    after
        unregister(?GATE)
    end.

gated(#{transport := Transport} = Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?GATED, #{delivery => ?DROPPABLE}),
    Gated =
        receive
            {gated, Pid} -> Pid
        after 5000 -> erlang:error(not_gated)
        end,
    Early = [<<"early-", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 5)],
    _ = [ok = trevrpc_client:send(Call, Request) || Request <- Early],
    Gated ! go,
    %% An echo is behind the ANSWER, which the call took by then.
    {ok, Echo} = trevrpc_client:recv(Call),
    ?assert(lists:member(Echo, Early)),
    Late = [<<"late-", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 5)],
    _ = [ok = trevrpc_client:send(Call, Request) || Request <- Late],
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    ?assertEqual(lists:sort((Early -- [Echo]) ++ Late), lists:sort(Responses)),
    ?assertEqual(<<"10">>, maps:get(<<"x-received">>, Trailers)),
    ?assertEqual(
        case Transport of
            quic -> <<"5">>;
            tcp -> <<"0">>
        end,
        maps:get(<<"x-message-streams">>, Trailers)
    ).

%% A message that does not fit a datagram goes on a message stream, where the
%% call has them, and else on the stream.
unreliable_large_test(#{transport := Transport} = Env) ->
    Large = binary:copy(<<"L">>, 4096),
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?MIXED, #{delivery => ?UNRELIABLE}),
    ok = trevrpc_client:send(Call, Large),
    %% The echo is behind the ANSWER, which the call took by then.
    ?assertEqual({ok, Large}, trevrpc_client:recv(Call)),
    ok = trevrpc_client:send(Call, Large),
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    ?assertEqual([Large], Responses),
    ?assertEqual(<<"2">>, maps:get(<<"x-received">>, Trailers)),
    Streams = binary_to_integer(maps:get(<<"x-message-streams">>, Trailers)),
    case Transport of
        %% The first may have gone before the ANSWER, on the stream.
        quic -> ?assert(Streams >= 1 andalso Streams =< 2, Streams);
        tcp -> ?assertEqual(0, Streams)
    end.

%%% WebTransport

%% The server's message streams over WebTransport, read by erlang-webtransport's
%% client in the two drafts a browser speaks: the responses of a call arrive
%% on unidirectional streams of the session, each a whole message, and the
%% call's STREAM_COUNT counts them.
webtransport_test_() ->
    Both = [latest, legacy_browser_compat],
    {setup, fun setup_webtransport/0, fun cleanup_webtransport/1, fun(Env) ->
        [
            {
                lists:flatten(io_lib:format("~s, ~s", [Name, Mode])),
                {timeout, 60, fun() -> Test(Env, Mode) end}
            }
         || {Name, Test, Modes} <- [
                {"droppable responses on message streams", fun wt_droppable_test/2, Both},
                {"large unreliable responses on message streams", fun wt_unreliable_large_test/2,
                    Both},
                {"calls on one session send message streams at once", fun wt_concurrent_test/2,
                    Both},
                {"message streams take the call's priority or the message's urgency",
                    fun wt_priority_test/2, Both},
                {"the client's acknowledgements release the message streams", fun wt_acked_test/2,
                    Both},
                %% Draft-02 has no WebTransport limit of its own to grant.
                {"message streams wait for the client's stream credit", fun wt_credit_test/2, [
                    latest
                ]}
            ],
            Mode <- Modes
        ]
    end}.

setup_webtransport() ->
    {ok, _} = application:ensure_all_started(webtransport),
    logger:set_primary_config(level, none),
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, #{
        webtransport => true, webtransport_admission => fun(_) -> true end, tcp => false
    }),
    {ok, Port} = trevrpc_server:port(Server),
    #{server => Server, port => Port}.

cleanup_webtransport(#{server := Server}) ->
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

wt_droppable_test(#{port := Port}, Mode) ->
    {Frames, Messages} = wt_call(Port, Mode, ?FLOOD, <<"20:100">>),
    %% Nothing travels on the call's stream but its ANSWER and its STATUS.
    ?assertEqual([], [Message || {message, Message} <- Frames]),
    ?assertEqual(
        lists:seq(1, 20), lists:sort([N || <<N:32, _/binary>> <- Messages])
    ),
    ?assertEqual(20, stream_count(Frames)).

%% A response that does not fit a datagram goes on a message stream.
wt_unreliable_large_test(#{port := Port}, Mode) ->
    {Frames, Messages} = wt_call(Port, Mode, ?UNRELIABLE_FLOOD, <<"3:4096">>),
    ?assertEqual([], [Message || {message, Message} <- Frames]),
    ?assertEqual([1, 2, 3], lists:sort([N || <<N:32, _/binary>> <- Messages])),
    ?assertEqual(3, stream_count(Frames)).

%% A client that lets the server have two unidirectional streams open at
%% once: the rest of the messages wait until it grants more.
%%
%% The client takes its stream credit back by hand and holds the streams'
%% bytes until the server's session has refused it a stream, so the server
%% always runs out of streams, however fast the client would have retired
%% them: a finished stream counts against the limit until its bytes are
%% consumed.
wt_credit_test(#{port := Port}, Mode) ->
    %% The session tells the server's connection process when the client
    %% granted more, after it refused a stream for the lack of credit.
    {module, _} = code:ensure_loaded(trevrpc_webtransport),
    Credit = {trevrpc_webtransport, handle_stream_credit, 2},
    Refused = {trevrpc_webtransport, handle_action_failed, 3},
    1 = erlang:trace_pattern(Credit, true, [local, call_count]),
    1 = erlang:trace_pattern(Refused, true, [local]),
    _ = erlang:trace(new_processes, true, [call, {tracer, self()}]),
    try
        {Frames, Messages} = wt_call(Port, Mode, ?FLOOD, <<"20:100">>, #{
            max_streams_uni => 2, flow_control => manual
        }),
        ?assertEqual([], [Message || {message, Message} <- Frames]),
        ?assertEqual(lists:seq(1, 20), lists:sort([N || <<N:32, _/binary>> <- Messages])),
        ?assertEqual(20, stream_count(Frames)),
        {call_count, Told} = erlang:trace_info(Credit, call_count),
        ?assert(Told >= 1)
    after
        _ = erlang:trace(new_processes, false, [call]),
        _ = erlang:trace_pattern(Refused, false, [local]),
        _ = erlang:trace_pattern(Credit, false, [local, call_count]),
        flush_traces()
    end.

%% Drops the call traces left in the mailbox.
flush_traces() ->
    receive
        {trace, _, call, _} -> flush_traces()
    after 0 -> ok
    end.

%% A message stream waits for the client to acknowledge the streams before it,
%% as over native QUIC: 30 responses of 40,000 bytes are more than the
%% congestion window of a new connection takes, so the second goes only once the
%% first was acknowledged, which the client's QUIC connection tells the session,
%% the session the handler (`handle_stream_acked/2`), and the handler the
%% connection process, whose router releases the stream. Every response
%% arrives, the handler heard of acknowledgements of the server's streams, and
%% the router released streams it heard of, which it never did before they
%% were watched.
wt_acked_test(#{port := Port}, Mode) ->
    Release = {trevrpc_message_streams, released, 2},
    Acked = {trevrpc_webtransport, handle_stream_acked, 2},
    {module, _} = code:ensure_loaded(trevrpc_message_streams),
    {module, _} = code:ensure_loaded(trevrpc_webtransport),
    1 = erlang:trace_pattern(Release, true, [local]),
    1 = erlang:trace_pattern(Acked, true, [local]),
    _ = erlang:trace(new_processes, true, [call, {tracer, self()}]),
    try
        {Frames, Messages} = wt_call(Port, Mode, ?FLOOD, <<"30:40000">>),
        ?assertEqual([], [Message || {message, Message} <- Frames]),
        ?assertEqual(lists:seq(1, 30), lists:sort([N || <<N:32, _/binary>> <- Messages])),
        ?assertEqual(30, stream_count(Frames)),
        %% Every trace message generated so far is in the mailbox once this
        %% answers; acknowledgements after the call's end may come later.
        Delivered = erlang:trace_delivered(all),
        receive
            {trace_delivered, all, Delivered} -> ok
        end,
        {AckedIds, Released} = traced_streams([], []),
        ?assertNotEqual([], AckedIds),
        %% The server's unidirectional streams.
        ?assertEqual([], [Id || Id <- AckedIds, Id band 3 =/= 3]),
        ?assertNotEqual([], Released),
        %% A release follows the acknowledgement the handler heard first.
        ?assertEqual([], Released -- AckedIds)
    after
        _ = erlang:trace(new_processes, false, [call]),
        _ = erlang:trace_pattern(Acked, false, [local]),
        _ = erlang:trace_pattern(Release, false, [local]),
        flush_traces()
    end.

%% The streams whose acknowledgement the WebTransport handler heard of, and
%% the streams the router released, from the traces in the mailbox.
traced_streams(Acked, Released) ->
    receive
        {trace, _Pid, call, {trevrpc_webtransport, handle_stream_acked, [Id, _State]}} ->
            traced_streams([Id | Acked], Released);
        {trace, _Pid, call, {trevrpc_message_streams, released, [Id, _Router]}} ->
            traced_streams(Acked, [Id | Released]);
        {trace, _, _, _} ->
            traced_streams(Acked, Released)
    after 0 -> {Acked, Released}
    end.

%% Each message stream has the priority of the call, or the urgency of its
%% message with the call's incremental flag. The streams are gone from the
%% server's QUIC connection by the time they are read, so the priorities are
%% what the session set on it, which erlang-webtransport does before it queues
%% the stream's data.
wt_priority_test(#{port := Port}, Mode) ->
    Tracer = spawn_link(fun() -> priorities(#{}) end),
    Pattern = {quic, set_stream_priority, 4},
    1 = erlang:trace_pattern(Pattern, true, [global]),
    _ = erlang:trace(all, true, [call, {tracer, Tracer}]),
    Result =
        try
            wt_call_full(
                Port,
                Mode,
                ?URGENCIES,
                <<>>,
                #{},
                #{priority => #{urgency => 5, incremental => false}}
            )
        after
            _ = erlang:trace(all, false, [call]),
            _ = erlang:trace_pattern(Pattern, false, [global])
        end,
    Tracer ! {done, self()},
    Priorities =
        receive
            {priorities, Set} -> Set
        end,
    #{frames := Frames, streams := Streams} = Result,
    ?assertEqual([], [Message || {message, Message} <- Frames]),
    %% Each stream has one message, the number of which says which it is.
    Of = fun(N) -> [Id || {Id, [<<M:32>>]} <- maps:to_list(Streams), M =:= N] end,
    [Plain] = Of(1),
    [Urgent] = Of(2),
    [Low] = Of(3),
    ?assertEqual(
        [{5, false}, {0, false}, {6, false}],
        [maps:get(Id, Priorities, none) || Id <- [Plain, Urgent, Low]]
    ).

%% The priority each stream was given, by ID.
priorities(Set) ->
    receive
        {trace, _Pid, call, {quic, set_stream_priority, [_Conn, Id, Urgency, Incremental]}} ->
            priorities(Set#{Id => {Urgency, Incremental}});
        {done, Test} ->
            Test ! {priorities, Set}
    end.

%% Several calls of one session, each on a flow of its own, send their
%% responses at once: the session writes the streams of all of them, and each
%% call gets its own, whole.
wt_concurrent_test(#{port := Port}, Mode) ->
    Flows = [1, 2, 3, 4],
    {ok, Session} = webtransport:connect(
        "127.0.0.1",
        Port,
        <<"/trevrpc">>,
        #{transport => h3, verify => verify_none, timeout => 5000, compat_mode => Mode}
    ),
    try
        Calls = [
            begin
                {ok, Stream} = webtransport:open_stream(Session, bidi),
                Request = [
                    trevrpc_frame:encode(
                        request,
                        trevrpc_wire:encode_request(#{
                            method => ?FLOOD,
                            kind => server_streaming,
                            datagram_flow => Flow,
                            message_streams => true
                        })
                    ),
                    trevrpc_frame:encode(message, <<"20:100">>)
                ],
                ok = webtransport:send(Session, Stream, Request, fin),
                {Flow, Stream}
            end
         || Flow <- Flows
        ],
        {Read, Uni} = wt_read_calls(Session, [Stream || {_, Stream} <- Calls], #{}, #{}),
        Frames = maps:map(fun(_Id, {Received, _Reader}) -> Received end, Read),
        Counts = [stream_count(maps:get(Stream, Frames)) || {_, Stream} <- Calls],
        ?assertEqual([20 || _ <- Flows], Counts),
        Ended = wt_ended(Session, lists:sum(Counts), Uni),
        %% Nothing travels on the calls' streams but their ANSWERS and STATUSES.
        ?assertEqual(
            [],
            [M || {_, Stream} <- Calls, {message, M} <- maps:get(Stream, Frames)]
        ),
        [
            ?assertEqual(
                lists:seq(1, 20),
                lists:sort([
                    N
                 || Bin <- maps:values(Ended),
                    {F, Message} <- [uni_flow_message(Bin)],
                    F =:= Flow,
                    <<N:32, _/binary>> <- [Message]
                ])
            )
         || Flow <- Flows
        ]
    after
        webtransport:close_session(Session)
    end.

%% The frames of each call's stream, and the unidirectional streams, until
%% every call's stream ended.
wt_read_calls(_Session, [], Frames, Uni) ->
    {Frames, Uni};
wt_read_calls(Session, Open, Frames, Uni) ->
    receive
        {webtransport, Session, {stream, Id, bidi, Data}} ->
            wt_read_calls(Session, Open, wt_frames(Id, Data, Frames), Uni);
        {webtransport, Session, {stream_fin, Id, bidi, Data}} ->
            wt_read_calls(Session, Open -- [Id], wt_frames(Id, Data, Frames), Uni);
        {webtransport, Session, {stream, Id, uni, Data}} ->
            wt_read_calls(Session, Open, Frames, append(Id, Data, false, Uni));
        {webtransport, Session, {stream_fin, Id, uni, Data}} ->
            wt_read_calls(Session, Open, Frames, append(Id, Data, true, Uni));
        {webtransport, Session, {stream_closed, Id, Reason}} ->
            error({stream_closed, Id, Reason})
    after 30000 -> error(no_response)
    end.

%% Each call's stream has a reader of its own, kept with its frames.
wt_frames(Id, Data, Frames) ->
    {Before, Reader} = maps:get(Id, Frames, {[], trevrpc_frame:reader(65536)}),
    {ok, More, Next} = trevrpc_frame:feed(Data, Reader),
    Frames#{Id => {Before ++ More, Next}}.

%% The unidirectional streams, once `Count` of them ended.
wt_ended(Session, Count, Uni) ->
    Ended = maps:from_list([{Id, Bin} || {Id, {Bin, true}} <- maps:to_list(Uni)]),
    case map_size(Ended) >= Count of
        true ->
            Ended;
        false ->
            receive
                {webtransport, Session, {stream, Id, uni, Data}} ->
                    wt_ended(Session, Count, append(Id, Data, false, Uni));
                {webtransport, Session, {stream_fin, Id, uni, Data}} ->
                    wt_ended(Session, Count, append(Id, Data, true, Uni))
            after 10000 -> error({streams, map_size(Ended), Count})
            end
    end.

%% The flow and the message of a message stream.
uni_flow_message(<<0, Flow, Rest/binary>>) ->
    {ok, [{message, Message}], _} = trevrpc_frame:feed(Rest, trevrpc_frame:reader(65536)),
    {Flow, Message}.

wt_call(Port, Mode, Method, Request) ->
    wt_call(Port, Mode, Method, Request, #{}).

%% Calls `Method` with one request on a session in `Mode`, and returns the
%% frames of the call's stream and the messages of the unidirectional streams
%% the server opened, once as many as the STREAM_COUNT says arrived.
wt_call(Port, Mode, Method, Request, Opts) ->
    #{frames := Frames, streams := Streams} =
        wt_call_full(Port, Mode, Method, Request, Opts, #{}),
    {Frames, [Message || Messages <- maps:values(Streams), Message <- Messages]}.

%% The same, with `Fields` in the call's REQUEST, and each stream's messages.
wt_call_full(Port, Mode, Method, Request, Opts, Fields) ->
    {ok, Session} = webtransport:connect(
        "127.0.0.1",
        Port,
        <<"/trevrpc">>,
        Opts#{transport => h3, verify => verify_none, timeout => 5000, compat_mode => Mode}
    ),
    try
        {ok, Stream} = webtransport:open_stream(Session, bidi),
        Frames = [
            trevrpc_frame:encode(
                request,
                trevrpc_wire:encode_request(Fields#{
                    method => Method,
                    kind => server_streaming,
                    datagram_flow => 1,
                    message_streams => true
                })
            ),
            trevrpc_frame:encode(message, Request)
        ],
        ok = webtransport:send(Session, Stream, Frames, fin),
        Credit =
            case Opts of
                #{flow_control := manual} -> {held, []};
                #{} -> auto
            end,
        Read = wt_read(Session, Stream, trevrpc_frame:reader(65536), [], #{}, Credit),
        {Call, Uni} = wt_streams(Session, Read),
        #{frames => Call, streams => maps:map(fun(_Id, Bin) -> uni_messages(Bin) end, Uni)}
    after
        webtransport:close_session(Session)
    end.

%% Reads until the call's stream ended, keeping what the unidirectional
%% streams carried. On a session with manual credit (`Credit` not `auto`),
%% the unidirectional streams' bytes are held, `{held, Pending}`, until a
%% call trace shows the server refused a stream for the lack of credit, and
%% consumed as they come after that.
wt_read(Session, Stream, Reader, Acc, Uni, Credit) ->
    receive
        {webtransport, Session, {stream, Stream, bidi, Data}} ->
            ok = consume(Session, Stream, Data, Credit),
            {ok, Frames, Next} = trevrpc_frame:feed(Data, Reader),
            wt_read(Session, Stream, Next, Acc ++ Frames, Uni, Credit);
        {webtransport, Session, {stream_fin, Stream, bidi, Data}} ->
            ok = consume(Session, Stream, Data, Credit),
            {ok, Frames, _} = trevrpc_frame:feed(Data, Reader),
            {Acc ++ Frames, Uni};
        {webtransport, Session, {stream, Id, uni, Data}} ->
            wt_read(
                Session,
                Stream,
                Reader,
                Acc,
                append(Id, Data, false, Uni),
                hold(Session, Id, Data, Credit)
            );
        {webtransport, Session, {stream_fin, Id, uni, Data}} ->
            wt_read(
                Session,
                Stream,
                Reader,
                Acc,
                append(Id, Data, true, Uni),
                hold(Session, Id, Data, Credit)
            );
        {trace, _, call,
            {trevrpc_webtransport, handle_action_failed, [{open_stream, uni, _, _, _}, _, _]}} when
            element(1, Credit) =:= held
        ->
            {held, Pending} = Credit,
            _ = [ok = webtransport:consume(Session, Id, Bytes) || {Id, Bytes} <- Pending],
            wt_read(Session, Stream, Reader, Acc, Uni, released);
        {webtransport, Session, {stream_closed, Stream, Reason}} ->
            error({stream_closed, Reason})
    after 30000 -> error(no_response)
    end.

%% Gives back the credit of bytes read on the call's stream, on a session
%% with manual credit.
consume(_Session, _Id, _Data, auto) ->
    ok;
consume(Session, Id, Data, _Credit) ->
    webtransport:consume(Session, Id, byte_size(Data)).

%% Holds the credit of bytes read on a unidirectional stream until the server
%% was refused a stream, and gives it back once it was.
hold(_Session, _Id, _Data, auto) ->
    auto;
hold(_Session, Id, Data, {held, Pending}) ->
    {held, [{Id, byte_size(Data)} | Pending]};
hold(Session, Id, Data, released) ->
    ok = webtransport:consume(Session, Id, byte_size(Data)),
    released.

%% The bytes of a unidirectional stream so far, and whether it ended.
append(Id, Data, Fin, Uni) ->
    {Before, _} = maps:get(Id, Uni, {<<>>, false}),
    Uni#{Id => {<<Before/binary, Data/binary>>, Fin}}.

%% The unidirectional streams of the call, once as many ended as it counted.
wt_streams(Session, {Frames, Uni}) ->
    Count = stream_count(Frames),
    case length([Id || {Id, {_, true}} <- maps:to_list(Uni)]) of
        Count ->
            {Frames, maps:from_list([{Id, Bin} || {Id, {Bin, true}} <- maps:to_list(Uni)])};
        Ended when Ended < Count ->
            receive
                {webtransport, Session, {stream, Id, uni, Data}} ->
                    wt_streams(Session, {Frames, append(Id, Data, false, Uni)});
                {webtransport, Session, {stream_fin, Id, uni, Data}} ->
                    wt_streams(Session, {Frames, append(Id, Data, true, Uni)})
            after 10000 -> error({streams, Ended, Count})
            end;
        Ended ->
            error({streams, Ended, Count})
    end.

stream_count(Frames) ->
    case [Payload || {stream_count, Payload} <- Frames] of
        [Payload] -> element(2, trevrpc_frame:decode_stream_count(Payload));
        [] -> 0
    end.

%% The messages of a message stream: its type and flow, then a frame.
uni_messages(Bin) ->
    Prefix = iolist_to_binary(trevrpc_message_stream:encode(1, [])),
    Size = byte_size(Prefix),
    <<Prefix:Size/binary, Rest/binary>> = Bin,
    {ok, Frames, _} = trevrpc_frame:feed(Rest, trevrpc_frame:reader(65536)),
    [Message || {message, Message} <- Frames].

%%% Helpers

env_channel(#{channel := Channel}) -> Channel.

%% Tells the test of the calls to erlang_quic that ask to hear of the
%% acknowledgement of a stream, and of the messages the processes that make
%% them send, from the processes started from now on: the senders of message
%% streams are started by the calls.
trace_notifications() ->
    ok = flush_notifications(),
    {module, _} = code:ensure_loaded(trevrpc_transport),
    1 = erlang:trace_pattern({trevrpc_transport, notify_stream_acked, 2}, true, [local]),
    _ = erlang:trace(new_processes, true, [call, send, {tracer, self()}]),
    ok.

stop_tracing_notifications() ->
    _ = erlang:trace(new_processes, false, [call, send]),
    _ = erlang:trace_pattern({trevrpc_transport, notify_stream_acked, 2}, false, [local]),
    ok.

%% Drops the traces that came so far.
flush_notifications() ->
    receive
        {trace, _, _, _} -> flush_notifications();
        {trace, _, _, _, _} -> flush_notifications()
    after 0 -> ok
    end.

%% The sender, the connection and the stream of the next request to be told of
%% an acknowledgement, or `none` after `Timeout` ms.
next_notification() ->
    next_notification(5000).

next_notification(Timeout) ->
    receive
        {trace, Sender, call, {trevrpc_transport, notify_stream_acked, [{quic, Conn}, Id]}} ->
            {Sender, Conn, Id};
        {trace, _, _, _} ->
            next_notification(Timeout);
        {trace, _, _, _, _} ->
            next_notification(Timeout)
    after Timeout -> none
    end.

%% The process a sender registered a stream with, and the connection of the
%% stream, as the traces show them.
registration() ->
    receive
        {trace, Sender, send, {trevrpc_await_acked, Sender, _Ref, _Id}, Router} ->
            {Router, receive_connection(Sender)}
    after 5000 -> erlang:error(no_registration)
    end.

receive_connection(Sender) ->
    receive
        {trace, Sender, call, {trevrpc_transport, notify_stream_acked, [{quic, Conn}, _]}} ->
            Conn
    after 5000 -> erlang:error(no_notification)
    end.

%% Waits until the sender handled what was sent to it before.
sync_sender(Sender) ->
    Tag = make_ref(),
    Sender ! {trevrpc_message_stream_sender, sync, self(), Tag},
    receive
        {Tag, synced} -> ok
    after 5000 -> erlang:error(no_sync)
    end.

%% The processes of the QUIC connections the servers of this node have.
server_connections() ->
    [
        Conn
     || Name <- quic:which_servers(),
        {ok, Conns} <- [quic:get_server_connections(Name)],
        Conn <- Conns
    ].

%% Reads a call's responses up to its end.
drain(Call, Acc) ->
    case trevrpc_client:recv(Call) of
        {ok, Message} -> drain(Call, [Message | Acc]);
        {eof, Trailers} -> {lists:reverse(Acc), Trailers}
    end.

%% Counts the messages the senders of message streams are given, in any
%% process: send/4, which send/3 and the calls' tagged and untagged sends take.
count_sends() ->
    {module, _} = code:ensure_loaded(trevrpc_message_stream_sender),
    Send = {trevrpc_message_stream_sender, send, 4},
    1 = erlang:trace_pattern(Send, true, [local, call_count]),
    Send.

sends(Send) ->
    {call_count, Count} = erlang:trace_info(Send, call_count),
    Count.

stop_counting(Send) ->
    _ = erlang:trace_pattern(Send, false, [local, call_count]),
    ok.
