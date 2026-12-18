%% Message streams between an Erlang client and server on loopback: over
%% native QUIC, where the messages of droppable directions travel on
%% unidirectional streams of their own, and over QMux on TLS, where they stay
%% on the call's stream. A raw QUIC connection plays the peer that sends what
%% the client never does.
-module(trevrpc_message_stream_e2e_tests).

-include_lib("eunit/include/eunit.hrl").

-define(BIDI, <<"/test.MessageStreams/Bidi">>).
-define(GATED, <<"/test.MessageStreams/Gated">>).
-define(SINK, <<"/test.MessageStreams/Sink">>).
-define(FLOOD, <<"/test.MessageStreams/Flood">>).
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
