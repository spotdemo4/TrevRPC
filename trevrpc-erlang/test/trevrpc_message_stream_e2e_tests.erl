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
