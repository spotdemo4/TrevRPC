%% Datagram messages between an Erlang client and server on loopback: over
%% native QUIC, where they travel as datagrams, and over QMux on TLS, where
%% they stay on the stream. Raw streams send what the client never does.
-module(trevrpc_datagram_e2e_tests).

-include_lib("eunit/include/eunit.hrl").

-define(BIDI, <<"/test.Datagrams/Bidi">>).
-define(SINK, <<"/test.Datagrams/Sink">>).
-define(FLOOD, <<"/test.Datagrams/Flood">>).
-define(UNARY, <<"/test.Datagrams/Unary">>).
-define(BOTH, #{requests => unreliable, responses => unreliable}).

%%% Fixture

routes() ->
    #{
        %% Echoes each request, and ends with how many arrived, and how many
        %% of them as datagrams, in its trailers.
        ?BIDI => #{kind => bidirectional_streaming, handler => fun bidi/1, delivery => ?BOTH},
        %% Answers "<requests>:<datagrams>".
        ?SINK => #{
            kind => client_streaming,
            handler => fun(Call) -> sink(Call, 0) end,
            delivery => #{requests => unreliable}
        },
        %% "<count>:<size>": sends `count' responses of `size' bytes.
        ?FLOOD => #{
            kind => server_streaming, handler => fun flood/2, delivery => #{responses => unreliable}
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
                <<"x-datagrams">> => integer_to_binary(trevrpc_call:datagrams_received(Call))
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
            Datagrams = trevrpc_call:datagrams_received(Call),
            {ok, iolist_to_binary(io_lib:format("~b:~b", [Received, Datagrams]))};
        {error, Status} ->
            {error, Status}
    end.

flood(Request, Call) ->
    [Count, Size] = [binary_to_integer(Part) || Part <- binary:split(Request, <<":">>)],
    Message = binary:copy(<<"f">>, Size),
    lists:foreach(fun(_) -> ok = trevrpc_call:send(Call, Message) end, lists:seq(1, Count)).

start_server(Credentials, Opts) ->
    {ok, Server} = trevrpc_server:start(
        maps:merge(
            #{
                ip => {127, 0, 0, 1},
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                routes => routes()
            },
            Opts
        )
    ),
    Server.

connect(Credentials, Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        tcp_port => TcpPort,
        transport => maps:get(transport, Credentials),
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    }),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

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

datagram_test_() ->
    [{atom_to_list(Transport), tests(Transport)} || Transport <- [quic, tcp]].

tests(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"a bidirectional call's messages", fun bidi_test/1},
                {"a message too large for a datagram takes the stream", fun large_test/1},
                {"server-streamed responses", fun flood_test/1},
                {"a flow in use fails the call", fun flow_in_use_test/1},
                {"request datagrams before the REQUEST", fun held_test/1},
                {"DATAGRAM_COUNT waits for missing datagrams", fun count_wait_test/1},
                {"a unary call drops request datagrams", fun unary_test/1},
                {"datagrams count towards the message limit", fun message_limit_test/1},
                {"response datagrams end with DATAGRAM_COUNT", fun response_count_test/1},
                {"late response datagrams count towards a call's limits", fun late_limit_test/1},
                {"senders that stop between messages start again", fun restart_test/1}
            ]
        ]
    end}.

%% How many datagrams the client's QUIC connection delivered to it.
delivered(#{transport := quic, channel := Channel}) ->
    #{delivered := Delivered} = trevrpc_channel:datagram_stats(Channel),
    Delivered;
delivered(#{transport := tcp, channel := Channel}) ->
    none = trevrpc_channel:datagram_stats(Channel),
    0.

%%% Tests

bidi_test(#{transport := Transport} = Env) ->
    Before = delivered(Env),
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{delivery => ?BOTH}),
    Requests = [integer_to_binary(N) || N <- lists:seq(1, 20)],
    _ = [ok = trevrpc_client:send(Call, Request) || Request <- Requests],
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    Received = binary_to_integer(maps:get(<<"x-received">>, Trailers)),
    Datagrams = binary_to_integer(maps:get(<<"x-datagrams">>, Trailers)),
    case Transport of
        quic ->
            %% Datagrams may be lost, even on loopback, and come in any
            %% order, but never twice; some travelled as datagrams.
            ?assertEqual(lists:usort(Responses), lists:sort(Responses)),
            ?assertEqual([], Responses -- Requests),
            ?assert(Received >= 1 andalso Received =< 20, Received),
            ?assert(Datagrams >= 1, Datagrams),
            ?assert(delivered(Env) > Before);
        tcp ->
            ?assertEqual(Requests, Responses),
            ?assertEqual({20, 0}, {Received, Datagrams})
    end.

large_test(Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{delivery => ?BOTH}),
    Large = binary:copy(<<"L">>, 4096),
    ok = trevrpc_client:send(Call, Large),
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({[Large], #{<<"x-datagrams">> := <<"0">>}}, drain(Call, [])).

flood_test(#{transport := Transport} = Env) ->
    Before = delivered(Env),
    {ok, Call} = trevrpc_client:server_stream(
        env_channel(Env), ?FLOOD, <<"50:100">>, #{delivery => ?BOTH}
    ),
    {Responses, _Trailers} = drain(Call, []),
    case Transport of
        quic ->
            ?assert(length(Responses) >= 1 andalso length(Responses) =< 50),
            ?assert(delivered(Env) > Before);
        tcp ->
            ?assertEqual(50, length(Responses))
    end.

flow_in_use_test(#{transport := Transport} = Env) ->
    Channel = env_channel(Env),
    Request = request(#{method => ?BIDI, kind => bidirectional_streaming, datagram_flow => 99}),
    First = open(Channel, Request),
    Second = raw(Channel, Request, true),
    case Transport of
        quic ->
            ?assertMatch(
                [
                    {status, #{
                        code := invalid_argument,
                        message := <<"datagram flow 99 is already in use">>
                    }}
                ],
                Second
            );
        tcp ->
            %% QMux has no datagrams: the flow is ignored.
            ?assertMatch([{status, #{code := ok}}], Second)
    end,
    close(Channel, First).

%% Request datagrams sent right before the REQUEST, which they may overtake:
%% held until it arrives, or delivered once it has. Any may be lost, so the
%% handler counts no more than were sent, all of them datagrams. The holding
%% itself is trevrpc_datagram_flows_tests'.
held_test(#{transport := quic} = Env) ->
    Channel = env_channel(Env),
    _ = [ok = send_datagram(Channel, 77, [<<"early">>]) || _ <- lists:seq(1, 5)],
    Request = request(#{method => ?SINK, kind => client_streaming, datagram_flow => 77}),
    [{message, Counts}, {status, #{code := ok}}] =
        raw(Channel, [Request, trevrpc_frame:encode_datagram_count(5)], true),
    {Received, Datagrams} = counts(Counts),
    ?assertEqual(Received, Datagrams),
    ?assert(Datagrams =< 5, Datagrams);
held_test(#{transport := tcp}) ->
    ok.

count_wait_test(#{transport := quic} = Env) ->
    Channel = env_channel(Env),
    Request = request(#{method => ?SINK, kind => client_streaming, datagram_flow => 78}),
    Stream = open(Channel, Request),
    ok = send_datagram(Channel, 78, [<<"a">>]),
    ok = send_datagram(Channel, 78, [<<"b">>]),
    %% A third that was announced but never sent: the server waits for it,
    %% 10 ms.
    Started = erlang:monotonic_time(millisecond),
    [{message, Counts}, {status, #{code := ok}}] =
        finish(Channel, Stream, trevrpc_frame:encode_datagram_count(3)),
    ?assert(erlang:monotonic_time(millisecond) - Started >= 10),
    %% Either of the two sent may have been lost.
    {Received, Datagrams} = counts(Counts),
    ?assertEqual(Received, Datagrams),
    ?assert(Datagrams =< 2, Datagrams);
count_wait_test(#{transport := tcp}) ->
    ok.

unary_test(#{transport := quic} = Env) ->
    Channel = env_channel(Env),
    Request = request(#{method => ?UNARY, kind => unary, datagram_flow => 79}),
    Stream = open(Channel, Request),
    ok = send_datagram(Channel, 79, [<<"dropped">>]),
    ?assertMatch(
        [{message, <<"one">>}, {status, #{code := ok}}],
        finish(Channel, Stream, trevrpc_frame:encode(message, <<"one">>))
    );
unary_test(#{transport := tcp}) ->
    ok.

message_limit_test(#{transport := quic, credentials := Credentials}) ->
    Server = start_server(Credentials, #{max_stream_messages => 5}),
    Channel = connect(Credentials, Server),
    try
        Request = request(#{method => ?SINK, kind => client_streaming, datagram_flow => 1}),
        Stream = open(Channel, Request),
        %% Enough that more than 5 arrive even if some are lost.
        _ = [ok = send_datagram(Channel, 1, [<<"m">>]) || _ <- lists:seq(1, 20)],
        ?assertMatch(
            [{status, #{code := resource_exhausted}}],
            finish(Channel, Stream, trevrpc_frame:encode_datagram_count(20))
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end;
message_limit_test(#{transport := tcp}) ->
    ok.

%% A raw stream's flow is unknown to the channel, which drops the server's
%% datagrams; its stream shows how the responses ended. The three responses
%% take one to three datagrams, as many as were queued when each went.
response_count_test(#{transport := quic} = Env) ->
    Request = request(#{method => ?FLOOD, kind => server_streaming, datagram_flow => 80}),
    Frames = raw(env_channel(Env), [Request, trevrpc_frame:encode(message, <<"3:10">>)], true),
    ?assertMatch([headers, {datagram_count, _}, {status, #{code := ok}}], Frames),
    [headers, {datagram_count, Count}, _] = Frames,
    ?assert(Count >= 1 andalso Count =< 3, Count);
response_count_test(#{transport := tcp}) ->
    ok.

%% Response datagrams that come after the STATUS's stream data, which the
%% call takes once it reads the STATUS, count towards its response limits
%% like the others. The server sends none here: once the stream's end is
%% among the calling process's messages, the test delivers two datagrams
%% behind it, as the connection would, so they can only be read with the
%% STATUS.
late_limit_test(#{transport := quic} = Env) ->
    {ok, Call} = trevrpc_client:server_stream(env_channel(Env), ?FLOOD, <<"0:1">>, #{
        delivery => ?BOTH, max_response_messages => 1
    }),
    Ref = trevrpc_stream:ref(trevrpc_client:stream(Call)),
    await_end(Ref, erlang:monotonic_time(millisecond) + 5000),
    ok = trevrpc_stream:deliver_datagram(self(), Ref, [{message, <<"a">>}, {message, <<"b">>}], 2),
    ?assertEqual({ok, <<"a">>}, trevrpc_client:recv(Call)),
    ?assertEqual(
        {error, #{
            code => resource_exhausted,
            message => <<"response stream exceeded maximum of 1 messages">>
        }},
        trevrpc_client:recv(Call)
    );
late_limit_test(#{transport := tcp}) ->
    ok.

%% Waits until the stream `Ref''s data that ends it is among the calling
%% process's messages, unread (see trevrpc_stream).
await_end(Ref, Deadline) ->
    {messages, Messages} = process_info(self(), messages),
    case [ok || {trevrpc_stream, R, {data, _, true}} <- Messages, R =:= Ref] of
        [_ | _] ->
            ok;
        [] ->
            ?assert(erlang:monotonic_time(millisecond) < Deadline),
            timer:sleep(10),
            await_end(Ref, Deadline)
    end.

%% With no idle time, each call's datagram sender stops whenever its queue
%% runs dry, so frames race the stop and senders start again within one
%% call, on the client and on the server: more than the two a call starts
%% without stopping, as call counting shows. Every message still goes at
%% most once, and the call ends normally. Within a group of requests the
%% queue may run dry between messages or not at all, as fast as the
%% connection takes them; after each group the test waits for the client's
%% sender to stop, so the next group starts another.
restart_test(#{transport := Transport} = Env) ->
    Start = {trevrpc_datagram_sender, start, 2},
    %% The client's senders start in this process; a collector traces its
    %% calls and hands it their pids.
    Collector = start_collector(self()),
    try
        ok = application:set_env(trevrpc, datagram_sender_idle, 0),
        {module, _} = code:ensure_loaded(trevrpc_datagram_sender),
        1 = erlang:trace_pattern(Start, true, [local, call_count]),
        1 = erlang:trace_pattern(Start, [{'_', [], [{return_trace}]}], [local]),
        1 = erlang:trace(self(), true, [call, {tracer, Collector}]),
        {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{delivery => ?BOTH}),
        Groups = [
            [integer_to_binary(N) || N <- lists:seq(First, First + 49)]
         || First <- lists:seq(1, 200, 50)
        ],
        ClientStarts = lists:sum([
            begin
                _ = [ok = trevrpc_client:send(Call, Request) || Request <- Group],
                await_senders_stopped(Collector)
            end
         || Group <- Groups
        ]),
        ok = trevrpc_client:close_send(Call),
        {Responses, Trailers} = drain(Call, []),
        Requests = lists:append(Groups),
        Received = binary_to_integer(maps:get(<<"x-received">>, Trailers)),
        Datagrams = binary_to_integer(maps:get(<<"x-datagrams">>, Trailers)),
        {call_count, Starts} = erlang:trace_info(Start, call_count),
        case Transport of
            quic ->
                ?assertEqual(lists:usort(Responses), lists:sort(Responses)),
                ?assertEqual([], Responses -- Requests),
                ?assert(Received >= 1 andalso Received =< 200, Received),
                ?assert(Datagrams >= 1, Datagrams),
                ?assert(ClientStarts >= length(Groups), ClientStarts),
                ?assert(Starts > 2, Starts);
            tcp ->
                ?assertEqual(Requests, Responses),
                ?assertEqual({200, 0, 0, 0}, {Received, Datagrams, Starts, ClientStarts})
        end
    after
        _ = erlang:trace(self(), false, [call]),
        %% Both the call count and the return trace above.
        _ = erlang:trace_pattern(Start, false, [call_count]),
        _ = erlang:trace_pattern(Start, false, [local]),
        unlink(Collector),
        exit(Collector, kill),
        ok = application:unset_env(trevrpc, datagram_sender_idle)
    end.

%% A tracer of the test process's calls that sends it the pid of each
%% sender it starts, and answers a sync once it has sent those it has seen.
start_collector(Test) ->
    spawn_link(fun() -> collect(Test) end).

collect(Test) ->
    receive
        {trace, Test, return_from, {trevrpc_datagram_sender, start, 2}, Pid} ->
            Test ! {sender_started, self(), Pid},
            collect(Test);
        {trace, Test, call, _} ->
            collect(Test);
        {sync, Ref} ->
            Test ! {synced, Ref},
            collect(Test)
    end.

%% Waits for every sender this process started since the last wait to stop,
%% and returns how many it started. Once its trace messages reached the
%% collector, a sync behind them returns after their pids.
await_senders_stopped(Collector) ->
    Delivered = erlang:trace_delivered(self()),
    receive
        {trace_delivered, _, Delivered} -> ok
    end,
    Ref = make_ref(),
    Collector ! {sync, Ref},
    receive
        {synced, Ref} -> ok
    end,
    await_started(Collector, 0).

await_started(Collector, Started) ->
    receive
        {sender_started, Collector, Pid} ->
            Monitor = monitor(process, Pid),
            receive
                {'DOWN', Monitor, process, Pid, _} -> ok
            after 10000 -> error({sender_still_running, Pid})
            end,
            await_started(Collector, Started + 1)
    after 0 ->
        Started
    end.

%%% Helpers

env_channel(#{channel := Channel}) -> Channel.

%% The Sink's answer, "<requests>:<datagrams>".
counts(Answer) ->
    [Received, Datagrams] = binary:split(Answer, <<":">>),
    {binary_to_integer(Received), binary_to_integer(Datagrams)}.

%% Reads a call's responses up to its end.
drain(Call, Acc) ->
    case trevrpc_client:recv(Call) of
        {ok, Message} -> drain(Call, [Message | Acc]);
        {eof, Trailers} -> {lists:reverse(Acc), Trailers}
    end.

request(Fields) ->
    trevrpc_frame:encode(request, trevrpc_wire:encode_request(Fields)).

send_datagram(Channel, Flow, Messages) ->
    quic:send_datagram(conn(Channel), trevrpc_datagram:encode_messages(Flow, Messages)).

%% The channel's QUIC connection, which a stream's information carries.
conn(Channel) ->
    {ok, #{transport := {quic, Conn}, id := Id, ref := Ref}} = trevrpc_channel:open_stream(
        Channel, infinity
    ),
    _ = quic:reset_stream(Conn, Id, 1),
    trevrpc_channel:stream_done(Channel, Id, Ref),
    Conn.

%% Opens a raw stream and writes `Frames' on it, without finishing it.
open(Channel, Frames) ->
    {ok, #{transport := Transport, id := Id, ref := Ref}} = trevrpc_channel:open_stream(
        Channel, infinity
    ),
    Stream = trevrpc_stream:new(Transport, Id, Ref, Channel, trevrpc_frame:reader(1 bsl 22)),
    {ok, Sent} = trevrpc_stream:send(Stream, Frames, false, infinity),
    Sent.

%% Finishes a raw stream with `Frames', and reads the response, which may
%% have ended the stream already.
finish(Channel, Stream, Frames) ->
    Sent =
        case trevrpc_stream:send(Stream, Frames, true, infinity) of
            {ok, Next} -> Next;
            {error, _Reason, Next} -> Next
        end,
    Result = collect(Sent, erlang:monotonic_time(millisecond) + 5000, []),
    trevrpc_channel:stream_done(Channel, trevrpc_stream:id(Stream), trevrpc_stream:ref(Stream)),
    Result.

raw(Channel, Frames, true) ->
    finish(Channel, open(Channel, Frames), []).

close(Channel, Stream) ->
    _ = trevrpc_stream:abort(Stream, 1),
    trevrpc_channel:stream_done(Channel, trevrpc_stream:id(Stream), trevrpc_stream:ref(Stream)).

collect(Stream, Deadline, Acc) ->
    case trevrpc_stream:next_frame(Stream, Deadline) of
        {ok, {status, Payload}, _} ->
            {ok, Status} = trevrpc_wire:decode_status(Payload),
            lists:reverse(Acc, [{status, maps:with([code, message], Status)}]);
        {ok, {message, Message}, Next} ->
            collect(Next, Deadline, [{message, Message} | Acc]);
        {ok, {headers, _}, Next} ->
            collect(Next, Deadline, [headers | Acc]);
        {ok, {datagram_count, Payload}, Next} ->
            {ok, Count} = trevrpc_frame:decode_datagram_count(Payload),
            collect(Next, Deadline, [{datagram_count, Count} | Acc]);
        {ok, _Other, Next} ->
            collect(Next, Deadline, Acc);
        Other ->
            lists:reverse(Acc, [Other])
    end.
