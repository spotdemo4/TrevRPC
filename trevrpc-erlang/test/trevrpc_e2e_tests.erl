%% Erlang client against Erlang server on loopback, over native QUIC and
%% over QMux on TLS.
-module(trevrpc_e2e_tests).

-include_lib("eunit/include/eunit.hrl").

-export([log/2]).

-define(UNARY, <<"/test.Echo/Unary">>).
-define(CLIENT_STREAM, <<"/test.Echo/ClientStream">>).
-define(SERVER_STREAM, <<"/test.Echo/ServerStream">>).
-define(BIDI, <<"/test.Echo/Bidi">>).
-define(SLEEP, <<"/test.Echo/Sleep">>).
-define(PARK, <<"/test.Echo/Park">>).
-define(HOLD, <<"/test.Echo/Hold">>).
-define(REJECT, <<"/test.Echo/Reject">>).
-define(STOP, <<"/test.Echo/Stop">>).
-define(CRASH, <<"/test.Echo/Crash">>).
-define(TICK, <<"/test.Echo/Tick">>).
-define(GATHER, <<"/test.Echo/Gather">>).
-define(PLAIN, <<"/test.Compressed/Plain">>).
-define(TEXT_UNARY, <<"/test.Compressed/Unary">>).
-define(TEXT_CLIENT_STREAM, <<"/test.Compressed/ClientStream">>).
-define(TEXT_BIDI, <<"/test.Compressed/Bidi">>).
-define(STREAM_CLIENT_STREAM, <<"/test.Streamed/ClientStream">>).
-define(STREAM_SERVER_STREAM, <<"/test.Streamed/ServerStream">>).
-define(STREAM_BIDI, <<"/test.Streamed/Bidi">>).
%% Like STREAM_CLIENT_STREAM, but its handler sends its response headers at
%% once, which come after the ANSWER on the stream.
-define(FIELD_UPLOAD, <<"/test.Streamed/FieldUpload">>).
%% A route that allows stream compression, but whose requests are droppable.
-define(DROPPABLE_CLIENT_STREAM, <<"/test.Streamed/DroppableClientStream">>).
%% The response of a request stream the server refused with `invalid_argument`.
-define(INVALID(Text), [{status, #{code := invalid_argument, message := Text}}]).
%% The message type the golden dictionary compresses.
-define(TEXT, <<"test.Text">>).

%%% Fixture

%% A parked handler reports its pid to the test process registered as
%% trevrpc_e2e_parked.
routes() ->
    #{
        ?UNARY => #{kind => unary, handler => fun unary/2},
        ?CLIENT_STREAM => #{kind => client_streaming, handler => fun client_stream/1},
        ?SERVER_STREAM => #{kind => server_streaming, handler => fun server_stream/2},
        ?BIDI => #{kind => bidirectional_streaming, handler => fun bidi/1},
        ?SLEEP => #{kind => unary, handler => fun(_Request, _Call) -> timer:sleep(infinity) end},
        ?PARK => #{kind => bidirectional_streaming, handler => fun park/1},
        ?HOLD => #{kind => bidirectional_streaming, handler => fun hold/1},
        ?REJECT => #{kind => client_streaming, handler => fun reject/1},
        ?STOP => #{kind => client_streaming, handler => fun stop/1},
        ?CRASH => #{kind => unary, handler => fun(_Request, _Call) -> erlang:error(boom) end},
        ?TICK => #{kind => server_streaming, handler => fun tick/2},
        ?GATHER => #{kind => bidirectional_streaming, handler => fun(Call) -> gather(Call, []) end},
        ?PLAIN => #{kind => unary, handler => fun counted_unary/2, compression => message},
        ?TEXT_UNARY => typed(#{kind => unary, handler => fun counted_unary/2}),
        ?TEXT_CLIENT_STREAM => typed(#{
            kind => client_streaming, handler => fun counted_client_stream/1
        }),
        ?TEXT_BIDI => typed(#{kind => bidirectional_streaming, handler => fun counted_bidi/1}),
        ?STREAM_CLIENT_STREAM => typed(#{
            kind => client_streaming, handler => fun counted_client_stream/1, compression => stream
        }),
        ?STREAM_SERVER_STREAM => typed(#{
            kind => server_streaming, handler => fun server_stream/2, compression => stream
        }),
        ?STREAM_BIDI => typed(#{
            kind => bidirectional_streaming, handler => fun counted_bidi/1, compression => stream
        }),
        ?FIELD_UPLOAD => typed(#{
            kind => client_streaming, handler => fun field_upload/1, compression => stream
        }),
        ?DROPPABLE_CLIENT_STREAM => typed(#{
            kind => client_streaming,
            handler => fun counted_client_stream/1,
            compression => stream,
            delivery => #{requests => droppable}
        })
    }.

typed(Route) ->
    Route#{request_type => ?TEXT, response_type => ?TEXT}.

%% Echoes, ending with how many requests arrived compressed in its
%% trailers.
counted_unary(Request, Call) ->
    count_trailers(Call),
    {ok, Request}.

counted_client_stream(Call) ->
    counted_client_stream(Call, []).

counted_client_stream(Call, Acc) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            counted_client_stream(Call, [Message | Acc]);
        eof ->
            count_trailers(Call),
            {ok, iolist_to_binary(lists:reverse(Acc))};
        {error, Status} ->
            {error, Status}
    end.

field_upload(Call) ->
    ok = trevrpc_call:send_headers(Call, #{}),
    counted_client_stream(Call).

counted_bidi(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            counted_bidi(Call);
        eof ->
            count_trailers(Call),
            ok;
        {error, Status} ->
            {error, Status}
    end.

count_trailers(Call) ->
    #{dictionary := Dictionary, plain := Plain, stream := Stream, field := Field} =
        trevrpc_call:compressed_received(Call),
    trevrpc_call:set_trailers(Call, #{
        <<"x-dictionary">> => integer_to_binary(Dictionary),
        <<"x-plain">> => integer_to_binary(Plain),
        <<"x-stream">> => integer_to_binary(Stream),
        <<"x-field">> => integer_to_binary(Field)
    }).

unary(<<"fail">>, _Call) ->
    {error, #{
        code => resource_exhausted,
        message => <<"slow down">>,
        metadata => #{<<"x-why">> => <<"limit">>},
        details => [#{type => <<"google.rpc.RetryInfo">>, value => <<10, 4, 8, 1, 16, 2>>}]
    }};
unary(<<"internal">>, _Call) ->
    {error, trevrpc_status:new(internal, <<"database password is hunter2">>)};
unary(Request, Call) ->
    Metadata = trevrpc_call:metadata(Call),
    case Metadata of
        #{<<"interop-header">> := Value} ->
            ok = trevrpc_call:send_headers(Call, #{<<"interop-header">> => Value}),
            trevrpc_call:set_trailers(Call, #{<<"interop-trailer">> => Value});
        #{} ->
            ok
    end,
    {ok, <<Request/binary, (maps:get(<<"interop-suffix">>, Metadata, <<>>))/binary>>}.

client_stream(Call) ->
    client_stream(Call, <<>>, 0).

client_stream(Call, Acc, Count) ->
    case trevrpc_call:recv(Call) of
        {ok, <<"fail">>} ->
            {error, trevrpc_status:new(aborted, <<"abort">>)};
        {ok, Message} ->
            client_stream(Call, <<Acc/binary, Message/binary>>, Count + 1);
        eof ->
            Suffix = maps:get(<<"interop-suffix">>, trevrpc_call:metadata(Call), <<>>),
            {ok, <<Acc/binary, ":", (integer_to_binary(Count))/binary, Suffix/binary>>};
        {error, Status} ->
            {error, Status}
    end.

%% "<count>:<message>[:fail]"
server_stream(Request, Call) ->
    [Count, Message | Rest] = binary:split(Request, <<":">>, [global]),
    case trevrpc_call:metadata(Call) of
        #{<<"interop-header">> := Value} ->
            ok = trevrpc_call:send_headers(Call, #{<<"interop-header">> => Value});
        #{} ->
            ok
    end,
    [ok = trevrpc_call:send(Call, Message) || _ <- lists:seq(1, binary_to_integer(Count))],
    case Rest of
        [<<"fail">>] -> {error, trevrpc_status:new(failed_precondition, <<"stop">>)};
        [] -> ok
    end.

%% "<count>:<milliseconds>": sends `count` messages, each that long after
%% the one before.
tick(Request, Call) ->
    [Count, Interval] = binary:split(Request, <<":">>),
    lists:foreach(
        fun(_) ->
            timer:sleep(binary_to_integer(Interval)),
            ok = trevrpc_call:send(Call, <<"tick">>)
        end,
        lists:seq(1, binary_to_integer(Count))
    ).

%% Reads every request, then answers them all at once.
gather(Call, Acc) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} -> gather(Call, [Message | Acc]);
        eof -> trevrpc_call:send(Call, iolist_to_binary(lists:reverse(Acc)));
        {error, Status} -> {error, Status}
    end.

bidi(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, <<"fail">>} ->
            {error, trevrpc_status:new(aborted, <<"abort">>)};
        {ok, Message} ->
            case trevrpc_call:send(Call, Message) of
                ok -> bidi(Call);
                Error -> Error
            end;
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.

%% Reads the first request, then ends the call without reading the rest.
reject(Call) ->
    {ok, _First} = trevrpc_call:recv(Call),
    {error, trevrpc_status:new(failed_precondition, <<"rejected">>)}.

%% Reads the first request, reports its pid, and ends the call without
%% reading the rest once told to.
stop(Call) ->
    {ok, _First} = trevrpc_call:recv(Call),
    trevrpc_e2e_parked ! {stopping, self()},
    receive
        go -> {error, trevrpc_status:new(failed_precondition, <<"stopped">>)}
    end.

%% Reports its pid like park/1, then returns once told to.
hold(_Call) ->
    trevrpc_e2e_parked ! {held, self()},
    receive
        go -> ok
    end.

park(_Call) ->
    trevrpc_e2e_parked ! {parked, self()},
    timer:sleep(infinity).

start_server(Credentials, Opts) ->
    trevrpc_test_support:start_server(Credentials, #{routes => routes()}, Opts).

%% The server's ports, for a next server to listen on.
ports(Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    #{port => Port, tcp_port => TcpPort}.

%% A channel to the server over the transport the fixture names: `quic`
%% (the default) or `tcp` for QMux over TLS. It keeps one QUIC connection,
%% as these tests look at the server's connection; pool_test_/0 tests the
%% pool.
connect(Credentials, Server) ->
    Channel = start_channel(Server, Credentials),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

start_channel(Server, Credentials) ->
    {ok, Channel} = trevrpc_channel:start(
        (ports(Server))#{
            host => {127, 0, 0, 1},
            transport => maps:get(transport, Credentials, quic),
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials),
            max_quic_connections => 1
        }
    ),
    Channel.

setup(Transport) ->
    {ok, _} = application:ensure_all_started(quic),
    logger:set_primary_config(level, none),
    Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
    Server = start_server(Credentials, #{}),
    #{
        credentials => Credentials,
        server => Server,
        channel => connect(Credentials, Server)
    }.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

e2e_test_() ->
    [{atom_to_list(Transport), e2e(Transport)} || Transport <- [quic, tcp]].

e2e(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"unary", fun unary_test/1},
                {"unary metadata, headers and trailers", fun unary_metadata_test/1},
                {"unary error with details", fun unary_error_test/1},
                {"internal errors are masked", fun internal_test/1},
                {"handler crash", fun crash_test/1},
                {"unary 1 MiB", fun unary_large_test/1},
                {"client stream", fun client_stream_test/1},
                {"server stream", fun server_stream_test/1},
                {"server stream error", fun server_stream_error_test/1},
                {"server stream headers", fun server_stream_headers_test/1},
                {"bidi", fun bidi_test/1},
                {"bidi error", fun bidi_error_test/1},
                {"recv with a timeout", fun recv_timeout_test/1},
                {"unknown method", fun unknown_method_test/1},
                {"deadline", fun deadline_test/1},
                {"cancel", fun cancel_test/1},
                {"caller exit cancels", fun caller_exit_test/1},
                {"invalid metadata", fun invalid_metadata_test/1},
                {"malformed requests", fun malformed_test/1},
                {"datagram counts on request streams", fun datagram_count_request_test/1},
                {"datagram counts on response streams", fun datagram_count_response_test/1},
                {"stream counts on request streams", fun stream_count_request_test/1},
                {"stream counts on response streams", fun stream_count_response_test/1},
                {"priority updates on response streams", fun priority_update_response_test/1},
                {"optimistic stream compression is refused", fun optimistic_test/1},
                {"compression without a dictionary", fun plain_test/1},
                {"many concurrent calls", fun concurrent_test/1},
                {"the connection process calls no transport for calls", fun conn_calls_test/1},
                {"callers open their own streams", fun channel_calls_test/1},
                {"a stream opened on a replaced connection is opened again",
                    fun stale_stream_test/1},
                {"callers wait behind queued opens", fun queued_opens_test/1},
                {"bulk streams in both directions", fun bulk_test/1},
                {"QUIC sends in GSO batches", fun gso_test/1}
            ]
        ]
    end}.

%%% Calls

unary_test(#{channel := Channel}) ->
    ?assertMatch(
        {ok, <<"hello">>, #{headers := #{}, trailers := #{}}},
        trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
    ).

unary_metadata_test(#{channel := Channel}) ->
    ?assertMatch(
        {ok, <<"hello!">>, _},
        trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{
            metadata => #{<<"interop-suffix">> => <<"!">>}
        })
    ),
    ?assertEqual(
        {ok, <<"hello">>, #{
            headers => #{<<"interop-header">> => <<"h">>},
            trailers => #{<<"interop-trailer">> => <<"h">>}
        }},
        trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{
            metadata => #{<<"interop-header">> => <<"h">>}
        })
    ).

unary_error_test(#{channel := Channel}) ->
    ?assertEqual(
        {error, #{
            code => resource_exhausted,
            message => <<"slow down">>,
            metadata => #{<<"x-why">> => <<"limit">>},
            details => [#{type => <<"google.rpc.RetryInfo">>, value => <<10, 4, 8, 1, 16, 2>>}]
        }},
        trevrpc_client:unary(Channel, ?UNARY, <<"fail">>, #{})
    ).

internal_test(#{channel := Channel}) ->
    ?assertEqual(
        {error, #{code => internal, message => <<"internal server error">>}},
        trevrpc_client:unary(Channel, ?UNARY, <<"internal">>, #{})
    ).

crash_test(#{channel := Channel}) ->
    ?assertEqual(
        {error, #{code => internal, message => <<"internal server error">>}},
        trevrpc_client:unary(Channel, ?CRASH, <<>>, #{})
    ).

unary_large_test(#{channel := Channel}) ->
    Large = binary:copy(<<"x">>, 1048576),
    ?assertMatch({ok, Large, _}, trevrpc_client:unary(Channel, ?UNARY, Large, #{timeout => 10000})).

client_stream_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, #{timeout => 5000}),
    [ok = trevrpc_client:send(Call, M) || M <- [<<"a">>, <<"b">>, <<"c">>]],
    ?assertEqual({ok, <<"abc:3">>}, trevrpc_client:close_and_recv(Call)).

server_stream_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"3:s">>, #{timeout => 5000}),
    ?assertEqual([{ok, <<"s">>}, {ok, <<"s">>}, {ok, <<"s">>}, {eof, #{}}], recv_all(Call)).

server_stream_error_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"2:s:fail">>, #{}),
    ?assertEqual(
        [
            {ok, <<"s">>},
            {ok, <<"s">>},
            {error, #{code => failed_precondition, message => <<"stop">>}}
        ],
        recv_all(Call)
    ).

server_stream_headers_test(#{channel := Channel}) ->
    Opts = #{metadata => #{<<"interop-header">> => <<"h">>}},
    {ok, Call} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"2:s">>, Opts),
    ?assertEqual({ok, #{<<"interop-header">> => <<"h">>}}, trevrpc_client:headers(Call)),
    ?assertEqual([{ok, <<"s">>}, {ok, <<"s">>}, {eof, #{}}], recv_all(Call)).

recv_all(Call) ->
    case trevrpc_client:recv(Call) of
        {ok, _} = Message -> [Message | recv_all(Call)];
        End -> [End]
    end.

bidi_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
    [
        begin
            ok = trevrpc_client:send(Call, M),
            ?assertEqual({ok, M}, trevrpc_client:recv(Call))
        end
     || M <- [<<"1">>, <<"2">>, <<"3">>]
    ],
    ok = trevrpc_client:close_send(Call),
    ?assertEqual({eof, #{}}, trevrpc_client:recv(Call)).

bidi_error_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
    ok = trevrpc_client:send(Call, <<"1">>),
    ?assertEqual({ok, <<"1">>}, trevrpc_client:recv(Call)),
    Abort = #{code => aborted, message => <<"abort">>},
    %% The second send may already find the call ended.
    case trevrpc_client:send(Call, <<"fail">>) of
        ok -> ok;
        {error, Status} -> ?assertEqual(Abort, Status)
    end,
    ?assertEqual({error, Abort}, trevrpc_client:recv(Call)).

%% recv/2 gives up waiting without ending the call, which goes on until its
%% own deadline.
recv_timeout_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
    ?assertEqual(timeout, trevrpc_client:recv(Call, 0)),
    ?assertEqual(timeout, trevrpc_client:recv(Call, 50)),
    ok = trevrpc_client:send(Call, <<"1">>),
    ?assertEqual({ok, <<"1">>}, trevrpc_client:recv(Call, 5000)),
    ok = trevrpc_client:send(Call, <<"2">>),
    ?assertEqual({ok, <<"2">>}, trevrpc_client:recv(Call, infinity)),
    ok = trevrpc_client:close_send(Call),
    ?assertEqual({eof, #{}}, trevrpc_client:recv(Call, 5000)),
    {ok, Short} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 300}),
    ?assertEqual(
        {error, #{code => deadline_exceeded, message => <<"deadline exceeded">>}},
        trevrpc_client:recv(Short, 5000)
    ).

unknown_method_test(#{channel := Channel}) ->
    ?assertEqual(
        {error, #{code => unimplemented, message => <<"unknown RPC method /test.Echo/Nope">>}},
        trevrpc_client:unary(Channel, <<"/test.Echo/Nope">>, <<>>, #{})
    ),
    ?assertMatch(
        {error, #{
            code := invalid_argument,
            message := <<"streaming RPC kind mismatch for /test.Echo/Bidi", _/binary>>
        }},
        trevrpc_client:unary(Channel, ?BIDI, <<>>, #{})
    ).

%% The client gives up at its deadline and resets the stream; the server
%% stops the handler.
deadline_test(#{channel := Channel}) ->
    register(trevrpc_e2e_parked, self()),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{timeout => 300}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        ?assertEqual(
            {error, #{code => deadline_exceeded, message => <<"deadline exceeded">>}},
            trevrpc_client:recv(Call)
        ),
        receive
            {'DOWN', Monitor, process, Handler, _} -> ok
        after 5000 -> error(handler_alive)
        end
    after
        unregister(trevrpc_e2e_parked)
    end,
    ?assertEqual(
        {error, #{code => deadline_exceeded, message => <<"deadline exceeded">>}},
        trevrpc_client:unary(Channel, ?SLEEP, <<>>, #{timeout => 200})
    ).

cancel_test(#{channel := Channel}) ->
    register(trevrpc_e2e_parked, self()),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        ok = trevrpc_client:cancel(Call),
        receive
            {'DOWN', Monitor, process, Handler, Reason} -> ?assertEqual(killed, Reason)
        after 5000 -> error(handler_alive)
        end
    after
        unregister(trevrpc_e2e_parked)
    end.

caller_exit_test(#{channel := Channel}) ->
    register(trevrpc_e2e_parked, self()),
    try
        Caller = spawn(fun() ->
            {ok, _Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
            timer:sleep(infinity)
        end),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        exit(Caller, kill),
        receive
            {'DOWN', Monitor, process, Handler, _} -> ok
        after 5000 -> error(handler_alive)
        end
    after
        unregister(trevrpc_e2e_parked)
    end.

invalid_metadata_test(#{channel := Channel}) ->
    ?assertMatch(
        {error, #{code := invalid_argument}},
        trevrpc_client:unary(Channel, ?UNARY, <<>>, #{metadata => #{<<"Bad Key">> => <<>>}})
    ).

concurrent_test(#{channel := Channel}) ->
    Self = self(),
    Pids = [
        spawn_link(fun() ->
            Message = integer_to_binary(N),
            Self ! {self(), trevrpc_client:unary(Channel, ?UNARY, Message, #{timeout => 10000})}
        end)
     || N <- lists:seq(1, 50)
    ],
    Results = [
        receive
            {Pid, Result} -> Result
        after 15000 -> timeout
        end
     || Pid <- Pids
    ],
    ?assertEqual(
        [{ok, integer_to_binary(N)} || N <- lists:seq(1, 50)],
        [{ok, Message} || {ok, Message, _} <- Results]
    ).

%% The server's connection process, which every call's events go
%% through, makes no call into the transport for calls that succeed: each
%% call process reads its own REQUEST, returns its own credit and writes
%% its own frames.
conn_calls_test(#{channel := Channel, server := Server}) ->
    %% #state{connections = #{Monitor => Pid}} of the server.
    [Conn] = maps:values(element(5, sys:get_state(Server))),
    Modules = [trevrpc_transport, qmux, quic, quic_connection],
    _ = [erlang:trace_pattern({Module, '_', '_'}, true, [local]) || Module <- Modules],
    1 = erlang:trace(Conn, true, [call]),
    try
        _ = [
            ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"c">>, #{}))
         || _ <- lists:seq(1, 10)
        ],
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
        ok = trevrpc_client:send(Call, binary:copy(<<"b">>, 100000)),
        ?assertMatch({ok, _}, trevrpc_client:recv(Call)),
        ok = trevrpc_client:close_send(Call),
        ?assertEqual({eof, #{}}, trevrpc_client:recv(Call))
    after
        _ = erlang:trace(Conn, false, [call]),
        _ = [erlang:trace_pattern({Module, '_', '_'}, false, [local]) || Module <- Modules]
    end,
    Ref = erlang:trace_delivered(Conn),
    receive
        {trace_delivered, Conn, Ref} -> ok
    end,
    ?assertEqual([], traced_calls(Conn, [])).

%% A process that knows the channel's connection from its first stream
%% opens its next ones on it itself: the channel, which every call goes
%% through, makes no call into the transport for them.
channel_calls_test(#{channel := Channel}) ->
    ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"c">>, #{})),
    Modules = [trevrpc_transport, qmux, quic, quic_connection],
    _ = [erlang:trace_pattern({Module, '_', '_'}, true, [local]) || Module <- Modules],
    1 = erlang:trace(Channel, true, [call]),
    try
        _ = [
            ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"c">>, #{}))
         || _ <- lists:seq(1, 10)
        ]
    after
        _ = erlang:trace(Channel, false, [call]),
        _ = [erlang:trace_pattern({Module, '_', '_'}, false, [local]) || Module <- Modules]
    end,
    Ref = erlang:trace_delivered(Channel),
    receive
        {trace_delivered, Channel, Ref} -> ok
    end,
    ?assertEqual([], traced_calls(Channel, [])).

%% A process that remembers a connection of an earlier generation opens
%% its stream there, which the channel refuses to register: the stream is
%% reset, the channel opens one on its connection, and the call goes on.
stale_stream_test(#{channel := Channel}) ->
    Self = self(),
    Caller = spawn_link(fun() ->
        ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"s">>, #{})),
        {Generation, Version, Pool, Counters, Limits} = get({trevrpc_channel, Channel}),
        put({trevrpc_channel, Channel}, {Generation - 1, Version, Pool, Counters, Limits}),
        Self ! {remembered, self()},
        receive
            go -> ok
        end,
        Result = trevrpc_client:unary(Channel, ?UNARY, <<"s">>, #{}),
        Self !
            {done, self(), Result, {Generation, Version, Pool, Counters, Limits},
                get({trevrpc_channel, Channel})}
    end),
    receive
        {remembered, Caller} -> ok
    end,
    _ = erlang:trace_pattern({trevrpc_transport, reset_stream, 3}, true, [local]),
    try
        1 = erlang:trace(Caller, true, [call]),
        Caller ! go,
        receive
            {done, Caller, Result, Current, Remembered} ->
                ?assertMatch({ok, <<"s">>, _}, Result),
                ?assertEqual(Current, Remembered)
        after 5000 -> error(no_result)
        end
    after
        _ = erlang:trace_pattern({trevrpc_transport, reset_stream, 3}, false, [local])
    end,
    Ref = erlang:trace_delivered(Caller),
    receive
        {trace_delivered, Caller, Ref} -> ok
    end,
    ?assertEqual([{trevrpc_transport, reset_stream, 3}], traced_calls(Caller, [])).

%% While the channel holds opens for stream credit, callers that open
%% their own streams have it open theirs too, behind them, instead of
%% taking the credit first: one that knows the connection makes no open of
%% its own while the channel's count of queued opens is raised.
queued_opens_test(#{channel := Channel}) ->
    Self = self(),
    Caller = spawn_link(fun() ->
        ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"q">>, #{})),
        {_, _, _, Queued, _} = get({trevrpc_channel, Channel}),
        Self ! {queued, self(), Queued},
        receive
            go -> ok
        end,
        Self ! {done, self(), trevrpc_client:unary(Channel, ?UNARY, <<"q">>, #{})}
    end),
    Queued =
        receive
            {queued, Caller, Q} -> Q
        end,
    trevrpc_quic_pool:set_queued(Queued, 1),
    _ = erlang:trace_pattern({trevrpc_transport, open_stream, 1}, true, [local]),
    try
        1 = erlang:trace(Caller, true, [call]),
        Caller ! go,
        receive
            {done, Caller, Result} -> ?assertMatch({ok, <<"q">>, _}, Result)
        after 5000 -> error(no_result)
        end
    after
        _ = erlang:trace_pattern({trevrpc_transport, open_stream, 1}, false, [local]),
        trevrpc_quic_pool:set_queued(Queued, 0)
    end,
    Ref = erlang:trace_delivered(Caller),
    receive
        {trace_delivered, Caller, Ref} -> ok
    end,
    ?assertEqual([], traced_calls(Caller, [])).

%% The calls Pid made, traced, but those that only read a transport's
%% tuple and call no process.
traced_calls(Pid, Acc) ->
    receive
        {trace, Pid, call, {trevrpc_transport, Accessor, [_]}} when
            Accessor =:= pid; Accessor =:= kind; Accessor =:= name; Accessor =:= tag
        ->
            traced_calls(Pid, Acc);
        {trace, Pid, call, {Module, Function, Args}} ->
            traced_calls(Pid, [{Module, Function, length(Args)} | Acc])
    after 0 -> lists:usort(Acc)
    end.

%% 64 calls at once, each sending 100 messages of 4 KiB before it reads the
%% 100 the server echoes: about 25 MiB each way at once, more than the
%% sockets' buffers hold, so both ends write and read at the same time.
%% Nothing may stall.
bulk_test(#{channel := Channel}) ->
    Message = binary:copy(<<"b">>, 4096),
    Self = self(),
    Pids = [
        spawn_link(fun() ->
            {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 50000}),
            Sent = [trevrpc_client:send(Call, Message) || _ <- lists:seq(1, 100)],
            ok = trevrpc_client:close_send(Call),
            Received = [trevrpc_client:recv(Call) || _ <- lists:seq(1, 101)],
            Self ! {self(), lists:usort(Sent), lists:usort(Received)}
        end)
     || _ <- lists:seq(1, 64)
    ],
    [
        receive
            {Pid, Sent, Received} ->
                ?assertEqual([ok], Sent),
                ?assertEqual([{eof, #{}}, {ok, Message}], Received)
        after 55000 -> error(stalled)
        end
     || Pid <- Pids
    ].

%% Where the platform has GSO, both ends of a QUIC connection run on OTP's
%% socket module and send a large message in GSO batches: gen_udp sends
%% every packet on its own, which caps a connection's throughput.
gso_test(#{credentials := #{transport := quic}, channel := Channel, server := Server}) ->
    case quic_socket:detect_capabilities() of
        #{gso := true} ->
            {ok, #{transport := {quic, Client}, id := Id, ref := Ref}} =
                trevrpc_channel:open_stream(Channel, infinity),
            trevrpc_channel:stream_done(Channel, Id, Ref),
            %% The server's connections report the GSO batches their listener
            %% sent.
            {Name, _Listener} = quic_listener(Server),
            {ok, [ServerConn | _]} = quic:get_server_connections(Name),
            Large = binary:copy(<<"g">>, 1048576),
            ?assertMatch(
                {ok, Large, _}, trevrpc_client:unary(Channel, ?UNARY, Large, #{timeout => 10000})
            ),
            ?assertMatch({ok, #{gso_flushes := N}} when N > 0, quic:get_stats(Client)),
            ?assertMatch({ok, #{gso_flushes := N}} when N > 0, quic:get_stats(ServerConn));
        #{} ->
            ok
    end;
gso_test(#{}) ->
    ok.

%%% Raw requests, for what the client never sends

%% Sends REQUEST frames written by hand and returns the status the server
%% ends the stream with.
raw(Channel, Frames, Fin) ->
    {ok, #{transport := Transport, id := Id, ref := Ref}} = trevrpc_channel:open_stream(
        Channel, infinity
    ),
    Stream = trevrpc_stream:new(Transport, Id, Ref, Channel, trevrpc_frame:reader(1 bsl 22)),
    {ok, Sent} = trevrpc_stream:send(Stream, Frames, Fin, infinity),
    Result = raw_status(Sent),
    trevrpc_channel:stream_done(Channel, Id, Ref),
    Result.

raw_status(Stream) ->
    Deadline = erlang:monotonic_time(millisecond) + 5000,
    case trevrpc_stream:next_frame(Stream, Deadline) of
        {ok, {status, Payload}, _} ->
            {ok, Status} = trevrpc_wire:decode_status(Payload),
            maps:with([code, message, refused_stream_compression], Status);
        {ok, {message, Message}, Next} ->
            {message, Message, raw_status(Next)};
        {ok, _, Next} ->
            raw_status(Next);
        Other ->
            Other
    end.

request(Fields) ->
    trevrpc_frame:encode(request, trevrpc_wire:encode_request(Fields)).

malformed_test(#{channel := Channel}) ->
    ?assertMatch(
        #{
            code := invalid_argument,
            message := <<"malformed RPC method path; expected /<service>/<method>">>
        },
        raw(Channel, request(#{method => <<"/nope">>}), true)
    ),
    ?assertMatch(
        #{code := invalid_argument, message := <<"unsupported TrevRPC RPC kind 7">>},
        raw(Channel, request(#{method => ?UNARY, kind => {unknown, 7}}), true)
    ),
    ?assertMatch(
        #{
            code := invalid_argument,
            message := <<"request stream must start with REQUEST, not MESSAGE">>
        },
        raw(Channel, trevrpc_frame:encode(message, <<"x">>), true)
    ),
    ?assertMatch(
        #{
            code := invalid_argument,
            message := <<"request stream ended before the request message">>
        },
        raw(Channel, request(#{method => ?UNARY}), true)
    ),
    ?assertMatch(
        #{
            code := invalid_argument,
            message := <<"request stream carried MESSAGE after the request message">>
        },
        raw(
            Channel,
            [
                request(#{method => ?UNARY}),
                trevrpc_frame:encode(message, <<"a">>),
                trevrpc_frame:encode(message, <<"b">>)
            ],
            true
        )
    ),
    %% Grease frames are skipped.
    ?assertMatch(
        {message, <<"a">>, #{code := ok}},
        raw(
            Channel,
            [
                trevrpc_frame:encode_raw(16#21, <<"g">>),
                request(#{method => ?UNARY}),
                trevrpc_frame:encode_raw(16#40, <<>>),
                trevrpc_frame:encode(message, <<"a">>)
            ],
            true
        )
    ).

%% DATAGRAM_COUNT is accepted right before the end of a request stream, in
%% any encoding of its count, and rejected anywhere else. Nothing waits for
%% the datagrams it announces: this runtime sends and receives none.
datagram_count_request_test(#{channel := Channel}) ->
    Upload = request(#{method => ?CLIENT_STREAM, kind => client_streaming}),
    Message = trevrpc_frame:encode(message, <<"a">>),
    Count = trevrpc_frame:encode_datagram_count(2),
    ?assertMatch(
        [{message, <<"a:1">>}, {status, #{code := ok}}],
        raw_frames(Channel, [Upload, Message, Count])
    ),
    %% Non-minimal counts, an empty direction, and unknown frames before
    %% and after the count.
    ?assertMatch(
        [{message, <<":0">>}, {status, #{code := ok}}],
        raw_frames(Channel, [
            Upload,
            trevrpc_frame:encode_raw(16#21, <<"g">>),
            trevrpc_frame:encode(datagram_count, <<16#C0, 0, 0, 0, 0, 0, 0, 5>>),
            trevrpc_frame:encode_raw(16#40, <<>>)
        ])
    ),
    %% A unary request carries one too, though it never streams datagrams.
    ?assertMatch(
        [{message, <<"a">>}, {status, #{code := ok}}],
        raw_frames(Channel, [request(#{method => ?UNARY}), Message, Count])
    ),
    ?assertMatch(
        ?INVALID(<<"request stream carried MESSAGE after DATAGRAM_COUNT">>),
        raw_frames(Channel, [Upload, Count, Message])
    ),
    ?assertMatch(
        ?INVALID(<<"request stream carried DATAGRAM_COUNT after DATAGRAM_COUNT">>),
        raw_frames(Channel, [Upload, Message, Count, Count])
    ),
    ?assertMatch(
        ?INVALID(<<"request stream carried MESSAGE after DATAGRAM_COUNT">>),
        raw_frames(Channel, [
            Upload, Count, trevrpc_frame:encode_raw(16#21, <<>>), Message
        ])
    ),
    [
        ?assertMatch(
            ?INVALID(<<"malformed DATAGRAM_COUNT">>),
            raw_frames(Channel, [Upload, trevrpc_frame:encode(datagram_count, Payload)])
        )
     || Payload <- [<<>>, <<16#40>>, <<1, 0>>, <<16#40, 1, 0>>]
    ],
    ?assertMatch(
        ?INVALID(<<"request stream carried MESSAGE after DATAGRAM_COUNT">>),
        raw_frames(Channel, [request(#{method => ?UNARY}), Count, Message])
    ),
    ?assertMatch(
        ?INVALID(<<"request stream must start with REQUEST, not DATAGRAM_COUNT">>),
        raw_frames(Channel, [Count, Upload])
    ).

%% On a response stream, DATAGRAM_COUNT sits right before STATUS, once.
datagram_count_response_test(#{channel := Channel}) ->
    Message = trevrpc_frame:encode(message, <<"a">>),
    Headers = trevrpc_frame:encode(headers, trevrpc_wire:encode_headers(#{metadata => #{}})),
    Status = trevrpc_frame:encode(status, trevrpc_wire:encode_status(#{code => ok})),
    Count = trevrpc_frame:encode_datagram_count(2),
    Internal = fun(Text) -> {error, #{code => internal, message => Text}} end,
    %% Plays `Frames` as the response of a call whose server sends none, and
    %% reads it to its end. `Fin` ends the response stream after them.
    PlayFin = fun(Frames, Fin) ->
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
        self() ! {trevrpc_stream, call_ref(Call), {data, iolist_to_binary(Frames), Fin}},
        read_to_end(Call)
    end,
    Play = fun(Frames) -> PlayFin(Frames, false) end,
    ?assertEqual([{ok, <<"a">>}, {eof, #{}}], Play([Headers, Message, Count, Status])),
    %% No messages and no HEADERS, a non-minimal count, and grease around it.
    ?assertEqual(
        [{eof, #{}}],
        Play([
            trevrpc_frame:encode_raw(16#21, <<>>),
            trevrpc_frame:encode(datagram_count, <<16#40, 3>>),
            trevrpc_frame:encode_raw(16#40, <<"g">>),
            Status
        ])
    ),
    ?assertEqual(
        [Internal(<<"unexpected MESSAGE after DATAGRAM_COUNT on the response stream">>)],
        Play([Headers, Count, Message, Status])
    ),
    ?assertEqual(
        [Internal(<<"unexpected DATAGRAM_COUNT after DATAGRAM_COUNT on the response stream">>)],
        Play([Headers, Count, Count, Status])
    ),
    ?assertEqual(
        [Internal(<<"unexpected HEADERS after DATAGRAM_COUNT on the response stream">>)],
        Play([Count, Headers, Status])
    ),
    ?assertEqual(
        [Internal(<<"unexpected ANSWER after DATAGRAM_COUNT on the response stream">>)],
        Play([Count, trevrpc_frame:encode(answer, <<>>), Status])
    ),
    [
        ?assertEqual(
            [Internal(<<"malformed DATAGRAM_COUNT">>)],
            Play([trevrpc_frame:encode(datagram_count, Payload), Status])
        )
     || Payload <- [<<>>, <<16#40>>, <<1, 0>>, <<16#40, 1, 0>>]
    ],
    %% The count has to come before STATUS: the response ended at it.
    ?assertEqual(
        [Internal(<<"response stream ended before final status">>)],
        PlayFin([Headers, Count], true)
    ).

%% STREAM_COUNT is accepted right before the end of a request stream, after
%% a DATAGRAM_COUNT, and rejected anywhere else. This runtime sends no
%% message streams, so nothing waits for the streams it announces.
stream_count_request_test(#{channel := Channel}) ->
    Upload = request(#{method => ?CLIENT_STREAM, kind => client_streaming}),
    Message = trevrpc_frame:encode(message, <<"a">>),
    DatagramCount = trevrpc_frame:encode_datagram_count(2),
    Count = trevrpc_frame:encode_stream_count(2),
    ?assertMatch(
        [{message, <<"a:1">>}, {status, #{code := ok}}],
        raw_frames(Channel, [Upload, Message, Count])
    ),
    ?assertMatch(
        [{message, <<"a:1">>}, {status, #{code := ok}}],
        raw_frames(Channel, [Upload, Message, DatagramCount, Count])
    ),
    %% Non-minimal counts, an empty direction, and unknown frames around it.
    ?assertMatch(
        [{message, <<":0">>}, {status, #{code := ok}}],
        raw_frames(Channel, [
            Upload,
            trevrpc_frame:encode_raw(16#21, <<"g">>),
            trevrpc_frame:encode(stream_count, <<16#C0, 0, 0, 0, 0, 0, 0, 5>>),
            trevrpc_frame:encode_raw(16#40, <<>>)
        ])
    ),
    %% A unary request carries one too.
    ?assertMatch(
        [{message, <<"a">>}, {status, #{code := ok}}],
        raw_frames(Channel, [request(#{method => ?UNARY}), Message, Count])
    ),
    ?assertMatch(
        ?INVALID(<<"request stream carried MESSAGE after STREAM_COUNT">>),
        raw_frames(Channel, [Upload, Count, Message])
    ),
    ?assertMatch(
        ?INVALID(<<"request stream carried STREAM_COUNT after STREAM_COUNT">>),
        raw_frames(Channel, [Upload, Message, Count, Count])
    ),
    ?assertMatch(
        ?INVALID(<<"request stream carried DATAGRAM_COUNT after STREAM_COUNT">>),
        raw_frames(Channel, [Upload, Message, Count, DatagramCount])
    ),
    ?assertMatch(
        ?INVALID(<<"request stream carried MESSAGE after STREAM_COUNT">>),
        raw_frames(Channel, [
            Upload, DatagramCount, Count, trevrpc_frame:encode_raw(16#21, <<>>), Message
        ])
    ),
    %% Nothing but STREAM_COUNT follows a DATAGRAM_COUNT.
    ?assertMatch(
        ?INVALID(<<"request stream carried MESSAGE after DATAGRAM_COUNT">>),
        raw_frames(Channel, [Upload, DatagramCount, Message])
    ),
    [
        ?assertMatch(
            ?INVALID(<<"malformed STREAM_COUNT">>),
            raw_frames(Channel, [Upload, trevrpc_frame:encode(stream_count, Payload)])
        )
     || Payload <- [<<>>, <<16#40>>, <<1, 0>>, <<16#40, 1, 0>>]
    ],
    ?assertMatch(
        ?INVALID(<<"request stream must start with REQUEST, not STREAM_COUNT">>),
        raw_frames(Channel, [Count, Upload])
    ).

%% On a response stream, STREAM_COUNT sits right before STATUS, once, after a
%% DATAGRAM_COUNT.
stream_count_response_test(#{channel := Channel}) ->
    Message = trevrpc_frame:encode(message, <<"a">>),
    Headers = trevrpc_frame:encode(headers, trevrpc_wire:encode_headers(#{metadata => #{}})),
    Status = trevrpc_frame:encode(status, trevrpc_wire:encode_status(#{code => ok})),
    DatagramCount = trevrpc_frame:encode_datagram_count(2),
    Count = trevrpc_frame:encode_stream_count(2),
    Internal = fun(Text) -> {error, #{code => internal, message => Text}} end,
    PlayFin = fun(Frames, Fin) ->
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
        self() ! {trevrpc_stream, call_ref(Call), {data, iolist_to_binary(Frames), Fin}},
        read_to_end(Call)
    end,
    Play = fun(Frames) -> PlayFin(Frames, false) end,
    ?assertEqual([{ok, <<"a">>}, {eof, #{}}], Play([Headers, Message, Count, Status])),
    ?assertEqual(
        [{ok, <<"a">>}, {eof, #{}}], Play([Headers, Message, DatagramCount, Count, Status])
    ),
    %% No messages and no HEADERS, a non-minimal count, and grease around it.
    ?assertEqual(
        [{eof, #{}}],
        Play([
            trevrpc_frame:encode_raw(16#21, <<>>),
            trevrpc_frame:encode(stream_count, <<16#40, 3>>),
            trevrpc_frame:encode_raw(16#40, <<"g">>),
            Status
        ])
    ),
    ?assertEqual(
        [Internal(<<"unexpected MESSAGE after STREAM_COUNT on the response stream">>)],
        Play([Headers, Count, Message, Status])
    ),
    ?assertEqual(
        [Internal(<<"unexpected STREAM_COUNT after STREAM_COUNT on the response stream">>)],
        Play([Headers, Count, Count, Status])
    ),
    ?assertEqual(
        [Internal(<<"unexpected DATAGRAM_COUNT after STREAM_COUNT on the response stream">>)],
        Play([Headers, Count, DatagramCount, Status])
    ),
    ?assertEqual(
        [Internal(<<"unexpected HEADERS after STREAM_COUNT on the response stream">>)],
        Play([Count, Headers, Status])
    ),
    ?assertEqual(
        [Internal(<<"unexpected MESSAGE after DATAGRAM_COUNT on the response stream">>)],
        Play([Headers, DatagramCount, Message, Status])
    ),
    [
        ?assertEqual(
            [Internal(<<"malformed STREAM_COUNT">>)],
            Play([trevrpc_frame:encode(stream_count, Payload), Status])
        )
     || Payload <- [<<>>, <<16#40>>, <<1, 0>>, <<16#40, 1, 0>>]
    ],
    %% The count has to come before STATUS: the response ended at it.
    ?assertEqual(
        [Internal(<<"response stream ended before final status">>)],
        PlayFin([Headers, Count], true)
    ).

%% PRIORITY_UPDATE belongs on request streams only: on a response stream it
%% is a misplaced known frame, which fails the call, wherever it comes.
priority_update_response_test(#{channel := Channel}) ->
    Message = trevrpc_frame:encode(message, <<"a">>),
    Headers = trevrpc_frame:encode(headers, trevrpc_wire:encode_headers(#{metadata => #{}})),
    Status = trevrpc_frame:encode(status, trevrpc_wire:encode_status(#{code => ok})),
    Update = trevrpc_frame:encode_priority_update(#{urgency => 1, incremental => false}),
    Play = fun(Frames) ->
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
        self() ! {trevrpc_stream, call_ref(Call), {data, iolist_to_binary(Frames), false}},
        read_to_end(Call)
    end,
    Internal =
        {error, #{
            code => internal, message => <<"unexpected PRIORITY_UPDATE on the response stream">>
        }},
    ?assertEqual([Internal], Play([Update, Headers, Message, Status])),
    ?assertEqual([Internal], Play([Headers, Update, Message, Status])),
    ?assertEqual([{ok, <<"a">>}, Internal], Play([Headers, Message, Update, Status])),
    ?assertEqual(
        [
            {error, #{
                code => internal,
                message =>
                    <<"unexpected PRIORITY_UPDATE after STREAM_COUNT on the response stream">>
            }}
        ],
        Play([Headers, trevrpc_frame:encode_stream_count(0), Update, Status])
    ).

%% Everything a call's recv returns, up to its end.
read_to_end(Call) ->
    case trevrpc_client:recv(Call) of
        {ok, _} = Message ->
            [Message | read_to_end(Call)];
        {eof, Trailers} ->
            [{eof, Trailers}];
        {error, #{code := Code, message := Message}} ->
            [{error, #{code => Code, message => Message}}]
    end.

optimistic_test(#{channel := Channel}) ->
    ?assertEqual(
        #{
            code => resource_exhausted,
            message => <<"stream-compressed requests refused">>,
            refused_stream_compression => true
        },
        raw(
            Channel,
            request(#{
                method => ?CLIENT_STREAM, kind => client_streaming, stream_compression => optimistic
            }),
            true
        )
    ).

plain_test(#{credentials := Credentials, server := Server}) ->
    %% A channel of its own, whose first call queries.
    Channel = connect(Credentials, Server),
    Text = binary:copy(<<"{\"service\":\"search\",\"status\":404}">>, 12),
    Opts = #{compression => message, timeout => 5000},
    Plain = fun(Method, Message, CallOpts) ->
        {ok, Message, #{trailers := #{<<"x-plain">> := Count}}} =
            trevrpc_client:unary(Channel, Method, Message, CallOpts),
        Count
    end,
    %% The first request goes before the answer, the second compressed.
    ?assertEqual(<<"0">>, Plain(?PLAIN, Text, Opts)),
    ?assertEqual(<<"1">>, Plain(?PLAIN, Text, Opts)),
    %% Not below 256 bytes, nor where the call's options do not allow it.
    ?assertEqual(<<"0">>, Plain(?PLAIN, binary:part(Text, 0, 255), Opts)),
    ?assertEqual(<<"0">>, Plain(?PLAIN, Text, #{})),
    %% A type without a dictionary here still compresses without one.
    ?assertEqual(<<"1">>, Plain(?TEXT_UNARY, Text, Opts#{request_type => ?TEXT})),
    %% Responses are compressed where the client accepts ID 0 and the route
    %% allows it.
    Request = trevrpc_frame:encode(message, Text),
    ?assertMatch(
        [{zstd_message, _}, {status, #{code := ok}}],
        raw_frames(Channel, [request(#{method => ?PLAIN, accept_dictionaries => [0]}), Request])
    ),
    ?assertMatch(
        [{message, Text}, {status, #{code := ok}}],
        raw_frames(Channel, [request(#{method => ?PLAIN}), Request])
    ),
    ?assertMatch(
        [{message, Text}, {status, #{code := ok}}],
        raw_frames(Channel, [request(#{method => ?TEXT_UNARY, accept_dictionaries => [0]}), Request])
    ),
    trevrpc_channel:close(Channel).

%% Sends frames written by hand and returns every frame of the response,
%% ANSWER and STATUS decoded.
raw_frames(Channel, Frames) ->
    {ok, #{transport := Transport, id := Id, ref := Ref}} = trevrpc_channel:open_stream(
        Channel, infinity
    ),
    Stream = trevrpc_stream:new(Transport, Id, Ref, Channel, trevrpc_frame:reader(1 bsl 22)),
    {ok, Sent} = trevrpc_stream:send(Stream, Frames, true, infinity),
    Result = collect_frames(Sent, erlang:monotonic_time(millisecond) + 5000, []),
    trevrpc_channel:stream_done(Channel, Id, Ref),
    Result.

collect_frames(Stream, Deadline, Acc) ->
    case trevrpc_stream:next_frame(Stream, Deadline) of
        {ok, {status, Payload}, _} ->
            {ok, Status} = trevrpc_wire:decode_status(Payload),
            lists:reverse(Acc, [{status, maps:with([code, message, metadata], Status)}]);
        {ok, {answer, Payload}, Next} ->
            {ok, Answer} = trevrpc_wire:decode_answer(Payload),
            collect_frames(Next, Deadline, [{answer, Answer} | Acc]);
        {ok, Frame, Next} ->
            collect_frames(Next, Deadline, [Frame | Acc]);
        Other ->
            lists:reverse(Acc, [Other])
    end.

%%% Connection metadata

connection_metadata_test_() ->
    [{atom_to_list(Transport), connection_metadata(Transport)} || Transport <- [quic, tcp]].

connection_metadata(Transport) ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
            #{credentials => Credentials, server => start_server(Credentials, #{})}
        end,
        fun(#{server := Server}) ->
            trevrpc_server:stop(Server),
            logger:set_primary_config(level, notice)
        end,
        fun(Env) ->
            [
                {Name, {timeout, 30, fun() -> Test(Env) end}}
             || {Name, Test} <- [
                    {"the server stores, confirms and merges sets", fun stored_sets_test/1},
                    {"the server keeps the newest four sets", fun eviction_test/1},
                    {"the server checks offers and references", fun checked_sets_test/1},
                    {"a channel offers its set until confirmed", fun channel_sets_test/1},
                    {"a replay offers the call's replaced set", fun replaced_set_test/1},
                    {"a new connection offers again", fun metadata_reconnect_test/1},
                    {"invalid connection metadata", fun invalid_connection_metadata_test/1}
                ]
            ]
        end}.

%% A channel of its own, so that its connection holds no sets yet.
metadata_channel(#{credentials := Credentials, server := Server}, Opts) ->
    {ok, Channel} = trevrpc_channel:start(
        maps:merge(
            (ports(Server))#{
                host => {127, 0, 0, 1},
                transport => maps:get(transport, Credentials),
                server_name => "localhost",
                cacerts => maps:get(cacerts, Credentials),
                max_quic_connections => 1
            },
            Opts
        )
    ),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

offer(Id, Suffix) ->
    #{id => Id, metadata => #{<<"interop-suffix">> => Suffix}}.

%% A unary call written by hand, with the connection metadata `Set` and the
%% call's own `Metadata`.
raw_unary(Channel, Message, Set, Metadata) ->
    raw_frames(Channel, [
        request(#{method => ?UNARY, metadata => Metadata, connection_metadata => Set}),
        trevrpc_frame:encode(message, Message)
    ]).

stored_sets_test(Env) ->
    Channel = metadata_channel(Env, #{}),
    %% An offer is merged, stored and confirmed.
    ?assertMatch(
        [{answer, #{connection_metadata := 7}}, {message, <<"a!">>}, {status, #{code := ok}}],
        raw_unary(Channel, <<"a">>, offer(7, <<"!">>), #{})
    ),
    %% A reference uses the stored set, and needs no ANSWER.
    ?assertMatch(
        [{message, <<"b!">>}, {status, #{code := ok}}],
        raw_unary(Channel, <<"b">>, #{id => 7}, #{})
    ),
    %% The call's own entry wins.
    ?assertMatch(
        [{message, <<"c?">>}, {status, #{code := ok}}],
        raw_unary(Channel, <<"c">>, #{id => 7}, #{<<"interop-suffix">> => <<"?">>})
    ),
    %% A call that fails in its handler still confirms its offer.
    ?assertMatch(
        [{answer, #{connection_metadata := 8}}, {status, #{code := resource_exhausted}}],
        raw_unary(Channel, <<"fail">>, offer(8, <<"#">>), #{})
    ),
    ?assertMatch(
        [{message, <<"d#">>}, {status, #{code := ok}}],
        raw_unary(Channel, <<"d">>, #{id => 8}, #{})
    ),
    trevrpc_channel:close(Channel).

eviction_test(Env) ->
    Channel = metadata_channel(Env, #{}),
    Offer = fun(Id, Suffix) ->
        ?assertMatch(
            [{answer, #{connection_metadata := Id}}, {message, _}, {status, #{code := ok}}],
            raw_unary(Channel, <<"x">>, offer(Id, Suffix), #{})
        )
    end,
    Refer = fun(Id) ->
        case raw_unary(Channel, <<"x">>, #{id => Id}, #{}) of
            [{message, <<"x", Suffix/binary>>}, {status, #{code := ok}}] -> Suffix;
            [{status, #{code := invalid_argument, message := Message}}] -> Message
        end
    end,
    Unknown = fun(Id) ->
        iolist_to_binary(io_lib:format("unknown connection metadata set ~b", [Id]))
    end,
    [Offer(Id, integer_to_binary(Id)) || Id <- lists:seq(1, 5)],
    %% The fifth dropped the oldest.
    ?assertEqual(Unknown(1), Refer(1)),
    ?assertEqual([<<"2">>, <<"3">>, <<"4">>, <<"5">>], [Refer(Id) || Id <- lists:seq(2, 5)]),
    %% Storing an ID it holds replaces that set, which becomes the newest.
    Offer(2, <<"two">>),
    ?assertEqual(<<"two">>, Refer(2)),
    Offer(6, <<"6">>),
    ?assertEqual(Unknown(3), Refer(3)),
    ?assertEqual([<<"two">>, <<"4">>, <<"5">>, <<"6">>], [Refer(Id) || Id <- [2, 4, 5, 6]]),
    trevrpc_channel:close(Channel).

checked_sets_test(Env) ->
    Channel = metadata_channel(Env, #{}),
    ?assertMatch(
        [{status, #{code := invalid_argument, message := <<"unknown connection metadata set 1">>}}],
        raw_unary(Channel, <<"a">>, #{id => 1}, #{})
    ),
    %% An offer is checked like request metadata, and an invalid one is not
    %% stored.
    ?assertMatch(
        [{status, #{code := invalid_argument}}],
        raw_unary(Channel, <<"a">>, #{id => 1, metadata => #{<<"Bad Key">> => <<>>}}, #{})
    ),
    ?assertMatch(
        [{status, #{code := invalid_argument, message := <<"unknown connection metadata set 1">>}}],
        raw_unary(Channel, <<"a">>, #{id => 1}, #{})
    ),
    %% The limits apply to the merged map.
    Half = fun(Prefix) ->
        #{<<Prefix/binary, (integer_to_binary(I))/binary>> => <<>> || I <- lists:seq(1, 40)}
    end,
    ?assertMatch(
        [{status, #{code := invalid_argument, message := <<"metadata has 80 entries", _/binary>>}}],
        raw_unary(Channel, <<"a">>, #{id => 2, metadata => Half(<<"set-">>)}, Half(<<"own-">>))
    ),
    trevrpc_channel:close(Channel).

%% The connection metadata of the REQUESTs `Fun` encodes: an offer of a set,
%% a reference to one, or none.
traced_requests(Fun) ->
    Self = self(),
    Worker = spawn(fun() ->
        receive
            go ->
                Result =
                    try
                        Fun()
                    catch
                        Class:Reason:Stack -> {Class, Reason, Stack}
                    end,
                Self ! {done, self(), Result}
        end
    end),
    1 = erlang:trace(Worker, true, [call]),
    _ = erlang:trace_pattern({trevrpc_wire, encode_request, 1}, true, []),
    Worker ! go,
    Result =
        receive
            {done, Worker, Done} -> Done
        after 20000 -> timeout
        end,
    _ = erlang:trace_pattern({trevrpc_wire, encode_request, 1}, false, []),
    ?assertEqual(ok, Result),
    Delivered = erlang:trace_delivered(Worker),
    receive
        {trace_delivered, Worker, Delivered} -> ok
    end,
    connection_sets(Worker).

connection_sets(Pid) ->
    receive
        {trace, Pid, call, {trevrpc_wire, encode_request, [Fields]}} ->
            Set =
                case maps:get(connection_metadata, Fields, undefined) of
                    undefined -> none;
                    #{id := Id, metadata := Metadata} when map_size(Metadata) =:= 0 -> {refer, Id};
                    #{id := Id} -> {offer, Id}
                end,
            [Set | connection_sets(Pid)]
    after 0 -> []
    end.

suffixed(Channel, Message, Opts) ->
    {ok, Reply, _} = trevrpc_client:unary(Channel, ?UNARY, Message, Opts#{timeout => 5000}),
    Reply.

channel_sets_test(Env) ->
    Channel = metadata_channel(Env, #{connection_metadata => #{<<"interop-suffix">> => <<"!">>}}),
    Sets = traced_requests(fun() ->
        ?assertEqual(<<"a!">>, suffixed(Channel, <<"a">>, #{})),
        ?assertEqual(<<"b!">>, suffixed(Channel, <<"b">>, #{})),
        %% The call's own entry wins.
        Own = #{metadata => #{<<"interop-suffix">> => <<"?">>}},
        ?assertEqual(<<"c?">>, suffixed(Channel, <<"c">>, Own)),
        %% A new set has a new ID, which is offered again.
        ok = trevrpc_channel:set_connection_metadata(Channel, #{<<"interop-suffix">> => <<"#">>}),
        ?assertEqual(<<"d#">>, suffixed(Channel, <<"d">>, #{})),
        ?assertEqual(<<"e#">>, suffixed(Channel, <<"e">>, #{})),
        ok = trevrpc_channel:set_connection_metadata(Channel, #{}),
        ?assertEqual(<<"f">>, suffixed(Channel, <<"f">>, #{})),
        ok
    end),
    ?assertEqual([{offer, 1}, {refer, 1}, {refer, 1}, {offer, 2}, {refer, 2}, none], Sets),
    trevrpc_channel:close(Channel).

replaced_set_test(Env) ->
    Channel = metadata_channel(Env, #{connection_metadata => #{<<"interop-suffix">> => <<"!">>}}),
    Sets = traced_requests(fun() ->
        ?assertEqual(<<"a!">>, suffixed(Channel, <<"a">>, #{})),
        %% The server refuses the optimistic upload, which carries the set
        %% that was current when it started.
        {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, #{
            compression => stream, timeout => 5000
        }),
        ok = trevrpc_channel:set_connection_metadata(Channel, #{<<"interop-suffix">> => <<"#">>}),
        %% The replay still carries it, offered in full, since the server
        %% may have dropped a set the channel replaced.
        ok = trevrpc_client:send(Call, <<"x">>),
        ?assertMatch({ok, <<"x:1!">>}, trevrpc_client:close_and_recv(Call)),
        %% That offer's confirmation does not make calls refer to the new
        %% set.
        ?assertEqual(<<"b#">>, suffixed(Channel, <<"b">>, #{})),
        ?assertEqual(<<"c#">>, suffixed(Channel, <<"c">>, #{})),
        ok
    end),
    ?assertEqual([{offer, 1}, {refer, 1}, {offer, 1}, {offer, 2}, {refer, 2}], Sets),
    trevrpc_channel:close(Channel).

metadata_reconnect_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 0}),
    Env = #{credentials => Credentials, server => Server},
    Channel = metadata_channel(Env, #{connection_metadata => #{<<"interop-suffix">> => <<"!">>}}),
    Ports = ports(Server),
    Before = traced_requests(fun() ->
        ?assertEqual(<<"a!">>, suffixed(Channel, <<"a">>, #{})),
        ?assertEqual(<<"b!">>, suffixed(Channel, <<"b">>, #{})),
        ok
    end),
    ?assertEqual([{offer, 1}, {refer, 1}], Before),
    ok = trevrpc_channel:subscribe(Channel),
    ok = trevrpc_server:stop(Server),
    await_state(Channel, connecting),
    Server2 = start_server(Credentials, Ports),
    try
        await_state(Channel, {ready, 2}),
        %% The new connection holds no sets, so a reference would fail.
        After = traced_requests(fun() ->
            ?assertEqual(<<"c!">>, suffixed(Channel, <<"c">>, #{})),
            ?assertEqual(<<"d!">>, suffixed(Channel, <<"d">>, #{})),
            ok
        end),
        ?assertEqual([{offer, 1}, {refer, 1}], After)
    after
        trevrpc_server:stop(Server2),
        trevrpc_channel:close(Channel)
    end.

invalid_connection_metadata_test(#{credentials := Credentials, server := Server}) ->
    ?assertMatch(
        {error, #{code := invalid_argument}},
        trevrpc_channel:connect(
            (ports(Server))#{
                host => {127, 0, 0, 1},
                transport => maps:get(transport, Credentials),
                server_name => "localhost",
                cacerts => maps:get(cacerts, Credentials),
                connection_metadata => #{<<"Bad Key">> => <<>>}
            },
            5000
        )
    ),
    Channel = metadata_channel(#{credentials => Credentials, server => Server}, #{}),
    ?assertMatch(
        {error, #{code := invalid_argument}},
        trevrpc_channel:set_connection_metadata(Channel, #{<<"trevrpc-x">> => <<>>})
    ),
    trevrpc_channel:close(Channel).

%%% Dictionaries

compression_test_() ->
    [{atom_to_list(Transport), compression(Transport)} || Transport <- [quic, tcp]].

compression(Transport) ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            Credentials = (trevrpc_test_tls:credentials())#{
                transport => Transport, compression => dictionary_settings()
            },
            #{
                credentials => Credentials,
                server => start_server(Credentials, #{compression => dictionary_settings()})
            }
        end,
        fun(#{server := Server}) ->
            trevrpc_server:stop(Server),
            logger:set_primary_config(level, notice)
        end,
        fun(Env) ->
            [
                {Name, {timeout, 30, fun() -> Test(Env) end}}
             || {Name, Test} <- [
                    {"compressed both ways once answered", fun dictionary_test/1},
                    {"a request stream compresses once its answer arrives", fun mid_call_test/1},
                    {"a waiting upload takes its answer", fun upload_answer_test/1},
                    {"a malformed answer ends an upload", fun malformed_answer_test/1},
                    {"the server compresses only what the client accepts",
                        fun server_compression_test/1},
                    {"compressed requests are checked", fun compressed_requests_test/1},
                    {"decompressed sizes count towards the body limit", fun body_limit_test/1},
                    {"a new connection negotiates again", fun reconnect_test/1},
                    {"optimistic uploads stream-compress from the third message",
                        fun optimistic_stream_test/1},
                    {"a refused call is replayed, and answers restore optimism",
                        fun refused_stream_test/1},
                    {"droppable directions are not stream-compressed", fun droppable_stream_test/1},
                    {"streamed responses compress from the third message",
                        fun stream_responses_test/1},
                    {"servers decode the golden stream", fun golden_stream_test/1},
                    {"a spent budget refuses optimistic calls", fun spent_budget_test/1},
                    {"stopped calls give their memory back", fun stopped_call_memory_test/1},
                    {"channels give stream memory back", fun channel_memory_test/1},
                    {"a send past the copy cap waits for the answer", fun copy_cap_test/1},
                    {"an optimistic call must be answered first", fun optimistic_order_test/1},
                    {"invalid compression settings", fun invalid_settings_test/1}
                ]
            ]
        end}.

dictionary_settings() ->
    #{dictionaries => [#{data => golden(<<"dict.d1.dictionary">>), messages => [?TEXT]}]}.

golden(Name) ->
    maps:get(Name, trevrpc_zstd_tests:vectors()).

%% A 71-byte message the golden dictionary compresses.
small() ->
    golden(<<"ok.small.message">>).

compressed_channel(#{credentials := Credentials, server := Server}) ->
    {ok, Channel} = trevrpc_channel:start(
        (ports(Server))#{
            host => {127, 0, 0, 1},
            transport => maps:get(transport, Credentials),
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials),
            compression => maps:get(compression, Credentials)
        }
    ),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

typed_opts() ->
    #{request_type => ?TEXT, response_type => ?TEXT, timeout => 5000}.

dictionary_count({eof, #{<<"x-dictionary">> := Count}}) -> Count;
dictionary_count({ok, _, #{trailers := #{<<"x-dictionary">> := Count}}}) -> Count.

dictionary_test(Env) ->
    Channel = compressed_channel(Env),
    Message = small(),
    Unary = fun() ->
        {ok, Message, _} =
            Result = trevrpc_client:unary(Channel, ?TEXT_UNARY, Message, typed_opts()),
        dictionary_count(Result)
    end,
    %% The first call's request goes before the server's answer; the
    %% response is compressed with the dictionary the answer confirms.
    ?assertEqual(<<"0">>, Unary()),
    ?assertEqual(<<"1">>, Unary()),
    %% With the shared set known, a stream compresses from its first
    %% request.
    {ok, Call} = trevrpc_client:bidi(Channel, ?TEXT_BIDI, typed_opts()),
    [ok = trevrpc_client:send(Call, Message) || _ <- lists:seq(1, 3)],
    ok = trevrpc_client:close_send(Call),
    [?assertEqual({ok, Message}, trevrpc_client:recv(Call)) || _ <- lists:seq(1, 3)],
    ?assertEqual(<<"3">>, dictionary_count(trevrpc_client:recv(Call))),
    %% Types without a dictionary go uncompressed.
    ?assertMatch(
        {ok, Message, #{trailers := #{<<"x-dictionary">> := <<"0">>}}},
        trevrpc_client:unary(Channel, ?TEXT_UNARY, Message, #{timeout => 5000})
    ),
    trevrpc_channel:close(Channel).

mid_call_test(Env) ->
    Channel = compressed_channel(Env),
    Message = small(),
    {ok, Call} = trevrpc_client:bidi(Channel, ?TEXT_BIDI, typed_opts()),
    ok = trevrpc_client:send(Call, Message),
    %% Reading the echo takes the ANSWER that came before it.
    ?assertEqual({ok, Message}, trevrpc_client:recv(Call)),
    ok = trevrpc_client:send(Call, Message),
    ok = trevrpc_client:close_send(Call),
    ?assertEqual({ok, Message}, trevrpc_client:recv(Call)),
    ?assertEqual(<<"1">>, dictionary_count(trevrpc_client:recv(Call))),
    trevrpc_channel:close(Channel).

upload_answer_test(Env) ->
    Channel = compressed_channel(Env),
    Message = small(),
    {ok, Call} = trevrpc_client:client_stream(Channel, ?TEXT_CLIENT_STREAM, typed_opts()),
    %% The server answers at dispatch. The ANSWER is held back while the
    %% first request goes, then a send that finds it waiting takes it
    %% without reading the response.
    Answer = take_stream_data(Call),
    ok = trevrpc_client:send(Call, Message),
    self() ! {trevrpc_stream, call_ref(Call), Answer},
    ok = trevrpc_client:send(Call, Message),
    ok = trevrpc_client:send(Call, Message),
    ok = trevrpc_client:close_send(Call),
    Expected = binary:copy(Message, 3),
    ?assertEqual({ok, Expected}, trevrpc_client:recv(Call)),
    ?assertEqual(<<"2">>, dictionary_count(trevrpc_client:recv(Call))),
    trevrpc_channel:close(Channel).

malformed_answer_test(Env) ->
    Channel = compressed_channel(Env),
    Message = small(),
    {ok, Call} = trevrpc_client:client_stream(Channel, ?TEXT_CLIENT_STREAM, typed_opts()),
    %% The ANSWER the server sends at dispatch is the stream's first data;
    %% it is replaced with a malformed one before a send takes it.
    {data, _Answer, false} = take_stream_data(Call),
    self() !
        {trevrpc_stream, call_ref(Call),
            {data, iolist_to_binary(trevrpc_frame:encode(answer, <<16#FF>>)), false}},
    Malformed = #{code => internal, message => <<"malformed ANSWER">>},
    ?assertMatch({error, Malformed}, trevrpc_client:send(Call, Message)),
    ?assertMatch({error, Malformed}, trevrpc_client:recv(Call)),
    trevrpc_channel:close(Channel).

%% The routing tag of a client call's stream events: the first field of
%% its record.
call_ref(Call) -> element(2, Call).

%% Takes the next data event of the call's stream out of the mailbox,
%% before the call reads it.
take_stream_data(Call) ->
    Ref = call_ref(Call),
    receive
        {trevrpc_stream, Ref, {data, _, _} = Data} -> Data
    after 5000 -> error(no_stream_data)
    end.

server_compression_test(Env) ->
    Channel = compressed_channel(Env),
    Message = small(),
    Request = fun(Fields) -> request(Fields#{method => ?TEXT_UNARY}) end,
    Body = trevrpc_frame:encode(message, Message),
    [D1, Plain] = trevrpc_zstd:query(trevrpc_zstd_tests:config()),
    %% Compressed with the dictionary the client accepts.
    [{zstd_message, Payload}, {status, #{code := ok}}] =
        raw_frames(Channel, [Request(#{accept_dictionaries => [1]}), Body]),
    %% It decompresses with that dictionary, though another libzstd version may
    %% write other blocks than ok.small.payload holds.
    ?assertEqual(
        {ok, Message, 1},
        trevrpc_zstd:inflate(trevrpc_zstd_tests:config(), [1], Payload, 1 bsl 20)
    ),
    ?assertMatch(
        [{message, Message}, {status, _}], raw_frames(Channel, [Request(#{}), Body])
    ),
    %% A query is answered; a dictionary the answer does not confirm is not
    %% used, even where the client accepts it.
    ?assertMatch(
        [{answer, #{dictionaries := [D1, Plain]}}, {zstd_message, _}, {status, _}],
        raw_frames(Channel, [
            Request(#{accept_dictionaries => [1], dictionary_query => [D1, Plain]}), Body
        ])
    ),
    Wrong = D1#{fingerprint => <<"12345678">>},
    ?assertMatch(
        [{answer, #{dictionaries := [Plain]}}, {message, Message}, {status, _}],
        raw_frames(Channel, [
            Request(#{accept_dictionaries => [1], dictionary_query => [Wrong, Plain]}), Body
        ])
    ),
    %% A streaming call gets its ANSWER at dispatch, before any response.
    ?assertMatch(
        [{answer, _}, {message, <<>>}, {status, #{code := ok}}],
        raw_frames(Channel, [
            request(#{
                method => ?TEXT_CLIENT_STREAM,
                kind => client_streaming,
                dictionary_query => [D1]
            })
        ])
    ),
    trevrpc_channel:close(Channel).

compressed_requests_test(Env) ->
    Channel = compressed_channel(Env),
    Unary = request(#{method => ?TEXT_UNARY}),
    Compressed = fun(Name) -> trevrpc_frame:encode(zstd_message, golden(Name)) end,
    ?assertMatch(
        [{message, _}, {status, #{code := ok, metadata := #{<<"x-dictionary">> := <<"1">>}}}],
        raw_frames(Channel, [Unary, Compressed(<<"ok.small.payload">>)])
    ),
    ?assertMatch(
        [{message, _}, {status, #{code := ok, metadata := #{<<"x-plain">> := <<"1">>}}}],
        raw_frames(Channel, [Unary, Compressed(<<"plain.records.payload">>)])
    ),
    ?assertMatch(
        [{status, #{code := invalid_argument, message := <<"invalid ZSTD_MESSAGE payload">>}}],
        raw_frames(Channel, [Unary, Compressed(<<"bad.trailing_bytes.payload">>)])
    ),
    ?assertMatch(
        [
            {status, #{
                code := invalid_argument,
                message := <<"compressed message uses dictionary 300, which is not accepted">>
            }}
        ],
        raw_frames(Channel, [Unary, Compressed(<<"bad.unknown_dictionary.payload">>)])
    ),
    ?assertMatch(
        [{status, #{code := resource_exhausted}}],
        raw_frames(Channel, [Unary, Compressed(<<"too_large.zeros.payload">>)])
    ),
    ?assertMatch(
        [{status, #{code := invalid_argument}}],
        raw_frames(Channel, [Unary, trevrpc_frame:encode(zstd_stream_message, <<0>>)])
    ),
    trevrpc_channel:close(Channel).

body_limit_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{max_stream_body_size => 4096}),
    Channel = connect(Credentials, Server),
    {ok, Zeros} = trevrpc_zstd:compress(trevrpc_zstd:plain(), 0, <<0:(10000 * 8)>>),
    ?assertMatch(
        [
            {status, #{
                code := resource_exhausted,
                message := <<"request stream exceeded maximum body size of 4096 bytes">>
            }}
        ],
        raw_frames(Channel, [
            request(#{method => ?TEXT_CLIENT_STREAM, kind => client_streaming}),
            trevrpc_frame:encode(zstd_message, Zeros)
        ])
    ),
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server).

reconnect_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{
        compression => dictionary_settings(), graceful_shutdown_timeout => 0
    }),
    Channel = compressed_channel(#{credentials => Credentials, server => Server}),
    Message = small(),
    Unary = fun() ->
        dictionary_count(trevrpc_client:unary(Channel, ?TEXT_UNARY, Message, typed_opts()))
    end,
    ?assertEqual(<<"0">>, Unary()),
    ?assertEqual(<<"1">>, Unary()),
    ok = trevrpc_channel:subscribe(Channel),
    Ports = ports(Server),
    ok = trevrpc_server:stop(Server),
    await_state(Channel, connecting),
    %% The next server lacks the dictionary, so the next connection must
    %% not take the last one's shared set for its own.
    Server2 = start_server(Credentials, Ports),
    try
        await_state(Channel, {ready, 2}),
        ?assertEqual(<<"0">>, Unary()),
        ?assertEqual(<<"0">>, Unary())
    after
        trevrpc_server:stop(Server2),
        trevrpc_channel:close(Channel)
    end.

%%% Field compression

field_compression_test_() ->
    [{atom_to_list(Transport), field_compression(Transport)} || Transport <- [quic, tcp]].

field_compression(Transport) ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
            #{credentials => Credentials, server => start_server(Credentials, #{})}
        end,
        fun(#{server := Server}) ->
            trevrpc_server:stop(Server),
            logger:set_primary_config(level, notice)
        end,
        fun(Env) ->
            [
                {Name, {timeout, 30, fun() -> Test(Env) end}}
             || {Name, Test} <- [
                    {"calls field-compress both ways once answered", fun field_bidi_test/1},
                    {"uploads field-compress once answered", fun field_upload_test/1},
                    {"servers send field-compressed responses at once", fun field_responses_test/1},
                    {"servers decode the golden fields", fun golden_fields_test/1},
                    {"servers answer only what a call offers and a route allows",
                        fun field_answer_test/1},
                    {"a field frame needs its negotiation", fun field_frame_negotiation_test/1},
                    {"the option turns field compression off", fun field_option_test/1},
                    {"a spent budget keeps field compression off", fun field_budget_test/1},
                    {"a server without room for a field sender sends no field responses",
                        fun field_response_room_test/1}
                ]
            ]
        end}.

field_channel(#{credentials := Credentials, server := Server}, Opts) ->
    {ok, Channel} = trevrpc_channel:start(
        maps:merge(
            (ports(Server))#{
                host => {127, 0, 0, 1},
                transport => maps:get(transport, Credentials),
                server_name => "localhost",
                cacerts => maps:get(cacerts, Credentials)
            },
            Opts
        )
    ),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

%% The messages of the golden `fields.quote` sequence: canonical protobuf, which
%% field compression takes.
quotes() ->
    trevrpc_fields_tests:messages(<<"quote">>).

field_bidi_test(Env) ->
    Channel = field_channel(Env, #{}),
    {ok, Call} = trevrpc_client:bidi(Channel, ?STREAM_BIDI, stream_opts()),
    Messages = lists:sublist(quotes(), 8),
    [
        begin
            ok = trevrpc_client:send(Call, Message),
            ?assertEqual({ok, Message}, trevrpc_client:recv(Call))
        end
     || Message <- Messages
    ],
    ok = trevrpc_client:close_send(Call),
    {eof, Trailers} = trevrpc_client:recv(Call),
    %% Every request after the first, which goes before the answer unless it
    %% has arrived, arrives field-compressed, and so stream-compressed.
    Field = binary_to_integer(maps:get(<<"x-field">>, Trailers)),
    ?assert(Field >= 7),
    ?assertEqual(integer_to_binary(Field), maps:get(<<"x-stream">>, Trailers)),
    trevrpc_channel:close(Channel).

field_upload_test(Env) ->
    Channel = field_channel(Env, #{}),
    try
        {ok, Call} = trevrpc_client:client_stream(Channel, ?FIELD_UPLOAD, stream_opts()),
        Messages = quotes(),
        %% The first request goes before the answer. The handler's headers
        %% come after the ANSWER on the response stream, so once the call has
        %% read them it has taken the answer, and the rest go field-compressed.
        ok = trevrpc_client:send(Call, hd(Messages)),
        ?assertEqual({ok, #{}}, trevrpc_client:headers(Call)),
        [ok = trevrpc_client:send(Call, Message) || Message <- tl(Messages)],
        ok = trevrpc_client:close_send(Call),
        ?assertEqual({ok, iolist_to_binary(Messages)}, trevrpc_client:recv(Call)),
        {eof, Trailers} = trevrpc_client:recv(Call),
        ?assert(binary_to_integer(maps:get(<<"x-field">>, Trailers)) >= length(Messages) - 1)
    after
        trevrpc_channel:close(Channel)
    end.

%% The field-compressed frames among `Frames`.
field_frames(Frames) ->
    [Frame || {Type, _} = Frame <- Frames, lists:member(Type, [field_message, zstd_field_message])].

field_responses_test(Env) ->
    Channel = field_channel(Env, #{}),
    Messages = quotes(),
    Frames = raw_frames(Channel, [
        request(#{
            method => ?STREAM_BIDI,
            kind => bidirectional_streaming,
            stream_compression => enabled,
            field_compression => true
        })
        | [trevrpc_frame:encode(message, Message) || Message <- Messages]
    ]),
    ?assertMatch(
        [{answer, #{stream_compression := true, field_compression := true}} | _], Frames
    ),
    %% Every response is field-compressed from the first, as a FIELD_MESSAGE or
    %% a ZSTD_FIELD_MESSAGE, and decodes to its request.
    Responses = [Frame || {Type, _} = Frame <- Frames, Type =/= answer, Type =/= status],
    ?assertEqual(length(Messages), length(Responses)),
    ?assertMatch([{field_message, _}, {field_message, _} | _], Responses),
    Decoder = trevrpc_zstd_stream:with_fields(
        trevrpc_zstd_stream:decoder(trevrpc_zstd:plain(), all)
    ),
    {Decoded, _} = lists:mapfoldl(
        fun({Type, Payload}, D) ->
            {ok, Message, Next} = trevrpc_zstd_stream:decode(Type, D, Payload, 1 bsl 20),
            {Message, Next}
        end,
        Decoder,
        Responses
    ),
    ?assertEqual(Messages, Decoded),
    %% Not offered, they are not field-compressed.
    Plain = raw_frames(Channel, [
        request(#{
            method => ?STREAM_BIDI,
            kind => bidirectional_streaming,
            stream_compression => enabled
        })
        | [trevrpc_frame:encode(message, Message) || Message <- Messages]
    ]),
    ?assertEqual([], field_frames(Plain)),
    trevrpc_channel:close(Channel).

golden_fields_test(Env) ->
    Channel = field_channel(Env, #{}),
    Vectors = trevrpc_fields_tests:vectors(),
    Fields = [
        trevrpc_frame:encode(field_message, Payload)
     || {Payload, _} <- trevrpc_fields_tests:sequence(<<"fields.quote">>, Vectors)
    ],
    Upload = request(#{
        method => ?STREAM_CLIENT_STREAM,
        kind => client_streaming,
        stream_compression => enabled,
        field_compression => true
    }),
    Count = integer_to_binary(length(Fields)),
    ?assertMatch(
        [
            {answer, #{stream_compression := true, field_compression := true}},
            {message, _},
            {status, #{code := ok, metadata := #{<<"x-field">> := Count, <<"x-stream">> := Count}}}
        ],
        raw_frames(Channel, [Upload | Fields])
    ),
    %% ZSTD_FIELD_MESSAGE shares the zstd context of ZSTD_STREAM_MESSAGE.
    Zstd = [
        trevrpc_frame:encode(zstd_field_message, Payload)
     || {Payload, _} <- trevrpc_fields_tests:sequence(<<"zfields.quote">>, Vectors)
    ],
    ZstdCount = integer_to_binary(length(Zstd)),
    ?assertMatch(
        [
            {answer, _},
            {message, _},
            {status, #{
                code := ok, metadata := #{<<"x-field">> := ZstdCount, <<"x-stream">> := ZstdCount}
            }}
        ],
        raw_frames(Channel, [Upload | Zstd])
    ),
    %% A payload the receiver rejects ends the call.
    ?assertMatch(
        [{answer, _}, {status, #{code := invalid_argument}}],
        raw_frames(Channel, [Upload, trevrpc_frame:encode(field_message, <<12>>)])
    ),
    trevrpc_channel:close(Channel).

field_answer_test(Env) ->
    Channel = field_channel(Env, #{}),
    Answer = fun(Fields) ->
        case raw_frames(Channel, [request(Fields)]) of
            [{answer, Answered} | _] -> maps:get(field_compression, Answered);
            _ -> none
        end
    end,
    Upload = #{
        method => ?STREAM_CLIENT_STREAM, kind => client_streaming, field_compression => true
    },
    %% Fields alone are taken, as they are from a client that offers no zstd.
    ?assert(Answer(Upload)),
    %% Not offered, not answered: no ANSWER at all.
    ?assertEqual(none, Answer(Upload#{field_compression := false})),
    %% A route whose requests do not stream, or that does not allow stream
    %% compression, takes none.
    ?assertEqual(
        none, Answer(Upload#{method := ?STREAM_SERVER_STREAM, kind := server_streaming})
    ),
    ?assertEqual(none, Answer(Upload#{method := ?CLIENT_STREAM})),
    ?assertEqual(none, Answer(Upload#{method := ?DROPPABLE_CLIENT_STREAM})),
    trevrpc_channel:close(Channel).

field_frame_negotiation_test(Env) ->
    Channel = field_channel(Env, #{}),
    Fields = trevrpc_frame:encode(field_message, <<0, 0, 0>>),
    ZstdFields = trevrpc_frame:encode(zstd_field_message, <<0, 0>>),
    Upload = #{method => ?STREAM_CLIENT_STREAM, kind => client_streaming},
    %% Without field compression, a FIELD_MESSAGE breaks the protocol, with or
    %% without stream compression.
    ?assertMatch(
        [{answer, _}, {status, #{code := invalid_argument}}],
        raw_frames(Channel, [request(Upload#{stream_compression => enabled}), Fields])
    ),
    ?assertMatch(
        [{status, #{code := invalid_argument}}],
        raw_frames(Channel, [request(Upload), Fields])
    ),
    %% A ZSTD_FIELD_MESSAGE needs both.
    ?assertMatch(
        [{answer, _}, {status, #{code := invalid_argument}}],
        raw_frames(Channel, [
            request(Upload#{field_compression => true}), ZstdFields
        ])
    ),
    ?assertMatch(
        [{answer, _}, {status, #{code := invalid_argument}}],
        raw_frames(Channel, [
            request(Upload#{stream_compression => enabled}), ZstdFields
        ])
    ),
    trevrpc_channel:close(Channel).

field_option_test(#{credentials := Credentials} = Env) ->
    %% A server without field compression answers none, and sends none.
    Off = start_server(Credentials, #{field_compression => false}),
    try
        field_option(Env#{server := Off}, Env)
    after
        trevrpc_server:stop(Off)
    end,
    %% Only a boolean is an option.
    ?assertEqual(
        {error, {invalid_option, field_compression}},
        trevrpc_channel:start(#{
            host => {127, 0, 0, 1}, port => 1, field_compression => not_a_boolean
        })
    ),
    ?assertEqual(
        {error, {invalid_option, field_compression}},
        trevrpc_server:start(#{
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            routes => routes(),
            field_compression => not_a_boolean
        })
    ).

field_option(OffEnv, Env) ->
    Messages = quotes(),
    Channel = field_channel(OffEnv, #{}),
    try
        Frames = raw_frames(Channel, [
            request(#{
                method => ?STREAM_BIDI,
                kind => bidirectional_streaming,
                stream_compression => enabled,
                field_compression => true
            })
            | [trevrpc_frame:encode(message, Message) || Message <- lists:sublist(Messages, 6)]
        ]),
        ?assertMatch([{answer, #{field_compression := false}} | _], Frames),
        ?assertEqual([], field_frames(Frames))
    after
        trevrpc_channel:close(Channel)
    end,
    %% A client call with field compression off offers none, and sends none.
    {Offers, Result} = traced_field_offers(fun() ->
        Quiet = field_channel(Env, #{field_compression => false}),
        try
            {ok, Call} = trevrpc_client:bidi(Quiet, ?STREAM_BIDI, stream_opts()),
            [
                begin
                    ok = trevrpc_client:send(Call, Message),
                    {ok, Message} = trevrpc_client:recv(Call)
                end
             || Message <- lists:sublist(Messages, 6)
            ],
            ok = trevrpc_client:close_send(Call),
            {eof, Trailers} = trevrpc_client:recv(Call),
            Trailers
        after
            trevrpc_channel:close(Quiet)
        end
    end),
    ?assertEqual([false], Offers),
    ?assertEqual(<<"0">>, maps:get(<<"x-field">>, Result)),
    ?assertEqual(<<"4">>, maps:get(<<"x-stream">>, Result)).

%% The `field_compression` offers that the calls of `Fun`, which runs in a
%% process of its own, made, and its result.
traced_field_offers(Fun) ->
    Self = self(),
    Worker = spawn(fun() ->
        receive
            go -> Self ! {done, self(), Fun()}
        end
    end),
    1 = erlang:trace(Worker, true, [call]),
    _ = erlang:trace_pattern({trevrpc_wire, encode_request, 1}, true, []),
    Worker ! go,
    Result =
        receive
            {done, Worker, Done} -> Done
        after 20000 -> erlang:error(timeout)
        end,
    _ = erlang:trace_pattern({trevrpc_wire, encode_request, 1}, false, []),
    Delivered = erlang:trace_delivered(Worker),
    receive
        {trace_delivered, Worker, Delivered} -> ok
    end,
    {field_offers(Worker), Result}.

field_offers(Pid) ->
    receive
        {trace, Pid, call, {trevrpc_wire, encode_request, [#{field_compression := Offer}]}} ->
            [Offer | field_offers(Pid)]
    after 0 -> []
    end.

field_budget_test(#{credentials := Credentials} = Env) ->
    %% Room for the zstd context of a request stream, not for its field state.
    Server = start_server(Credentials, #{
        stream_compression_memory => trevrpc_zstd_stream:decoder_cost()
    }),
    Channel = field_channel(Env#{server := Server}, #{}),
    try
        ?assertMatch(
            [{answer, #{stream_compression := true, field_compression := false}} | _],
            raw_frames(Channel, [
                request(#{
                    method => ?STREAM_CLIENT_STREAM,
                    kind => client_streaming,
                    stream_compression => enabled,
                    field_compression => true
                })
            ])
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A server whose budget has room for a call's receivers but not for the first
%% step of a field sender answers that it decodes field-compressed requests,
%% and sends its responses as it would without field compression, as the Go
%% server does when it cannot attach a field sender.
field_response_room_test(#{credentials := Credentials} = Env) ->
    Receivers = trevrpc_zstd_stream:decoder_cost() + trevrpc_fields:decoder_memory(),
    Step = trevrpc_zstd_stream:field_step(),
    Responses = fun(Memory) ->
        Server = start_server(Credentials, #{stream_compression_memory => Memory}),
        Channel = field_channel(Env#{server := Server}, #{}),
        try
            Frames = raw_frames(Channel, [
                request(#{
                    method => ?STREAM_BIDI,
                    kind => bidirectional_streaming,
                    stream_compression => enabled,
                    field_compression => true
                })
                | [trevrpc_frame:encode(message, Message) || Message <- lists:sublist(quotes(), 6)]
            ]),
            ?assertMatch([{answer, #{field_compression := true}} | _], Frames),
            {length(field_frames(Frames)), length([F || {message, _} = F <- Frames])}
        after
            trevrpc_channel:close(Channel),
            trevrpc_server:stop(Server)
        end
    end,
    %% One byte short of a step: every response goes as a plain message.
    ?assertEqual({0, 6}, Responses(Receivers + Step - 1)),
    %% With the step, every response is field-compressed.
    ?assertEqual({6, 0}, Responses(Receivers + Step)).

stream_opts() ->
    (typed_opts())#{compression => stream}.

stream_count({eof, #{<<"x-stream">> := Count}}) -> Count;
stream_count({ok, _, #{trailers := #{<<"x-stream">> := Count}}}) -> Count.

eight() ->
    [<<(small())/binary, (integer_to_binary(I))/binary>> || I <- lists:seq(1, 8)].

%% A client-streaming call sending `Messages` without waiting; returns the
%% response and its trailers.
upload(Channel, Method, Messages) ->
    {ok, Call} = trevrpc_client:client_stream(Channel, Method, stream_opts()),
    [ok = trevrpc_client:send(Call, Message) || Message <- Messages],
    ok = trevrpc_client:close_send(Call),
    {ok, Response} = trevrpc_client:recv(Call),
    {eof, Trailers} = trevrpc_client:recv(Call),
    {Response, Trailers}.

optimistic_stream_test(Env) ->
    Channel = compressed_channel(Env),
    {Response, Trailers} = upload(Channel, ?STREAM_CLIENT_STREAM, eight()),
    ?assertEqual(iolist_to_binary(eight()), Response),
    %% Optimistic from the first call: the context starts at the third
    %% request, without waiting for the answer.
    ?assertEqual(<<"6">>, maps:get(<<"x-stream">>, Trailers)),
    trevrpc_channel:close(Channel).

refused_stream_test(Env) ->
    Channel = compressed_channel(Env),
    Self = self(),
    %% The calls run in a process of their own, whose REQUEST offers are
    %% traced.
    Worker = spawn(fun() ->
        receive
            go ->
                Result =
                    try
                        refused_calls(Channel)
                    catch
                        Class:Reason:Stack -> {Class, Reason, Stack}
                    end,
                Self ! {done, self(), Result}
        end
    end),
    1 = erlang:trace(Worker, true, [call]),
    _ = erlang:trace_pattern({trevrpc_wire, encode_request, 1}, true, []),
    Worker ! go,
    Result =
        receive
            {done, Worker, Done} -> Done
        after 20000 -> timeout
        end,
    _ = erlang:trace_pattern({trevrpc_wire, encode_request, 1}, false, []),
    ?assertEqual(ok, Result),
    Delivered = erlang:trace_delivered(Worker),
    receive
        {trace_delivered, Worker, Delivered} -> ok
    end,
    %% The refused call, its replay, the bidi call, the last upload.
    ?assertEqual([optimistic, enabled, enabled, optimistic], offers(Worker)),
    trevrpc_channel:close(Channel).

refused_calls(Channel) ->
    %% ?CLIENT_STREAM does not allow stream compression, so the server
    %% refuses the optimistic call and the client replays it: every request
    %% arrives once.
    {Response, _} = upload(Channel, ?CLIENT_STREAM, eight()),
    ?assertEqual(<<(iolist_to_binary(eight()))/binary, ":8">>, Response),
    %% Not optimistic any more: a bidi call compresses once its answer
    %% arrives, which the first echo brings.
    {ok, Call} = trevrpc_client:bidi(Channel, ?STREAM_BIDI, stream_opts()),
    [
        begin
            ok = trevrpc_client:send(Call, Message),
            {ok, Message} = trevrpc_client:recv(Call)
        end
     || Message <- eight()
    ],
    ok = trevrpc_client:close_send(Call),
    ?assertEqual(<<"6">>, stream_count(trevrpc_client:recv(Call))),
    %% That answer made the connection's calls optimistic again.
    {_, Trailers} = upload(Channel, ?STREAM_CLIENT_STREAM, eight()),
    ?assertEqual(<<"6">>, maps:get(<<"x-stream">>, Trailers)),
    ok.

%% Neither side stream-compresses a droppable direction, whatever its peer
%% offers or its route allows, while per-message compression still applies.
droppable_stream_test(Env) ->
    Channel = compressed_channel(Env),
    %% The client's schema: a droppable request direction is not offered,
    %% and so no request is a ZSTD_STREAM_MESSAGE, where a reliable one is.
    Droppable = (stream_opts())#{delivery => #{requests => droppable}},
    Upload = fun(Opts) ->
        {ok, Call} = trevrpc_client:client_stream(Channel, ?STREAM_CLIENT_STREAM, Opts),
        [ok = trevrpc_client:send(Call, Message) || Message <- eight()],
        ok = trevrpc_client:close_send(Call),
        {ok, Response} = trevrpc_client:recv(Call),
        {eof, Trailers} = trevrpc_client:recv(Call),
        {Response, Trailers}
    end,
    {Offers, [Reliable, Dropped, ResponsesOnly]} = traced_offers(fun() ->
        [
            Upload(stream_opts()),
            Upload(Droppable),
            %% A direction that does not stream has no say: the requests
            %% still compress.
            Upload((stream_opts())#{delivery => #{responses => droppable}})
        ]
    end),
    ?assertEqual([optimistic, none, optimistic], Offers),
    ?assertEqual(<<"6">>, maps:get(<<"x-stream">>, element(2, Reliable))),
    ?assertEqual(<<"0">>, maps:get(<<"x-stream">>, element(2, Dropped))),
    ?assertEqual(<<"6">>, maps:get(<<"x-stream">>, element(2, ResponsesOnly))),
    ?assertEqual(iolist_to_binary(eight()), element(1, Dropped)),
    %% Messages still compress one by one, with the dictionary.
    ?assertEqual(<<"8">>, maps:get(<<"x-dictionary">>, element(2, Dropped))),
    %% The server's schema: it answers no offer for a droppable direction,
    %% and refuses an optimistic call, whose first requests would be
    %% compressed with a context it does not have.
    Messages = [trevrpc_frame:encode(message, Message) || Message <- eight()],
    Request = fun(Offer) ->
        request(#{
            method => ?DROPPABLE_CLIENT_STREAM,
            kind => client_streaming,
            stream_compression => Offer
        })
    end,
    ?assertMatch(
        [{message, _}, {status, #{code := ok, metadata := #{<<"x-stream">> := <<"0">>}}}],
        raw_frames(Channel, [Request(enabled) | Messages])
    ),
    ?assertMatch(
        [{status, #{code := resource_exhausted}}],
        raw_frames(Channel, [Request(optimistic) | Messages])
    ),
    trevrpc_channel:close(Channel).

%% The `stream_compression` offers that the calls of `Fun`, which runs in a
%% process of its own, made, and its result.
traced_offers(Fun) ->
    Self = self(),
    Worker = spawn(fun() ->
        receive
            go -> Self ! {done, self(), Fun()}
        end
    end),
    1 = erlang:trace(Worker, true, [call]),
    _ = erlang:trace_pattern({trevrpc_wire, encode_request, 1}, true, []),
    Worker ! go,
    Result =
        receive
            {done, Worker, Done} -> Done
        after 20000 -> erlang:error(timeout)
        end,
    _ = erlang:trace_pattern({trevrpc_wire, encode_request, 1}, false, []),
    Delivered = erlang:trace_delivered(Worker),
    receive
        {trace_delivered, Worker, Delivered} -> ok
    end,
    {offers(Worker), Result}.

offers(Pid) ->
    receive
        {trace, Pid, call, {trevrpc_wire, encode_request, [#{stream_compression := Offer}]}} ->
            [Offer | offers(Pid)]
    after 0 -> []
    end.

channel_memory_test(#{credentials := Credentials, server := Server}) ->
    %% Room for one upload's compressing context and one chunk of copies.
    {ok, Channel} = trevrpc_channel:start(
        (ports(Server))#{
            host => {127, 0, 0, 1},
            transport => maps:get(transport, Credentials),
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials),
            compression => maps:get(compression, Credentials),
            stream_compression_memory => trevrpc_zstd_stream:encoder_cost() + 65536
        }
    ),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    %% Each upload gets the room, so each finished one gave it back.
    [
        ?assertEqual(
            <<"6">>,
            maps:get(<<"x-stream">>, element(2, upload(Channel, ?STREAM_CLIENT_STREAM, eight())))
        )
     || _ <- lists:seq(1, 3)
    ],
    trevrpc_channel:close(Channel).

stream_responses_test(Env) ->
    Channel = compressed_channel(Env),
    %% The handler splits its request on colons.
    Message = binary:copy(<<"service search region us-east-1 ">>, 4),
    Request = <<"8:", Message/binary>>,
    {ok, Call} = trevrpc_client:server_stream(
        Channel, ?STREAM_SERVER_STREAM, Request, stream_opts()
    ),
    [?assertEqual({ok, Message}, trevrpc_client:recv(Call)) || _ <- lists:seq(1, 8)],
    ?assertMatch({eof, _}, trevrpc_client:recv(Call)),
    %% On the wire: two per-message frames, then the stream's context.
    Frames = raw_frames(Channel, [
        request(#{
            method => ?STREAM_SERVER_STREAM,
            kind => server_streaming,
            stream_compression => enabled
        }),
        trevrpc_frame:encode(message, Request)
    ]),
    ?assertMatch(
        [{message, _}, {message, _} | _], [F || {T, _} = F <- Frames, T =/= status]
    ),
    ?assertEqual(6, length([P || {zstd_stream_message, P} <- Frames])),
    %% Without an offer, nothing is stream-compressed.
    Plain = raw_frames(Channel, [
        request(#{method => ?STREAM_SERVER_STREAM, kind => server_streaming}),
        trevrpc_frame:encode(message, Request)
    ]),
    ?assertEqual([], [P || {zstd_stream_message, P} <- Plain]),
    trevrpc_channel:close(Channel).

golden_stream_test(Env) ->
    Channel = compressed_channel(Env),
    Vectors = trevrpc_zstd_tests:vectors(),
    Chunks = [
        trevrpc_frame:encode(zstd_stream_message, maps:get(K, Vectors))
     || I <- lists:seq(0, 3), K <- [<<"stream.plain.", (integer_to_binary(I))/binary, ".payload">>]
    ],
    Upload = request(#{
        method => ?STREAM_CLIENT_STREAM, kind => client_streaming, stream_compression => enabled
    }),
    ?assertMatch(
        [
            {answer, #{stream_compression := true}},
            {message, _},
            {status, #{code := ok, metadata := #{<<"x-stream">> := <<"4">>}}}
        ],
        raw_frames(Channel, [Upload | Chunks])
    ),
    ?assertMatch(
        [{answer, _}, {status, #{code := invalid_argument}}],
        raw_frames(Channel, [
            Upload,
            trevrpc_frame:encode(
                zstd_stream_message, maps:get(<<"stream_bad.checksum_flag.payload">>, Vectors)
            )
        ])
    ),
    %% An optimistic call is accepted at dispatch.
    ?assertMatch(
        [{answer, #{stream_compression := true}}, {message, _}, {status, #{code := ok}}],
        raw_frames(Channel, [
            request(#{
                method => ?STREAM_CLIENT_STREAM,
                kind => client_streaming,
                stream_compression => optimistic
            })
            | Chunks
        ])
    ),
    trevrpc_channel:close(Channel).

spent_budget_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{stream_compression_memory => 1000}),
    Channel = compressed_channel(#{credentials => Credentials, server => Server}),
    %% No room to decode: the optimistic call is refused and replayed, and
    %% the replay goes per message.
    {Response, Trailers} = upload(Channel, ?STREAM_CLIENT_STREAM, eight()),
    ?assertEqual(iolist_to_binary(eight()), Response),
    ?assertEqual(<<"0">>, maps:get(<<"x-stream">>, Trailers)),
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server).

stopped_call_memory_test(#{credentials := Credentials}) ->
    %% Room for one request stream's context at a time.
    Server = start_server(Credentials, #{
        stream_compression_memory => trevrpc_zstd_stream:decoder_cost()
    }),
    Channel = compressed_channel(#{credentials => Credentials, server => Server}),
    %% A call that holds the context past its deadline is stopped.
    {ok, Call} = trevrpc_client:bidi(Channel, ?STREAM_BIDI, (stream_opts())#{timeout => 300}),
    ?assertMatch({error, #{code := deadline_exceeded}}, trevrpc_client:recv(Call)),
    %% Each call after it gets the context, so each gave it back.
    [
        ?assertEqual(
            <<"6">>,
            maps:get(<<"x-stream">>, element(2, upload(Channel, ?STREAM_CLIENT_STREAM, eight())))
        )
     || _ <- lists:seq(1, 3)
    ],
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server).

copy_cap_test(Env) ->
    Channel = compressed_channel(Env),
    {ok, Call} = trevrpc_client:client_stream(Channel, ?STREAM_CLIENT_STREAM, stream_opts()),
    %% The answer is held back, so the call keeps every request it sends.
    Answer = take_stream_data(Call),
    Big = binary:copy(<<"x">>, 600000),
    ok = trevrpc_client:send(Call, Big),
    %% Keeping another would pass 1 MiB: the send waits for the answer. A
    %% helper hands the answer over once the send blocks waiting for it.
    Self = self(),
    Ref = call_ref(Call),
    Helper = spawn(fun() ->
        await_blocked(Self, {trevrpc_stream, peek, 2}),
        %% Announced first: messages from one process arrive in order, and
        %% the waiting send takes only the answer.
        Self ! {answered, self()},
        Self ! {trevrpc_stream, Ref, Answer}
    end),
    ok = trevrpc_client:send(Call, Big),
    %% The send returned only after the helper saw it wait.
    receive
        {answered, Helper} -> ok
    after 0 ->
        exit(Helper, kill),
        error(send_did_not_wait)
    end,
    ok = trevrpc_client:close_send(Call),
    ?assertEqual({ok, <<Big/binary, Big/binary>>}, trevrpc_client:recv(Call)),
    ?assertMatch({eof, _}, trevrpc_client:recv(Call)),
    trevrpc_channel:close(Channel).

%% Waits until `Pid` is blocked in a receive inside `Function`.
await_blocked(Pid, Function) ->
    case erlang:process_info(Pid, [status, current_function]) of
        [{status, waiting}, {current_function, Function}] ->
            ok;
        _ ->
            erlang:yield(),
            await_blocked(Pid, Function)
    end.

optimistic_order_test(Env) ->
    Channel = compressed_channel(Env),
    {ok, Call} = trevrpc_client:client_stream(Channel, ?STREAM_CLIENT_STREAM, stream_opts()),
    %% The ANSWER the server sends at dispatch is replaced with HEADERS.
    {data, _Answer, false} = take_stream_data(Call),
    Headers = iolist_to_binary(
        trevrpc_frame:encode(headers, trevrpc_wire:encode_headers(#{metadata => #{}}))
    ),
    self() ! {trevrpc_stream, call_ref(Call), {data, Headers, false}},
    ?assertMatch(
        {error, #{
            code := internal, message := <<"optimistic call answered with HEADERS before ANSWER">>
        }},
        trevrpc_client:send(Call, small())
    ),
    trevrpc_channel:close(Channel).

invalid_settings_test(#{credentials := Credentials, server := Server}) ->
    Invalid = #{dictionaries => [#{data => <<"not a dictionary">>}]},
    ?assertMatch(
        {error, #{code := invalid_argument}},
        trevrpc_channel:connect(
            (ports(Server))#{host => {127, 0, 0, 1}, compression => Invalid}, 1000
        )
    ),
    ?assertMatch(
        {error, {compression, _}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            routes => routes(),
            compression => Invalid
        })
    ),
    ?assertMatch(
        {error, {route, ?PLAIN, {invalid_compression, everything}}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            routes => #{
                ?PLAIN => #{
                    kind => unary, handler => fun counted_unary/2, compression => everything
                }
            }
        })
    ).

%%% Servers of their own

limits_test_() ->
    [{atom_to_list(Transport), limits(Transport)} || Transport <- [quic, tcp]].

limits(Transport) ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            (trevrpc_test_tls:credentials())#{transport => Transport}
        end,
        fun(_) -> logger:set_primary_config(level, notice) end, fun(Credentials) ->
            [
                {timeout, 30, fun() -> stream_limit(Credentials) end},
                {timeout, 30, fun() -> frame_limit(Credentials) end},
                {timeout, 30, fun() -> initial_request_timeout(Credentials) end},
                {timeout, 60, fun() -> shutdown_and_reconnect(Credentials) end},
                {timeout, 60, fun() -> closed_connection_releases_slots(Credentials) end},
                {timeout, 60, fun() -> shutdown_waits_for_finishing_call(Credentials) end},
                {timeout, 120, fun() -> unread_uploads_keep_the_connection_window(Credentials) end},
                {timeout, 60, fun() -> unread_streams_share_the_connection_window(Credentials) end},
                {timeout, 30, fun() -> dead_connection_is_forgotten(Credentials) end}
            ] ++
                [
                    {timeout, 30, fun() -> orphan_stream_is_cancelled(Credentials) end}
                 || maps:get(transport, Credentials) =:= tcp
                ] ++
                [
                    {timeout, 60, fun() -> subscriptions(Credentials) end},
                    {timeout, 60, fun() -> stopped_handler_returns_credit(Credentials) end},
                    {timeout, 30, fun() -> untrusted_server(Credentials) end}
                ]
        end}.

%%% Stream idle timeouts and response stream limits

stream_limits_test_() ->
    [{atom_to_list(Transport), stream_limits(Transport)} || Transport <- [quic, tcp]].

%% A server with a stream idle timeout of a second, ten times as long as
%% the gaps of the streams that must outlast it.
stream_limits(Transport) ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
            Server = start_server(Credentials, #{stream_idle_timeout => 1000}),
            #{credentials => Credentials, server => Server, channel => connect(Credentials, Server)}
        end,
        fun cleanup/1, fun(Env) ->
            [
                {Name, {timeout, 30, fun() -> Test(Env) end}}
             || {Name, Test} <- [
                    {"a quiet request stream ends the call", fun quiet_requests_test/1},
                    {"a bidirectional handler waiting for a quiet client gets the status",
                        fun quiet_bidi_test/1},
                    {"a quiet handler ends the call", fun quiet_handler_test/1},
                    {"messages keep a stream from idling", fun busy_streams_test/1},
                    {"requests keep a bidirectional handler from idling",
                        fun gathering_handler_test/1},
                    {"a write waiting for flow control is not idle", fun blocked_write_test/1},
                    {"response message limit", fun response_messages_test/1},
                    {"response body limit", fun response_body_test/1},
                    {"client stream idle timeout", fun client_idle_test/1}
                ]
            ]
        end}.

-define(IDLE(Side), #{code := unavailable, message := <<Side, " stream idle timeout">>}).

%% A client-streaming handler waiting for a request that does not come
%% gets an `unavailable` status, which ends the call.
quiet_requests_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, #{timeout => 10000}),
    ok = trevrpc_client:send(Call, <<"a">>),
    Started = erlang:monotonic_time(millisecond),
    ?assertMatch({error, ?IDLE("request")}, trevrpc_client:recv(Call)),
    ?assert(erlang:monotonic_time(millisecond) - Started >= 900).

%% So does a bidirectional one: the response side does not count the wait
%% for a request, which the request side bounds, so the handler is not
%% stopped, and ends the call with the status recv/1 returned.
quiet_bidi_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 10000}),
    ok = trevrpc_client:send(Call, <<"a">>),
    ?assertEqual({ok, <<"a">>}, trevrpc_client:recv(Call)),
    ?assertMatch({error, ?IDLE("request")}, trevrpc_client:recv(Call)).

%% A handler that sends nothing is stopped, whatever it waits for.
quiet_handler_test(#{channel := Channel}) ->
    register(trevrpc_e2e_parked, self()),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{timeout => 10000}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        ?assertMatch({error, ?IDLE("response")}, trevrpc_client:recv(Call)),
        receive
            {'DOWN', Monitor, process, Handler, Reason} -> ?assertEqual(killed, Reason)
        after 5000 -> error(handler_alive)
        end
    after
        unregister(trevrpc_e2e_parked)
    end.

%% A stream whose messages come within the timeout runs past it, on the
%% response side and on the request side.
busy_streams_test(#{channel := Channel}) ->
    {ok, Ticks} = trevrpc_client:server_stream(Channel, ?TICK, <<"15:100">>, #{timeout => 10000}),
    ?assertEqual(lists:duplicate(15, {ok, <<"tick">>}) ++ [{eof, #{}}], recv_all(Ticks)),
    {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, #{timeout => 10000}),
    send_every(Call, 100, 15),
    ?assertEqual({ok, <<"aaaaaaaaaaaaaaa:15">>}, trevrpc_client:close_and_recv(Call)).

%% A bidirectional handler that answers only once the requests ended is not
%% idle while they keep coming.
gathering_handler_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?GATHER, #{timeout => 10000}),
    send_every(Call, 300, 5),
    ok = trevrpc_client:close_send(Call),
    ?assertEqual([{ok, <<"aaaaa">>}, {eof, #{}}], recv_all(Call)).

send_every(Call, Interval, Count) ->
    lists:foreach(
        fun(_) ->
            timer:sleep(Interval),
            ok = trevrpc_client:send(Call, <<"a">>)
        end,
        lists:seq(1, Count)
    ).

%% A handler whose responses wait for a client that does not read them is
%% not idle: the call goes on once the client reads.
blocked_write_test(#{channel := Channel}) ->
    Message = binary:copy(<<0>>, 1048576),
    {ok, Call} = trevrpc_client:server_stream(
        Channel, ?SERVER_STREAM, <<"20:", Message/binary>>, #{timeout => 20000}
    ),
    timer:sleep(2500),
    Sizes = [
        case Received of
            {ok, Response} -> {ok, byte_size(Response)};
            End -> End
        end
     || Received <- recv_all(Call)
    ],
    ?assertEqual(lists:duplicate(20, {ok, byte_size(Message)}) ++ [{eof, #{}}], Sizes).

response_messages_test(#{channel := Channel}) ->
    Opts = #{timeout => 5000, max_response_messages => 3},
    {ok, Exact} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"3:s">>, Opts),
    ?assertEqual(lists:duplicate(3, {ok, <<"s">>}) ++ [{eof, #{}}], recv_all(Exact)),
    {ok, Over} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"5:s">>, Opts),
    ?assertEqual(
        lists:duplicate(3, {ok, <<"s">>}) ++
            [
                {error, #{
                    code => resource_exhausted,
                    message => <<"response stream exceeded maximum of 3 messages">>
                }}
            ],
        recv_all(Over)
    ),
    %% A unary call's single response counts too.
    ?assertMatch(
        {error, #{code := resource_exhausted}},
        trevrpc_client:unary(Channel, ?UNARY, <<"u">>, #{max_response_messages => 0})
    ).

%% Bytes count decompressed; the byte past the most ends the call.
response_body_test(#{channel := Channel}) ->
    Opts = #{timeout => 5000, max_response_stream_body_size => 10},
    {ok, Exact} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"2:abcde">>, Opts),
    ?assertEqual([{ok, <<"abcde">>}, {ok, <<"abcde">>}, {eof, #{}}], recv_all(Exact)),
    {ok, Over} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"3:abcd">>, Opts),
    ?assertEqual(
        [
            {ok, <<"abcd">>},
            {ok, <<"abcd">>},
            {error, #{
                code => resource_exhausted,
                message => <<"response stream exceeded maximum body size of 10 bytes">>
            }}
        ],
        recv_all(Over)
    ).

%% The client's own idle timeout, on a server without one; it cancels the
%% call. The waits of recv/2 since the last frame count towards it
%% together: two waits that end 1.5 s before it time out, and a third
%% shorter than the timeout reaches it, which it would not if each wait
%% started the timeout again. Only the first two depend on timing: they
%% fail only if they run 1.5 s late between them.
client_idle_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{stream_idle_timeout => 3000}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        ?assertEqual(timeout, trevrpc_client:recv(Call, 750)),
        ?assertEqual(timeout, trevrpc_client:recv(Call, 750)),
        ?assertMatch({error, ?IDLE("response")}, trevrpc_client:recv(Call, 2900)),
        receive
            {'DOWN', Monitor, process, Handler, Reason} -> ?assertEqual(killed, Reason)
        after 5000 -> error(handler_alive)
        end,
        ?assertMatch(
            {error, ?IDLE("response")},
            trevrpc_client:unary(Channel, ?SLEEP, <<>>, #{stream_idle_timeout => 100})
        ),
        %% Frames reset it: a 2.5 s wait after a frame stays within it,
        %% which it would not if the timeout went on from the 750 ms wait
        %% before the frame. Whether a wait times out or idles compares
        %% the two deadlines, not when the wait ends, so only the echo of
        %% "b" depends on timing: it fails only if it comes 2.25 s late.
        %% The echo of "a" reads the headers first, so that the timeout
        %% starts with the 750 ms wait.
        {ok, Echo} = trevrpc_client:bidi(Channel, ?BIDI, #{stream_idle_timeout => 3000}),
        ok = trevrpc_client:send(Echo, <<"a">>),
        ?assertEqual({ok, <<"a">>}, trevrpc_client:recv(Echo)),
        ?assertEqual(timeout, trevrpc_client:recv(Echo, 750)),
        ok = trevrpc_client:send(Echo, <<"b">>),
        ?assertEqual({ok, <<"b">>}, trevrpc_client:recv(Echo)),
        ?assertEqual(timeout, trevrpc_client:recv(Echo, 2500)),
        ok = trevrpc_client:close_send(Echo),
        ?assertEqual([{eof, #{}}], recv_all(Echo))
    after
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A caller that remembers a connection that died opens no stream on it:
%% the channel opens one on its next connection, which the caller then
%% remembers.
dead_connection_is_forgotten(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"d">>, #{})),
        {1, _, [{1, Transport}], _, _} = get({trevrpc_channel, Channel}),
        exit(trevrpc_transport:pid(Transport), kill),
        await_state(Channel, connecting),
        await_state(Channel, {ready, 2}),
        ?assertMatch({ok, <<"d">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"d">>, #{})),
        ?assertMatch({2, _, _, _, _}, get({trevrpc_channel, Channel}))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A caller that exits between opening its stream and registering it
%% leaves the stream to the channel: the server, which hears of it from a
%% later stream, ends it once its REQUEST does not come, and the channel,
%% which knows no call for it, cancels it. Over QMux, whose server opens
%% the streams below the one it hears of; erlang_quic does not report
%% those, so a QUIC server holds nothing for the stream.
orphan_stream_is_cancelled(Credentials) ->
    Server = start_server(Credentials, #{initial_request_timeout => 200}),
    Channel = connect(Credentials, Server),
    Self = self(),
    try
        _ = spawn_link(fun() ->
            ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"o">>, #{})),
            {_, _, [{1, Transport}], _, _} = get({trevrpc_channel, Channel}),
            Self ! {orphan, trevrpc_transport:open_stream(Transport)}
        end),
        Orphan =
            receive
                {orphan, {ok, Id}} -> Id
            after 5000 -> error(no_orphan)
            end,
        _ = erlang:trace_pattern({trevrpc_transport, reset_stream, 3}, true, [local]),
        1 = erlang:trace(Channel, true, [call]),
        ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"o">>, #{})),
        receive
            {trace, Channel, call, {trevrpc_transport, reset_stream, [_, Orphan, _]}} -> ok
        after 5000 -> error(not_cancelled)
        end
    after
        _ = erlang:trace_pattern({trevrpc_transport, reset_stream, 3}, false, [local]),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

stream_limit(Credentials) ->
    Server = start_server(Credentials, #{max_streams_per_connection => 2}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    try
        {ok, _A} = trevrpc_client:bidi(Channel, ?PARK, #{}),
        {ok, _B} = trevrpc_client:bidi(Channel, ?PARK, #{}),
        [
            receive
                {parked, _} -> ok
            after 5000 -> error(not_parked)
            end
         || _ <- [a, b]
        ],
        ?assertEqual(
            {error, #{code => unavailable, message => <<"too many concurrent RPCs">>}},
            trevrpc_client:unary(Channel, ?UNARY, <<"x">>, #{timeout => 5000})
        )
    after
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

frame_limit(Credentials) ->
    Server = start_server(Credentials, #{max_frame_size => 1024}),
    Channel = connect(Credentials, Server),
    try
        ?assertMatch(
            {ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, binary:copy(<<"x">>, 1024), #{})
        ),
        ?assertEqual(
            {error, #{
                code => resource_exhausted, message => <<"frame length 1025 exceeds maximum 1024">>
            }},
            trevrpc_client:unary(Channel, ?UNARY, binary:copy(<<"x">>, 1025), #{timeout => 5000})
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

initial_request_timeout(Credentials) ->
    Server = start_server(Credentials, #{initial_request_timeout => 200}),
    Channel = connect(Credentials, Server),
    try
        %% Half a REQUEST frame.
        <<Half:3/binary, _/binary>> = iolist_to_binary(request(#{method => ?UNARY})),
        ?assertMatch(
            #{code := deadline_exceeded, message := <<"initial request frame timeout">>},
            raw(Channel, Half, false)
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A call in flight when the server shuts down sees its stream reset; the
%% channel fails calls while reconnecting, then reconnects to the next
%% server on the same port.
shutdown_and_reconnect(Credentials) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 500}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
        receive
            {parked, _} -> ok
        after 5000 -> error(not_parked)
        end,
        Ports = ports(Server),
        ok = trevrpc_server:stop(Server),
        ?assertMatch({error, #{code := unavailable}}, trevrpc_client:recv(Call)),
        %% Once the channel noticed the server is gone, calls fail at once.
        await_state(Channel, connecting),
        ?assertEqual(
            {error, #{code => unavailable, message => <<"channel is reconnecting">>}},
            trevrpc_client:unary(Channel, ?UNARY, <<>>, #{timeout => 1000})
        ),
        Server2 = start_server(Credentials, Ports),
        try
            await_state(Channel, {ready, 2}),
            ?assertEqual(2, trevrpc_channel:generation(Channel)),
            ?assertMatch(
                {ok, <<"again">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"again">>, #{})
            )
        after
            trevrpc_server:stop(Server2)
        end
    after
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel)
    end.

await_state(Channel, State) ->
    receive
        {trevrpc_channel, Channel, State} -> ok
    after 30000 -> error({not_in_state, State})
    end.

%% A connection that closes with a call in flight gives the call's slot in
%% the server's request limit back.
closed_connection_releases_slots(Credentials) ->
    Server = start_server(Credentials, #{max_concurrent_requests => 1}),
    register(trevrpc_e2e_parked, self()),
    try
        First = connect(Credentials, Server),
        {ok, _Call} = trevrpc_client:bidi(First, ?PARK, #{}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        trevrpc_channel:close(First),
        %% The connection releases the slot before it stops the handler.
        receive
            {'DOWN', Monitor, process, Handler, _} -> ok
        after 10000 -> error(handler_alive)
        end,
        Second = connect(Credentials, Server),
        try
            ?assertMatch(
                {ok, <<"x">>, _}, trevrpc_client:unary(Second, ?UNARY, <<"x">>, #{timeout => 5000})
            )
        after
            trevrpc_channel:close(Second)
        end
    after
        unregister(trevrpc_e2e_parked),
        trevrpc_server:stop(Server)
    end.

%% Shutdown closes a connection as soon as its last call ends, including one
%% that was already writing its end when shutdown started.
shutdown_waits_for_finishing_call(Credentials) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 10000}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    try
        {ok, _Call} = trevrpc_client:bidi(Channel, ?HOLD, #{}),
        Handler =
            receive
                {held, Pid} -> Pid
            after 5000 -> error(not_held)
            end,
        {links, [Conn]} = process_info(Handler, links),
        %% The connection takes the handler's finish request before the
        %% shutdown: suspended, it queues both in that order.
        ok = sys:suspend(Conn),
        1 = erlang:trace(Handler, true, [send]),
        Handler ! go,
        receive
            {trace, Handler, send, {'$gen_call', _, {finish, _, _, _}}, Conn} -> ok
        after 5000 -> error(no_finish)
        end,
        1 = erlang:trace(Server, true, [send]),
        Self = self(),
        spawn_link(fun() ->
            Started = erlang:monotonic_time(millisecond),
            ok = trevrpc_server:stop(Server),
            Self ! {stopped, erlang:monotonic_time(millisecond) - Started}
        end),
        receive
            {trace, Server, send, {'$gen_cast', shutdown}, Conn} -> ok
        after 5000 -> error(no_shutdown)
        end,
        ok = sys:resume(Conn),
        receive
            {stopped, Elapsed} -> ?assert(Elapsed < 5000)
        after 20000 -> error(shutdown_stalled)
        end
    after
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel)
    end.

%% Request data the server never reads gives its connection credit back:
%% after more of it than the 16 MiB connection window, the connection still
%% carries a 1 MiB call. Each upload's server answers after the first
%% message, while the rest is still arriving. The client finishes its
%% upload first, so its end can go out ahead of most of the data, and the
%% reset that answers the server's STOP_SENDING has to keep the final size
%% that end gave, or the server closes the connection.
unread_uploads_keep_the_connection_window(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    Chunk = binary:copy(<<"u">>, 1048576),
    Rejected = {error, #{code => failed_precondition, message => <<"rejected">>}},
    try
        [
            begin
                {ok, Call} = trevrpc_client:client_stream(Channel, ?REJECT, #{timeout => 10000}),
                _ = trevrpc_client:send(Call, <<"first">>),
                _ = trevrpc_client:send(Call, Chunk),
                _ = trevrpc_client:close_send(Call),
                ?assertEqual(Rejected, trevrpc_client:recv(Call))
            end
         || _ <- lists:seq(1, 20)
        ],
        Large = binary:copy(<<"x">>, 1048576),
        ?assertMatch(
            {ok, Large, _}, trevrpc_client:unary(Channel, ?UNARY, Large, #{timeout => 10000})
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% Requests that handlers leave unread count against the connection's
%% window, not only their streams': eight calls whose handlers hold them,
%% each sent 6 MiB, more than its 4 MiB stream window, get no more than
%% the 16 MiB connection window between them instead of all 48 MiB. A
%% native QUIC server holds its streams until their calls track them
%% (trevrpc_transport:hold_streams/1); a QMux session counts every stream
%% against the window from the start.
unread_streams_share_the_connection_window(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    Chunk = binary:copy(<<"w">>, 1 bsl 20),
    %% Every call starts before any sends much, so none waits for the
    %% connection window to send its REQUEST.
    Senders = [
        spawn(fun() ->
            {ok, Call} = trevrpc_client:bidi(Channel, ?HOLD, #{}),
            ok = trevrpc_client:send(Call, <<"first">>),
            receive
                go -> ok
            end,
            _ = [trevrpc_client:send(Call, Chunk) || _ <- lists:seq(1, 6)],
            timer:sleep(infinity)
        end)
     || _ <- lists:seq(1, 8)
    ],
    try
        _ = [
            receive
                {held, _Handler} -> ok
            after 5000 -> error(not_held)
            end
         || _ <- Senders
        ],
        %% #state{connections = #{Monitor => Pid}} of the server, and
        %% #state{transport} of the connection's owner.
        [Owner] = maps:values(element(5, sys:get_state(Server))),
        {Flow, Target} = flow_reader(element(2, sys:get_state(Owner))),
        _ = [Sender ! go || Sender <- Senders],
        Granted = window_held(Flow, Target, erlang:monotonic_time(millisecond) + 30000),
        ?assert(Granted > 4 bsl 20)
    after
        _ = [exit(Sender, kill) || Sender <- Senders],
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The connection credit the server granted once it received Target
%% bytes. Every read asserts the grant stays
%% within the connection window, and what the flow reader checks besides.
window_held(Flow, Target, Deadline) ->
    #{granted := Granted, received := Received} = Flow(),
    ?assert(Granted =< 17 bsl 20),
    case Received >= Target of
        true ->
            Granted;
        false ->
            erlang:monotonic_time(millisecond) < Deadline orelse
                error({not_received, Received, Target}),
            timer:sleep(5),
            window_held(Flow, Target, Deadline)
    end.

%% Reads a server connection's receive flow control, and how many bytes
%% must arrive before the grant shows whether unread bytes earned credit.
%%
%% erlang_quic keeps it in its connection state, and grants a window past
%% what it received, less what tracked streams did not consume, once less
%% than half the window is left: had it granted credit for the unread
%% bytes, its grant would be past the window once 8.5 MiB arrived.
%%
%% A QMux session tells it, and grants credit only for what its readers
%% consume. Its client may hold back the other streams once one used its
%% window and filled its send queue, so what arrives may be that one
%% window; the bytes consumed, which must stay those of the calls' first
%% messages, show it once a stream's window of unread data arrived.
flow_reader({qmux, Session, _Queue}) ->
    {
        fun() ->
            #{recv_max := Max, received := Received, consumed := Consumed} =
                qmux:flow(Session),
            ?assert(Consumed < 1 bsl 20),
            #{granted => Max, received => Received}
        end,
        4 bsl 20
    };
flow_reader({quic, Conn}) ->
    #{max_data_local := Granted, data_received := Received} = quic_state_fields(
        [max_data_local, data_received]
    ),
    {
        fun() ->
            case sys:get_state(Conn) of
                {_StateName, State} when is_tuple(State), element(1, State) =:= state ->
                    #{granted => element(Granted, State), received => element(Received, State)};
                {_StateName, State} when is_tuple(State) ->
                    error({unexpected_quic_state, element(1, State)});
                Other ->
                    error({unexpected_quic_state, Other})
            end
        end,
        17 bsl 19
    }.

%% The positions of fields of erlang_quic's connection state record, read
%% from the header that defines it, which needs quic.hrl's macros.
quic_state_fields(Fields) ->
    Dir = filename:join(
        os:getenv("TMPDIR", "/tmp"), "trevrpc-quic-state-" ++ os:getpid()
    ),
    ok = filelib:ensure_path(Dir),
    Wrapper = filename:join(Dir, "state.erl"),
    ok = file:write_file(Wrapper, [
        "-module(state).\n",
        "-include_lib(\"quic/include/quic.hrl\").\n",
        "-include_lib(\"quic/src/quic_connection_state.hrl\").\n"
    ]),
    Parsed = epp:parse_file(Wrapper, []),
    ok = file:del_dir_r(Dir),
    Forms =
        case Parsed of
            {ok, Parsed1} -> Parsed1;
            {error, Reason} -> error({quic_state_header, Reason})
        end,
    Names =
        case [Record || {attribute, _, record, {state, Record}} <- Forms] of
            [Record] -> [field_name(F) || F <- Record];
            [] -> error({quic_state_header, [Error || {error, Error} <- Forms]})
        end,
    Positions = maps:from_list(lists:zip(Names, lists:seq(2, length(Names) + 1))),
    maps:from_list([
        case Positions of
            #{Field := Position} -> {Field, Position};
            #{} -> error({missing_quic_field, Field})
        end
     || Field <- Fields
    ]).

field_name({typed_record_field, Field, _Type}) -> field_name(Field);
field_name({record_field, _, {atom, _, Name}}) -> Name;
field_name({record_field, _, {atom, _, Name}, _Default}) -> Name.

%% A handler that ends its call with requests routed to it unread gives
%% their credit back: its process consumes every byte of a 1 MiB request it
%% never read. (erlang_quic would also release it once the stream is gone,
%% but a peer may keep the stream open.)
stopped_handler_returns_credit(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    Chunk = binary:copy(<<"u">>, 1048576),
    try
        {ok, Call} = trevrpc_client:client_stream(Channel, ?STOP, #{timeout => 10000}),
        ok = trevrpc_client:send(Call, <<"first">>),
        Handler =
            receive
                {stopping, Pid} -> Pid
            after 5000 -> error(not_stopping)
            end,
        Monitor = monitor(process, Handler),
        1 = erlang:trace(Handler, true, ['receive', call]),
        _ = erlang:trace_pattern({trevrpc_transport, consume, 3}, true, []),
        ok = trevrpc_client:send(Call, Chunk),
        %% All of the request reached the handler's mailbox, unread.
        await_routed(Handler, byte_size(Chunk) + 5, 0),
        Handler ! go,
        ?assertMatch({error, #{code := failed_precondition}}, trevrpc_client:recv(Call)),
        receive
            {'DOWN', Monitor, process, Handler, _} -> ok
        after 5000 -> error(handler_alive)
        end,
        Delivered = erlang:trace_delivered(Handler),
        receive
            {trace_delivered, Handler, Delivered} -> ok
        end,
        ?assert(consumed(Handler, 0) >= byte_size(Chunk))
    after
        _ = erlang:trace_pattern({trevrpc_transport, consume, 3}, false, []),
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% Waits until data events of at least Bytes reached the process.
await_routed(_Pid, Bytes, Seen) when Seen >= Bytes ->
    ok;
await_routed(Pid, Bytes, Seen) ->
    receive
        {trace, Pid, 'receive', {trevrpc_stream, _, {data, Bin, _}}} ->
            await_routed(Pid, Bytes, Seen + byte_size(Bin))
    after 10000 -> error({routed, Seen})
    end.

%% The bytes the process returned with trevrpc_transport:consume/3.
consumed(Pid, Total) ->
    receive
        {trace, Pid, call, {trevrpc_transport, consume, [_, _, Bytes]}} ->
            consumed(Pid, Total + Bytes);
        {trace, Pid, 'receive', _} ->
            consumed(Pid, Total)
    after 0 -> Total
    end.

%% Subscribers get every change once, however often they subscribed, and a
%% last `closed`; an exited subscriber is forgotten and an unsubscribed one
%% gets nothing. A later call to the channel returns only after every state
%% message the channel sent before it, so an empty mailbox then means none
%% was sent.
subscriptions(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    ok = trevrpc_channel:subscribe(Channel),
    ok = trevrpc_channel:subscribe(Channel),
    await_state(Channel, {ready, 1}),
    await_state(Channel, {ready, 1}),
    %% The channel's own DOWN for the subscriber is in its queue once its
    %% 'receive' trace arrives, so a later sys:get_state is handled after it.
    1 = erlang:trace(Channel, true, ['receive']),
    {Subscriber, Monitor} = spawn_monitor(fun() -> ok = trevrpc_channel:subscribe(Channel) end),
    receive
        {'DOWN', Monitor, process, Subscriber, normal} -> ok
    after 5000 -> error(subscriber_alive)
    end,
    receive
        {trace, Channel, 'receive', {'DOWN', _, process, Subscriber, _}} -> ok
    after 5000 -> error(channel_not_told)
    end,
    1 = erlang:trace(Channel, false, ['receive']),
    Delivered = erlang:trace_delivered(Channel),
    receive
        {trace_delivered, Channel, Delivered} -> ok
    end,
    flush_traces(Channel),
    %% The channel forgets it: its pid is nowhere in the channel's state.
    ?assertNot(contains(sys:get_state(Channel), Subscriber)),
    Ports = ports(Server),
    ok = trevrpc_server:stop(Server),
    await_state(Channel, connecting),
    _ = trevrpc_channel:generation(Channel),
    ?assertEqual(none, next_state(Channel)),
    ok = trevrpc_channel:unsubscribe(Channel),
    Server2 = start_server(Credentials, Ports),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 30000),
        _ = trevrpc_channel:generation(Channel),
        ?assertEqual(none, next_state(Channel)),
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 2}),
        trevrpc_channel:close(Channel),
        await_state(Channel, closed)
    after
        trevrpc_server:stop(Server2)
    end.

flush_traces(Pid) ->
    receive
        {trace, Pid, _, _} -> flush_traces(Pid)
    after 0 -> ok
    end.

contains(Pid, Pid) -> true;
contains(Tuple, Pid) when is_tuple(Tuple) -> contains(tuple_to_list(Tuple), Pid);
contains(Map, Pid) when is_map(Map) -> contains(maps:to_list(Map), Pid);
contains([Head | Tail], Pid) -> contains(Head, Pid) orelse contains(Tail, Pid);
contains(_Term, _Pid) -> false.

next_state(Channel) ->
    receive
        {trevrpc_channel, Channel, State} -> State
    after 0 -> none
    end.

untrusted_server(Credentials) ->
    Server = start_server(Credentials, #{}),
    Other = trevrpc_test_tls:credentials(),
    try
        Channel = start_channel(Server, Credentials#{cacerts => maps:get(cacerts, Other)}),
        ?assertMatch(
            {error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Channel, 1000)
        ),
        trevrpc_channel:close(Channel)
    after
        trevrpc_server:stop(Server)
    end.

%%% QUIC listeners

listeners_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            trevrpc_test_tls:credentials()
        end,
        fun(Credentials) ->
            [
                {timeout, 30, fun() -> listeners_share_the_port(Credentials) end},
                {timeout, 30, fun() -> default_listeners(Credentials) end},
                {timeout, 60, fun() -> calls_over_listeners(Credentials) end},
                fun() -> listeners_checked(Credentials) end,
                {timeout, 30, fun() -> port_in_use(Credentials) end}
            ]
        end}.

%% Every listener of the pool is on the server's port, which it was given
%% as 0: erlang_quic would bind each listener of a pool started on port 0
%% to a free port of its own, where no client would reach it.
listeners_share_the_port(Credentials) ->
    Server = start_server(Credentials, #{quic_listeners => 3}),
    try
        {ok, Port} = trevrpc_server:port(Server),
        {_Name, Sup} = quic_listener(Server),
        Listeners = quic_listener_sup:get_listeners(Sup),
        ?assertEqual([Port, Port, Port], [quic_listener:get_port(L) || L <- Listeners])
    after
        trevrpc_server:stop(Server)
    end.

%% Without the option, the server runs 4 listeners, at most one per
%% scheduler, where erlang_quic runs connections on OTP's `socket` module,
%% and 1 on `gen_udp`.
default_listeners(Credentials) ->
    Expected =
        case quic_socket:detect_capabilities() of
            #{backend := socket} -> min(4, erlang:system_info(schedulers_online));
            #{} -> 1
        end,
    Server = start_server(Credentials, #{}),
    try
        {_Name, Sup} = quic_listener(Server),
        ?assertEqual(Expected, length(quic_listener_sup:get_listeners(Sup)))
    after
        trevrpc_server:stop(Server)
    end.

%% A server on the UDP port of a running one fails to start, whether either
%% runs one listener or a pool, rather than sharing the port and taking part
%% of the other's connections (#1208).
port_in_use(Credentials) ->
    _ = [port_in_use(Credentials, Listeners) || Listeners <- [1, 3]],
    ok.

port_in_use(Credentials, Listeners) ->
    Server = start_server(Credentials, #{quic_listeners => Listeners}),
    try
        {ok, Port} = trevrpc_server:port(Server),
        _ = [
            ?assertEqual(
                {error, eaddrinuse},
                trevrpc_server:start(#{
                    cert => maps:get(cert, Credentials),
                    key => maps:get(key, Credentials),
                    routes => routes(),
                    port => Port,
                    tcp => false,
                    quic_listeners => Second
                })
            )
         || Second <- [1, 3]
        ],
        ok
    after
        trevrpc_server:stop(Server)
    end.

%% A smoke test of the pool: clients on more connections than it has
%% listeners all get answers. Which listener a connection lands on is the
%% kernel's choice, and the listeners share one connection table, so this
%% doesn't check that the connections spread over them.
calls_over_listeners(Credentials) ->
    Server = start_server(Credentials, #{quic_listeners => 3}),
    try
        Channels = start_channels(Server, Credentials, 8, []),
        try
            _ = [ok = trevrpc_channel:wait_until_ready(Channel, 30000) || Channel <- Channels],
            _ = [
                ?assertMatch(
                    {ok, <<"hello">>, _},
                    trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
                )
             || Channel <- Channels
            ]
        after
            _ = [trevrpc_channel:close(Channel) || Channel <- Channels]
        end
    after
        trevrpc_server:stop(Server)
    end.

%% `N` channels to `Server`, closing the ones already started should one
%% fail to start.
start_channels(_Server, _Credentials, 0, Channels) ->
    Channels;
start_channels(Server, Credentials, N, Channels) ->
    try start_channel(Server, Credentials) of
        Channel -> start_channels(Server, Credentials, N - 1, [Channel | Channels])
    catch
        Class:Reason:Stacktrace ->
            _ = [trevrpc_channel:close(Channel) || Channel <- Channels],
            erlang:raise(Class, Reason, Stacktrace)
    end.

listeners_checked(Credentials) ->
    _ = [
        ?assertEqual(
            {error, {invalid_option, quic_listeners}},
            trevrpc_server:start(#{
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                routes => routes(),
                quic_listeners => N
            })
        )
     || N <- [0, -1, two, 1.5]
    ],
    ok.

%%% Address validation

address_validation_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            trevrpc_test_tls:credentials()
        end,
        fun(Credentials) ->
            [
                {timeout, 30, fun() -> retries_unvalidated_addresses(Credentials) end},
                {timeout, 60, fun() -> tokens_across_listeners(Credentials) end},
                {timeout, 30, fun() -> no_retry_by_default(Credentials) end},
                {timeout, 60, fun() -> retries_above_a_rate(Credentials) end},
                {timeout, 60, fun() -> rate_shared_across_listeners(Credentials) end},
                {timeout, 30, fun() -> validate_all_wins_over_rate(Credentials) end},
                fun() -> address_validation_checked(Credentials) end
            ]
        end}.

%% With `validate_all_addresses`, the server answers a client's first
%% Initial with a Retry, and the call goes through once the client sent it
%% back with the Retry's token. The next connection carries the NEW_TOKEN
%% token the first one got, which skips the Retry.
retries_unvalidated_addresses(Credentials) ->
    Server = start_server(Credentials, #{validate_all_addresses => true}),
    Relay = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(retry, relayed_call(Relay, Credentials)),
        ?assertEqual(initial, relayed_call(Relay, Credentials))
    after
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% A NEW_TOKEN token from one listener of the pool is accepted by the
%% others, and from another port of the address it was issued to: each
%% connection after the first comes from a new port, which the kernel
%% hashes to any of the listeners, and skips the Retry. With 3 listeners,
%% the 8 connections all land on the first one's listener in 1 run of
%% 6561.
tokens_across_listeners(Credentials) ->
    Server = start_server(Credentials, #{validate_all_addresses => true, quic_listeners => 3}),
    Relay = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(retry, relayed_call(Relay, Credentials)),
        _ = [
            begin
                ok = trevrpc_test_relay:rebind(Relay),
                ?assertEqual(initial, relayed_call(Relay, Credentials))
            end
         || _ <- lists:seq(1, 8)
        ],
        ok
    after
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

no_retry_by_default(Credentials) ->
    Server = start_server(Credentials, #{}),
    Relay = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(initial, relayed_call(Relay, Credentials))
    after
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% With `address_validation_rate => 1`, the first attempt goes through
%% with an Initial, and the next one, from another client, is answered with a
%% Retry. A client that holds a token from its first connection never
%% reaches the rate, so its second connection still gets an Initial. The
%% limiter's clock is frozen, so the bucket never refills, however long the
%% calls take.
retries_above_a_rate(Credentials) ->
    Server = start_server(Credentials, frozen_rate(#{address_validation_rate => 1})),
    First = trevrpc_test_relay:start(port(Server)),
    Second = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(initial, relayed_call(First, Credentials)),
        ?assertEqual(retry, relayed_call(Second, Credentials)),
        ?assertEqual(initial, relayed_call(First, Credentials))
    after
        trevrpc_test_relay:stop(First),
        trevrpc_test_relay:stop(Second),
        trevrpc_server:stop(Server)
    end.

%% The listeners of a pool take their attempts from one bucket: each
%% attempt after the first comes from a client of its own, which the kernel
%% hashes to any of the 3 listeners, and gets a Retry. With a bucket per
%% listener, the 6 would all hit the first one's in 1 run of 243.
rate_shared_across_listeners(Credentials) ->
    Server = start_server(
        Credentials, frozen_rate(#{address_validation_rate => 1, quic_listeners => 3})
    ),
    Relays = [trevrpc_test_relay:start(port(Server)) || _ <- lists:seq(1, 7)],
    try
        ?assertEqual(
            [initial | lists:duplicate(6, retry)],
            [relayed_call(Relay, Credentials) || Relay <- Relays]
        )
    after
        lists:foreach(fun trevrpc_test_relay:stop/1, Relays),
        trevrpc_server:stop(Server)
    end.

%% Server options whose rate limiter never sees time pass, so that a token
%% spent stays spent. The server takes `address_validation_clock` in test
%% builds only.
frozen_rate(Opts) ->
    Opts#{address_validation_clock => fun() -> 0 end}.

%% With both options, every attempt is asked, as in the Go server.
validate_all_wins_over_rate(Credentials) ->
    Server = start_server(Credentials, #{
        validate_all_addresses => true, address_validation_rate => 100
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(retry, relayed_call(Relay, Credentials))
    after
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

address_validation_checked(Credentials) ->
    _ = [
        ?assertEqual(
            {error, {invalid_option, Option}},
            trevrpc_server:start(#{
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                routes => routes(),
                Option => Value
            })
        )
     || {Option, Values} <- [
            {validate_all_addresses, [always, 1, <<"true">>]},
            {address_validation_rate, [0, -1, 1000000001, 1.5, infinity, <<"10">>]}
        ],
        Value <- Values
    ],
    %% The rates at both ends of the range are accepted.
    _ = [
        trevrpc_server:stop(start_server(Credentials, #{address_validation_rate => Rate}))
     || Rate <- [1, 1000000000]
    ],
    ok.

port(Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    Port.

%% Makes a unary call on a channel of its own through `Relay`, and returns
%% the type of the first Initial or Retry packet the server sent it.
relayed_call(Relay, Credentials) ->
    ok = trevrpc_test_relay:watch(Relay),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"hello">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
        )
    after
        trevrpc_channel:close(Channel)
    end,
    trevrpc_test_relay:seen(Relay).

%% A QUIC channel to the server through `Relay`.
relayed_channel(Relay, Credentials) ->
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => trevrpc_test_relay:port(Relay),
        transport => quic,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials),
        max_quic_connections => 1
    }),
    Channel.

%%% PROXY protocol

proxy_protocol_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            trevrpc_test_tls:credentials()
        end,
        fun(Credentials) ->
            V6 = <<16#2001:16, 16#db8:16, 0:80, 7:16, 0:128, 50000:16, 443:16>>,
            [
                {"a version 1 header names the client of a QMux connection", fun() ->
                    proxied_peer(
                        Credentials,
                        {<<"PROXY TCP4 192.0.2.1 127.0.0.1 51234 443\r\n">>, apart},
                        {{192, 0, 2, 1}, 51234}
                    )
                end},
                {"a version 1 header and the ClientHello in one segment", fun() ->
                    proxied_peer(
                        Credentials,
                        {<<"PROXY TCP4 192.0.2.1 127.0.0.1 51234 443\r\n">>, together},
                        {{192, 0, 2, 1}, 51234}
                    )
                end},
                {"a version 2 header names an IPv6 client", fun() ->
                    proxied_peer(
                        Credentials,
                        {proxy_v2(1, 16#21, V6), together},
                        {{16#2001, 16#db8, 0, 0, 0, 0, 0, 7}, 50000}
                    )
                end},
                {"a LOCAL header leaves the proxy's address", fun() ->
                    proxied_peer(Credentials, {proxy_v2(0, 0, <<>>), apart}, proxy)
                end},
                {"a header names the client of an HTTP/2 request", fun() ->
                    proxied_http_peer(Credentials)
                end},
                {"a trusted proxy's connection without a header is closed", fun() ->
                    missing_proxy_header(Credentials)
                end},
                {"other peers are never read for a header", fun() ->
                    untrusted_peer(Credentials)
                end},
                fun() -> trusted_tcp_proxies_checked(Credentials) end,
                {"a UDP header names the client of a QUIC connection", fun() ->
                    udp_proxied_peer(
                        Credentials,
                        proxy_v2(1, 16#12, <<192, 0, 2, 1, 127, 0, 0, 1, 51234:16, 443:16>>),
                        {{192, 0, 2, 1}, 51234}
                    )
                end},
                {"a UDP header names an IPv6 client", fun() ->
                    udp_proxied_peer(
                        Credentials,
                        proxy_v2(1, 16#22, V6),
                        {{16#2001, 16#db8, 0, 0, 0, 0, 0, 7}, 50000}
                    )
                end},
                {"a UDP LOCAL header leaves the proxy's address", fun() ->
                    udp_proxied_peer(Credentials, proxy_v2(0, 0, <<>>), proxy)
                end},
                {"a header names the client of an HTTP/3 request", fun() ->
                    udp_proxied_http3_peer(Credentials)
                end},
                {"a trusted UDP proxy's datagrams without a header are dropped", fun() ->
                    udp_missing_proxy_header(Credentials)
                end},
                {"UDP peers outside the trusted networks are never read for a header", fun() ->
                    udp_untrusted_peer(Credentials)
                end},
                {"a proxied connection moves a large request through the headers", fun() ->
                    udp_proxied_large_call(Credentials)
                end},
                {"a header forged later does not move a connection to another client", fun() ->
                    udp_forged_header_keeps_peer(Credentials)
                end},
                {"a header forged later does not move an HTTP/3 connection", fun() ->
                    udp_forged_header_keeps_http3_peer(Credentials)
                end},
                {"a dual-stack socket's IPv4 proxies name their clients", fun() ->
                    udp_dual_stack_peer(Credentials)
                end},
                {"the server's timer forgets the addresses of quiet UDP proxies", fun() ->
                    udp_clients_swept(Credentials)
                end},
                fun() -> trusted_udp_proxies_checked(Credentials) end
            ]
        end}.

proxy_v2(Command, Family, Block) ->
    <<"\r\n\r\n\0\r\nQUIT\n", 2:4, Command:4, Family, (byte_size(Block)):16, Block/binary>>.

%% An authorizer that sends the test each call's peer.
peer_reporter() ->
    Test = self(),
    fun(#{peer := Peer}) ->
        Test ! {peer, Peer},
        ok
    end.

reported_peer() ->
    receive
        {peer, Peer} -> Peer
    after 5000 -> error(no_peer)
    end.

%% A QMux call through a proxy that sends `Header` gets the client `Peer`
%% the header names, or with `proxy` the proxy's own address.
proxied_peer(Credentials, Header, Peer) ->
    Server = start_server(Credentials, #{
        trusted_tcp_proxies => [<<"127.0.0.0/8">>], authorizer => peer_reporter()
    }),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Proxy = tcp_proxy(TcpPort, Header),
    Channel = tcp_channel(Server, tcp_proxy_port(Proxy), Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch({ok, <<"hello">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{})),
        case Peer of
            proxy -> ?assertMatch({{127, 0, 0, 1}, _}, reported_peer());
            _ -> ?assertEqual(Peer, reported_peer())
        end
    after
        trevrpc_channel:close(Channel),
        tcp_proxy_stop(Proxy),
        trevrpc_server:stop(Server)
    end.

%% The HTTP fallback, over HTTP/2, gets the client the header names too.
proxied_http_peer(Credentials) ->
    Test = self(),
    Fallback = fun(Request) -> Test ! {peer, trevrpc_http_request:peer(Request)} end,
    Server = start_server(Credentials, #{
        trusted_tcp_proxies => [{{127, 0, 0, 0}, 8}], http_fallback => Fallback
    }),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Proxy = tcp_proxy(TcpPort, {<<"PROXY TCP4 198.51.100.9 127.0.0.1 40000 443\r\n">>, apart}),
    Client = trevrpc_test_http:connect(h2, tcp_proxy_port(Proxy)),
    try
        {Status, _, _} = trevrpc_test_http:exchange(
            Client, trevrpc_test_http:request(<<"GET">>, <<"/">>, []), <<>>
        ),
        ?assertEqual(204, Status),
        ?assertEqual({{198, 51, 100, 9}, 40000}, reported_peer())
    after
        trevrpc_test_http:close(Client),
        tcp_proxy_stop(Proxy),
        trevrpc_server:stop(Server)
    end.

%% A connection from a trusted network that starts with a TLS handshake
%% rather than a header never connects.
missing_proxy_header(Credentials) ->
    Server = start_server(Credentials, #{trusted_tcp_proxies => [<<"127.0.0.1/32">>]}),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Channel = tcp_channel(Server, TcpPort, Credentials),
    try
        ?assertMatch(
            {error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Channel, 1000)
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A connection from outside the trusted networks is served as it is, with
%% its own address.
untrusted_peer(Credentials) ->
    Server = start_server(Credentials, #{
        trusted_tcp_proxies => [<<"10.0.0.0/8">>, <<"::1/128">>], authorizer => peer_reporter()
    }),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Channel = tcp_channel(Server, TcpPort, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch({ok, <<"hello">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{})),
        ?assertMatch({{127, 0, 0, 1}, _}, reported_peer())
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

trusted_tcp_proxies_checked(Credentials) ->
    _ = [
        ?assertEqual(
            {error, {invalid_option, trusted_tcp_proxies}},
            trevrpc_server:start(#{
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                routes => routes(),
                trusted_tcp_proxies => Value
            })
        )
     || Value <- [<<"10.0.0.0/8">>, [<<"10.0.0.0">>], [{{10, 0, 0, 0}, 33}], [{10, 0, 0, 0}]]
    ],
    ok.

trusted_udp_proxies_checked(Credentials) ->
    _ = [
        ?assertEqual(
            {error, {invalid_option, trusted_udp_proxies}},
            trevrpc_server:start(#{
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                routes => routes(),
                trusted_udp_proxies => Value
            })
        )
     || Value <- [<<"10.0.0.0/8">>, [<<"10.0.0.0">>], [{{10, 0, 0, 0}, 33}], [{10, 0, 0, 0}]]
    ],
    ok.

%% A QUIC call through a UDP load balancer that puts `Header` in front of
%% every datagram gets the client `Peer` the header names, or with `proxy`
%% the load balancer's own address.
udp_proxied_peer(Credentials, Header, Peer) ->
    Server = start_server(Credentials, #{
        trusted_udp_proxies => [<<"127.0.0.0/8">>], authorizer => peer_reporter()
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    ok = trevrpc_test_relay:set_header(Relay, Header),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"hello">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
        ),
        case Peer of
            proxy -> ?assertMatch({{127, 0, 0, 1}, _}, reported_peer());
            _ -> ?assertEqual(Peer, reported_peer())
        end
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% The HTTP fallback, over HTTP/3, gets the client the header names too.
udp_proxied_http3_peer(Credentials) ->
    Test = self(),
    Fallback = fun(Request) -> Test ! {peer, trevrpc_http_request:peer(Request)} end,
    Server = start_server(Credentials, #{
        trusted_udp_proxies => [{{127, 0, 0, 0}, 8}], http_fallback => Fallback
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    ok = trevrpc_test_relay:set_header(
        Relay, proxy_v2(1, 16#12, <<198, 51, 100, 9, 127, 0, 0, 1, 40000:16, 443:16>>)
    ),
    Client = trevrpc_test_http:connect(h3, trevrpc_test_relay:port(Relay)),
    try
        {Status, _, _} = trevrpc_test_http:exchange(
            Client, trevrpc_test_http:request(<<"GET">>, <<"/">>, []), <<>>
        ),
        ?assertEqual(204, Status),
        ?assertEqual({{198, 51, 100, 9}, 40000}, reported_peer())
    after
        trevrpc_test_http:close(Client),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% Datagrams from a trusted network that carry no header are dropped, so
%% the client never connects. The server reports the first drop as soon as it
%% happens, which the test waits for instead of a time.
udp_missing_proxy_header(Credentials) ->
    Server = start_server(Credentials, #{trusted_udp_proxies => [<<"127.0.0.1/32">>]}),
    Relay = trevrpc_test_relay:start(port(Server)),
    Primary = logger:get_primary_config(),
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        config => self(),
        level => all,
        filters => [{trevrpc, {fun logger_filters:domain/2, {log, sub, [trevrpc]}}}],
        filter_default => stop
    }),
    ok = logger:set_primary_config(level, all),
    Channel = relayed_channel(Relay, Credentials),
    try
        receive
            {report, #{phase := proxy_header_failed} = Report, Level} ->
                ?assertEqual(warning, Level),
                ?assertMatch(#{reason := invalid_header}, Report),
                ?assertMatch(<<"127.0.0.1:", _/binary>>, maps:get(peer, Report))
        after 10000 -> error(no_report)
        end,
        ?assertEqual(none, trevrpc_channel:transport(Channel))
    after
        ok = logger:remove_handler(?MODULE),
        ok = logger:set_primary_config(Primary),
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

log(#{level := Level, msg := {report, Report}}, #{config := Pid}) ->
    Pid ! {report, Report, Level};
log(_Event, _Config) ->
    ok.

%% Datagrams from outside the trusted networks are served as they are, with
%% their own address.
udp_untrusted_peer(Credentials) ->
    Server = start_server(Credentials, #{
        trusted_udp_proxies => [<<"10.0.0.0/8">>, <<"::1/128">>], authorizer => peer_reporter()
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"hello">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
        ),
        ?assertMatch({{127, 0, 0, 1}, _}, reported_peer())
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% The client of a QUIC connection is the one that the datagrams named when a
%% call first asked, and a header that names another client later, as a
%% forged one could, does not move the connection: the table does take the
%% new client, and a second call on the connection still sees the first.
udp_forged_header_keeps_peer(Credentials) ->
    Server = start_server(Credentials, #{
        trusted_udp_proxies => [<<"127.0.0.0/8">>], authorizer => peer_reporter()
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    First = {{192, 0, 2, 1}, 51234},
    Forged = {{198, 51, 100, 66}, 666},
    ok = trevrpc_test_relay:set_header(Relay, udp_header(First)),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"one">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"one">>, #{timeout => 5000})
        ),
        ?assertEqual(First, reported_peer()),
        ok = trevrpc_test_relay:set_header(Relay, udp_header(Forged)),
        ?assertMatch(
            {ok, <<"two">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"two">>, #{timeout => 5000})
        ),
        ?assertEqual(First, reported_peer()),
        %% The datagrams of the second call did name the forged client.
        ?assertMatch([{_, Forged, _}], ets:tab2list(trevrpc_server:proxy_clients(Server)))
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% The same for the requests of an HTTP/3 connection, which the fallback
%% handler sees.
udp_forged_header_keeps_http3_peer(Credentials) ->
    Test = self(),
    Fallback = fun(Request) -> Test ! {peer, trevrpc_http_request:peer(Request)} end,
    Server = start_server(Credentials, #{
        trusted_udp_proxies => [{{127, 0, 0, 0}, 8}], http_fallback => Fallback
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    First = {{198, 51, 100, 9}, 40000},
    Forged = {{198, 51, 100, 66}, 666},
    ok = trevrpc_test_relay:set_header(Relay, udp_header(First)),
    Client = trevrpc_test_http:connect(h3, trevrpc_test_relay:port(Relay)),
    Get = fun() ->
        {Status, _, _} = trevrpc_test_http:exchange(
            Client, trevrpc_test_http:request(<<"GET">>, <<"/">>, []), <<>>
        ),
        ?assertEqual(204, Status)
    end,
    try
        Get(),
        ?assertEqual(First, reported_peer()),
        ok = trevrpc_test_relay:set_header(Relay, udp_header(Forged)),
        Get(),
        ?assertEqual(First, reported_peer()),
        ?assertMatch([{_, Forged, _}], ets:tab2list(trevrpc_server:proxy_clients(Server)))
    after
        trevrpc_test_http:close(Client),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% A server on a dual-stack `::` socket sees an IPv4 proxy's address as an
%% IPv4-mapped IPv6 one, both in the datagram filter and in the connection's
%% peername, so the table's key matches and the client the header names is
%% found.
udp_dual_stack_peer(Credentials) ->
    Server = start_server(Credentials, #{
        ip => {0, 0, 0, 0, 0, 0, 0, 0},
        trusted_udp_proxies => [<<"127.0.0.0/8">>],
        authorizer => peer_reporter()
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    Client = {{192, 0, 2, 1}, 51234},
    ok = trevrpc_test_relay:set_header(Relay, udp_header(Client)),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"hello">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
        ),
        ?assertEqual(Client, reported_peer())
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% The version 2 header of a UDP load balancer for `Client`.
udp_header({{A, B, C, D}, Port}) ->
    proxy_v2(1, 16#12, <<A, B, C, D, 127, 0, 0, 1, Port:16, 443:16>>).

%% The server's process sweeps its table of proxy addresses when its timer
%% fires, and arms it again after each sweep. The test lowers the interval,
%% waits for the server to receive the timer's message, which it traces, and
%% for the sweep after the next one to have removed a row it put in once the
%% timer was known to be armed.
udp_clients_swept(Credentials) ->
    ok = application:set_env(trevrpc, udp_proxy_sweep_interval, 50),
    Server = start_server(Credentials, #{trusted_udp_proxies => [<<"127.0.0.0/8">>]}),
    try
        Clients = trevrpc_server:proxy_clients(Server),
        1 = erlang:trace(Server, true, ['receive']),
        ok = await_sweep(Server),
        Now = erlang:monotonic_time(second),
        Quiet = {{127, 0, 0, 1}, 9},
        Active = {{127, 0, 0, 1}, 10},
        true = ets:insert(Clients, [
            {Quiet, {{192, 0, 2, 1}, 1}, Now - 61}, {Active, {{192, 0, 2, 2}, 2}, Now - 20}
        ]),
        ok = await_swept(Server, Clients, Quiet),
        ?assertMatch([_], ets:lookup(Clients, Active))
    after
        application:unset_env(trevrpc, udp_proxy_sweep_interval),
        trevrpc_server:stop(Server)
    end.

%% Waits for the server to receive its sweep timer's message.
await_sweep(Server) ->
    receive
        {trace, Server, 'receive', sweep_udp_clients} -> ok
    after 10000 -> error(no_sweep)
    end.

%% Waits for sweeps until `Row` is gone from `Clients`: a sweep that ran
%% before the row went in does not remove it, and a later one does.
await_swept(Server, Clients, Row) ->
    ok = await_sweep(Server),
    %% The server has sweeped once it answers, as the sweep message was
    %% received before the call's.
    _ = sys:get_state(Server),
    case ets:lookup(Clients, Row) of
        [] -> ok;
        [_] -> await_swept(Server, Clients, Row)
    end.

%% A request of a few hundred datagrams, every one with a header in front
%% of it, arrives whole.
udp_proxied_large_call(Credentials) ->
    Server = start_server(Credentials, #{trusted_udp_proxies => [<<"127.0.0.0/8">>]}),
    Relay = trevrpc_test_relay:start(port(Server)),
    ok = trevrpc_test_relay:set_header(
        Relay, proxy_v2(1, 16#12, <<192, 0, 2, 1, 127, 0, 0, 1, 51234:16, 443:16>>)
    ),
    Channel = relayed_channel(Relay, Credentials),
    Request = binary:copy(<<"0123456789abcdef">>, 32768),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, Request, _},
            trevrpc_client:unary(Channel, ?UNARY, Request, #{timeout => 20000})
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% A QMux channel to the server through the TCP port `TcpPort`.
tcp_channel(Server, TcpPort, Credentials) ->
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => port(Server),
        tcp_port => TcpPort,
        transport => tcp,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    }),
    Channel.

%% A TCP load balancer in front of the server's TCP port `TcpPort` that
%% starts each connection it forwards with `Header`: `apart` sends it on its
%% own as soon as it connects, and `together` sends it with the client's
%% first bytes, its TLS ClientHello, in one segment, which the server reads
%% past the header in one go.
tcp_proxy(TcpPort, Header) ->
    Test = self(),
    Pid = spawn(fun() ->
        {ok, Listen} = gen_tcp:listen(0, [binary, {ip, {127, 0, 0, 1}}, {active, false}]),
        {ok, Port} = inet:port(Listen),
        Test ! {self(), Port},
        tcp_proxy_accept(Listen, TcpPort, Header)
    end),
    receive
        {Pid, Port} -> {Pid, Port}
    after 5000 -> error(tcp_proxy_start)
    end.

tcp_proxy_port({_Pid, Port}) ->
    Port.

%% The proxy's process owns every socket, and the pipes are linked to it,
%% so they all go with it.
tcp_proxy_stop({Pid, _Port}) ->
    exit(Pid, kill),
    ok.

tcp_proxy_accept(Listen, TcpPort, {Header, Mode} = Proxy) ->
    {ok, Client} = gen_tcp:accept(Listen),
    {ok, Server} = gen_tcp:connect({127, 0, 0, 1}, TcpPort, [binary, {active, false}]),
    ok =
        case Mode of
            apart ->
                gen_tcp:send(Server, Header);
            together ->
                {ok, Hello} = gen_tcp:recv(Client, 0, 5000),
                gen_tcp:send(Server, <<Header/binary, Hello/binary>>)
        end,
    _ = spawn_link(fun() -> tcp_pipe(Client, Server) end),
    _ = spawn_link(fun() -> tcp_pipe(Server, Client) end),
    tcp_proxy_accept(Listen, TcpPort, Proxy).

tcp_pipe(From, To) ->
    case gen_tcp:recv(From, 0) of
        {ok, Data} ->
            _ = gen_tcp:send(To, Data),
            tcp_pipe(From, To);
        {error, _} ->
            _ = gen_tcp:shutdown(To, write),
            ok
    end.

%%% Stopping

stop_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            trevrpc_test_tls:credentials()
        end,
        fun(Credentials) ->
            [
                {timeout, 30, fun() -> stop_exits(Credentials) end},
                {timeout, 30, fun() -> stop_closes_connections(Credentials) end},
                {timeout, 30, fun() -> stop_drains_quic_first(Credentials) end},
                {timeout, 30, fun() -> exit_signal_stops(Credentials) end},
                {timeout, 30, fun() -> normal_exit_signal_ignored(Credentials) end},
                {timeout, 30, fun() -> stale_listener_exit(Credentials) end},
                {timeout, 60, fun() -> quic_names_reused(Credentials) end}
            ]
        end}.

%% stop/1 returns once the server is down, and it exits `normal`.
stop_exits(Credentials) ->
    Server = start_server(Credentials, #{}),
    Monitor = monitor(process, Server),
    ?assertEqual(ok, trevrpc_server:stop(Server)),
    ?assertEqual(normal, down_reason(Monitor)),
    ?assertExit({noproc, _}, trevrpc_server:port(Server)).

%% Stopping a server closes its QUIC connections: its clients learn at once,
%% not at their idle timeout (30 s). stop_drains_quic_first/1 checks that the
%% connections drain before the listener stops.
stop_closes_connections(Credentials) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 0}),
    Channels = [connect(Credentials, Server) || _ <- lists:seq(1, 8)],
    try
        _ = [ok = trevrpc_channel:subscribe(Channel) || Channel <- Channels],
        _ = [await_state(Channel, {ready, 1}) || Channel <- Channels],
        ok = trevrpc_server:stop(Server),
        _ = [
            receive
                {trevrpc_channel, Channel, connecting} -> ok
            after 5000 -> error({still_connected, Channel})
            end
         || Channel <- Channels
        ]
    after
        _ = [trevrpc_channel:close(Channel) || Channel <- Channels]
    end.

%% A connection the listener stops sends its CONNECTION_CLOSE once, so the
%% server's QUIC connections end, having drained and answered the peer's
%% packets with their close, before it stops the listener. Trace
%% timestamps, taken as each event happens, give the order.
stop_drains_quic_first(Credentials) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 0}),
    Channels = [connect(Credentials, Server) || _ <- lists:seq(1, 4)],
    {Name, _Listener} = quic_listener(Server),
    {ok, Conns} = quic:get_server_connections(Name),
    Self = self(),
    Collector = spawn_link(fun() -> collect_traces(Self, []) end),
    StopServer = {quic, stop_server, 1},
    try
        ?assertEqual(4, length(Conns)),
        1 = erlang:trace_pattern(StopServer, true, [local]),
        _ = [
            1 = erlang:trace(Conn, true, [procs, monotonic_timestamp, {tracer, Collector}])
         || Conn <- Conns
        ],
        1 = erlang:trace(Server, true, [call, monotonic_timestamp, {tracer, Collector}]),
        ok = trevrpc_server:stop(Server),
        Delivered = erlang:trace_delivered(all),
        receive
            {trace_delivered, all, Delivered} -> ok
        end,
        Collector ! {done, Self},
        Traces =
            receive
                {traces, Collector, Collected} -> Collected
            end,
        [Stopped] = [T || {trace_ts, P, call, {quic, stop_server, _}, T} <- Traces, P =:= Server],
        Exited = [{P, T} || {trace_ts, P, exit, _, T} <- Traces, lists:member(P, Conns)],
        ?assertEqual(lists:sort(Conns), lists:sort([P || {P, _} <- Exited])),
        ?assertEqual([], [P || {P, T} <- Exited, T >= Stopped])
    after
        _ = erlang:trace_pattern(StopServer, false, [local]),
        unlink(Collector),
        exit(Collector, kill),
        _ = [trevrpc_channel:close(Channel) || Channel <- Channels]
    end.

collect_traces(Test, Acc) ->
    receive
        {done, Test} -> Test ! {traces, self(), lists:reverse(Acc)};
        Trace -> collect_traces(Test, [Trace | Acc])
    end.

%% A server started with start/1 is its own parent: an exit signal that
%% would end a process not trapping exits ends it, gracefully.
exit_signal_stops(Credentials) ->
    Server = start_server(Credentials, #{}),
    {_Name, Listener} = quic_listener(Server),
    Monitor = monitor(process, Server),
    exit(Server, shutdown),
    ?assertEqual(shutdown, down_reason(Monitor)),
    %% Its QUIC listener went down with it: stopping one returns once its
    %% supervisor has exited.
    ?assertNot(is_process_alive(Listener)).

%% An exit signal with reason `normal` leaves the server alone.
normal_exit_signal_ignored(Credentials) ->
    Server = start_server(Credentials, #{}),
    exit(Server, normal),
    try
        ?assertMatch({ok, _}, trevrpc_server:port(Server))
    after
        trevrpc_server:stop(Server)
    end.

%% An 'EXIT' the TCP listener sent just before the server stopped it, still
%% queued behind the `stop` request, is never handled: the server stops
%% normally. The server is suspended while the `stop` request and the 'EXIT'
%% after it reach it, so it handles them in that order.
stale_listener_exit(Credentials) ->
    Server = start_server(Credentials, #{}),
    {links, Links} = process_info(Server, links),
    [Tcp] = [
        P
     || P <- Links, is_pid(P), {trevrpc_tcp_listener, _, _} <- [proc_lib:initial_call(P)]
    ],
    Monitor = monitor(process, Server),
    ok = sys:suspend(Server),
    Stop = gen_server:send_request(Server, stop),
    Server ! {'EXIT', Tcp, shutdown},
    ok = sys:resume(Server),
    ?assertEqual({reply, ok}, gen_server:receive_response(Stop, 30000)),
    ?assertEqual(normal, down_reason(Monitor)).

%% Each QUIC listener is registered under an atom, which is never freed:
%% servers started one after another reuse one name rather than make one
%% each. A name is free once erlang_quic's registry has seen its listener
%% exit, which it learns from a monitor of its own, after the stop: each
%% round waits for that, as a next start would find the name taken before.
quic_names_reused(Credentials) ->
    Names = lists:usort([
        begin
            Server = start_server(Credentials, #{tcp => false}),
            {Name, _Listener} = quic_listener(Server),
            ok = trevrpc_server:stop(Server),
            ok = await_unregistered(Name),
            Name
        end
     || _ <- lists:seq(1, 20)
    ]),
    ?assertMatch([_], Names).

%% The name and supervisor of the server's QUIC listener in erlang_quic's
%% registry.
quic_listener(Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    [Listener] = [
        {Name, Pid}
     || Name <- quic:which_servers(),
        {ok, #{pid := Pid}} <- [quic:get_server_info(Name)],
        is_process_alive(Pid),
        quic:get_server_port(Name) =:= {ok, Port}
    ],
    Listener.

%% Waits until erlang_quic's registry no longer lists the stopped listener
%% `Name`, which it does once it has handled the listener's 'DOWN'.
await_unregistered(Name) ->
    case quic:get_server_info(Name) of
        {error, not_found} ->
            ok;
        {ok, _} ->
            timer:sleep(1),
            await_unregistered(Name)
    end.

down_reason(Monitor) ->
    receive
        {'DOWN', Monitor, process, _, Reason} -> Reason
    after 30000 -> error(timeout)
    end.

%%% Transport selection

transport_selection_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            trevrpc_test_tls:credentials()
        end,
        fun(_) -> logger:set_primary_config(level, notice) end, fun(Credentials) ->
            [
                {timeout, 30, fun() -> auto_prefers_quic(Credentials) end},
                {timeout, 30, fun() -> auto_falls_back_to_qmux(Credentials) end},
                {timeout, 30, fun() -> tcp_off(Credentials) end},
                {timeout, 30, fun() -> self_signed(quic) end},
                {timeout, 30, fun() -> self_signed(tcp) end},
                {timeout, 30, fun() -> expired_self_signed(Credentials) end}
            ]
        end}.

%% With both transports up, QUIC wins the race: QMux only starts after the
%% fallback delay.
auto_prefers_quic(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials#{transport => auto}, Server),
    try
        ?assertEqual(quic, trevrpc_channel:transport(Channel)),
        ?assertMatch({ok, <<"q">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"q">>, #{}))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A UDP port that swallows every datagram stands in for a network that
%% drops QUIC: the channel connects over QMux once the fallback delay
%% passed, without waiting for QUIC to time out.
auto_falls_back_to_qmux(Credentials) ->
    Server = start_server(Credentials, #{}),
    {ok, Sink} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}, {active, false}]),
    {ok, SinkPort} = inet:port(Sink),
    #{tcp_port := TcpPort} = ports(Server),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => SinkPort,
        tcp_port => TcpPort,
        fallback_delay => 50,
        connect_timeout => 20000,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    }),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 5000),
        ?assertEqual(qmux, trevrpc_channel:transport(Channel)),
        ?assertMatch({ok, <<"t">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"t">>, #{}))
    after
        trevrpc_channel:close(Channel),
        gen_udp:close(Sink),
        trevrpc_server:stop(Server)
    end.

%% A server without TCP serves QUIC alone: a QMux-only channel never
%% connects.
tcp_off(Credentials) ->
    Server = start_server(Credentials, #{tcp => false}),
    {ok, Port} = trevrpc_server:port(Server),
    Opts = #{
        host => {127, 0, 0, 1},
        port => Port,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    },
    {ok, Auto} = trevrpc_channel:start(Opts),
    {ok, Tcp} = trevrpc_channel:start(Opts#{transport => tcp}),
    try
        ?assertEqual({error, disabled}, trevrpc_server:tcp_port(Server)),
        ok = trevrpc_channel:wait_until_ready(Auto, 30000),
        ?assertEqual(quic, trevrpc_channel:transport(Auto)),
        ?assertMatch({error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Tcp, 500))
    after
        trevrpc_channel:close(Auto),
        trevrpc_channel:close(Tcp),
        trevrpc_server:stop(Server)
    end.

%% A self-signed server certificate the client trusts by itself is accepted,
%% but still only for its own host name.
self_signed(Transport) ->
    Credentials = (trevrpc_test_tls:self_signed())#{transport => Transport},
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    Other = start_channel(Server, Credentials),
    ok = trevrpc_channel:close(Other),
    {ok, Wrong} = trevrpc_channel:start(
        (ports(Server))#{
            host => {127, 0, 0, 1},
            transport => Transport,
            server_name => "elsewhere",
            cacerts => maps:get(cacerts, Credentials)
        }
    ),
    try
        ?assertMatch({ok, <<"s">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"s">>, #{})),
        ?assertMatch({error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Wrong, 1000))
    after
        trevrpc_channel:close(Wrong),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% Trusting a self-signed certificate by itself does not make it valid after
%% it expired.
expired_self_signed(_Credentials) ->
    Credentials = (trevrpc_test_tls:self_signed([{validity, {{2020, 1, 1}, {2020, 1, 2}}}]))#{
        transport => tcp
    },
    Server = start_server(Credentials, #{}),
    Channel = start_channel(Server, Credentials),
    try
        ?assertMatch(
            {error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Channel, 1000)
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%%% A pool of QUIC connections

pool_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            trevrpc_test_tls:credentials()
        end,
        fun(_) -> logger:set_primary_config(level, notice) end, fun(Credentials) ->
            [
                {timeout, 30, fun() -> pool_spreads_calls(Credentials) end},
                {timeout, 30, fun() -> lost_extra_fails_its_calls(Credentials) end},
                {timeout, 30, fun() -> extras_drain_after_their_generation(Credentials) end},
                {timeout, 30, fun() -> qmux_keeps_one_connection(Credentials) end},
                {timeout, 30, fun() -> extras_events_wait_for_their_attempts(Credentials) end},
                {timeout, 30, fun() -> draining_extra_fails_its_writers(Credentials) end},
                {timeout, 30, fun() -> failed_extra_does_not_hold_up_ready(Credentials) end},
                {timeout, 30, fun() -> lost_generation_stops_its_extras_attempts(Credentials) end},
                {timeout, 30, fun() -> crowded_streams_grow_the_pool(Credentials) end},
                {timeout, 30, fun() -> lost_added_extra_is_not_dialled_again(Credentials) end},
                {timeout, 30, fun() -> failed_growth_opens_the_held_calls(Credentials) end},
                {timeout, 30, fun() -> a_burst_of_streams_waits_for_each_dial(Credentials) end},
                {timeout, 30, fun() -> held_opens_open_after_the_crowded_dial_wait(Credentials) end},
                {timeout, 30, fun() -> held_opens_fail_with_their_generation(Credentials) end},
                {timeout, 30, fun() -> unanswered_measures_are_given_up(Credentials) end},
                {timeout, 30, fun() -> measured_round_trips_are_published(Credentials) end},
                {timeout, 30, fun() -> each_call_counts_once(Credentials) end}
            ]
        end}.

pool_channel(Credentials, Server, Transport) ->
    pool_channel(Credentials, Server, Transport, #{}).

pool_channel(Credentials, Server, Transport, Opts) ->
    {ok, Channel} = trevrpc_channel:start(
        maps:merge(
            (ports(Server))#{
                host => {127, 0, 0, 1},
                transport => Transport,
                server_name => "localhost",
                cacerts => maps:get(cacerts, Credentials),
                min_quic_connections => 3,
                max_quic_connections => 3
            },
            Opts
        )
    ),
    ok = trevrpc_channel:wait_until_ready(Channel, 10000),
    Channel.

%% The calling process's view of the channel's pool, which wait_until_ready
%% returned with full: its connections' numbers and transports, and the
%% counters of their calls in flight.
pool_view(Channel) ->
    ok = trevrpc_channel:wait_until_ready(Channel, 10000),
    ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"p">>, #{})),
    %% The channel takes this call after the end of the call above.
    _ = trevrpc_channel:generation(Channel),
    {_, _, Pool, Counters, _} = get({trevrpc_channel, Channel}),
    {Pool, Counters}.

loads(Pool, Counters) ->
    [trevrpc_quic_pool:load(Counters, Slot) || {Slot, _} <- Pool].

%% Returns once the traced channel has joined an extra to its pool.
await_join(Channel) ->
    receive
        {trace, Channel, call, {trevrpc_channel, join, _}} -> ok
    after 10000 -> error(no_extra_joined)
    end.

%% A call held open by a process of its own until released: the process
%% reports once its call is up, then its call's end.
hold_call(Channel) ->
    [Pid] = hold_calls(Channel, 1),
    Pid.

%% N such calls, started together.
hold_calls(Channel, N) ->
    Pids = [start_hold(Channel) || _ <- lists:seq(1, N)],
    [
        receive
            {held, Pid} -> Pid
        after 5000 -> error(not_held)
        end
     || Pid <- Pids
    ].

start_hold(Channel) ->
    Self = self(),
    spawn_link(fun() ->
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 20000}),
        ok = trevrpc_client:send(Call, <<"h">>),
        {ok, <<"h">>} = trevrpc_client:recv(Call),
        Self ! {held, self()},
        receive
            release -> ok
        end,
        Result =
            case trevrpc_client:close_send(Call) of
                ok -> trevrpc_client:recv(Call);
                Error -> Error
            end,
        %% The channel takes this call, after the end of the call above.
        _ = trevrpc_channel:generation(Channel),
        Self ! {done, self(), Result}
    end).

release_call(Pid) ->
    Pid ! release,
    receive
        {done, Pid, Result} -> Result
    after 10000 -> error(not_done)
    end.

%% With three connections, each call goes to the one with the fewest in
%% flight: 30 calls opened one after another spread 10, 10 and 10. A call
%% with a datagram flow stays on the generation's own connection.
pool_spreads_calls(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = pool_channel(Credentials, Server, quic),
    try
        {Pool, Counters} = pool_view(Channel),
        ?assertEqual(3, length(Pool)),
        Held = [hold_call(Channel) || _ <- lists:seq(1, 30)],
        ?assertEqual([10, 10, 10], loads(Pool, Counters)),
        [{1, Own} | _] = Pool,
        {ok, #{transport := OnOwn, id := Id, ref := Ref}} = trevrpc_channel:open_stream(
            Channel, infinity, false
        ),
        ?assertEqual(Own, OnOwn),
        trevrpc_channel:stream_done(Channel, Id, Ref),
        ?assertEqual(lists:duplicate(30, {eof, #{}}), [release_call(Pid) || Pid <- Held]),
        ?assertEqual([0, 0, 0], loads(Pool, Counters))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% An extra that is lost fails only its own calls; the generation goes on,
%% and the channel dials the extra again.
lost_extra_fails_its_calls(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = pool_channel(Credentials, Server, quic),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        {[_, {2, Extra}, _] = Pool, _} = pool_view(Channel),
        Held = [hold_call(Channel) || _ <- lists:seq(1, 6)],
        _ = erlang:trace_pattern({trevrpc_channel, join, 2}, true, [local]),
        1 = erlang:trace(Channel, true, [call]),
        exit(trevrpc_transport:pid(Extra), kill),
        Results = [release_call(Pid) || Pid <- Held],
        ?assertEqual(4, length([ok || {eof, #{}} <- Results])),
        ?assertEqual(2, length([failed || {error, #{code := unavailable}} <- Results])),
        ?assertEqual(1, trevrpc_channel:generation(Channel)),
        ok = await_join(Channel),
        _ = erlang:trace(Channel, false, [call]),
        {Redialled, _} = pool_view(Channel),
        ?assertMatch([_, {2, _}, _], Redialled),
        ?assertNotEqual(Pool, Redialled)
    after
        _ = erlang:trace_pattern({trevrpc_channel, join, 2}, false, [local]),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% When the generation's own connection is lost, its calls fail, but its
%% extras' calls go on to their end; the extras then close, and the next
%% generation dials a pool of its own.
extras_drain_after_their_generation(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = pool_channel(Credentials, Server, quic),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        {[{1, Own}, {2, Extra2}, {3, Extra3}], _} = pool_view(Channel),
        Held = [hold_call(Channel) || _ <- lists:seq(1, 6)],
        Monitors = [monitor(process, trevrpc_transport:pid(E)) || E <- [Extra2, Extra3]],
        exit(trevrpc_transport:pid(Own), kill),
        await_state(Channel, connecting),
        await_state(Channel, {ready, 2}),
        Results = [release_call(Pid) || Pid <- Held],
        ?assertEqual(4, length([ok || {eof, #{}} <- Results])),
        ?assertEqual(2, length([failed || {error, #{code := unavailable}} <- Results])),
        [
            receive
                {'DOWN', Monitor, process, _, _} -> ok
            after 5000 -> error(extra_not_closed)
            end
         || Monitor <- Monitors
        ],
        {Next, _} = pool_view(Channel),
        ?assertEqual(3, length(Next)),
        ?assertEqual([], [T || {_, T} <- Next, lists:member(T, [Own, Extra2, Extra3])])
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The extras are dialled in parallel, so the events of their connections
%% may come before the results of the attempts that dialled them: each is
%% held until its own attempt's result names its connection. Over QMux,
%% whose generation dials no extras of its own, two attempts are set up by
%% hand, and the connected events of B and A come before the results of A
%% and B.
extras_events_wait_for_their_attempts(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = pool_channel(Credentials, Server, tcp),
    Idle = fun() ->
        spawn_link(fun() ->
            receive
                stop -> ok
            end
        end)
    end,
    [A, B, ParentA, ParentB] = [Idle() || _ <- lists:seq(1, 4)],
    try
        #{extra_attempts := AttemptsField, extras := ExtrasField} = channel_fields(),
        Generation = trevrpc_channel:generation(Channel),
        RefA = make_ref(),
        RefB = make_ref(),
        Attempt = fun(Slot, Parent) ->
            #{slot => Slot, generation => Generation, transport => undefined, parent => Parent}
        end,
        _ = sys:replace_state(Channel, fun(State) ->
            setelement(AttemptsField, State, #{
                RefA => Attempt(2, ParentA), RefB => Attempt(3, ParentB)
            })
        end),
        Connected = {connected, #{alpn => trevrpc:alpn()}},
        Channel ! {quic, B, Connected},
        Channel ! {quic, A, Connected},
        Channel ! {extra_result, RefA, {ok, {quic, A}}},
        Channel ! {extra_result, RefB, {ok, {quic, B}}},
        Extras = element(ExtrasField, sys:get_state(Channel)),
        ?assertMatch(
            #{A := #{slot := 2, parent := ParentA}, B := #{slot := 3, parent := ParentB}}, Extras
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A draining extra closes once its last call ends; a writer still waiting
%% for that extra's send queue then learns that its stream closed. The
%% writer is set up by hand, as a full send queue is not something a test
%% can count on.
draining_extra_fails_its_writers(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = pool_channel(Credentials, Server, quic),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        {[{1, Own}, {2, Extra}, _], _} = pool_view(Channel),
        [OnOwn, OnExtra, OnThird] = [hold_call(Channel) || _ <- lists:seq(1, 3)],
        exit(trevrpc_transport:pid(Own), kill),
        await_state(Channel, connecting),
        #{send_waiters := WaitersField} = channel_fields(),
        ExtraPid = trevrpc_transport:pid(Extra),
        Writer = make_ref(),
        Self = self(),
        _ = sys:replace_state(Channel, fun(State) ->
            Waiters = element(WaitersField, State),
            setelement(WaitersField, State, Waiters#{ExtraPid => [{Self, Writer}]})
        end),
        Monitor = monitor(process, ExtraPid),
        ?assertEqual({eof, #{}}, release_call(OnExtra)),
        receive
            {trevrpc_stream, Writer, closed} -> ok
        after 5000 -> error(writer_not_told)
        end,
        ?assertNot(maps:is_key(ExtraPid, element(WaitersField, sys:get_state(Channel)))),
        receive
            {'DOWN', Monitor, process, _, _} -> ok
        after 5000 -> error(extra_not_closed)
        end,
        ?assertMatch({error, #{code := unavailable}}, release_call(OnOwn)),
        ?assertEqual({eof, #{}}, release_call(OnThird))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A failed extra does not hold up wait_until_ready/2, and neither does
%% one still being dialled when its generation ends. Over QMux, whose
%% generation dials no extras of its own, the attempt is set up by hand.
failed_extra_does_not_hold_up_ready(Credentials) ->
    with_settling_attempt(Credentials, fun(Channel, Ref, _Parent) ->
        Channel ! {extra_result, Ref, {error, refused}}
    end).

lost_generation_stops_its_extras_attempts(Credentials) ->
    with_settling_attempt(Credentials, fun(Channel, _Ref, Parent) ->
        ok = trevrpc_channel:subscribe(Channel),
        Monitor = monitor(process, Parent),
        {_, _, [{1, Own}], _, _} = get({trevrpc_channel, Channel}),
        exit(trevrpc_transport:pid(Own), kill),
        receive
            {'DOWN', Monitor, process, _, _} -> ok
        after 5000 -> error(attempt_not_stopped)
        end,
        await_state(Channel, connecting)
    end).

%% Runs End against a channel whose generation dials one extra, set up by
%% hand, with a wait_until_ready/2 call held up by it, and checks that the
%% call returns. The channel's QUIC port is a socket that never answers, so
%% the extra the channel dials again does not join the pool and make the
%% channel ready in its place.
with_settling_attempt(Credentials, End) ->
    Server = start_server(Credentials, #{}),
    {ok, Silent} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}]),
    {ok, SilentPort} = inet:port(Silent),
    Channel = pool_channel(Credentials, Server, tcp, #{port => SilentPort}),
    Parent = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    try
        ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"s">>, #{})),
        #{extra_attempts := AttemptsField, pool_settling := SettlingField} = channel_fields(),
        Ref = make_ref(),
        Attempt = #{
            slot => 2,
            generation => trevrpc_channel:generation(Channel),
            transport => undefined,
            parent => Parent
        },
        _ = sys:replace_state(Channel, fun(State) ->
            setelement(SettlingField, setelement(AttemptsField, State, #{Ref => Attempt}), true)
        end),
        Request = gen_server:send_request(Channel, {wait_until_ready, 10000}),
        %% Taken in order after the request, so the request is waiting.
        _ = sys:get_state(Channel),
        %% wait_response/2, unlike receive_response/2, keeps the request
        %% when it times out.
        ?assertEqual(timeout, gen_server:wait_response(Request, 0)),
        End(Channel, Ref, Parent),
        ?assertEqual({reply, ok}, gen_server:receive_response(Request, 10000))
    after
        exit(Parent, kill),
        trevrpc_channel:close(Channel),
        gen_udp:close(Silent),
        trevrpc_server:stop(Server)
    end.

%% A channel whose pool grows to two connections, only for crowded streams:
%% its call rate is one no test reaches, and two streaming calls crowd a
%% connection whose round trip is under 20 ms. Its connection's round trip
%% is pinned at 0, as an idle loopback measures it: under load erlang_quic
%% measures far more (238 ms in #636), which leaves the connection
%% uncrowded. The connections the pool adds take that round trip when they
%% join.
growth_channel(Credentials, Server, Opts) ->
    Channel = measured_growth_channel(Credentials, Server, Opts),
    pin_round_trip(Channel),
    Channel.

%% Stops the channel measuring its connections, then sets its own
%% connection's round trip to 0. A measure under way when it stops is
%% ignored when it ends, as its reference is not the channel's. The channel
%% does not measure again in a later generation either, so a test that
%% loses the generation's own connection cannot wait for the next one to be
%% ready.
pin_round_trip(Channel) ->
    #{sampling := SamplingField, counters := CountersField} = channel_fields(),
    _ = sys:replace_state(Channel, fun(State) ->
        setelement(SamplingField, State, {make_ref(), self(), make_ref()})
    end),
    ok = trevrpc_quic_pool:set_rtt(element(CountersField, sys:get_state(Channel)), 1, 0).

%% A growth_channel/3 that measures its connections' round trips.
measured_growth_channel(Credentials, Server, Opts) ->
    {ok, Channel} = trevrpc_channel:start(
        maps:merge(
            (ports(Server))#{
                host => {127, 0, 0, 1},
                transport => quic,
                server_name => "localhost",
                cacerts => maps:get(cacerts, Credentials),
                max_quic_connections => 2,
                quic_connection_call_rate => 100,
                quic_connection_byte_rate => 1 bsl 40,
                quic_crowded_dial_wait => 10000
            },
            Opts
        )
    ),
    %% Ready once it measured its connection's round trip.
    ok = trevrpc_channel:wait_until_ready(Channel, 10000),
    #{counters := CountersField} = channel_fields(),
    ?assert(trevrpc_quic_pool:rtt(element(CountersField, sys:get_state(Channel)), 1) >= 0),
    Channel.

%% Holds two streaming calls on the channel's one connection, crowding it,
%% then a third, which the channel holds until the connection it dials for
%% it joins the pool, and opens there.
grow(Channel) ->
    [First, Second] = [hold_call(Channel) || _ <- lists:seq(1, 2)],
    Third = hold_call(Channel),
    {[{1, _}, {2, Extra}] = Pool, Counters} = pool_view(Channel),
    ?assertEqual([2, 1], loads(Pool, Counters)),
    {[First, Second], Third, Extra}.

%% Streaming calls that crowd the channel's connection grow its pool; the
%% connection the pool added closes once it went unused for the idle
%% timeout.
crowded_streams_grow_the_pool(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = growth_channel(Credentials, Server, #{quic_connection_idle_timeout => 100}),
    try
        {Own, Third, Extra} = grow(Channel),
        Monitor = monitor(process, trevrpc_transport:pid(Extra)),
        ?assertEqual({eof, #{}}, release_call(Third)),
        receive
            {'DOWN', Monitor, process, _, _} -> ok
        after 5000 -> error(idle_extra_not_closed)
        end,
        ?assertMatch({[{1, _}], _}, pool_view(Channel)),
        ?assertEqual([{eof, #{}}, {eof, #{}}], [release_call(Pid) || Pid <- Own])
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A connection the pool added that is lost fails its calls, and is not
%% dialled again until the pool grows again.
lost_added_extra_is_not_dialled_again(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = growth_channel(Credentials, Server, #{}),
    try
        {Own, Third, Extra} = grow(Channel),
        exit(trevrpc_transport:pid(Extra), kill),
        ?assertMatch({error, #{code := unavailable}}, release_call(Third)),
        #{extra_attempts := AttemptsField, extra_delays := DelaysField} = channel_fields(),
        State = sys:get_state(Channel),
        ?assertEqual(#{}, element(AttemptsField, State)),
        ?assertEqual(#{}, element(DelaysField, State)),
        ?assertMatch({[{1, _}], _}, pool_view(Channel)),
        ?assertEqual([{eof, #{}}, {eof, #{}}], [release_call(Pid) || Pid <- Own])
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% When the pool's dial fails, the opens held for it open on the
%% connections there are, long before the crowded dial wait is over, and
%% the pool does not grow again for a while. The channel dials a socket
%% that never answers once its own connection is up.
failed_growth_opens_the_held_calls(Credentials) ->
    Server = start_server(Credentials, #{}),
    {ok, Silent} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}]),
    {ok, SilentPort} = inet:port(Silent),
    Channel = growth_channel(Credentials, Server, #{connect_timeout => 300}),
    try
        #{port := PortField} = channel_fields(),
        _ = sys:replace_state(Channel, fun(State) -> setelement(PortField, State, SilentPort) end),
        Held = [hold_call(Channel) || _ <- lists:seq(1, 3)],
        {Pool, Counters} = pool_view(Channel),
        ?assertMatch([{1, _}], Pool),
        ?assertEqual([3], loads(Pool, Counters)),
        ?assertNot(trevrpc_quic_pool:claim_growth(Counters)),
        ?assertEqual(lists:duplicate(3, {eof, #{}}), [release_call(Pid) || Pid <- Held])
    after
        trevrpc_channel:close(Channel),
        gen_udp:close(Silent),
        trevrpc_server:stop(Server)
    end.

%% A burst of streaming calls that finds the pool's connections crowded
%% waits for each connection the pool dials until it has its maximum, then
%% spreads over them: two go to each new connection, which they then
%% crowd, and the rest wait for the next, then spread. Opened on the
%% connections there were as each dial ended, they would load two with
%% four each and leave the last one idle.
a_burst_of_streams_waits_for_each_dial(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = growth_channel(Credentials, Server, #{max_quic_connections => 3}),
    try
        Own = hold_calls(Channel, 2),
        Burst = hold_calls(Channel, 6),
        {Pool, Counters} = pool_view(Channel),
        ?assertMatch([{1, _}, {2, _}, {3, _}], Pool),
        ?assertEqual([3, 3, 2], loads(Pool, Counters)),
        ?assertEqual(lists:duplicate(8, {eof, #{}}), [release_call(Pid) || Pid <- Own ++ Burst])
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A channel whose dials, once its own connection is up, go to a socket that
%% never answers, so they last the connect timeout.
silent_growth_channel(Credentials, Server, Silent, Opts) ->
    {ok, SilentPort} = inet:port(Silent),
    Channel = growth_channel(Credentials, Server, Opts#{connect_timeout => 10000}),
    #{port := PortField} = channel_fields(),
    _ = sys:replace_state(Channel, fun(State) -> setelement(PortField, State, SilentPort) end),
    Channel.

%% An open held for a dial that takes longer than the crowded dial wait
%% opens on the connections there are once the wait is over.
held_opens_open_after_the_crowded_dial_wait(Credentials) ->
    Server = start_server(Credentials, #{}),
    {ok, Silent} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}]),
    Channel = silent_growth_channel(Credentials, Server, Silent, #{quic_crowded_dial_wait => 100}),
    try
        Held = hold_calls(Channel, 3),
        {Pool, Counters} = pool_view(Channel),
        ?assertMatch([{1, _}], Pool),
        ?assertEqual([3], loads(Pool, Counters)),
        ?assertEqual(lists:duplicate(3, {eof, #{}}), [release_call(Pid) || Pid <- Held])
    after
        trevrpc_channel:close(Channel),
        gen_udp:close(Silent),
        trevrpc_server:stop(Server)
    end.

%% An open held for the pool's dial fails when its generation's own
%% connection is lost, as calls on that connection do.
held_opens_fail_with_their_generation(Credentials) ->
    Server = start_server(Credentials, #{}),
    {ok, Silent} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}]),
    Channel = silent_growth_channel(Credentials, Server, Silent, #{}),
    Self = self(),
    _ = erlang:trace_pattern({trevrpc_channel, hold_crowded, 5}, true, [local]),
    try
        Own = hold_calls(Channel, 2),
        1 = erlang:trace(Channel, true, [call]),
        Caller = spawn_link(fun() ->
            Self ! {opened, self(), trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 20000})}
        end),
        receive
            {trace, Channel, call, {trevrpc_channel, hold_crowded, _}} -> ok
        after 5000 -> error(open_not_held)
        end,
        {[{1, Transport}], _} = pool_view(Channel),
        exit(trevrpc_transport:pid(Transport), kill),
        receive
            {opened, Caller, Opened} ->
                ?assertMatch({error, #{code := unavailable}}, Opened)
        after 5000 -> error(held_open_not_failed)
        end,
        _ = [release_call(Pid) || Pid <- Own]
    after
        _ = erlang:trace(Channel, false, [call]),
        _ = erlang:trace_pattern({trevrpc_channel, hold_crowded, 5}, false, [local]),
        trevrpc_channel:close(Channel),
        gen_udp:close(Silent),
        trevrpc_server:stop(Server)
    end.

%% A connection that does not answer its measure, here one whose process is
%% suspended, does not stop the channel measuring: it gives the measure up
%% after its timeout.
unanswered_measures_are_given_up(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = measured_growth_channel(Credentials, Server, #{}),
    %% No call measures the connection in between: the channel was ready once
    %% it measured it.
    #{sampling := SamplingField, transport := TransportField} = channel_fields(),
    Conn = trevrpc_transport:pid(element(TransportField, sys:get_state(Channel))),
    try
        ok = sys:suspend(Conn),
        gen_server:cast(Channel, sample),
        {_Ref, Sampler, _Timer} = element(SamplingField, sys:get_state(Channel)),
        Monitor = monitor(process, Sampler),
        1 = erlang:trace(Channel, true, ['receive']),
        receive
            {trace, Channel, 'receive', {timeout, _, {sample_timeout, _}}} -> ok
        after 5000 -> error(no_sample_timeout)
        end,
        ?assertEqual(false, element(SamplingField, sys:get_state(Channel))),
        receive
            {'DOWN', Monitor, process, Sampler, killed} -> ok
        after 5000 -> error(sampler_not_stopped)
        end
    after
        _ = erlang:trace(Channel, false, ['receive']),
        sys:resume(Conn),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The channel publishes a measured round trip as quic:get_path_stats/1
%% reports it, in microseconds, here 20 ms: two streams over it make 100
%% round trips a second, so they crowd the connection at the test's call
%% rate. The measure is set up by hand, as a loopback round trip measures 0.
measured_round_trips_are_published(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = measured_growth_channel(Credentials, Server, #{}),
    try
        #{sampling := SamplingField, transport := TransportField, counters := CountersField} =
            channel_fields(),
        Ref = make_ref(),
        _ = sys:replace_state(Channel, fun(State) ->
            setelement(SamplingField, State, {Ref, self(), make_ref()})
        end),
        State = sys:get_state(Channel),
        Conn = trevrpc_transport:pid(element(TransportField, State)),
        Generation = trevrpc_channel:generation(Channel),
        At = erlang:monotonic_time(millisecond),
        Channel ! {pool_sample, Ref, Generation, At, [{Conn, 0, 20000}]},
        Counters = element(CountersField, sys:get_state(Channel)),
        ?assertEqual(20000, trevrpc_quic_pool:rtt(Counters, 1)),
        ?assert(trevrpc_quic_pool:crowded(2, 20000, 100)),
        ?assertNot(trevrpc_quic_pool:crowded(2, 20001, 100))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% Each call counts once toward the pool's call rate, also one the channel
%% held for its dial and picked for again once the dial ended. The test
%% ends the rate window far in the future, so no call ends the next before
%% it does, 1 s later: the rate is then the calls in between, and its own.
each_call_counts_once(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = growth_channel(Credentials, Server, #{}),
    try
        #{counters := CountersField} = channel_fields(),
        Counters = element(CountersField, sys:get_state(Channel)),
        Future = erlang:monotonic_time(millisecond) + 1000000000,
        {_, _, true} = trevrpc_quic_pool:record(Counters, Future),
        %% Three held calls, the third held for the dial, and pool_view/1's.
        {Own, Third, _Extra} = grow(Channel),
        ?assertMatch({5, _, true}, trevrpc_quic_pool:record(Counters, Future + 1000)),
        ?assertEqual(lists:duplicate(3, {eof, #{}}), [release_call(Pid) || Pid <- [Third | Own]])
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The positions of the fields of trevrpc_channel's state record, read from
%% its source.
channel_fields() ->
    Source = filename:join([code:lib_dir(trevrpc), "src", "trevrpc_channel.erl"]),
    {ok, Forms} = epp:parse_file(Source, []),
    [Fields] = [Fs || {attribute, _, record, {state, Fs}} <- Forms],
    maps:from_list(lists:zip([field_name(F) || F <- Fields], lists:seq(2, length(Fields) + 1))).

%% QMux over TLS always uses one connection.
qmux_keeps_one_connection(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = pool_channel(Credentials, Server, tcp),
    try
        ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<"q">>, #{})),
        ?assertMatch({_, _, [{1, {qmux, _, _}}], _, _}, get({trevrpc_channel, Channel}))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%%% QMux failures

qmux_failures_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            (trevrpc_test_tls:credentials())#{transport => tcp}
        end,
        fun(_) -> logger:set_primary_config(level, notice) end, fun(Credentials) ->
            [
                {timeout, 30, fun() -> silent_client(Credentials) end},
                {timeout, 30, fun() -> handshake_limit(Credentials) end},
                {timeout, 30, fun() -> client_session_dies(Credentials) end},
                {timeout, 30, fun() -> server_session_dies(Credentials) end},
                {timeout, 30, fun() -> adopted_session(Credentials) end},
                {timeout, 30, fun() -> listener_exit_stops_server(Credentials) end},
                {timeout, 60, fun() -> reprobe_window(Credentials) end},
                {timeout, 30, fun() -> refused_connection_fails_at_once(Credentials) end},
                {timeout, 30, fun() -> early_close_fails_the_attempt(Credentials) end},
                {timeout, 30, fun() -> one_fallback_per_round(Credentials) end}
            ]
        end}.

%% A client that completes TLS and sends nothing more is closed once the
%% handshake timeout passes, and gives its connection slot back.
silent_client(Credentials) ->
    Server = start_server(Credentials, #{max_connections => 1, tls_handshake_timeout => 300}),
    #{tcp_port := TcpPort} = ports(Server),
    {ok, Silent} = ssl:connect({127, 0, 0, 1}, TcpPort, [
        binary,
        {active, false},
        {verify, verify_none},
        {alpn_advertised_protocols, [trevrpc:qmux_alpn()]}
    ]),
    try
        ?assertEqual({error, closed}, drain(Silent)),
        Channel = connect(Credentials, Server),
        ?assertMatch({ok, <<"q">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"q">>, #{})),
        trevrpc_channel:close(Channel)
    after
        _ = ssl:close(Silent),
        trevrpc_server:stop(Server)
    end.

%% Reads until the socket closes, past the server's parameters.
drain(Socket) ->
    case ssl:recv(Socket, 0, 5000) of
        {ok, _} -> drain(Socket);
        Error -> Error
    end.

%% With one TLS handshake allowed at a time, a connection that never starts
%% its handshake holds up the next until the handshake timeout drops it.
handshake_limit(Credentials) ->
    Server = start_server(Credentials, #{max_tls_handshakes => 1, tls_handshake_timeout => 500}),
    #{tcp_port := TcpPort} = ports(Server),
    {ok, Idle} = gen_tcp:connect({127, 0, 0, 1}, TcpPort, [binary, {active, false}]),
    Channel = start_channel(Server, Credentials),
    try
        ?assertMatch(
            {error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Channel, 200)
        ),
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertEqual({error, closed}, gen_tcp:recv(Idle, 0, 5000))
    after
        gen_tcp:close(Idle),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The channel's session dying without a closed event is a lost connection.
client_session_dies(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        exit(session(Channel), kill),
        await_state(Channel, connecting),
        await_state(Channel, {ready, 2}),
        ?assertMatch({ok, <<"k">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"k">>, #{}))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The channel's current QMux session.
session(Channel) ->
    {ok, #{transport := {qmux, Session, _}, id := Id, ref := Ref}} =
        trevrpc_channel:open_stream(Channel, infinity),
    trevrpc_channel:stream_done(Channel, Id, Ref),
    Session.

%% A session whose events reach the channel before its attempt's result
%% does is adopted from them. The channel's own attempts here go to a
%% listener that never answers TLS, so only sessions started by the test,
%% owned by the channel, report to it. One that closes first fails the
%% attempt; one that connects, with its send queue in the connected event,
%% carries the channel's calls.
adopted_session(Credentials) ->
    Server = start_server(Credentials, #{}),
    #{tcp_port := TcpPort} = ports(Server),
    {ok, Silent} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, SilentPort} = inet:port(Silent),
    {ok, Channel} = trevrpc_channel:start(
        (ports(Server))#{
            tcp_port => SilentPort,
            host => {127, 0, 0, 1},
            transport => tcp,
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials)
        }
    ),
    try
        [First] = await_attempts(Channel, []),
        Gone = spawn(fun() -> ok end),
        Channel ! {qmux, Gone, {closed, connection_lost}},
        %% The closed event failed the attempt; its retry, after the first
        %% backoff, goes to the silent listener again.
        [_Retry] = await_attempts(Channel, [First]),
        {ok, Socket} = ssl:connect({127, 0, 0, 1}, TcpPort, [
            binary,
            {active, false},
            {verify, verify_none},
            {alpn_advertised_protocols, [trevrpc:qmux_alpn()]}
        ]),
        Parameters = trevrpc_quic:qmux_parameters(trevrpc:default_max_frame_size(), 64, 0, 30000),
        {ok, Session, _Queue} = qmux:start({qmux_ssl, Socket}, client, Channel, #{
            parameters => Parameters, stream_flow_control => manual
        }),
        ok = trevrpc_channel:wait_until_ready(Channel, 5000),
        ?assertEqual(Session, session(Channel)),
        ?assertMatch({ok, <<"a">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"a">>, #{}))
    after
        trevrpc_channel:close(Channel),
        gen_tcp:close(Silent),
        trevrpc_server:stop(Server)
    end.

%% The channel's connection attempts once there are some other than Old:
%% the references keying the one map in its state whose values name a
%% kind of connection.
await_attempts(Channel, Old) ->
    State = tuple_to_list(sys:get_state(Channel)),
    Attempts = [
        maps:keys(Map)
     || Map <- State,
        is_map(Map),
        map_size(Map) > 0,
        lists:all(fun is_reference/1, maps:keys(Map)),
        lists:all(fun(Value) -> is_map(Value) andalso is_map_key(kind, Value) end, maps:values(Map))
    ],
    New = [Refs || [_ | _] = Refs <- Attempts, Refs -- Old =:= Refs],
    case New of
        [Refs] ->
            Refs;
        [] ->
            timer:sleep(10),
            await_attempts(Channel, Old)
    end.

%% A server session dying without a closed event ends its connection, which
%% gives its slot back: with one slot, the client reconnects.
server_session_dies(Credentials) ->
    Server = start_server(Credentials, #{max_connections => 1}),
    Channel = connect(Credentials, Server),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        %% #state{connections = #{Monitor => Pid}} of the server; a session
        %% monitors its owner.
        Connections = maps:values(element(5, sys:get_state(Server))),
        [Session] = [
            Pid
         || Pid <- processes(),
            proc_lib:translate_initial_call(Pid) =:= {qmux, init, 1},
            {monitors, Monitors} <- [process_info(Pid, monitors)],
            lists:any(fun(Owner) -> lists:member({process, Owner}, Monitors) end, Connections)
        ],
        exit(Session, kill),
        await_state(Channel, connecting),
        await_state(Channel, {ready, 2}),
        ?assertMatch({ok, <<"k">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"k">>, #{}))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A server whose TCP listener died stops rather than serve QUIC alone.
listener_exit_stops_server(Credentials) ->
    Server = start_server(Credentials, #{}),
    Monitor = monitor(process, Server),
    Listener = element(tuple_size(sys:get_state(Server)), sys:get_state(Server)),
    ?assert(is_pid(Listener)),
    exit(Listener, kill),
    receive
        {'DOWN', Monitor, process, Server, Reason} ->
            ?assertMatch({tcp_listener, killed}, Reason)
    after 10000 -> error(server_alive)
    end.

%% QMux winning a race skips QUIC on reconnects for the reprobe interval,
%% counted from that win: a reconnect within it does not extend it. The QUIC
%% address is a UDP socket that swallows datagrams, so QUIC never connects;
%% the channel's quic_attempt/1 calls show which rounds tried it, including
%% a first round that is over before the test subscribes. The checkpoints
%% count from when the test saw the first win, which is no earlier than the
%% win itself.
reprobe_window(Credentials) ->
    Server = start_server(Credentials, #{}),
    {ok, Sink} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}, {active, false}]),
    {ok, SinkPort} = inet:port(Sink),
    #{tcp_port := TcpPort} = ports(Server),
    Interval = 6000,
    Channel = start_traced(
        #{
            host => {127, 0, 0, 1},
            port => SinkPort,
            tcp_port => TcpPort,
            fallback_delay => 50,
            reprobe_interval => Interval,
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials)
        },
        [{race, 1}, {quic_attempt, 1}, {won, 4}]
    ),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        Won = erlang:monotonic_time(millisecond),
        %% The first round raced QUIC, which never connects, and QMux won.
        ?assertEqual([race, quic_attempt, won], calls(Channel, won, [])),
        %% A sixth into the window: straight to QMux, which must not extend
        %% the window past Won + Interval.
        sleep_until(Won + Interval div 6),
        exit(session(Channel), kill),
        ?assertEqual([race, won], calls(Channel, won, [])),
        await_state(Channel, connecting),
        await_state(Channel, {ready, 2}),
        %% Past the first window, and well before one opened by the second
        %% win would close: QUIC again.
        sleep_until(Won + Interval + 500),
        exit(session(Channel), kill),
        ?assertEqual([race, quic_attempt, won], calls(Channel, won, [])),
        await_state(Channel, connecting),
        await_state(Channel, {ready, 3}),
        ?assertEqual(qmux, trevrpc_channel:transport(Channel))
    after
        _ = erlang:trace_pattern({trevrpc_channel, '_', '_'}, false, [local]),
        trevrpc_channel:close(Channel),
        gen_udp:close(Sink),
        trevrpc_server:stop(Server)
    end.

sleep_until(Time) ->
    timer:sleep(max(0, Time - erlang:monotonic_time(millisecond))).

%% A server that refuses a QMux connection (here, for being full) closes it
%% right after TLS: the attempt fails then, not at its timeout, whether the
%% session's closed event comes before or after the attempt's result.
refused_connection_fails_at_once(Credentials) ->
    Server = start_server(Credentials, #{max_connections => 1}),
    Occupant = connect(Credentials, Server),
    Channel = start_traced(
        (ports(Server))#{
            host => {127, 0, 0, 1},
            transport => tcp,
            connect_timeout => 10000,
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials)
        },
        [{retry, 1}]
    ),
    try
        receive
            {trace, Channel, call, {trevrpc_channel, retry, _}} -> ok
        after 5000 -> error(attempt_not_failed)
        end
    after
        _ = erlang:trace_pattern({trevrpc_channel, '_', '_'}, false, [local]),
        trevrpc_channel:close(Channel),
        trevrpc_channel:close(Occupant),
        trevrpc_server:stop(Server)
    end.

%% The same with the events in the order the race above cannot force: the
%% session reports its close before the attempt reports the session. The
%% attempt is held pending by a TCP listener that never answers TLS, and the
%% test sends the closed event of a session the channel has not heard of.
early_close_fails_the_attempt(Credentials) ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {ip, {127, 0, 0, 1}}, {active, false}]),
    {ok, TcpPort} = inet:port(Listen),
    Channel = start_traced(
        #{
            host => {127, 0, 0, 1},
            port => TcpPort,
            tcp_port => TcpPort,
            transport => tcp,
            connect_timeout => 20000,
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials)
        },
        [{retry, 1}]
    ),
    try
        {ok, Held} = gen_tcp:accept(Listen, 5000),
        Session = spawn(fun() -> ok end),
        Channel ! {qmux, Session, {closed, connection_lost}},
        receive
            {trace, Channel, call, {trevrpc_channel, retry, _}} -> ok
        after 5000 -> error(attempt_not_failed)
        end,
        gen_tcp:close(Held)
    after
        _ = erlang:trace_pattern({trevrpc_channel, '_', '_'}, false, [local]),
        trevrpc_channel:close(Channel),
        gen_tcp:close(Listen)
    end.

%% QMux joins a round once: when it already failed (TCP refused) and QUIC
%% fails later, the round ends instead of trying QMux again.
one_fallback_per_round(Credentials) ->
    {ok, Sink} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}, {active, false}]),
    {ok, SinkPort} = inet:port(Sink),
    {ok, Closed} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, ClosedPort} = inet:port(Closed),
    ok = gen_tcp:close(Closed),
    Channel = start_traced(
        #{
            host => {127, 0, 0, 1},
            port => SinkPort,
            tcp_port => ClosedPort,
            fallback_delay => 50,
            connect_timeout => 500,
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials)
        },
        [{tcp_attempt, 1}, {retry, 1}]
    ),
    try
        %% The first round: one QMux attempt before the retry.
        ?assertEqual([tcp_attempt, retry], calls(Channel, retry, []))
    after
        _ = erlang:trace_pattern({trevrpc_channel, '_', '_'}, false, [local]),
        trevrpc_channel:close(Channel),
        gen_udp:close(Sink)
    end.

%% Starts a channel with Opts, traced for the calls of the trevrpc_channel
%% functions in Traced from its spawn, so that a call it makes before the
%% test gets to it is not missed. The channel is the first process this one
%% spawns, and inherits the tracing; this process calls none of them.
start_traced(Opts, Traced) ->
    _ = [
        erlang:trace_pattern({trevrpc_channel, Name, Arity}, true, [local])
     || {Name, Arity} <- Traced
    ],
    1 = erlang:trace(self(), true, [call, set_on_first_spawn]),
    Started = trevrpc_channel:start(Opts),
    1 = erlang:trace(self(), false, [call, set_on_first_spawn]),
    {ok, Channel} = Started,
    Channel.

%% The traced calls of the channel until Last.
calls(Channel, Last, Acc) ->
    receive
        {trace, Channel, call, {trevrpc_channel, Last, _}} ->
            lists:reverse([Last | Acc]);
        {trace, Channel, call, {trevrpc_channel, Name, _}} ->
            calls(Channel, Last, [Name | Acc])
    after 5000 -> error({calls, lists:reverse(Acc)})
    end.
