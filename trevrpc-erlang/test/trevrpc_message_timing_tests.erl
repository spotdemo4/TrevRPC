%% When the Erlang client's response messages arrived (the `message_timing`
%% call option, `trevrpc_client:recv_timed/1,2`): the frame reader's timing
%% alone, the client's use of the times it is handed, a raw QUIC server that
%% sends messages in the pieces a test chooses, and an Erlang server over
%% native QUIC and over QMux on TLS.
-module(trevrpc_message_timing_tests).

-include_lib("eunit/include/eunit.hrl").

-define(RESPONSES, <<"/test.Timing/Responses">>).
-define(UPLOAD, <<"/test.Timing/Upload">>).
-define(UNARY, <<"/test.Timing/Unary">>).
-define(ECHO, <<"/test.Timing/Echo">>).
-define(MAX_FRAME, 65536).
%% How long the raw server waits between the pieces of a message (in
%% milliseconds), and the least the client has to measure (in microseconds):
%% a quarter of the pause. The client stamps a piece when it reads it, after
%% the network and its own scheduling, so a piece that is read late brings its
%% stamp closer to the next one's; the rest of the pause leaves room for that
%% on a loaded machine.
-define(PAUSE, 100).
-define(LEAST, 25000).

%%% The frame reader

reader() ->
    trevrpc_frame:reader(?MAX_FRAME, #{timed => true}).

%% The message frames of the chunks `[{At, Bytes}]`, as the reader returns
%% them, with the frames of other types as they are.
feed(Chunks) ->
    {Frames, _} = lists:foldl(
        fun({At, Bytes}, {Acc, Reader}) ->
            {ok, Frames, Next} = trevrpc_frame:feed(iolist_to_binary(Bytes), At, Reader),
            {Acc ++ Frames, Next}
        end,
        {[], reader()},
        Chunks
    ),
    Frames.

bytes(Frame) ->
    iolist_size(Frame).

a_message_that_came_in_one_chunk_test() ->
    Frame = trevrpc_frame:encode(message, <<"hello">>),
    ?assertEqual(
        [{message, <<"hello">>, {100, 100, bytes(Frame), 0}}], feed([{100, Frame}])
    ).

a_message_in_two_chunks_test() ->
    Frame = iolist_to_binary(trevrpc_frame:encode(message, binary:copy(<<"m">>, 300))),
    <<First:100/binary, Second/binary>> = Frame,
    ?assertEqual(
        [{message, binary:copy(<<"m">>, 300), {100, 900, byte_size(Frame), byte_size(Second)}}],
        feed([{100, First}, {900, Second}])
    ).

a_message_in_many_chunks_test() ->
    Frame = iolist_to_binary(trevrpc_frame:encode(zstd_message, binary:copy(<<"m">>, 20))),
    Chunks = [
        {At, <<Byte>>}
     || {At, Byte} <- lists:zip(lists:seq(1, byte_size(Frame)), binary_to_list(Frame))
    ],
    ?assertEqual(
        [
            {zstd_message, binary:copy(<<"m">>, 20),
                {1, byte_size(Frame), byte_size(Frame), byte_size(Frame) - 1}}
        ],
        feed(Chunks)
    ).

%% Frames of other types, known and unknown, are not part of a message's
%% timing, and carry none.
other_frames_are_left_out_test() ->
    Headers = trevrpc_frame:encode(headers, trevrpc_wire:encode_headers(#{metadata => #{}})),
    Grease = trevrpc_frame:encode_raw(trevrpc_frame:grease_type(1), binary:copy(<<"g">>, 50)),
    Status = trevrpc_frame:encode(status, trevrpc_wire:encode_status(#{code => ok})),
    Message = iolist_to_binary(trevrpc_frame:encode(message, <<"payload">>)),
    <<Head:3/binary, Tail/binary>> = Message,
    %% The message starts in the chunk of the frames before it.
    ?assertMatch(
        [
            {headers, _},
            {message, <<"payload">>, {20, 70, _, _}},
            {status, _}
        ],
        feed([{20, [Headers, Grease, Head]}, {70, [Tail, Status]}])
    ),
    [_, {message, _, {20, 70, Wire, Later}}, _] = feed([
        {20, [Headers, Grease, Head]}, {70, [Tail, Status]}
    ]),
    ?assertEqual({byte_size(Message), byte_size(Tail)}, {Wire, Later}).

%% A message that starts where a chunk ends, the first byte of the next
%% one, comes with that chunk, and one that starts in a chunk comes with it.
a_message_starts_in_the_chunk_of_its_first_byte_test() ->
    One = iolist_to_binary(trevrpc_frame:encode(message, <<"one">>)),
    Two = iolist_to_binary(trevrpc_frame:encode(message, <<"two">>)),
    Size = byte_size(One),
    ?assertEqual(
        [{message, <<"one">>, {10, 10, Size, 0}}, {message, <<"two">>, {20, 20, Size, 0}}],
        feed([{10, One}, {20, Two}])
    ),
    <<TwoHead:2/binary, TwoTail/binary>> = Two,
    ?assertEqual(
        [
            {message, <<"one">>, {10, 10, Size, 0}},
            {message, <<"two">>, {10, 20, Size, byte_size(TwoTail)}}
        ],
        feed([{10, [One, TwoHead]}, {20, TwoTail}])
    ).

%% A frame header that a chunk ends in the middle of belongs to the chunk
%% that began it.
a_split_header_is_timed_from_its_first_byte_test() ->
    Message = iolist_to_binary(trevrpc_frame:encode(message, binary:copy(<<"m">>, 200))),
    <<Type:1/binary, Rest/binary>> = Message,
    ?assertEqual(
        [{message, binary:copy(<<"m">>, 200), {5, 6, byte_size(Message), byte_size(Rest)}}],
        feed([{5, Type}, {6, Rest}])
    ),
    %% Whose length is split too.
    <<Head:2/binary, Tail/binary>> = Message,
    ?assertEqual(
        [{message, binary:copy(<<"m">>, 200), {5, 7, byte_size(Message), byte_size(Tail) + 1}}],
        feed([{5, Type}, {6, binary:part(Head, 1, 1)}, {7, Tail}])
    ).

%% A skipped frame that spans chunks does not move the message after it.
a_skipped_frame_across_chunks_test() ->
    Grease = iolist_to_binary(
        trevrpc_frame:encode_raw(trevrpc_frame:grease_type(1), binary:copy(<<"g">>, 500))
    ),
    Message = iolist_to_binary(trevrpc_frame:encode(message, <<"after">>)),
    <<GreaseHead:100/binary, GreaseTail/binary>> = Grease,
    ?assertEqual(
        [{message, <<"after">>, {3, 3, byte_size(Message), 0}}],
        feed([{1, GreaseHead}, {2, GreaseTail}, {3, Message}])
    ),
    <<Start:2/binary, End/binary>> = Message,
    ?assertEqual(
        [{message, <<"after">>, {2, 3, byte_size(Message), byte_size(End)}}],
        feed([{1, GreaseHead}, {2, [GreaseTail, Start]}, {3, End}])
    ).

an_untimed_reader_returns_no_times_test() ->
    Frame = iolist_to_binary(trevrpc_frame:encode(message, <<"hello">>)),
    Reader = trevrpc_frame:reader(?MAX_FRAME),
    ?assertEqual(false, trevrpc_frame:timed(Reader)),
    ?assertMatch({ok, [{message, <<"hello">>}], _}, trevrpc_frame:feed(Frame, Reader)),
    %% It ignores the time of a chunk.
    ?assertMatch({ok, [{message, <<"hello">>}], _}, trevrpc_frame:feed(Frame, 5, Reader)).

%%% The calls of a raw server

responses_call(Channel, Opts) ->
    {ok, Call} = trevrpc_client:server_stream(
        Channel, ?RESPONSES, <<"go">>, maps:merge(#{message_timing => true}, Opts)
    ),
    Call.

with_peer(Fun) ->
    trevrpc_test_message_streams:with_peer(?MAX_FRAME, #{}, Fun).

%% The call's REQUEST on the server's side, and the stream it came on.
request(Conn) ->
    {Id, Request, _Rest} = trevrpc_test_message_streams:request_and_rest(Conn, ?MAX_FRAME),
    {Id, Request}.

send(Conn, Id, Frames, Fin) ->
    ok = quic:send_data(Conn, Id, Frames, Fin).

headers() ->
    trevrpc_frame:encode(headers, trevrpc_wire:encode_headers(#{metadata => #{}})).

status() ->
    trevrpc_frame:encode(status, trevrpc_wire:encode_status(#{code => ok, metadata => #{}})).

message(Size) ->
    trevrpc_frame:encode(message, binary:copy(<<"m">>, Size)).

%% The message stream of flow `Flow` that carries `Frame`, as one binary.
message_stream_bytes(Flow, Frame) ->
    iolist_to_binary(trevrpc_message_stream:encode(Flow, Frame)).

stream(Conn, Bytes, Fin) ->
    {ok, Id} = quic:open_unidirectional_stream(Conn),
    ok = quic:send_data(Conn, Id, Bytes, Fin),
    Id.

%% Reads the call's next message with its timing, which must exist.
timed(Call) ->
    {ok, Message, Timing} = trevrpc_client:recv_timed(Call, 10000),
    ?assertMatch(
        #{
            first_byte_at := _,
            last_byte_at := _,
            wire_size := _,
            later_bytes := _
        },
        Timing
    ),
    {Message, Timing}.

%% The times of a timing were taken between `Before` and `After`, readings of
%% `erlang:monotonic_time(microsecond)`.
within(Before, After, #{first_byte_at := First, last_byte_at := Last}) ->
    ?assert(Before =< First),
    ?assert(First =< Last),
    ?assert(Last =< After).

clock() ->
    erlang:monotonic_time(microsecond).

%% The timing of a message written in two pieces with a pause: the least the
%% pause, the size of the frame, and the bytes of the second piece.
a_message_in_two_reads_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{}),
        {Id, _} = request(Conn),
        Frame = iolist_to_binary(message(600)),
        <<First:200/binary, Second/binary>> = Frame,
        Before = clock(),
        send(Conn, Id, [headers(), First], false),
        timer:sleep(?PAUSE),
        send(Conn, Id, Second, false),
        {Message, #{first_byte_at := At, last_byte_at := Last} = Timing} = timed(Call),
        After = clock(),
        ?assertEqual(binary:copy(<<"m">>, 600), Message),
        ?assertEqual(byte_size(Frame), maps:get(wire_size, Timing)),
        ?assertEqual(byte_size(Second), maps:get(later_bytes, Timing)),
        ?assert(Last - At >= ?LEAST),
        within(Before, After, Timing)
    end).

a_message_in_one_read_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{}),
        {Id, _} = request(Conn),
        Frame = iolist_to_binary(message(600)),
        Before = clock(),
        send(Conn, Id, [headers(), Frame], false),
        {_, Timing} = timed(Call),
        After = clock(),
        ?assertMatch(#{wire_size := 603, later_bytes := 0}, Timing),
        ?assertEqual(maps:get(first_byte_at, Timing), maps:get(last_byte_at, Timing)),
        within(Before, After, Timing)
    end).

%% The headers, and a frame of a type nobody knows, which come in the same
%% read as the start of the message, are not part of its size.
frames_before_the_message_are_left_out_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{}),
        {Id, _} = request(Conn),
        Grease = trevrpc_frame:encode_raw(trevrpc_frame:grease_type(1), binary:copy(<<"g">>, 80)),
        Frame = iolist_to_binary(message(300)),
        <<First:50/binary, Second/binary>> = Frame,
        send(Conn, Id, [headers(), Grease, First], false),
        timer:sleep(?PAUSE),
        send(Conn, Id, Second, false),
        {_, Timing} = timed(Call),
        ?assertEqual(byte_size(Frame), maps:get(wire_size, Timing)),
        ?assertEqual(byte_size(Second), maps:get(later_bytes, Timing)),
        ?assert(maps:get(last_byte_at, Timing) - maps:get(first_byte_at, Timing) >= ?LEAST),
        %% A message that comes whole after another frame's own read.
        send(Conn, Id, Grease, false),
        timer:sleep(?PAUSE),
        send(Conn, Id, Frame, false),
        {_, Whole} = timed(Call),
        ?assertMatch(#{wire_size := 303, later_bytes := 0}, Whole),
        ?assertEqual(maps:get(first_byte_at, Whole), maps:get(last_byte_at, Whole))
    end).

%% A frame header the first read ends in the middle of.
a_split_header_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{}),
        {Id, _} = request(Conn),
        Frame = iolist_to_binary(message(300)),
        <<First:1/binary, Second/binary>> = Frame,
        send(Conn, Id, [headers(), First], false),
        timer:sleep(?PAUSE),
        send(Conn, Id, Second, false),
        {_, Timing} = timed(Call),
        ?assertEqual(byte_size(Frame), maps:get(wire_size, Timing)),
        ?assertEqual(byte_size(Second), maps:get(later_bytes, Timing)),
        ?assert(maps:get(last_byte_at, Timing) - maps:get(first_byte_at, Timing) >= ?LEAST)
    end).

%% The channel stamps a read when it routes it, not when the call takes it,
%% so a caller that falls behind sees when the bytes arrived.
a_slow_caller_sees_the_arrival_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{}),
        {Id, _} = request(Conn),
        Frame = iolist_to_binary(message(300)),
        <<First:100/binary, Second/binary>> = Frame,
        send(Conn, Id, [headers(), First], false),
        timer:sleep(?PAUSE),
        send(Conn, Id, Second, false),
        timer:sleep(?PAUSE),
        {_, Timing} = timed(Call),
        ?assert(maps:get(last_byte_at, Timing) - maps:get(first_byte_at, Timing) >= ?LEAST),
        ?assert(clock() - maps:get(last_byte_at, Timing) >= ?LEAST)
    end).

%% The timing travels with a message the call read ahead for its headers, and
%% with each message of the ones that follow.
a_message_read_ahead_keeps_its_timing_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{}),
        {Id, _} = request(Conn),
        One = iolist_to_binary(message(100)),
        <<Part:40/binary, Rest/binary>> = One,
        %% No HEADERS: the first message answers the call's headers.
        send(Conn, Id, Part, false),
        timer:sleep(?PAUSE),
        send(Conn, Id, [Rest, message(10), status()], true),
        ?assertEqual({ok, #{}}, trevrpc_client:headers(Call)),
        {_, First} = timed(Call),
        ?assertEqual(100 + 3, maps:get(wire_size, First)),
        ?assertEqual(byte_size(Rest), maps:get(later_bytes, First)),
        ?assert(maps:get(last_byte_at, First) - maps:get(first_byte_at, First) >= ?LEAST),
        {_, Second} = timed(Call),
        ?assertMatch(#{wire_size := 12, later_bytes := 0}, Second),
        ?assertEqual(maps:get(first_byte_at, Second), maps:get(last_byte_at, Second)),
        ?assertMatch({eof, #{}}, trevrpc_client:recv_timed(Call, 10000))
    end).

%% Chunks the test hands the call itself, with times of its own.
injected_times_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{}),
        {_Id, _} = request(Conn),
        Ref = trevrpc_stream:ref(trevrpc_client:stream(Call)),
        Frame = iolist_to_binary(message(50)),
        <<First:20/binary, Second/binary>> = Frame,
        Inject = fun(Bytes, At) ->
            self() ! {trevrpc_stream, Ref, {data, iolist_to_binary(Bytes), false, At}}
        end,
        Inject([headers(), First], 1000),
        Inject(Second, 5000),
        Inject([message(1), message(2)], 9000),
        ?assertEqual(
            {ok, binary:copy(<<"m">>, 50), #{
                first_byte_at => 1000,
                last_byte_at => 5000,
                wire_size => 52,
                later_bytes => byte_size(Second)
            }},
            trevrpc_client:recv_timed(Call, 10000)
        ),
        [
            ?assertEqual(
                {ok, binary:copy(<<"m">>, Size), #{
                    first_byte_at => 9000,
                    last_byte_at => 9000,
                    wire_size => 3 + Size - 1,
                    later_bytes => 0
                }},
                trevrpc_client:recv_timed(Call, 10000)
            )
         || Size <- [1, 2]
        ]
    end).

%% The plain receive returns the message alone, and does not need the times.
recv_ignores_the_times_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{}),
        {Id, _} = request(Conn),
        send(Conn, Id, [headers(), message(5), message(6), message(7), status()], true),
        ?assertEqual({ok, <<"mmmmm">>}, trevrpc_client:recv(Call)),
        ?assertEqual({ok, <<"mmmmmm">>}, trevrpc_client:recv(Call, 10000)),
        ?assertMatch({ok, <<"mmmmmmm">>, #{wire_size := 9}}, trevrpc_client:recv_timed(Call)),
        ?assertMatch({eof, #{}}, trevrpc_client:recv(Call))
    end).

%% A call without the option gets none, whatever the path, and nothing stamps
%% its bytes.
a_call_without_the_option_has_no_timing_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{message_timing => false, delivery => unreliable()}),
        {Id, #{datagram_flow := Flow}} = request(Conn),
        send(Conn, Id, [headers(), message(10)], false),
        ?assertEqual({ok, binary:copy(<<"m">>, 10), none}, trevrpc_client:recv_timed(Call, 10000)),
        %% The chunk was routed without a time.
        Ref = trevrpc_stream:ref(trevrpc_client:stream(Call)),
        send(Conn, Id, message(11), false),
        receive
            {trevrpc_stream, Ref, Event} ->
                ?assertMatch({data, _, false}, Event),
                self() ! {trevrpc_stream, Ref, Event}
        after 10000 -> erlang:error(no_event)
        end,
        ?assertEqual({ok, binary:copy(<<"m">>, 11), none}, trevrpc_client:recv_timed(Call, 10000)),
        ok = quic:send_datagram(Conn, trevrpc_datagram:encode_messages(Flow, [<<"dg">>])),
        ?assertEqual({ok, <<"dg">>, none}, trevrpc_client:recv_timed(Call, 10000)),
        _ = stream(Conn, message_stream_bytes(Flow, message(3000)), true),
        ?assertEqual(
            {ok, binary:copy(<<"m">>, 3000), none}, trevrpc_client:recv_timed(Call, 10000)
        )
    end).

unreliable() ->
    #{responses => unreliable}.

%% The messages of a datagram arrived at once.
datagram_messages_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{delivery => unreliable()}),
        {Id, #{datagram_flow := Flow}} = request(Conn),
        send(Conn, Id, headers(), false),
        Before = clock(),
        ok = quic:send_datagram(Conn, trevrpc_datagram:encode_messages(Flow, [<<"a">>, <<"bcd">>])),
        {<<"a">>, A} = timed(Call),
        {<<"bcd">>, B} = timed(Call),
        After = clock(),
        ?assertMatch(#{wire_size := 3, later_bytes := 0}, A),
        ?assertMatch(#{wire_size := 5, later_bytes := 0}, B),
        ?assertEqual(maps:get(first_byte_at, A), maps:get(last_byte_at, A)),
        ?assertEqual(maps:get(first_byte_at, B), maps:get(last_byte_at, B)),
        within(Before, After, A),
        within(Before, After, B)
    end).

%% A datagram that comes before the headers waits for them, with its times.
an_early_datagram_keeps_its_timing_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{delivery => unreliable()}),
        {Id, #{datagram_flow := Flow}} = request(Conn),
        Before = clock(),
        ok = quic:send_datagram(Conn, trevrpc_datagram:encode_messages(Flow, [<<"early">>])),
        timer:sleep(?PAUSE),
        send(Conn, Id, headers(), false),
        {<<"early">>, Timing} = timed(Call),
        ?assertMatch(#{wire_size := 7, later_bytes := 0}, Timing),
        ?assert(Before =< maps:get(first_byte_at, Timing)),
        %% It arrived before the headers did.
        ?assert(clock() - maps:get(first_byte_at, Timing) >= ?LEAST)
    end).

%% A message stream is timed by the bytes of its own stream, and the stream's
%% type and flow ID are not part of its size.
message_stream_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel, #{delivery => #{responses => droppable}}),
        {Id, #{datagram_flow := Flow}} = request(Conn),
        send(Conn, Id, headers(), false),
        Frame = iolist_to_binary(message(500)),
        <<First:100/binary, Second/binary>> = Frame,
        Before = clock(),
        %% In two reads, the first with the prefix.
        Split = stream(Conn, message_stream_bytes(Flow, First), false),
        timer:sleep(?PAUSE),
        send(Conn, Split, Second, true),
        {_, Timing} = timed(Call),
        After = clock(),
        ?assertEqual(byte_size(Frame), maps:get(wire_size, Timing)),
        ?assertEqual(byte_size(Second), maps:get(later_bytes, Timing)),
        ?assert(maps:get(last_byte_at, Timing) - maps:get(first_byte_at, Timing) >= ?LEAST),
        within(Before, After, Timing),
        %% In one read.
        _ = stream(Conn, message_stream_bytes(Flow, message(40)), true),
        {_, Whole} = timed(Call),
        ?assertMatch(#{wire_size := 42, later_bytes := 0}, Whole),
        ?assertEqual(maps:get(first_byte_at, Whole), maps:get(last_byte_at, Whole)),
        %% Its prefix in a read of its own, before the frame.
        Prefixed = stream(Conn, message_stream_bytes(Flow, []), false),
        timer:sleep(?PAUSE),
        send(Conn, Prefixed, message(40), true),
        {_, After_prefix} = timed(Call),
        ?assertMatch(#{wire_size := 42, later_bytes := 0}, After_prefix),
        ?assertEqual(
            maps:get(first_byte_at, After_prefix), maps:get(last_byte_at, After_prefix)
        )
    end).

%% The option does not change a client-streaming call, which has no timed
%% receive, and stamps none of its bytes.
client_streaming_ignores_the_option_test() ->
    with_peer(fun(Channel, Conn) ->
        {ok, Call} = trevrpc_client:client_stream(Channel, ?UPLOAD, #{message_timing => true}),
        {Id, _} = request(Conn),
        send(Conn, Id, [headers(), message(4), status()], true),
        Ref = trevrpc_stream:ref(trevrpc_client:stream(Call)),
        receive
            {trevrpc_stream, Ref, Event} ->
                ?assertMatch({data, _, _}, Event),
                self() ! {trevrpc_stream, Ref, Event}
        after 10000 -> erlang:error(no_event)
        end,
        ?assertEqual({ok, <<"mmmm">>, none}, trevrpc_client:recv_timed(Call, 10000)),
        ?assertMatch({eof, #{}}, trevrpc_client:recv_timed(Call, 10000))
    end).

%%% An Erlang server

echo(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            echo(Call);
        eof ->
            ok
    end.

timing_test_() ->
    [{atom_to_list(Transport), calls(Transport)} || Transport <- [quic, tcp]].

calls(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"a response is timed", fun timed_echo_test/1},
                {"a call without the option is not", fun untimed_echo_test/1},
                {"a replayed call stays timed", fun replay_test/1},
                {"a unary call ignores the option", fun unary_test/1}
            ]
        ]
    end}.

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        cert => Cert,
        key => Key,
        routes => #{
            ?ECHO => #{kind => bidirectional_streaming, handler => fun echo/1},
            ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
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

timed_echo_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?ECHO, #{message_timing => true}),
    Before = clock(),
    ok = trevrpc_client:send(Call, <<"hello">>),
    {ok, <<"hello">>, Timing} = trevrpc_client:recv_timed(Call, 10000),
    After = clock(),
    ?assertMatch(#{wire_size := 7}, Timing),
    within(Before, After, Timing),
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({eof, _}, trevrpc_client:recv_timed(Call, 10000)).

untimed_echo_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?ECHO, #{}),
    ok = trevrpc_client:send(Call, <<"hello">>),
    ?assertEqual({ok, <<"hello">>, none}, trevrpc_client:recv_timed(Call, 10000)),
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({eof, _}, trevrpc_client:recv_timed(Call)).

%% The server refuses the optimistic stream compression of the call, which
%% starts again on a new stream that is timed as the first was.
replay_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?ECHO, #{
        message_timing => true, compression => stream
    }),
    First = trevrpc_stream:id(trevrpc_client:stream(Call)),
    ok = trevrpc_client:send(Call, <<"again">>),
    {ok, <<"again">>, Timing} = trevrpc_client:recv_timed(Call, 10000),
    ?assertNotEqual(First, trevrpc_stream:id(trevrpc_client:stream(Call))),
    ?assertMatch(#{wire_size := 7, later_bytes := 0}, Timing),
    ok = trevrpc_client:send(Call, <<"more">>),
    ?assertMatch({ok, <<"more">>, #{wire_size := 6}}, trevrpc_client:recv_timed(Call, 10000)),
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({eof, _}, trevrpc_client:recv_timed(Call, 10000)).

unary_test(#{channel := Channel}) ->
    ?assertMatch(
        {ok, <<"x">>, _},
        trevrpc_client:unary(Channel, ?UNARY, <<"x">>, #{message_timing => true})
    ).
