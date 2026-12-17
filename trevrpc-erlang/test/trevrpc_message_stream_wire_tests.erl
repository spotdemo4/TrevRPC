%% Message streams on the wire, between the runtime and a raw QUIC peer that
%% sends and expects what the Erlang client never does: streams of unknown
%% types, streams that break the protocol, streams that arrive late or never
%% end, and a server that sends response message streams by hand.
-module(trevrpc_message_stream_wire_tests).

-include_lib("eunit/include/eunit.hrl").

-define(SINK, <<"/test.Wire/Sink">>).
-define(HOLD, <<"/test.Wire/Hold">>).
-define(UNARY, <<"/test.Wire/Unary">>).
-define(PUSH, <<"/test.Wire/Push">>).
-define(MAX_FRAME, 65536).
-define(CANCELLED, 1).
-define(HOOK, trevrpc_message_stream_wire_hook).

%%% The server under test

routes() ->
    #{
        %% Answers "<requests>:<on message streams>".
        ?SINK => #{
            kind => client_streaming, handler => fun sink/1, delivery => #{requests => droppable}
        },
        %% As ?SINK, once the test says so after the requests ended.
        ?HOLD => #{
            kind => client_streaming, handler => fun hold/1, delivery => #{requests => droppable}
        },
        %% Does what its requests say: "send:<n>" sends response <n>, of 5000
        %% bytes, "tagged:<n>:<group>:<layer>" sends it with those message
        %% options, "supersede" abandons the responses being written, and
        %% "supersede:<group>" those of the groups below <group>.
        ?PUSH => #{
            kind => bidirectional_streaming,
            handler => fun push/1,
            delivery => #{responses => droppable}
        },
        ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
    }.

push(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, <<"send:", N/binary>>} ->
            Message = <<(binary_to_integer(N)):32, (binary:copy(<<"p">>, 5000))/binary>>,
            ok = trevrpc_call:send(Call, Message),
            push(Call);
        {ok, <<"tagged:", Rest/binary>>} ->
            [N, Group, Layer] = [
                binary_to_integer(Part)
             || Part <- binary:split(Rest, <<":">>, [global])
            ],
            Message = <<N:32, (binary:copy(<<"p">>, 5000))/binary>>,
            ok = trevrpc_call:send(Call, Message, #{group => Group, layer => Layer}),
            push(Call);
        {ok, <<"supersede">>} ->
            ok = trevrpc_call:supersede(Call),
            push(Call);
        {ok, <<"supersede:", Group/binary>>} ->
            ok = trevrpc_call:supersede(Call, [{before_group, binary_to_integer(Group)}]),
            push(Call);
        eof ->
            ok;
        {error, _} = Error ->
            Error
    end.

sink(Call) ->
    case count(Call, 0) of
        {ok, Received} -> {ok, counts(Received, Call)};
        {error, _} = Error -> Error
    end.

hold(Call) ->
    case count(Call, 0) of
        {ok, Received} ->
            ?HOOK ! {request_ended, self()},
            receive
                finish -> ok
            after 10000 -> erlang:error(never_finished)
            end,
            {ok, counts(Received, Call)};
        {error, _} = Error ->
            Error
    end.

count(Call, Received) ->
    case trevrpc_call:recv(Call) of
        {ok, _} -> count(Call, Received + 1);
        eof -> {ok, Received};
        {error, _} = Error -> Error
    end.

counts(Received, Call) ->
    iolist_to_binary(
        io_lib:format("~b:~b", [Received, trevrpc_call:message_streams_received(Call)])
    ).

setup() ->
    {ok, _} = application:ensure_all_started(quic),
    logger:set_primary_config(level, none),
    Credentials = trevrpc_test_tls:credentials(),
    #{
        credentials => Credentials,
        server => start_server(Credentials, #{}),
        %% Its listener has erlang_quic report peer resets as WebTransport
        %% needs them, on native connections too.
        webtransport_server => start_server(Credentials, #{webtransport => true})
    }.

start_server(Credentials, Opts) ->
    trevrpc_test_support:start_server(
        Credentials, #{tcp => false, max_frame_size => ?MAX_FRAME, routes => routes()}, Opts
    ).

cleanup(#{server := Server, webtransport_server := WebTransportServer}) ->
    trevrpc_server:stop(Server),
    trevrpc_server:stop(WebTransportServer),
    logger:set_primary_config(level, notice).

%%% A raw QUIC peer

%% Connects to the server's native QUIC listener; the connection's events
%% come to the calling process.
connect(Server) ->
    connect(Server, #{}).

%% ... with `Extra` QUIC options, which a peer sets to take few streams, or
%% small ones, whose credit the test returns as it reads them.
connect(Server, Extra) ->
    {ok, Port} = trevrpc_server:port(Server),
    Opts = (trevrpc_quic:transport_opts(?MAX_FRAME, 64, 30000))#{verify => false},
    {ok, Conn} = quic:connect("127.0.0.1", Port, maps:merge(Opts, Extra), self()),
    receive
        {quic, Conn, {connected, _}} -> Conn
    after 10000 -> erlang:error(not_connected)
    end.

%% Opens a call's stream with its REQUEST, asking for message streams on
%% `Flow` as a client does, and waits for the ANSWER.
open_call(Conn, Method, Flow) ->
    open_call(Conn, Method, Flow, true).

open_call(Conn, Method, Flow, MessageStreams) ->
    open_call(Conn, Method, client_streaming, Flow, MessageStreams).

open_call(Conn, Method, Kind, Flow, MessageStreams) ->
    {ok, Id} = quic:open_stream(Conn),
    Fields = #{
        method => Method, kind => Kind, datagram_flow => Flow, message_streams => MessageStreams
    },
    ok = quic:send_data(
        Conn, Id, trevrpc_frame:encode(request, trevrpc_wire:encode_request(Fields)), false
    ),
    Id.

%% The next frame of stream `Id` the server sent and the test did not take
%% yet, which the test reads from the stream's events as they come.
next_frame(Conn, Id) ->
    case get({frames, Id}) of
        [Frame | Rest] ->
            put({frames, Id}, Rest),
            Frame;
        _ ->
            receive
                {quic, Conn, {stream_data, Id, Bin, _Fin}} ->
                    Reader =
                        case get({reader, Id}) of
                            undefined -> trevrpc_frame:reader(?MAX_FRAME);
                            Known -> Known
                        end,
                    {ok, Frames, Next} = trevrpc_frame:feed(Bin, Reader),
                    put({reader, Id}, Next),
                    put({frames, Id}, Frames),
                    next_frame(Conn, Id)
            after 10000 ->
                erlang:error(no_frame)
            end
    end.

%% The frames of stream `Id` up to its STATUS.
frames(Conn, Id) ->
    case next_frame(Conn, Id) of
        {status, _} = Status -> [Status];
        Frame -> [Frame | frames(Conn, Id)]
    end.

%% The call's ANSWER: whether it accepts message streams.
answer(Conn, Id) ->
    {answer, Payload} = next_frame(Conn, Id),
    {ok, #{message_streams := Accepted}} = trevrpc_wire:decode_answer(Payload),
    Accepted.

%% The response of a call that ended: its messages and its status.
response(Conn, Id) ->
    Frames = frames(Conn, Id),
    {ok, Status} = trevrpc_wire:decode_status(hd([Payload || {status, Payload} <- Frames])),
    {[Message || {message, Message} <- Frames], maps:get(code, Status)}.

%% Ends the requests of stream `Id`, announcing `Count` message streams if
%% it ended any.
finish(Conn, Id, 0) ->
    ok = quic:send_data(Conn, Id, [], true);
finish(Conn, Id, Count) ->
    ok = quic:send_data(Conn, Id, trevrpc_frame:encode_stream_count(Count), true).

%% Sends `Bytes` on a new unidirectional stream, finishing it if `Fin`, and
%% returns its ID.
uni(Conn, Bytes, Fin) ->
    {ok, Id} = quic:open_unidirectional_stream(Conn),
    ok = quic:send_data(Conn, Id, Bytes, Fin),
    Id.

%% A whole message stream of `Flow` carrying `Message`.
message_stream(Conn, Flow, Message) ->
    uni(Conn, trevrpc_message_stream:encode(Flow, trevrpc_frame:encode(message, Message)), true).

%% Waits for the server to stop stream `Id`, and returns its code.
stopped(Conn, Id) ->
    receive
        {quic, Conn, {stop_sending, Id, Code}} -> Code
    after 10000 ->
        erlang:error({not_stopped, Id})
    end.

%%% Tests on the server

server_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 60, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"the ANSWER accepts message streams only where they can come", fun answer_test/1},
                {"a call reads the message streams of its flow", fun streams_test/1},
                {"streams that arrive after the request FIN count", fun late_streams_test/1},
                {"a malformed stream fails the call, before the FIN", fun malformed_test/1},
                {"a malformed stream that arrives during the wait fails the call",
                    fun malformed_wait_test/1},
                {"streams that belong to no call are stopped", fun stopped_test/1},
                {"streams that arrive after the direction ended are stopped", fun ended_test/1},
                {"a stream that never ends is stopped with its direction", fun stalled_test/1},
                {"a reset stream is dropped", fun reset_test/1},
                {"reset streams leave room for the streams behind them",
                    fun resets_leave_room_test/1},
                {"responses the handler supersedes are abandoned", fun supersede_responses_test/1},
                {"responses the handler supersedes by tag are abandoned, and others not",
                    fun supersede_responses_by_tag_test/1},
                {"unknown frames in a stream are skipped", fun unknown_frames_test/1}
            ]
        ]
    end}.

answer_test(#{server := Server}) ->
    Conn = connect(Server),
    %% Streamed requests, asked for.
    Accepting = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Accepting)),
    %% Not asked for.
    Silent = open_call(Conn, ?SINK, 2, false),
    ok = finish(Conn, Silent, 0),
    ?assertMatch({[<<"0:0">>], ok}, response(Conn, Silent)),
    %% A single request has no message streams.
    {ok, Unary} = quic:open_stream(Conn),
    Fields = #{method => ?UNARY, kind => unary, datagram_flow => 3, message_streams => true},
    ok = quic:send_data(
        Conn,
        Unary,
        [
            trevrpc_frame:encode(request, trevrpc_wire:encode_request(Fields)),
            trevrpc_frame:encode(message, <<"x">>)
        ],
        true
    ),
    ?assertMatch({[<<"x">>], ok}, response(Conn, Unary)),
    ok = finish(Conn, Accepting, 0),
    ?assertMatch({[<<"0:0">>], ok}, response(Conn, Accepting)).

streams_test(#{server := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    _ = [message_stream(Conn, 1, <<"m", N>>) || N <- lists:seq(1, 3)],
    %% Two more on the call's own stream.
    ok = quic:send_data(Conn, Id, trevrpc_frame:encode(message, <<"a">>), false),
    ok = finish(Conn, Id, 3),
    ?assertMatch({[<<"4:3">>], ok}, response(Conn, Id)).

%% The request FIN comes before the streams its STREAM_COUNT announced: the
%% call waits for them, without a time limit of its own.
late_streams_test(#{server := Server}) ->
    Waits = trace_waits(),
    try
        Conn = connect(Server),
        Id = open_call(Conn, ?SINK, 1),
        ?assert(answer(Conn, Id)),
        ok = finish(Conn, Id, 2),
        %% The call waits for the two streams its end announced, and sends
        %% nothing yet: they only come now.
        await_wait(2),
        _ = message_stream(Conn, 1, <<"late">>),
        _ = message_stream(Conn, 1, <<"later">>),
        ?assertMatch({[<<"2:2">>], ok}, response(Conn, Id))
    after
        stop_waits(Waits)
    end.

malformed_test(#{server := Server}) ->
    Conn = connect(Server),
    Frame = trevrpc_frame:encode(message, <<"m">>),
    Streams = [
        %% Ends without a message.
        trevrpc_message_stream:encode(1, []),
        %% Two messages.
        trevrpc_message_stream:encode(1, [Frame, Frame]),
        %% A frame no message stream carries.
        trevrpc_message_stream:encode(1, [Frame, trevrpc_frame:encode(headers, <<>>)]),
        trevrpc_message_stream:encode(1, trevrpc_frame:encode(zstd_stream_message, <<"z">>)),
        trevrpc_message_stream:encode(1, trevrpc_frame:encode(field_message, <<"f">>)),
        trevrpc_message_stream:encode(1, trevrpc_frame:encode(zstd_field_message, <<"z">>)),
        %% Ends inside a frame.
        trevrpc_message_stream:encode(1, binary:part(iolist_to_binary(Frame), 0, 2))
    ],
    [
        begin
            Id = open_call(Conn, ?SINK, 1),
            ?assert(answer(Conn, Id)),
            _ = uni(Conn, Stream, true),
            ?assertMatch({[], invalid_argument}, response(Conn, Id))
        end
     || Stream <- Streams
    ].

%% A stream that breaks the protocol fails the call, though the requests
%% ended already and the call waits for the streams it announced.
malformed_wait_test(#{server := Server}) ->
    Waits = trace_waits(),
    try
        Conn = connect(Server),
        Id = open_call(Conn, ?SINK, 1),
        ?assert(answer(Conn, Id)),
        ok = finish(Conn, Id, 1),
        await_wait(1),
        _ = uni(Conn, trevrpc_message_stream:encode(1, []), true),
        %% The failure reaches the handler: the requests do not end cleanly.
        ?assertMatch({[], invalid_argument}, response(Conn, Id))
    after
        stop_waits(Waits)
    end.

%% A stream of an unknown type, of grease, of flow 0 or of a flow that no
%% call has, of a call that did not ask for message streams or does not read
%% requests, is stopped with code 1, and the call that has the connection
%% goes on.
stopped_test(#{server := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    Silent = open_call(Conn, ?SINK, 2, false),
    {ok, Unary} = quic:open_stream(Conn),
    Fields = #{method => ?UNARY, kind => unary, datagram_flow => 3, message_streams => true},
    ok = quic:send_data(
        Conn, Unary, trevrpc_frame:encode(request, trevrpc_wire:encode_request(Fields)), false
    ),
    Frame = trevrpc_frame:encode(message, <<"m">>),
    Header = fun(Type, Flow) -> [qmux_varint:encode(Type), qmux_varint:encode(Flow)] end,
    Stopped = [
        %% A type that is reserved, and one that is never assigned.
        uni(Conn, [Header(1, 1), Frame], false),
        uni(Conn, [Header(trevrpc_frame:grease_type(0), 1), Frame], false),
        %% The flow of no call.
        uni(Conn, [Header(0, 0), Frame], false),
        uni(Conn, [Header(0, 99), Frame], false),
        %% A call that did not ask for them.
        uni(Conn, [Header(0, 2), Frame], false),
        %% A call that reads no streams of messages.
        uni(Conn, [Header(0, 3), Frame], false)
    ],
    ?assertEqual([?CANCELLED || _ <- Stopped], [stopped(Conn, Stream) || Stream <- Stopped]),
    %% One that ends before its flow ID belongs to no call: ignored.
    _ = uni(Conn, [qmux_varint:encode(0)], true),
    _ = message_stream(Conn, 1, <<"ok">>),
    ok = finish(Conn, Id, 1),
    ?assertMatch({[<<"1:1">>], ok}, response(Conn, Id)),
    ok = finish(Conn, Silent, 0),
    ?assertMatch({[<<"0:0">>], ok}, response(Conn, Silent)).

%% Once the handler read the end of the requests, nothing more is read: the
%% streams that come now are stopped, and the call does not wait for them.
ended_test(#{server := Server}) ->
    true = register(?HOOK, self()),
    try
        Conn = connect(Server),
        Id = open_call(Conn, ?HOLD, 1),
        ?assert(answer(Conn, Id)),
        _ = message_stream(Conn, 1, <<"read">>),
        ok = finish(Conn, Id, 1),
        Handler =
            receive
                {request_ended, Pid} -> Pid
            after 10000 -> erlang:error(not_ended)
            end,
        Late = uni(
            Conn, trevrpc_message_stream:encode(1, trevrpc_frame:encode(message, <<"late">>)), false
        ),
        ?assertEqual(?CANCELLED, stopped(Conn, Late)),
        Handler ! finish,
        ?assertMatch({[<<"1:1">>], ok}, response(Conn, Id))
    after
        unregister(?HOOK)
    end.

%% A stream that stalls in the middle of a frame holds the call's stream
%% credit while it is read: when the requests end, it is stopped.
stalled_test(#{server := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    %% A frame of 100 bytes, 10 of which arrive.
    Stalled = uni(
        Conn,
        trevrpc_message_stream:encode(1, partial(100, 10)),
        false
    ),
    ok = finish(Conn, Id, 0),
    ?assertMatch({[<<"0:0">>], ok}, response(Conn, Id)),
    ?assertEqual(?CANCELLED, stopped(Conn, Stalled)).

%% A stream the peer reset is dropped, silently: it is not counted, and the
%% call goes on.
reset_test(#{server := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    Reset = uni(Conn, trevrpc_message_stream:encode(1, partial(100, 10)), false),
    ok = quic:reset_stream(Conn, Reset, ?CANCELLED),
    _ = message_stream(Conn, 1, <<"whole">>),
    ok = finish(Conn, Id, 1),
    ?assertMatch({[<<"1:1">>], ok}, response(Conn, Id)).

%% A call reads 16 streams at a time (see trevrpc_message_stream_reader), and
%% a stream the peer reset in the middle of its message gives its place up:
%% the whole stream behind 16 of them is read, and counted. A server that
%% serves WebTransport too hears of resets with their final size (#956).
resets_leave_room_test(#{server := Server, webtransport_server := WebTransportServer}) ->
    _ = [resets_leave_room(S) || S <- [Server, WebTransportServer]],
    ok.

resets_leave_room(Server) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    Resets = [
        uni(Conn, trevrpc_message_stream:encode(1, partial(100, 10)), false)
     || _ <- lists:seq(1, 16)
    ],
    _ = [ok = quic:reset_stream(Conn, Reset, ?CANCELLED) || Reset <- Resets],
    _ = message_stream(Conn, 1, <<"whole">>),
    ok = finish(Conn, Id, 1),
    ?assertMatch({[<<"1:1">>], ok}, response(Conn, Id)).

unknown_frames_test(#{server := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    Grease = trevrpc_frame:encode_raw(trevrpc_frame:grease_type(1), <<"grease">>),
    _ = uni(
        Conn,
        trevrpc_message_stream:encode(1, [Grease, trevrpc_frame:encode(message, <<"m">>), Grease]),
        true
    ),
    ok = finish(Conn, Id, 1),
    ?assertMatch({[<<"1:1">>], ok}, response(Conn, Id)).

%% Tells the test, as the calls of the server it starts reach the wait for
%% the message streams their STREAM_COUNT announced, with how many (see
%% trevrpc_stream:next_stream_message/3): the signal that the call read the
%% end of its requests, and that nothing it waits for came yet.
trace_waits() ->
    Wait = {trevrpc_stream, next_stream_message, 3},
    {module, _} = code:ensure_loaded(trevrpc_stream),
    1 = erlang:trace_pattern(Wait, true, [local]),
    _ = erlang:trace(new_processes, true, [call, {tracer, self()}]),
    Wait.

stop_waits(Wait) ->
    _ = erlang:trace(new_processes, false, [call]),
    _ = erlang:trace_pattern(Wait, false, [local]),
    ok.

await_wait(Count) ->
    receive
        {trace, _Call, call, {trevrpc_stream, next_stream_message, [Count, _, _]}} -> ok
    after 10000 ->
        erlang:error({no_wait, Count})
    end.

%% The start of a MESSAGE frame of `Length` bytes, `Sent` of which arrive.
partial(Length, Sent) ->
    [qmux_varint:encode(0), qmux_varint:encode(Length), binary:copy(<<"p">>, Sent)].

%% The responses a handler abandons while they wait for the peer's stream
%% credit are never sent, the ones the connection took arrive, and so does the
%% newest, once the peer grants credit: the end of the responses counts exactly
%% the streams that were finished. The peer takes three streams, whose windows
%% are too small for them to end until the test reads them.
supersede_responses_test(#{server := Server}) ->
    Conn = connect(Server, #{max_streams_uni => 3, max_stream_data_uni => 1000}),
    ok = trevrpc_transport:hold_streams({quic, Conn}),
    Asked = trevrpc_test_message_streams:trace_credit_requests(),
    try
        Id = open_call(Conn, ?PUSH, bidirectional_streaming, 1, true),
        ?assert(answer(Conn, Id)),
        [command(Conn, Id, <<"send:", (integer_to_binary(N))/binary>>) || N <- lists:seq(1, 6)],
        %% The fourth stream cannot open: its response and those after wait.
        trevrpc_test_message_streams:await_credit_request(),
        command(Conn, Id, <<"supersede">>),
        command(Conn, Id, <<"send:7">>),
        %% The test reads the streams, which returns their credit.
        Received = trevrpc_test_message_streams:read_streams(Conn, 4, ?MAX_FRAME),
        ?assertEqual(
            [1, 2, 3, 7],
            lists:sort([N || {ok, 1, {message, <<N:32, _/binary>>}, _} <- Received])
        ),
        ok = finish(Conn, Id, 0),
        %% The responses end with the count of the streams that were finished.
        ?assertMatch([{headers, _}, {stream_count, <<4>>}, {status, _}], frames(Conn, Id))
    after
        trevrpc_test_message_streams:stop_credit_requests(Asked)
    end.

%% As supersede_responses_test, but the handler tags the responses that wait
%% for credit and supersedes by group: those of groups below 2 are never sent,
%% and the one of group 2, sent before the supersede, still goes.
supersede_responses_by_tag_test(#{server := Server}) ->
    Conn = connect(Server, #{max_streams_uni => 3, max_stream_data_uni => 1000}),
    ok = trevrpc_transport:hold_streams({quic, Conn}),
    Asked = trevrpc_test_message_streams:trace_credit_requests(),
    try
        Id = open_call(Conn, ?PUSH, bidirectional_streaming, 1, true),
        ?assert(answer(Conn, Id)),
        [command(Conn, Id, <<"send:", (integer_to_binary(N))/binary>>) || N <- lists:seq(1, 3)],
        command(Conn, Id, <<"tagged:4:1:0">>),
        command(Conn, Id, <<"tagged:5:2:0">>),
        command(Conn, Id, <<"tagged:6:1:1">>),
        %% The fourth stream cannot open: its response and those after wait.
        trevrpc_test_message_streams:await_credit_request(),
        command(Conn, Id, <<"supersede:2">>),
        %% After it, a response of group 2 goes, and one of group 1, or an
        %% untagged one, is dropped, as the group floor says.
        command(Conn, Id, <<"tagged:7:2:0">>),
        command(Conn, Id, <<"tagged:8:1:0">>),
        command(Conn, Id, <<"send:9">>),
        Received = trevrpc_test_message_streams:read_streams(Conn, 5, ?MAX_FRAME),
        ?assertEqual(
            [1, 2, 3, 5, 7],
            lists:sort([N || {ok, 1, {message, <<N:32, _/binary>>}, _} <- Received])
        ),
        ok = finish(Conn, Id, 0),
        ?assertMatch([{headers, _}, {stream_count, <<5>>}, {status, _}], frames(Conn, Id))
    after
        trevrpc_test_message_streams:stop_credit_requests(Asked)
    end.

%% A request message of the call, on its stream.
command(Conn, Id, Message) ->
    ok = quic:send_data(Conn, Id, trevrpc_frame:encode(message, Message), false).

limits_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(quic),
            logger:set_primary_config(level, none),
            Credentials = trevrpc_test_tls:credentials(),
            #{
                messages => start_server(Credentials, #{max_stream_messages => 3}),
                body => start_server(Credentials, #{max_stream_body_size => 100})
            }
        end,
        fun(Servers) ->
            _ = [trevrpc_server:stop(Server) || Server <- maps:values(Servers)],
            logger:set_primary_config(level, notice)
        end,
        fun(Servers) ->
            [
                {Name, {timeout, 60, fun() -> Test(Servers) end}}
             || {Name, Test} <- [
                    {"message streams count towards the message limit", fun message_limit_test/1},
                    {"message streams count towards the body limit", fun body_limit_test/1},
                    {"a stream's unknown frames count towards the body limit",
                        fun skipped_limit_test/1},
                    {"a frame past the frame size limit fails before its payload",
                        fun frame_limit_test/1}
                ]
            ]
        end}.

message_limit_test(#{messages := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    ok = quic:send_data(
        Conn,
        Id,
        [trevrpc_frame:encode(message, <<"a">>), trevrpc_frame:encode(message, <<"b">>)],
        false
    ),
    _ = message_stream(Conn, 1, <<"c">>),
    _ = message_stream(Conn, 1, <<"d">>),
    ok = finish(Conn, Id, 2),
    ?assertMatch({[], resource_exhausted}, response(Conn, Id)).

body_limit_test(#{body := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    ok = quic:send_data(Conn, Id, trevrpc_frame:encode(message, binary:copy(<<"a">>, 60)), false),
    _ = message_stream(Conn, 1, binary:copy(<<"b">>, 60)),
    ok = finish(Conn, Id, 1),
    ?assertMatch({[], resource_exhausted}, response(Conn, Id)).

skipped_limit_test(#{body := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    Skipped = trevrpc_frame:encode_raw(trevrpc_frame:grease_type(1), binary:copy(<<"g">>, 120)),
    _ = uni(
        Conn,
        trevrpc_message_stream:encode(1, [Skipped, trevrpc_frame:encode(message, <<"m">>)]),
        true
    ),
    ok = finish(Conn, Id, 1),
    ?assertMatch({[], resource_exhausted}, response(Conn, Id)).

%% The frame's header says 1 MiB, past the frame size limit: no payload is
%% sent, or needed.
frame_limit_test(#{messages := Server}) ->
    Conn = connect(Server),
    Id = open_call(Conn, ?SINK, 1),
    ?assert(answer(Conn, Id)),
    _ = uni(
        Conn, [qmux_varint:encode(0), qmux_varint:encode(1), 0, qmux_varint:encode(1 bsl 20)], false
    ),
    ?assertMatch({[], resource_exhausted}, response(Conn, Id)).

%% A server that allows one call at a time, and serves WebTransport, whose
%% session takes four unidirectional streams, still leaves room for HTTP/3's
%% three beside them.
small_server_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(quic),
        logger:set_primary_config(level, none),
        Server = start_server(trevrpc_test_tls:credentials(), #{
            max_streams_per_connection => 1, webtransport => true
        }),
        try
            Conn = connect(Server),
            {ok, Params} = quic:get_peer_transport_params(Conn),
            Uni = maps:get(initial_max_streams_uni, Params),
            ?assert(Uni >= 4 + 3, Uni),
            ?assert(maps:get(initial_max_stream_data_uni, Params) >= ?MAX_FRAME)
        after
            trevrpc_server:stop(Server),
            logger:set_primary_config(level, notice)
        end
    end}.
