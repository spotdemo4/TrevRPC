%% The Erlang client's message streams against a raw QUIC server, which sends
%% by hand what the Erlang server never does: response message streams that
%% come before the HEADERS, after the STATUS, that break the protocol, or that
%% stall, and which sees what the client opens.
-module(trevrpc_message_stream_peer_tests).

-include_lib("eunit/include/eunit.hrl").

-define(RESPONSES, <<"/test.Peer/Responses">>).
-define(BIDI, <<"/test.Peer/Bidi">>).
-define(MAX_FRAME, 65536).
-define(CANCELLED, 1).
-define(DROPPABLE, #{requests => droppable, responses => droppable}).

%%% A raw QUIC server and a channel to it

%% Runs `Fun(Channel, ServerConnection)` against a server whose connection's
%% events come to the calling process.
with_peer(Fun) ->
    with_peer(#{}, Fun).

%% As with_peer/1, with `ServerOptions` for the server's QUIC listener, whose
%% streams the test reads as it returns their credit if the options hold
%% them.
with_peer(ServerOptions, Fun) ->
    trevrpc_test_message_streams:with_peer(?MAX_FRAME, ServerOptions, Fun).

%% The call's REQUEST on the server's side, and the stream it came on.
request(Conn) ->
    {Id, Request, _Rest} = request_and_rest(Conn),
    {Id, Request}.

%% The same, and the frames that came with the REQUEST.
request_and_rest(Conn) ->
    trevrpc_test_message_streams:request_and_rest(Conn, ?MAX_FRAME).

%% The frames the client wrote on stream `Id` from now on, up to its end.
frames(Conn, Id) ->
    frames(Conn, Id, trevrpc_frame:reader(?MAX_FRAME), []).

frames(Conn, Id, Reader, Acc) ->
    receive
        {quic, Conn, {stream_data, Id, Bin, Fin}} ->
            {ok, Frames, Next} = trevrpc_frame:feed(Bin, Reader),
            case Fin of
                true -> Acc ++ Frames;
                false -> frames(Conn, Id, Next, Acc ++ Frames)
            end
    after 10000 ->
        erlang:error({no_frames, Acc})
    end.

send(Conn, Id, Frames, Fin) ->
    ok = quic:send_data(Conn, Id, Frames, Fin).

headers(Metadata) ->
    trevrpc_frame:encode(headers, trevrpc_wire:encode_headers(#{metadata => Metadata})).

status(Code) ->
    trevrpc_frame:encode(status, trevrpc_wire:encode_status(#{code => Code, metadata => #{}})).

%% A whole message stream on flow `Flow`.
message_stream(Conn, Flow, Message) ->
    stream(Conn, trevrpc_message_stream:encode(Flow, trevrpc_frame:encode(message, Message)), true).

stream(Conn, Bytes, Fin) ->
    {ok, Id} = quic:open_unidirectional_stream(Conn),
    ok = quic:send_data(Conn, Id, Bytes, Fin),
    Id.

%% Waits for the client to stop stream `Id`, and returns its code.
stopped(Conn, Id) ->
    receive
        {quic, Conn, {stop_sending, Id, Code}} -> Code
    after 10000 ->
        erlang:error({not_stopped, Id})
    end.

%% Waits until the calling process, a client, has an event of the stream
%% `Tag` routes among its messages, unread.
await_event(Tag, Ref) ->
    receive
        {Tag, Ref, _} = Event -> self() ! Event
    after 10000 ->
        erlang:error({no_event, Tag})
    end.

responses_call(Channel) ->
    {ok, Call} = trevrpc_client:server_stream(
        Channel, ?RESPONSES, <<"go">>, #{delivery => #{responses => droppable}}
    ),
    Call.

drain(Call, Acc) ->
    case trevrpc_client:recv(Call) of
        {ok, Message} -> drain(Call, [Message | Acc]);
        Ended -> {lists:sort(Acc), Ended}
    end.

%% Tells `To` how many message streams the calling process's client waits for
%% as it starts to wait for them, which is when it read the STATUS.
trace_waits(To) ->
    Wait = {trevrpc_stream, next_stream_message, 3},
    {module, _} = code:ensure_loaded(trevrpc_stream),
    1 = erlang:trace_pattern(Wait, true, [local]),
    Tracer = spawn_link(fun() -> relay(To) end),
    1 = erlang:trace(self(), true, [call, {tracer, Tracer}]),
    {Wait, Tracer}.

stop_trace({Wait, Tracer}) ->
    _ = erlang:trace(self(), false, [call]),
    _ = erlang:trace_pattern(Wait, false, [local]),
    unlink(Tracer),
    exit(Tracer, kill),
    ok.

relay(To) ->
    receive
        {trace, _Pid, call, {trevrpc_stream, next_stream_message, [Count, _, _]}} ->
            To ! {waiting, Count},
            relay(To);
        _ ->
            relay(To)
    end.

%%% Tests

%% The responses' message streams that come before the call's HEADERS wait
%% for them: the call reads its HEADERS first, and returns them.
streams_wait_for_the_headers_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel),
        {Id, #{datagram_flow := Flow, message_streams := true}} = request(Conn),
        ?assert(Flow > 0),
        _ = message_stream(Conn, Flow, <<"early">>),
        %% Its bytes are among the client's messages, ahead of the HEADERS.
        await_event(trevrpc_uni, trevrpc_stream:ref(trevrpc_client:stream(Call))),
        send(
            Conn,
            Id,
            [headers(#{<<"x-h">> => <<"v">>}), trevrpc_frame:encode_stream_count(1), status(ok)],
            true
        ),
        ?assertEqual({ok, #{<<"x-h">> => <<"v">>}}, trevrpc_client:headers(Call)),
        ?assertEqual({[<<"early">>], {eof, #{}}}, drain(Call, []))
    end).

%% A response stream that breaks the protocol fails the call, `internal` on
%% the client.
a_malformed_stream_fails_the_call_test_() ->
    Frame = trevrpc_frame:encode(message, <<"m">>),
    Streams = [
        %% Ends without a message.
        {"no message", fun(Flow) -> trevrpc_message_stream:encode(Flow, []) end},
        {"two messages", fun(Flow) -> trevrpc_message_stream:encode(Flow, [Frame, Frame]) end},
        {"another frame", fun(Flow) ->
            trevrpc_message_stream:encode(Flow, [Frame, trevrpc_frame:encode(status, <<>>)])
        end}
    ],
    [
        {Name, fun() ->
            with_peer(fun(Channel, Conn) ->
                Call = responses_call(Channel),
                {Id, #{datagram_flow := Flow}} = request(Conn),
                send(Conn, Id, headers(#{}), false),
                _ = stream(Conn, Make(Flow), true),
                ?assertMatch({[], {error, #{code := internal}}}, drain(Call, []))
            end)
        end}
     || {Name, Make} <- Streams
    ].

%% The call ends with its STATUS, and then waits for the streams its
%% STREAM_COUNT announced, which come after it, before it ends.
streams_after_the_status_are_waited_for_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel),
        {Id, #{datagram_flow := Flow}} = request(Conn),
        %% The server sends the streams once the client waits for them.
        Test = self(),
        Feeder = spawn_link(fun() ->
            receive
                {waiting, 2} -> ok
            end,
            _ = message_stream(Conn, Flow, <<"late">>),
            _ = message_stream(Conn, Flow, <<"later">>),
            Test ! fed
        end),
        Tracing = trace_waits(Feeder),
        try
            send(Conn, Id, [headers(#{}), trevrpc_frame:encode_stream_count(2), status(ok)], true),
            ?assertEqual({[<<"late">>, <<"later">>], {eof, #{}}}, drain(Call, [])),
            receive
                fed -> ok
            after 10000 -> erlang:error(not_fed)
            end,
            %% A stream that comes after the end of the responses, and does not
            %% end, is stopped.
            Unfinished = stream(
                Conn,
                trevrpc_message_stream:encode(Flow, trevrpc_frame:encode(message, <<"late">>)),
                false
            ),
            ?assertEqual(?CANCELLED, stopped(Conn, Unfinished))
        after
            stop_trace(Tracing)
        end
    end).

%% A stream that breaks the protocol while the call waits for the streams its
%% STREAM_COUNT announced fails the call, rather than ending it cleanly.
a_malformed_stream_during_the_wait_fails_the_call_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel),
        {Id, #{datagram_flow := Flow}} = request(Conn),
        Test = self(),
        Feeder = spawn_link(fun() ->
            receive
                {waiting, 1} -> ok
            end,
            _ = stream(Conn, trevrpc_message_stream:encode(Flow, []), true),
            Test ! fed
        end),
        Tracing = trace_waits(Feeder),
        try
            send(Conn, Id, [headers(#{}), trevrpc_frame:encode_stream_count(1), status(ok)], true),
            ?assertMatch({[], {error, #{code := internal}}}, drain(Call, [])),
            receive
                fed -> ok
            after 10000 -> erlang:error(not_fed)
            end
        after
            stop_trace(Tracing)
        end
    end).

%% A stream that stalls in the middle of a frame is stopped once the call
%% ended.
stalled_stream_is_stopped_test() ->
    with_peer(fun(Channel, Conn) ->
        Call = responses_call(Channel),
        {Id, #{datagram_flow := Flow}} = request(Conn),
        Stalled = stream(
            Conn,
            trevrpc_message_stream:encode(Flow, [
                qmux_varint:encode(0), qmux_varint:encode(100), binary:copy(<<"s">>, 10)
            ]),
            false
        ),
        send(Conn, Id, [headers(#{}), status(ok)], true),
        ?assertEqual({[], {eof, #{}}}, drain(Call, [])),
        ?assertEqual(?CANCELLED, stopped(Conn, Stalled))
    end).

%% Request message streams wait for the server's ANSWER: until it accepts
%% them the requests go on the call's stream, then each on a stream of its
%% own, and the end of the requests announces them.
requests_follow_the_answer_test() ->
    with_peer(fun(Channel, Conn) ->
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{delivery => ?DROPPABLE}),
        {Id, #{datagram_flow := Flow, message_streams := true}, Rest} = request_and_rest(Conn),
        ok = trevrpc_client:send(Call, <<"before">>),
        %% It went on the call's stream.
        Before = receive_message(Conn, Id, Rest),
        ?assertEqual({message, <<"before">>}, Before),
        Answer = trevrpc_wire:encode_answer(#{message_streams => true}),
        send(Conn, Id, trevrpc_frame:encode(answer, Answer), false),
        %% The client takes the ANSWER as it sends its next request.
        await_event(trevrpc_stream, trevrpc_stream:ref(trevrpc_client:stream(Call))),
        ok = trevrpc_client:send(Call, <<"after">>),
        Streamed =
            receive
                {quic, Conn, {stream_data, Uni, Bytes, true}} when Uni band 3 =:= 2 ->
                    trevrpc_message_stream:decode(Bytes, ?MAX_FRAME)
            after 10000 -> erlang:error(no_message_stream)
            end,
        ?assertMatch({ok, Flow, {message, <<"after">>}, _}, Streamed),
        ok = trevrpc_client:close_send(Call),
        %% The requests end with the count of the streams they ended.
        ?assertEqual([{stream_count, <<1>>}], frames(Conn, Id)),
        send(Conn, Id, [headers(#{}), status(ok)], true),
        ?assertEqual({[], {eof, #{}}}, drain(Call, []))
    end).

%% The next message on stream `Id`, among the frames `Frames` that were read
%% already, or among those to come.
receive_message(_Conn, _Id, [{message, _} = Message | _]) ->
    Message;
receive_message(Conn, Id, _Frames) ->
    receive
        {quic, Conn, {stream_data, Id, Bin, _Fin}} ->
            {ok, Frames, _} = trevrpc_frame:feed(Bin, trevrpc_frame:reader(?MAX_FRAME)),
            hd([Message || {message, _} = Message <- Frames])
    after 10000 ->
        erlang:error(no_message)
    end.

%% The requests the call abandons, that were waiting for stream credit, are
%% never sent, the ones the connection took arrive, and the newest does too,
%% once the server grants credit: the end of the requests counts exactly the
%% streams that were finished. The server's stream windows are too small for
%% its streams to end until the test reads them, and it grants three streams.
supersede_requests_test() ->
    with_peer(#{max_streams_uni => 3, max_stream_data_uni => 1000}, fun(Channel, Conn) ->
        Asked = trevrpc_test_message_streams:trace_credit_requests(),
        try
            {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{delivery => ?DROPPABLE}),
            {Id, #{datagram_flow := Flow}} = request(Conn),
            Answer = trevrpc_wire:encode_answer(#{message_streams => true}),
            send(Conn, Id, trevrpc_frame:encode(answer, Answer), false),
            await_event(trevrpc_stream, trevrpc_stream:ref(trevrpc_client:stream(Call))),
            Message = fun(N) -> <<N:32, (binary:copy(<<"m">>, 5000))/binary>> end,
            %% Three streams open, which cannot end; the others wait.
            [ok = trevrpc_client:send(Call, Message(N)) || N <- lists:seq(1, 6)],
            trevrpc_test_message_streams:await_credit_request(),
            ok = trevrpc_client:supersede(Call),
            ok = trevrpc_client:send(Call, Message(7)),
            %% The test reads the streams, which returns their credit.
            Received = trevrpc_test_message_streams:read_streams(Conn, 4, ?MAX_FRAME),
            ok = trevrpc_client:close_send(Call),
            ?assertEqual(
                [1, 2, 3, 7],
                lists:sort([
                    N
                 || {ok, Flow1, {message, <<N:32, _/binary>>}, _} <- Received, Flow1 =:= Flow
                ])
            ),
            ?assertEqual([{stream_count, <<4>>}], frames(Conn, Id)),
            send(Conn, Id, [headers(#{}), status(ok)], true),
            ?assertEqual({[], {eof, #{}}}, drain(Call, []))
        after
            trevrpc_test_message_streams:stop_credit_requests(Asked)
        end
    end).

%% As supersede_requests_test, but the requests that wait for credit are sent
%% with message options and the call supersedes by group: those of groups below
%% 2 are never sent, the one of group 2, sent before the supersede, still goes,
%% and so does a request of group 2 that comes after it, while one of group 1
%% that comes after it is dropped too, its send succeeding.
supersede_requests_by_tag_test() ->
    with_peer(#{max_streams_uni => 3, max_stream_data_uni => 1000}, fun(Channel, Conn) ->
        Asked = trevrpc_test_message_streams:trace_credit_requests(),
        try
            {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{delivery => ?DROPPABLE}),
            {Id, #{datagram_flow := Flow}} = request(Conn),
            Answer = trevrpc_wire:encode_answer(#{message_streams => true}),
            send(Conn, Id, trevrpc_frame:encode(answer, Answer), false),
            await_event(trevrpc_stream, trevrpc_stream:ref(trevrpc_client:stream(Call))),
            Message = fun(N) -> <<N:32, (binary:copy(<<"m">>, 5000))/binary>> end,
            %% Three streams open, which cannot end; the others wait.
            [ok = trevrpc_client:send(Call, Message(N)) || N <- lists:seq(1, 3)],
            ok = trevrpc_client:send(Call, Message(4), #{group => 1}),
            ok = trevrpc_client:send(Call, Message(5), #{group => 2}),
            ok = trevrpc_client:send(Call, Message(6), #{group => 1, layer => 1}),
            trevrpc_test_message_streams:await_credit_request(),
            ok = trevrpc_client:supersede(Call, [{before_group, 2}]),
            ok = trevrpc_client:send(Call, Message(7), #{group => 2}),
            ok = trevrpc_client:send(Call, Message(8), #{group => 1}),
            %% The test reads the streams, which returns their credit.
            Received = trevrpc_test_message_streams:read_streams(Conn, 5, ?MAX_FRAME),
            ok = trevrpc_client:close_send(Call),
            ?assertEqual(
                [1, 2, 3, 5, 7],
                lists:sort([
                    N
                 || {ok, Flow1, {message, <<N:32, _/binary>>}, _} <- Received, Flow1 =:= Flow
                ])
            ),
            ?assertEqual([{stream_count, <<5>>}], frames(Conn, Id)),
            send(Conn, Id, [headers(#{}), status(ok)], true),
            ?assertEqual({[], {eof, #{}}}, drain(Call, []))
        after
            trevrpc_test_message_streams:stop_credit_requests(Asked)
        end
    end).

%% Message options and filters that are out of range raise badarg, before
%% anything is sent or abandoned.
bad_message_options_test() ->
    with_peer(#{}, fun(Channel, _Conn) ->
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{delivery => ?DROPPABLE}),
        ?assertError(badarg, trevrpc_client:send(Call, <<"m">>, #{layer => 256})),
        ?assertError(badarg, trevrpc_client:send(Call, <<"m">>, #{group => -1})),
        ?assertError(badarg, trevrpc_client:send(Call, <<"m">>, #{priority => 1})),
        ?assertError(badarg, trevrpc_client:supersede(Call, [{from_layer, 256}])),
        ?assertError(badarg, trevrpc_client:supersede(Call, [after_group])),
        trevrpc_client:cancel(Call)
    end).
