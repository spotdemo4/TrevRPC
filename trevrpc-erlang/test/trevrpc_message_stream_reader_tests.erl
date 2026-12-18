%% trevrpc_message_stream_reader and trevrpc_message_streams (the router that
%% hands the reader its streams) against a stand-in for the connection, which
%% tells the test which streams were stopped and how much credit came back.
-module(trevrpc_message_stream_reader_tests).

-include_lib("eunit/include/eunit.hrl").

-import(trevrpc_test_message_streams, [consumed/1, stopped/1, nothing_else/0]).

-define(MAX_FRAME, 1000).
-define(CANCELLED, 1).
-define(FLOW, 7).

%%% Helpers

reader() ->
    trevrpc_message_stream_reader:new({quic, trevrpc_test_message_streams:conn()}, ?MAX_FRAME).

%% The bytes of a stream carrying `Message`.
stream_bytes(Message) ->
    iolist_to_binary(
        trevrpc_message_stream:encode(?FLOW, trevrpc_frame:encode(message, Message))
    ).

%% Gives the reader the whole of stream `Id`.
whole(Id, Message, Reader) ->
    {ok, Next} = trevrpc_message_stream_reader:event(
        {data, Id, stream_bytes(Message), true}, infinity, Reader
    ),
    Next.

%% The messages the reader has, in order, with their charges.
all(Reader) ->
    case trevrpc_message_stream_reader:take(infinity, Reader) of
        {ok, Message, Charged, Next} -> [{Message, Charged} | all(Next)];
        none -> []
    end.

%%% The reader

a_stream_is_a_message_test() ->
    Reader = whole(2, <<"hello">>, reader()),
    ?assertEqual(1, trevrpc_message_stream_reader:counted(Reader)),
    ?assertEqual([{{message, <<"hello">>}, 5}], all(Reader)),
    %% Its bytes were returned as credit, whole.
    ?assertEqual(byte_size(stream_bytes(<<"hello">>)), consumed(2)),
    nothing_else().

%% A stream's bytes come in chunks of any size.
a_stream_comes_in_chunks_test() ->
    Reader0 = reader(),
    Bytes = stream_bytes(<<"in pieces">>),
    {Last, Chunks} = lists:split(byte_size(Bytes) - 1, binary_to_list(Bytes)),
    Reader = lists:foldl(
        fun(Byte, Acc) ->
            {ok, Next} = trevrpc_message_stream_reader:event(
                {data, 2, <<Byte>>, false}, infinity, Acc
            ),
            Next
        end,
        Reader0,
        Last
    ),
    ?assertEqual([], all(Reader)),
    {ok, Done} = trevrpc_message_stream_reader:event(
        {data, 2, list_to_binary(Chunks), true}, infinity, Reader
    ),
    ?assertEqual([{{message, <<"in pieces">>}, 9}], all(Done)),
    ?assertEqual(byte_size(Bytes), consumed(2)).

%% A compressed message costs nothing here: whoever decompresses it charges.
a_compressed_message_is_not_charged_test() ->
    Bytes = iolist_to_binary(
        trevrpc_message_stream:encode(?FLOW, trevrpc_frame:encode(zstd_message, <<"zstd">>))
    ),
    {ok, Reader} = trevrpc_message_stream_reader:event({data, 2, Bytes, true}, infinity, reader()),
    ?assertEqual([{{zstd_message, <<"zstd">>}, 0}], all(Reader)).

%% At most 16 streams are read at a time: the others wait, unread, with their
%% credit, and start as messages are taken.
sixteen_streams_are_read_at_a_time_test() ->
    Reader0 = reader(),
    %% Each of 20 streams arrives in two parts, so that they are open together.
    Opened = lists:foldl(
        fun(N, Acc) ->
            Id = 2 + 4 * N,
            {ok, Next} = trevrpc_message_stream_reader:event(
                {data, Id, binary:part(stream_bytes(<<N>>), 0, 3), false}, infinity, Acc
            ),
            Next
        end,
        Reader0,
        lists:seq(0, 19)
    ),
    %% The first 16 were read, the others not.
    [?assertEqual(3, consumed(2 + 4 * N)) || N <- lists:seq(0, 15)],
    [?assertEqual(0, consumed(2 + 4 * N)) || N <- lists:seq(16, 19)],
    %% Ending a stream makes room, but a stream starts only once its message
    %% is taken.
    Rest = fun(N) -> binary:part(stream_bytes(<<N>>), 3, byte_size(stream_bytes(<<N>>)) - 3) end,
    {ok, One} = trevrpc_message_stream_reader:event(
        {data, 2, Rest(0), true}, infinity, Opened
    ),
    ?assertEqual(0, consumed(2 + 4 * 16)),
    {ok, <<0>>, 1, _Taken} = taken(One),
    %% The first waiting stream was read, with what it had sent.
    ?assertEqual(3, consumed(2 + 4 * 16)),
    ?assertEqual(0, consumed(2 + 4 * 17)).

taken(Reader) ->
    {ok, {message, Message}, Charged, Next} = trevrpc_message_stream_reader:take(infinity, Reader),
    {ok, Message, Charged, Next}.

%% A stream that breaks the protocol fails, and is stopped.
a_malformed_stream_fails_test_() ->
    Frame = trevrpc_frame:encode(message, <<"m">>),
    [
        {Name, fun() ->
            Bytes = iolist_to_binary(trevrpc_message_stream:encode(?FLOW, Frames)),
            ?assertMatch(
                {error, invalid, _},
                trevrpc_message_stream_reader:event({data, 2, Bytes, true}, infinity, reader())
            )
        end}
     || {Name, Frames} <- [
            {"no message", []},
            {"two messages", [Frame, Frame]},
            {"a frame that is not a message", [Frame, trevrpc_frame:encode(headers, <<>>)]},
            {"ZSTD_STREAM_MESSAGE", [trevrpc_frame:encode(zstd_stream_message, <<>>)]},
            {"FIELD_MESSAGE", [trevrpc_frame:encode(field_message, <<>>)]},
            {"ZSTD_FIELD_MESSAGE", [trevrpc_frame:encode(zstd_field_message, <<>>)]}
        ]
    ].

a_frame_past_the_limit_fails_test() ->
    Header = [qmux_varint:encode(0), qmux_varint:encode(?MAX_FRAME + 1)],
    Bytes = iolist_to_binary(trevrpc_message_stream:encode(?FLOW, Header)),
    ?assertMatch(
        {error, {frame_too_large, 1001}, _},
        trevrpc_message_stream_reader:event({data, 2, Bytes, false}, infinity, reader())
    ),
    %% The rest of the stream is not read: stopped.
    ?assertEqual(?CANCELLED, stopped(2)).

a_stream_past_the_budget_fails_test() ->
    ?assertMatch(
        {error, {body_too_large, 4}, _},
        trevrpc_message_stream_reader:event(
            {data, 2, stream_bytes(<<"hello">>), true}, 4, reader()
        )
    ).

%% A stream the peer reset is dropped, and so is one that waits.
a_reset_stream_is_dropped_test() ->
    Reader0 = reader(),
    {ok, Reading} = trevrpc_message_stream_reader:event(
        {data, 2, binary:part(stream_bytes(<<"half">>), 0, 4), false}, infinity, Reader0
    ),
    {ok, Reset} = trevrpc_message_stream_reader:event({reset, 2}, infinity, Reading),
    ?assertEqual([], all(Reset)),
    ?assertEqual(0, trevrpc_message_stream_reader:counted(Reset)),
    %% Not stopped: the peer ended it.
    ?assertEqual(not_stopped, stopped(2)).

%% Stopping stops the streams being read and those that wait, and those that
%% arrive later, once, returning the credit of the bytes the reader holds.
stopping_stops_every_stream_test() ->
    Reader0 = reader(),
    Partial = fun(Id) -> {data, Id, binary:part(stream_bytes(<<"x">>), 0, 3), false} end,
    Opened = lists:foldl(
        fun(N, Acc) ->
            {ok, Next} = trevrpc_message_stream_reader:event(Partial(2 + 4 * N), infinity, Acc),
            Next
        end,
        Reader0,
        lists:seq(0, 16)
    ),
    Stopped = trevrpc_message_stream_reader:stop(Opened),
    ?assertEqual(?CANCELLED, stopped(2)),
    ?assertEqual(?CANCELLED, stopped(2 + 4 * 16)),
    %% The one that waited had its bytes returned as it was stopped.
    ?assertEqual(3, consumed(2 + 4 * 16)),
    %% The later bytes of a stream stopped are dropped, and the credit
    %% returned, and it is not stopped again.
    {ok, Again} = trevrpc_message_stream_reader:event(
        {data, 2, <<"more">>, false}, infinity, Stopped
    ),
    ?assertEqual(not_stopped, stopped(2)),
    %% Nor does a stream that arrives after.
    {ok, _} = trevrpc_message_stream_reader:event(Partial(100), infinity, Again),
    ?assertEqual(?CANCELLED, stopped(100)).

%% A stream a failure stopped goes on sending, until the peer hears of the
%% stop: what it sends is dropped, and is not read as another stream.
a_failed_streams_later_bytes_are_dropped_test() ->
    Frame = trevrpc_frame:encode(message, <<"m">>),
    Bytes = iolist_to_binary(
        trevrpc_message_stream:encode(?FLOW, [Frame, trevrpc_frame:encode(headers, <<>>)])
    ),
    {error, invalid, Failed} = trevrpc_message_stream_reader:event(
        {data, 2, Bytes, false}, infinity, reader()
    ),
    ?assertEqual(?CANCELLED, stopped(2)),
    {ok, Dropped} = trevrpc_message_stream_reader:event(
        {data, 2, stream_bytes(<<"garbage">>), false}, infinity, Failed
    ),
    ?assertEqual([], all(Dropped)),
    ?assertEqual(not_stopped, stopped(2)).

%%% The router

router_conn() ->
    {quic, trevrpc_test_message_streams:conn()}.

%% Registers a call that reads message streams on `Flow`, whose events come to
%% the test.
flows(Flow, Streams) ->
    Ref = make_ref(),
    {ok, Flows} = trevrpc_datagram_flows:register(
        Flow,
        self(),
        Ref,
        trevrpc_datagram_flows:credit(),
        true,
        Streams,
        trevrpc_datagram_flows:new(server, 8)
    ),
    {Ref, Flows}.

%% A stream of a flow that reads them is routed to its call, header included,
%% and the call returns its credit.
the_router_routes_a_stream_to_its_call_test() ->
    Transport = router_conn(),
    {Ref, Flows} = flows(?FLOW, true),
    Bytes = stream_bytes(<<"routed">>),
    {First, Second} = split_binary(Bytes, 1),
    %% The header is not whole yet: nothing is routed.
    Waiting = trevrpc_message_streams:data(
        Transport, 2, First, false, Flows, trevrpc_message_streams:new()
    ),
    receive
        {trevrpc_uni, Ref, _} -> erlang:error(routed_early)
    after 0 -> ok
    end,
    Routed = trevrpc_message_streams:data(Transport, 2, Second, false, Flows, Waiting),
    ?assertEqual({trevrpc_uni, Ref, {data, 2, Bytes, false}}, receive_uni(Ref)),
    receive
        {flow_control, 2} -> ok
    after 5000 -> erlang:error(not_tracked)
    end,
    %% Later bytes are routed as they come, and the end of the stream ends it.
    Ended = trevrpc_message_streams:data(Transport, 2, <<"more">>, true, Flows, Routed),
    ?assertEqual({trevrpc_uni, Ref, {data, 2, <<"more">>, true}}, receive_uni(Ref)),
    ?assertEqual(Ended, trevrpc_message_streams:new()),
    nothing_else().

receive_uni(Ref) ->
    receive
        {trevrpc_uni, Ref, _} = Event -> Event
    after 5000 ->
        erlang:error(not_routed)
    end.

the_router_tells_the_call_of_a_reset_test() ->
    Transport = router_conn(),
    {Ref, Flows} = flows(?FLOW, true),
    Bytes = stream_bytes(<<"reset">>),
    Streams = trevrpc_message_streams:data(
        Transport, 2, Bytes, false, Flows, trevrpc_message_streams:new()
    ),
    _ = receive_uni(Ref),
    ?assertEqual(trevrpc_message_streams:new(), trevrpc_message_streams:reset(2, Flows, Streams)),
    ?assertEqual({trevrpc_uni, Ref, {reset, 2}}, receive_uni(Ref)).

%% A stream of a type no one assigned, of flow 0, of a flow no call has, of a
%% call that reads no message streams, or whose call ended them, is stopped,
%% and its bytes returned as credit.
the_router_stops_the_streams_of_no_call_test_() ->
    Header = fun(Type, Flow) ->
        iolist_to_binary([qmux_varint:encode(Type), qmux_varint:encode(Flow), <<"payload">>])
    end,
    Reads = fun() -> element(2, flows(?FLOW, true)) end,
    Cases = [
        {"an unknown type", Header(1, ?FLOW), Reads()},
        {"grease", Header(trevrpc_frame:grease_type(2), ?FLOW), Reads()},
        {"flow 0", Header(0, 0), Reads()},
        {"an unknown flow", Header(0, 99), Reads()},
        {"a call that reads none", Header(0, ?FLOW), element(2, flows(?FLOW, false))}
    ],
    [
        {Name, fun() ->
            Transport = router_conn(),
            Streams = trevrpc_message_streams:data(
                Transport, 2, Bytes, false, Flows, trevrpc_message_streams:new()
            ),
            ?assertEqual(?CANCELLED, stopped(2)),
            ?assertEqual(byte_size(Bytes), consumed(2)),
            %% The bytes that follow are dropped, and the stream is not
            %% stopped again.
            Dropped = trevrpc_message_streams:data(Transport, 2, <<"more">>, false, Flows, Streams),
            ?assertEqual(4, consumed(2)),
            ?assertEqual(not_stopped, stopped(2)),
            %% Its end forgets it.
            ?assertEqual(
                trevrpc_message_streams:new(),
                trevrpc_message_streams:data(Transport, 2, <<>>, true, Flows, Dropped)
            )
        end}
     || {Name, Bytes, Flows} <- Cases
    ].

%% A stream whose call ended its message streams is stopped from then on.
the_router_stops_the_streams_of_an_ended_call_test() ->
    Transport = router_conn(),
    Ref = make_ref(),
    Credit = trevrpc_datagram_flows:credit(),
    {ok, Flows} = trevrpc_datagram_flows:register(
        ?FLOW, self(), Ref, Credit, true, true, trevrpc_datagram_flows:new(server, 8)
    ),
    ok = trevrpc_datagram_flows:close_streams(Credit),
    Bytes = stream_bytes(<<"late">>),
    _ = trevrpc_message_streams:data(
        Transport, 2, Bytes, false, Flows, trevrpc_message_streams:new()
    ),
    ?assertEqual(?CANCELLED, stopped(2)),
    receive
        {trevrpc_uni, Ref, _} -> erlang:error(routed)
    after 0 -> ok
    end.

%% A stream that ends before its flow ID belongs to no call: it is not
%% stopped, as it ended.
a_stream_that_ends_early_is_ignored_test() ->
    Transport = router_conn(),
    {_Ref, Flows} = flows(?FLOW, true),
    Streams = trevrpc_message_streams:data(
        Transport, 2, <<0>>, true, Flows, trevrpc_message_streams:new()
    ),
    ?assertEqual(trevrpc_message_streams:new(), Streams),
    ?assertEqual(not_stopped, stopped(2)),
    ?assertEqual(1, consumed(2)).

%%% Stream credit

wake(Ref) ->
    receive
        {trevrpc_stream, Ref, uni_credit} -> true
    after 0 -> false
    end.

%% A flow registered with credit `Credit`, and the router.
router(Credit) ->
    {ok, Flows} = trevrpc_datagram_flows:register(
        ?FLOW, self(), make_ref(), Credit, true, true, trevrpc_datagram_flows:new(server, 8)
    ),
    {Flows, trevrpc_message_streams:new()}.

%% A writer that asks with the epoch it read before its refusal is answered at
%% once if the peer granted credit since, and else when it does.
credit_is_answered_by_epoch_test() ->
    Credit = trevrpc_datagram_flows:credit(),
    {Flows, Router0} = router(Credit),
    [A, B, C] = [make_ref(), make_ref(), make_ref()],
    Before = trevrpc_datagram_flows:uni_epoch(Credit),
    %% Nothing granted yet: it waits.
    Router1 = trevrpc_message_streams:await_credit(self(), A, Credit, Before, Router0),
    ?assertNot(wake(A)),
    ?assertEqual([{self(), A}], trevrpc_message_streams:credit_waiters(Router1)),
    %% The grant wakes it, and raises the epoch.
    Router2 = trevrpc_message_streams:streams_available(Flows, Router1),
    ?assert(wake(A)),
    ?assertEqual([], trevrpc_message_streams:credit_waiters(Router2)),
    ?assertEqual(Before + 1, trevrpc_datagram_flows:uni_epoch(Credit)),
    %% A writer that read the epoch before the grant is answered at once,
    %% however many asked before it.
    Router3 = trevrpc_message_streams:await_credit(self(), B, Credit, Before, Router2),
    ?assert(wake(B)),
    ?assertEqual([], trevrpc_message_streams:credit_waiters(Router3)),
    %% One that read it after waits for the next.
    Router4 = trevrpc_message_streams:await_credit(self(), C, Credit, Before + 1, Router3),
    ?assertNot(wake(C)),
    ?assertEqual([{self(), C}], trevrpc_message_streams:credit_waiters(Router4)).

%% A writer that stopped is forgotten.
credit_waiters_can_leave_test() ->
    Credit = trevrpc_datagram_flows:credit(),
    {_Flows, Router0} = router(Credit),
    Waiting = spawn(fun() -> ok end),
    Router1 = trevrpc_message_streams:await_credit(Waiting, make_ref(), Credit, 0, Router0),
    Router2 = trevrpc_message_streams:await_credit(self(), make_ref(), Credit, 0, Router1),
    Left = trevrpc_message_streams:cancel_credit(Waiting, Router2),
    ?assertMatch([{Pid, _}] when Pid =:= self(), trevrpc_message_streams:credit_waiters(Left)).

%% A writer that registered a stream hears once that it was acknowledged, or
%% stopped, which the router is told of in the same way; a stream nobody
%% registered is ignored.
a_registered_stream_is_released_once_test() ->
    [A, B] = [make_ref(), make_ref()],
    Router1 = trevrpc_message_streams:await_acked(self(), A, 2, trevrpc_message_streams:new()),
    Router2 = trevrpc_message_streams:await_acked(self(), B, 6, Router1),
    Router3 = trevrpc_message_streams:released(2, Router2),
    ?assertEqual(released(A, 2), receive_released()),
    ?assertEqual(Router3, trevrpc_message_streams:released(2, Router3)),
    ?assertEqual(Router3, trevrpc_message_streams:released(10, Router3)),
    ?assertEqual(none, receive_released()),
    Router4 = trevrpc_message_streams:released(6, Router3),
    ?assertEqual(released(B, 6), receive_released()),
    ?assertEqual([], trevrpc_message_streams:waiters(Router4)).

%% A writer that stopped, or reset some of its streams, is not told of them.
a_writer_can_stop_waiting_for_streams_test() ->
    Ref = make_ref(),
    Gone = spawn(fun() -> ok end),
    Router1 = trevrpc_message_streams:await_acked(self(), Ref, 2, trevrpc_message_streams:new()),
    Router2 = trevrpc_message_streams:await_acked(self(), Ref, 6, Router1),
    Router3 = trevrpc_message_streams:await_acked(Gone, make_ref(), 10, Router2),
    ?assertEqual(2, length(trevrpc_message_streams:waiters(Router3))),
    Router4 = trevrpc_message_streams:cancel_acked(self(), [2], Router3),
    _ = trevrpc_message_streams:released(2, Router4),
    ?assertEqual(none, receive_released()),
    Router5 = trevrpc_message_streams:cancel_acked(self(), all, Router4),
    _ = trevrpc_message_streams:released(6, Router5),
    ?assertEqual(none, receive_released()),
    %% The other writer's stream stays.
    ?assertMatch([{Waiting, _}] when Waiting =:= Gone, trevrpc_message_streams:waiters(Router5)).

%% The writers that a closing connection tells of it are those that wait for
%% credit and those that wait for acknowledgements, each once.
waiters_are_the_writers_of_credit_and_acknowledgements_test() ->
    Credit = trevrpc_datagram_flows:credit(),
    {_Flows, Router0} = router(Credit),
    Ref = make_ref(),
    Router1 = trevrpc_message_streams:await_credit(self(), Ref, Credit, 0, Router0),
    Router2 = trevrpc_message_streams:await_acked(self(), Ref, 2, Router1),
    Router3 = trevrpc_message_streams:await_acked(self(), Ref, 6, Router2),
    ?assertEqual([{self(), Ref}], trevrpc_message_streams:waiters(Router3)),
    ?assertEqual([{self(), Ref}], trevrpc_message_streams:credit_waiters(Router3)).

released(Ref, Id) ->
    {trevrpc_stream, Ref, {released, Id}}.

receive_released() ->
    receive
        {trevrpc_stream, _Ref, {released, _Id}} = Released -> Released
    after 50 -> none
    end.

%% A grant raises the epoch of every flow, which writers that ask later read.
streams_available_raises_every_flows_epoch_test() ->
    [Credit1, Credit2] = [trevrpc_datagram_flows:credit(), trevrpc_datagram_flows:credit()],
    {ok, One} = trevrpc_datagram_flows:register(
        1, self(), make_ref(), Credit1, true, true, trevrpc_datagram_flows:new(server, 8)
    ),
    {ok, Two} = trevrpc_datagram_flows:register(
        2, self(), make_ref(), Credit2, true, true, One
    ),
    _ = trevrpc_message_streams:streams_available(Two, trevrpc_message_streams:new()),
    ?assertEqual([1, 1], [trevrpc_datagram_flows:uni_epoch(C) || C <- [Credit1, Credit2]]).
