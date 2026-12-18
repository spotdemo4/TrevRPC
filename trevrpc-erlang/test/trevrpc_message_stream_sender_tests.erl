%% trevrpc_message_stream_sender against a stand-in for an erlang_quic
%% connection, which answers its calls as each test scripts: the streams it
%% opens and writes, the ones that wait for stream credit or for the send
%% queue, the congestion window it reports, what supersede resets, and the
%% process's life. The test process is also the call's router, which the
%% sender asks to say when stream credit or room in the send queue came, and
%% when the peer acknowledged a stream.
-module(trevrpc_message_stream_sender_tests).

-include_lib("eunit/include/eunit.hrl").

-define(FLOW, 5).
-define(STREAM, 4).
-define(CANCELLED, 1).

%%% The stand-in connection

%% Answers open_unidirectional_stream with the next result of its open script
%% (the next ID, 2, 6, 10 and so on, once the script runs out), each write
%% with the next of its write script (ok once it runs out), and each request
%% to be told of an acknowledgement with the next of its notify script (ok
%% once it runs out), telling the test of every write, reset, priority and
%% request, and of every read of the congestion window, which is `cwnd`
%% (large unless a test sets it).
conn() ->
    trevrpc_test_support:flush(),
    Test = self(),
    spawn_link(fun() ->
        conn_loop(#{test => Test, next => 2, opens => [], writes => [], notifies => []})
    end).

conn_loop(#{test := Test} = State) ->
    receive
        {'$gen_call', From, open_unidirectional_stream} ->
            {Result, Next} = open_result(State),
            gen:reply(From, Result),
            conn_loop(Next);
        {'$gen_call', From, {send_data, Id, Data, Fin}} ->
            {Result, Rest} = next(maps:get(writes, State)),
            Test ! {write, Id, iolist_to_binary(Data), Fin, Result},
            gen:reply(From, Result),
            conn_loop(State#{writes := Rest});
        {'$gen_call', From, {close_stream, Id, Code}} ->
            Test ! {reset, Id, Code},
            gen:reply(From, ok),
            conn_loop(State);
        {'$gen_call', From, {set_stream_priority, Id, Urgency, Incremental}} ->
            Test ! {priority, Id, Urgency, Incremental},
            gen:reply(From, ok),
            conn_loop(State);
        {'$gen_call', From, {notify_stream_acked, Id}} ->
            {Result, Rest} = next(maps:get(notifies, State)),
            Test ! {notify, Id, Result},
            gen:reply(From, Result),
            conn_loop(State#{notifies := Rest});
        {'$gen_call', From, get_path_stats} ->
            Cwnd = maps:get(cwnd, State, 1 bsl 40),
            Test ! {cwnd, Cwnd},
            gen:reply(From, {ok, #{cwnd => Cwnd}}),
            conn_loop(State);
        {set, Changes} ->
            conn_loop(maps:merge(State, Changes))
    end.

open_result(#{opens := [{ok, Id} = Result | Rest]} = State) ->
    {Result, State#{opens := Rest, next := Id + 4}};
open_result(#{opens := [Result | Rest]} = State) ->
    {Result, State#{opens := Rest}};
open_result(#{next := Id} = State) ->
    {{ok, Id}, State#{next := Id + 4}}.

next([]) -> {ok, []};
next([Result | Rest]) -> {Result, Rest}.

set(Conn, Changes) ->
    Conn ! {set, Changes},
    ok.

%% The next write: its stream, its message and its result.
next_write() ->
    receive
        {write, Id, Data, true, Result} ->
            {ok, Frames, _} = trevrpc_frame:feed(
                strip(Data), trevrpc_frame:reader(1 bsl 20)
            ),
            {Id, [Message || {message, Message} <- Frames], Result}
    after 5000 ->
        erlang:error(no_write)
    end.

%% The message stream's type and flow ID in front of the frames.
strip(<<0, ?FLOW, Frames/binary>>) -> Frames.

next_reset() ->
    receive
        {reset, Id, Code} -> {Id, Code}
    after 5000 ->
        erlang:error(no_reset)
    end.

nothing_else() ->
    receive
        {write, Id, _, _, _} = Write -> erlang:error({unexpected_write, Id, Write});
        {reset, Id, _} = Reset -> erlang:error({unexpected_reset, Id, Reset})
    after 0 ->
        ok
    end.

frame(Message) ->
    trevrpc_frame:encode(message, Message).

stream(Conn) ->
    trevrpc_stream:new({quic, Conn}, ?STREAM, make_ref(), self(), trevrpc_frame:reader(65536)).

sender(Conn) ->
    sender(Conn, #{}).

sender(Conn, Options) ->
    Stream = stream(Conn),
    Sender = trevrpc_message_stream_sender:new(
        Stream,
        ?FLOW,
        maps:merge(
            #{deadline => infinity, enabled => true, credit => trevrpc_datagram_flows:credit()},
            Options
        )
    ),
    {Sender, trevrpc_stream:ref(Stream)}.

%% Waits for `Pid` to exit, within a few seconds.
await_exit(Pid) ->
    Ref = monitor(process, Pid),
    receive
        {'DOWN', Ref, process, Pid, _} -> ok
    after 5000 ->
        erlang:error({still_alive, Pid})
    end.

%% The sender's process, which a sender handle names.
pid({sender, Pid, _Atomics}) -> Pid.

send(Message, Sender) ->
    trevrpc_message_stream_sender:send(frame(Message), infinity, Sender).

%%% Tests

a_message_goes_on_a_stream_of_its_own_test() ->
    {Sender, _Ref} = sender(conn()),
    ok = send(<<"one">>, Sender),
    ok = send(<<"two">>, Sender),
    ?assertMatch({2, [<<"one">>], ok}, next_write()),
    ?assertMatch({6, [<<"two">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(2)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    await_exit(pid(Sender)),
    nothing_else().

a_direction_with_no_streams_has_no_count_test() ->
    {Sender, _Ref} = sender(conn()),
    ?assertEqual([], trevrpc_message_stream_sender:finish(infinity, Sender)),
    await_exit(pid(Sender)),
    %% It takes no more.
    ?assertEqual({error, closed}, send(<<"late">>, Sender)).

a_sender_that_is_not_enabled_says_so_test() ->
    {Sender, _Ref} = sender(conn(), #{enabled => false}),
    ?assertNot(trevrpc_message_stream_sender:enabled(Sender)),
    ok = trevrpc_message_stream_sender:enable(Sender),
    ?assert(trevrpc_message_stream_sender:enabled(Sender)),
    ?assertNot(trevrpc_message_stream_sender:enabled(undefined)),
    ok = trevrpc_message_stream_sender:stop(Sender),
    await_exit(pid(Sender)),
    ?assertNot(trevrpc_message_stream_sender:enabled(Sender)).

%% A stream waits for the peer's stream credit, and goes once it is granted.
a_stream_waits_for_credit_test() ->
    Conn = conn(),
    set(Conn, #{opens => [{error, stream_limit}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"waits">>, Sender),
    Pid = pid(Sender),
    receive
        {trevrpc_await_uni_credit, Pid, Ref, _Credit, _Epoch} -> ok
    after 5000 -> erlang:error(no_credit_request)
    end,
    Pid ! {trevrpc_stream, Ref, uni_credit},
    ?assertMatch({2, [<<"waits">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ).

%% erlang_quic tells the owner once per refusal episode, not once per refused
%% open, so two writers refused in one episode share one event. The router
%% (the test) answers each from the epoch of its flow, so both proceed whether
%% the event came before either asked, or between their asks.
two_writers_in_one_episode_test_() ->
    [
        {"the event came before both asks", fun() -> episode(before_both) end},
        {"the event came between the asks", fun() -> episode(between) end}
    ].

episode(When) ->
    Credit = trevrpc_datagram_flows:credit(),
    {ok, Flows} = trevrpc_datagram_flows:register(
        1, self(), make_ref(), Credit, true, true, trevrpc_datagram_flows:new(server, 8)
    ),
    Refused = [{error, stream_limit}],
    Conn1 = conn(),
    Conn2 = conn(),
    ok = set(Conn1, #{opens => Refused}),
    ok = set(Conn2, #{opens => Refused}),
    {Sender1, Ref1} = sender(Conn1, #{credit => Credit}),
    {Sender2, Ref2} = sender(Conn2, #{credit => Credit}),
    ok = send(<<"one">>, Sender1),
    ok = send(<<"two">>, Sender2),
    Ask1 = receive_ask(pid(Sender1), Ref1),
    Ask2 = receive_ask(pid(Sender2), Ref2),
    Router0 = trevrpc_message_streams:new(),
    Router =
        case When of
            before_both ->
                Seen = trevrpc_message_streams:streams_available(Flows, Router0),
                ask(Ask2, ask(Ask1, Seen));
            between ->
                Parked = ask(Ask1, Router0),
                ask(Ask2, trevrpc_message_streams:streams_available(Flows, Parked))
        end,
    ?assertEqual([], trevrpc_message_streams:credit_waiters(Router)),
    Writes = lists:sort([element(2, next_write_data()), element(2, next_write_data())]),
    ?assertEqual([[<<"one">>], [<<"two">>]], Writes),
    trevrpc_message_stream_sender:stop(Sender1),
    trevrpc_message_stream_sender:stop(Sender2).

receive_ask(Pid, Ref) ->
    receive
        {trevrpc_await_uni_credit, Pid, Ref, Credit, Epoch} -> {Pid, Ref, Credit, Epoch}
    after 5000 -> erlang:error(no_credit_request)
    end.

ask({Pid, Ref, Credit, Epoch}, Router) ->
    trevrpc_message_streams:await_credit(Pid, Ref, Credit, Epoch, Router).

next_write_data() ->
    {Id, Messages, _Result} = next_write(),
    {Id, Messages}.

%% A sender that stops while it waits for credit tells the router, which
%% forgets it: a peer that grants none, and calls that end meanwhile, leave
%% nothing behind.
a_waiting_writer_that_stops_leaves_the_router_test() ->
    Conn = conn(),
    set(Conn, #{opens => [{error, stream_limit}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"waits">>, Sender),
    Pid = pid(Sender),
    Ask = receive_ask(Pid, Ref),
    Router = ask(Ask, trevrpc_message_streams:new()),
    ?assertEqual([{Pid, Ref}], trevrpc_message_streams:credit_waiters(Router)),
    ok = trevrpc_message_stream_sender:stop(Sender),
    receive
        {trevrpc_cancel_uni_credit, Pid} ->
            ?assertEqual(
                [],
                trevrpc_message_streams:credit_waiters(
                    trevrpc_message_streams:cancel_credit(Pid, Router)
                )
            )
    after 5000 -> erlang:error(no_cancel)
    end.

%% A finish that gives up stops the sender for good before it reads the
%% count: nothing is written, and counted late, behind it.
a_finish_that_times_out_waits_for_the_sender_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, _Ref} = sender(Conn),
    ok = send(<<"parked">>, Sender),
    ?assertMatch({2, [<<"parked">>], {error, send_queue_full}}, next_write()),
    %% Its deadline passed: the message never leaves its slot, whatever the
    %% time it takes.
    Deadline = erlang:monotonic_time(millisecond) - 1,
    ?assertEqual([], trevrpc_message_stream_sender:finish(Deadline, Sender)),
    ?assertNot(is_process_alive(pid(Sender))),
    ?assertEqual(0, trevrpc_message_stream_sender:sent(Sender)).

%% Offered messages are bounded by their bytes too: 64 KiB wait, and a frame
%% that finds nobody waiting always does, whatever its size.
offered_messages_are_bounded_by_bytes_test_() ->
    Offer = fun(Frames) ->
        Conn = conn(),
        set(Conn, #{writes => [{error, send_queue_full}]}),
        {Sender, Ref} = sender(Conn),
        [ok = trevrpc_message_stream_sender:offer(Frame, Sender) || Frame <- Frames],
        ?assertMatch({2, [_], {error, send_queue_full}}, next_write()),
        pid(Sender) ! {trevrpc_stream, Ref, send_ready},
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    end,
    Count = fun(N) -> iolist_to_binary(trevrpc_frame:encode_stream_count(N)) end,
    Of = fun(Size) -> frame(binary:copy(<<"o">>, Size)) end,
    [
        %% 16 take slots, 4 of 16003 bytes fit the 64 KiB, the 20 others are lost.
        ?_assertEqual(Count(20), Offer([Of(16000) || _ <- lists:seq(1, 40)])),
        %% The first to wait is accepted, though it holds more than 64 KiB;
        %% nothing fits behind it.
        ?_assertEqual(
            Count(17), Offer([Of(10) || _ <- lists:seq(1, 16)] ++ [Of(100000), Of(10), Of(10)])
        ),
        %% Small frames are bounded by their count: 16 and 64.
        ?_assertEqual(Count(80), Offer([Of(10) || _ <- lists:seq(1, 100)]))
    ].

%% Messages offered without waiting take a slot, wait behind those that wait
%% (at most 64), and are dropped beyond that, without blocking the offerer:
%% of 100, 16 take slots, 64 wait, and 20 are lost.
offered_messages_do_not_wait_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    [
        ok = trevrpc_message_stream_sender:offer(frame(integer_to_binary(N)), Sender)
     || N <- lists:seq(1, 100)
    ],
    ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
    pid(Sender) ! {trevrpc_stream, Ref, send_ready},
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(80)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ).

%% A stream opened before one that waits for credit is not held back by it,
%% and a stream that waits holds the ones behind it back, so that a stream
%% does not overtake an older one.
streams_open_in_order_test() ->
    Conn = conn(),
    set(Conn, #{opens => [{ok, 2}, {error, stream_limit}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"a">>, Sender),
    ?assertMatch({2, [<<"a">>], ok}, next_write()),
    ok = send(<<"b">>, Sender),
    ok = send(<<"c">>, Sender),
    Pid = pid(Sender),
    receive
        {trevrpc_await_uni_credit, Pid, Ref, _Credit, _Epoch} -> ok
    after 5000 -> erlang:error(no_credit_request)
    end,
    nothing_else(),
    Pid ! {trevrpc_stream, Ref, uni_credit},
    ?assertMatch({6, [<<"b">>], ok}, next_write()),
    ?assertMatch({10, [<<"c">>], ok}, next_write()),
    trevrpc_message_stream_sender:stop(Sender).

%% A stream the connection refuses for its full send queue is still being
%% written, until the queue drains.
a_stream_waits_for_the_send_queue_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"waits">>, Sender),
    ?assertMatch({2, [<<"waits">>], {error, send_queue_full}}, next_write()),
    Pid = pid(Sender),
    receive
        {trevrpc_send_ready, Pid, Ref} -> ok
    after 5000 -> erlang:error(no_ready_request)
    end,
    ?assertEqual(0, trevrpc_message_stream_sender:sent(Sender)),
    Pid ! {trevrpc_stream, Ref, send_ready},
    ?assertMatch({2, [<<"waits">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ).

%% Supersede resets, with code 1, the streams still being written, leaves the
%% ones the connection took, FIN included, and counts only those; a message
%% after it goes as usual.
supersede_resets_only_the_streams_being_written_test() ->
    Conn = conn(),
    Full = {error, send_queue_full},
    set(Conn, #{writes => [ok, ok, Full]}),
    {Sender, Ref} = sender(Conn),
    [ok = send(Message, Sender) || Message <- [<<"1">>, <<"2">>, <<"3">>, <<"4">>, <<"5">>]],
    ?assertMatch({2, [<<"1">>], ok}, next_write()),
    ?assertMatch({6, [<<"2">>], ok}, next_write()),
    %% The send queue is full for the third, which the fourth and the fifth
    %% do not try: they wait for it with their streams open.
    ?assertMatch({10, [<<"3">>], {error, send_queue_full}}, next_write()),
    ok = trevrpc_message_stream_sender:supersede(Sender),
    ?assertEqual(
        [{10, ?CANCELLED}, {14, ?CANCELLED}, {18, ?CANCELLED}],
        lists:sort([next_reset(), next_reset(), next_reset()])
    ),
    %% The newest message, once the connection has room again.
    ok = send(<<"6">>, Sender),
    pid(Sender) ! {trevrpc_stream, Ref, send_ready},
    ?assertMatch({22, [<<"6">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(3)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    await_exit(pid(Sender)),
    nothing_else().

%% Sends `Message` with the tag of group `Group` and layer `Layer`.
send(Message, Group, Layer, Sender) ->
    Tag = trevrpc_message_options:normalize(#{group => Group, layer => Layer}),
    trevrpc_message_stream_sender:send(frame(Message), Tag, infinity, Sender).

supersede(Filters, Sender) ->
    trevrpc_message_stream_sender:supersede(trevrpc_message_options:filters(Filters), Sender).

%% Four messages that wait for the send queue, each with a stream open, as
%% tagged: the first is written, and refused, before the test supersedes. The
%% streams are 2, 6, 10 and 14.
tagged_waiting(Tags) ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    [
        ok = send(integer_to_binary(N), Group, Layer, Sender)
     || {N, {Group, Layer}} <- lists:enumerate(Tags)
    ],
    ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
    {Sender, Ref}.

%% What is written once the send queue has room: the messages of these streams,
%% in order, and the STREAM_COUNT.
drain_tagged({Sender, Ref}, Written) ->
    pid(Sender) ! {trevrpc_stream, Ref, send_ready},
    ?assertEqual(Written, [{Id, Message} || {Id, [Message], ok} <- [next_write() || _ <- Written]]),
    Count =
        case Written of
            [] -> <<>>;
            _ -> iolist_to_binary(trevrpc_frame:encode_stream_count(length(Written)))
        end,
    ?assertEqual(Count, iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))),
    nothing_else().

resets(Count) ->
    lists:sort([next_reset() || _ <- lists:seq(1, Count)]).

%% A supersede by group abandons the older groups' messages, and spares those
%% of the newer groups that were sent before it, in their order, whatever their
%% layers.
supersede_before_a_group_spares_the_newer_groups_test() ->
    Sender = tagged_waiting([{1, 0}, {2, 0}, {1, 1}, {3, 1}]),
    ok = supersede([{before_group, 2}], element(1, Sender)),
    ?assertEqual([{2, ?CANCELLED}, {10, ?CANCELLED}], resets(2)),
    nothing_else(),
    drain_tagged(Sender, [{6, <<"2">>}, {14, <<"4">>}]).

%% A supersede from a layer abandons that layer and the higher ones, in every
%% group, and spares the lower layers.
supersede_from_a_layer_spares_the_lower_layers_test() ->
    Sender = tagged_waiting([{1, 0}, {1, 1}, {2, 2}, {2, 0}]),
    ok = supersede([{from_layer, 1}], element(1, Sender)),
    ?assertEqual([{6, ?CANCELLED}, {10, ?CANCELLED}], resets(2)),
    nothing_else(),
    drain_tagged(Sender, [{2, <<"1">>}, {14, <<"4">>}]).

%% Several filters abandon what any of them selects.
supersede_by_several_filters_abandons_the_union_test() ->
    Sender = tagged_waiting([{1, 0}, {3, 0}, {3, 2}, {2, 1}]),
    ok = supersede([{before_group, 2}, {from_layer, 2}], element(1, Sender)),
    ?assertEqual([{2, ?CANCELLED}, {10, ?CANCELLED}], resets(2)),
    nothing_else(),
    drain_tagged(Sender, [{6, <<"2">>}, {14, <<"4">>}]).

%% No filter abandons everything, whatever the tags, as supersede/1 does.
supersede_by_no_filter_abandons_everything_test() ->
    Sender = tagged_waiting([{1, 0}, {3, 0}, {3, 2}, {2, 1}]),
    ok = supersede([], element(1, Sender)),
    ?assertEqual([{2 + 4 * N, ?CANCELLED} || N <- lists:seq(0, 3)], resets(4)),
    nothing_else(),
    drain_tagged(Sender, []).

%% A filter that selects nothing abandons nothing, and a supersede by tag
%% leaves the messages sent after it alone, tagged as the ones it selected,
%% unless they are below the group floor (here group 2, so a group 1 message
%% would be dropped).
supersede_by_tag_spares_what_it_does_not_select_test() ->
    Sender = tagged_waiting([{2, 0}, {2, 1}, {3, 0}, {3, 1}]),
    ok = supersede([{before_group, 2}, {from_layer, 2}], element(1, Sender)),
    nothing_else(),
    ok = send(<<"5">>, 2, 2, element(1, Sender)),
    drain_tagged(Sender, [{2, <<"1">>}, {6, <<"2">>}, {10, <<"3">>}, {14, <<"4">>}, {18, <<"5">>}]).

%% The messages that wait for credit have no stream to reset: a supersede by
%% tag drops those it selects, and the others are opened, in order, once the
%% credit comes.
supersede_by_tag_drops_the_messages_that_wait_for_credit_test() ->
    Conn = conn(),
    set(Conn, #{opens => [{error, stream_limit}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"stale">>, 1, 0, Sender),
    ok = send(<<"current">>, 2, 0, Sender),
    ok = send(<<"leaf">>, 2, 1, Sender),
    ok = send(<<"older leaf">>, 1, 1, Sender),
    Pid = pid(Sender),
    receive
        {trevrpc_await_uni_credit, Pid, Ref, _Credit, _Epoch} -> ok
    after 5000 -> erlang:error(no_credit_request)
    end,
    ok = supersede([{before_group, 2}, {from_layer, 1}], Sender),
    Pid ! {trevrpc_stream, Ref, uni_credit},
    ?assertMatch({2, [<<"current">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% The frames offered without waiting take the default tag, group 0 and layer 0:
%% a supersede that selects it drops those that wait for a slot, and one that
%% does not leaves them, and their count of waiting frames, as they were.
supersede_by_tag_treats_offered_messages_as_untagged_test() ->
    Offer = fun() ->
        Conn = conn(),
        set(Conn, #{writes => [{error, send_queue_full}]}),
        {Sender, Ref} = sender(Conn),
        [
            ok = trevrpc_message_stream_sender:offer(frame(integer_to_binary(N)), Sender)
         || N <- lists:seq(1, 20)
        ],
        ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
        {Sender, Ref}
    end,
    %% Layer 1 and up, and groups below 0: neither selects them, so all 20 go.
    {Spared, SparedRef} = Offer(),
    ok = supersede([{from_layer, 1}], Spared),
    nothing_else(),
    pid(Spared) ! {trevrpc_stream, SparedRef, send_ready},
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(20)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Spared))
    ),
    %% Groups below 1 select them: the 16 in slots are reset, the 4 are dropped.
    {Dropped, _} = Offer(),
    ok = supersede([{before_group, 1}], Dropped),
    ?assertEqual([{2 + 4 * N, ?CANCELLED} || N <- lists:seq(0, 15)], resets(16)),
    ?assertEqual([], trevrpc_message_stream_sender:finish(infinity, Dropped)).

%%% The group floor

%% A before_group supersede also drops the older groups' messages that the
%% sender takes afterwards, without a stream or a count, and their sends
%% succeed; the groups at or above the floor, and only those, go out. A lower
%% before_group, a from_layer and a supersede without filters leave it where
%% it is.
supersede_before_a_group_drops_the_older_messages_taken_afterwards_test() ->
    {Sender, _Ref} = sender(conn()),
    ok = supersede([{before_group, 3}], Sender),
    ok = supersede([{before_group, 1}], Sender),
    ok = supersede([{from_layer, 0}], Sender),
    ok = supersede([], Sender),
    ok = send(<<"2">>, 2, 0, Sender),
    %% An untagged message is group 0.
    ok = send(<<"untagged">>, Sender),
    ok = send(<<"3">>, 3, 0, Sender),
    ok = send(<<"2 again">>, 2, 1, Sender),
    ok = send(<<"4">>, 4, 0, Sender),
    ?assertMatch({2, [<<"3">>], ok}, next_write()),
    ?assertMatch({6, [<<"4">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(2)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% A from_layer supersede and one without filters do not set the floor, so an
%% untagged message goes out after them.
supersedes_by_layer_or_without_filters_set_no_floor_test() ->
    {Sender, _Ref} = sender(conn()),
    ok = supersede([{from_layer, 1}], Sender),
    ok = supersede([], Sender),
    ok = send(<<"untagged">>, Sender),
    ?assertMatch({2, [<<"untagged">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% A message that waits for a slot is dropped when a supersede raises the floor
%% past it, and its send succeeds. The test sends it and supersedes from the
%% one process, so that the sender gets them in that order.
a_message_waiting_for_a_slot_is_dropped_when_the_floor_rises_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    [ok = send(integer_to_binary(N), 2, 0, Sender) || N <- lists:seq(1, 16)],
    ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
    %% The 17th, of group 1, finds the 16 slots taken.
    Alias = alias(),
    Pid = pid(Sender),
    Pid !
        {trevrpc_message_stream_sender, send, Alias, iolist_to_binary(frame(<<"late">>)),
            {1, 0, undefined}},
    ok = supersede([{before_group, 3}], Sender),
    receive
        {Alias, Reply} -> ?assertEqual(ok, Reply)
    after 5000 -> erlang:error(no_reply)
    end,
    ?assertEqual([{2 + 4 * N, ?CANCELLED} || N <- lists:seq(0, 15)], resets(16)),
    %% It was dropped, not opened: the next stream is the 17th.
    ok = send(<<"newest">>, 3, 0, Sender),
    Pid ! {trevrpc_stream, Ref, send_ready},
    ?assertMatch({66, [<<"newest">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% A message that waits for stream credit has no stream: the supersede that
%% raises the floor past it drops it, the same message sent again is dropped
%% too, and a message of the floor's group opens once the credit comes.
a_message_waiting_for_credit_is_dropped_when_the_floor_rises_test() ->
    Conn = conn(),
    set(Conn, #{opens => [{error, stream_limit}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"stale">>, 1, 0, Sender),
    ok = send(<<"current">>, 2, 0, Sender),
    Pid = pid(Sender),
    receive
        {trevrpc_await_uni_credit, Pid, Ref, _Credit, _Epoch} -> ok
    after 5000 -> erlang:error(no_credit_request)
    end,
    ok = supersede([{before_group, 2}], Sender),
    ok = send(<<"stale again">>, 1, 1, Sender),
    Pid ! {trevrpc_stream, Ref, uni_credit},
    ?assertMatch({2, [<<"current">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% A frame offered without waiting keeps the tag it is offered with, the
%% message's, so a supersede selects it by that and not as an untagged one: a
%% group 1 message is not before group 1, and goes on.
offered_messages_keep_their_tags_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    [
        ok = trevrpc_message_stream_sender:offer(
            frame(integer_to_binary(N)), {1, 0, undefined}, Sender
        )
     || N <- lists:seq(1, 20)
    ],
    ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
    ok = supersede([{before_group, 1}], Sender),
    nothing_else(),
    pid(Sender) ! {trevrpc_stream, Ref, send_ready},
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(20)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    %% Group 2 abandons them, the waiting ones included.
    {Dropped, _} = sender(conn_full()),
    [
        ok = trevrpc_message_stream_sender:offer(
            frame(integer_to_binary(N)), {1, 0, undefined}, Dropped
        )
     || N <- lists:seq(1, 20)
    ],
    ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
    ok = supersede([{before_group, 2}], Dropped),
    ?assertEqual([{2 + 4 * N, ?CANCELLED} || N <- lists:seq(0, 15)], resets(16)),
    ?assertEqual([], trevrpc_message_stream_sender:finish(infinity, Dropped)).

%% The offered frames of an older group than the floor are dropped as they
%% are taken, and those of its group go out.
offered_messages_below_the_floor_are_dropped_test() ->
    {Sender, _Ref} = sender(conn()),
    ok = supersede([{before_group, 2}], Sender),
    ok = trevrpc_message_stream_sender:offer(frame(<<"old">>), {1, 0, undefined}, Sender),
    ok = trevrpc_message_stream_sender:offer(frame(<<"untagged">>), Sender),
    ok = trevrpc_message_stream_sender:offer(frame(<<"new">>), {2, 0, undefined}, Sender),
    ?assertMatch({2, [<<"new">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

conn_full() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    Conn.

%% The messages that wait for credit have no stream to reset: supersede drops
%% them, and they are never opened.
supersede_drops_the_messages_that_wait_for_credit_test() ->
    Conn = conn(),
    set(Conn, #{opens => [{error, stream_limit}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"stale">>, Sender),
    ok = send(<<"staler">>, Sender),
    Pid = pid(Sender),
    receive
        {trevrpc_await_uni_credit, Pid, Ref, _Credit, _Epoch} -> ok
    after 5000 -> erlang:error(no_credit_request)
    end,
    ok = trevrpc_message_stream_sender:supersede(Sender),
    ok = send(<<"newest">>, Sender),
    Pid ! {trevrpc_stream, Ref, uni_credit},
    ?assertMatch({2, [<<"newest">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% The frames offered without waiting that wait for a slot were handed over
%% before supersede, so it drops them with those in the slots: none is opened
%% or written once the slots free up.
supersede_drops_the_offered_messages_that_wait_for_a_slot_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    [
        ok = trevrpc_message_stream_sender:offer(frame(integer_to_binary(N)), Sender)
     || N <- lists:seq(1, 20)
    ],
    %% 16 take the slots and wait for the send queue, the 4 others for a slot.
    ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
    ok = trevrpc_message_stream_sender:supersede(Sender),
    ?assertEqual(
        [{2 + 4 * N, ?CANCELLED} || N <- lists:seq(0, 15)],
        lists:sort([next_reset() || _ <- lists:seq(1, 16)])
    ),
    ok = send(<<"newest">>, Sender),
    pid(Sender) ! {trevrpc_stream, Ref, send_ready},
    ?assertMatch({66, [<<"newest">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% With every slot taken, the call waits for a free one, and the messages that
%% wait are written in order once the connection has room.
a_call_waits_for_a_free_slot_test() ->
    Conn = conn(),
    Full = {error, send_queue_full},
    set(Conn, #{writes => [Full]}),
    {Sender, Ref} = sender(Conn),
    [ok = send(integer_to_binary(N), Sender) || N <- lists:seq(1, 16)],
    ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
    %% The 17th takes a slot once one is free.
    Test = self(),
    Caller = spawn_link(fun() ->
        Test ! {sent, self(), send(<<"17">>, Sender)}
    end),
    Pid = pid(Sender),
    Pid ! {trevrpc_stream, Ref, send_ready},
    %% The 16 go, in order, then the 17th.
    Written = [next_write() || _ <- lists:seq(1, 17)],
    ?assertEqual([2 + 4 * N || N <- lists:seq(0, 16)], [Id || {Id, _, _} <- Written]),
    ?assertEqual(
        [integer_to_binary(N) || N <- lists:seq(1, 17)],
        [Message || {_Id, [Message], ok} <- Written]
    ),
    receive
        {sent, Caller, Result} -> ?assertEqual(ok, Result)
    after 5000 -> erlang:error(caller_waits)
    end,
    trevrpc_message_stream_sender:stop(Sender).

%% A call that finds no free slot waits for one no longer than its deadline,
%% and its message is dropped.
a_call_waits_for_a_slot_within_its_deadline_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, _Ref} = sender(Conn),
    [ok = send(integer_to_binary(N), Sender) || N <- lists:seq(1, 16)],
    %% The deadline passed, and no slot frees, whatever the time it takes.
    Deadline = erlang:monotonic_time(millisecond) - 1,
    ?assertEqual(
        {error, timeout},
        trevrpc_message_stream_sender:send(frame(<<"late">>), Deadline, Sender)
    ),
    trevrpc_message_stream_sender:stop(Sender).

%% A finish waits for every stream to be written.
finish_waits_for_every_stream_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"waits">>, Sender),
    Test = self(),
    Finisher = spawn_link(fun() ->
        Test ! {finished, self(), trevrpc_message_stream_sender:finish(infinity, Sender)}
    end),
    ?assertMatch({2, [<<"waits">>], {error, send_queue_full}}, next_write()),
    pid(Sender) ! {trevrpc_stream, Ref, send_ready},
    ?assertMatch({2, [<<"waits">>], ok}, next_write()),
    receive
        {finished, Finisher, Count} ->
            ?assertEqual(
                iolist_to_binary(trevrpc_frame:encode_stream_count(1)), iolist_to_binary(Count)
            )
    after 5000 -> erlang:error(finish_waits)
    end.

%% A stream the peer stopped is reset, and its message dropped, uncounted.
a_stopped_stream_drops_its_message_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, stream_closed}]}),
    {Sender, _Ref} = sender(Conn),
    ok = send(<<"stopped">>, Sender),
    ?assertMatch({2, [<<"stopped">>], {error, stream_closed}}, next_write()),
    ?assertEqual({2, ?CANCELLED}, next_reset()),
    ok = send(<<"next">>, Sender),
    ?assertMatch({6, [<<"next">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ).

%% The streams take the call's priority, and a change reaches those that
%% wait.
streams_take_the_calls_priority_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, _Ref} = sender(Conn, #{priority => #{urgency => 1, incremental => true}}),
    ok = send(<<"a">>, Sender),
    ?assertEqual({priority, 2, 1, true}, receive_priority()),
    ?assertMatch({2, [<<"a">>], {error, send_queue_full}}, next_write()),
    ok = trevrpc_message_stream_sender:set_priority(
        #{urgency => 6, incremental => false}, Sender
    ),
    ?assertEqual({priority, 2, 6, false}, receive_priority()),
    trevrpc_message_stream_sender:stop(Sender).

%% A message with an urgency of its own takes it, with the call's incremental
%% flag (incremental for a call without a priority), and a message without one
%% takes the call's.
a_message_takes_its_own_urgency_test_() ->
    [
        {"the call's incremental flag", fun() ->
            Call = #{urgency => 5, incremental => false},
            ?assertEqual([{2, 0, false}, {6, 5, false}], priorities(Call, [0, undefined]))
        end},
        {"an incremental call", fun() ->
            Call = #{urgency => 5, incremental => true},
            ?assertEqual([{2, 7, true}, {6, 5, true}], priorities(Call, [7, undefined]))
        end},
        {"a call without a priority ranks as incremental", fun() ->
            ?assertEqual([{2, 2, true}], priorities(undefined, [2, undefined]))
        end},
        {"larger urgencies count as 7", fun() ->
            Call = #{urgency => 1, incremental => false},
            ?assertEqual([{2, 7, false}], priorities(Call, [9]))
        end}
    ].

%% The priorities set on the streams of messages with these urgencies (or
%% `undefined`, for the call's), in order, as {stream, urgency, incremental}.
priorities(Call, Urgencies) ->
    Conn = conn(),
    {Sender, _Ref} = sender(Conn, maps:from_list([{priority, Call} || Call =/= undefined])),
    _ = [
        ok = send_urgent(integer_to_binary(N), Urgency, Sender)
     || {N, Urgency} <- lists:enumerate(Urgencies)
    ],
    Count = length([
        Urgency
     || Urgency <- Urgencies, Urgency =/= undefined orelse Call =/= undefined
    ]),
    Priorities = [receive_priority() || _ <- lists:seq(1, Count)],
    trevrpc_message_stream_sender:stop(Sender),
    [{Id, Urgency, Incremental} || {priority, Id, Urgency, Incremental} <- Priorities].

%% Sends `Message` with an urgency of its own, or none for `undefined`.
send_urgent(Message, Urgency, Sender) ->
    Options =
        case Urgency of
            undefined -> #{};
            _ -> #{urgency => Urgency}
        end,
    Tag = trevrpc_message_options:normalize(Options),
    trevrpc_message_stream_sender:send(frame(Message), Tag, infinity, Sender).

%% A change of the call's priority reaches the streams that wait without an
%% urgency of their own, whether they are open or not, and leaves the others
%% be.
a_priority_change_leaves_a_messages_own_urgency_test() ->
    Conn = conn(),
    %% The writes wait for the send queue, so the streams stay open and the
    %% sender holds their messages, the later ones in slots without a stream.
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, _Ref} = sender(Conn, #{priority => #{urgency => 3, incremental => false}}),
    ok = send_urgent(<<"own">>, 0, Sender),
    ok = send_urgent(<<"call">>, undefined, Sender),
    ?assertEqual({priority, 2, 0, false}, receive_priority()),
    ?assertEqual({priority, 6, 3, false}, receive_priority()),
    ?assertMatch({2, [<<"own">>], {error, send_queue_full}}, next_write()),
    %% Both streams are open: the change moves the one without an urgency.
    ok = trevrpc_message_stream_sender:set_priority(
        #{urgency => 6, incremental => true}, Sender
    ),
    ?assertEqual({priority, 6, 6, true}, receive_priority()),
    %% Streams opened after the change: the message without an urgency takes
    %% the new priority, the one with its own keeps it, with the new flag.
    ok = send_urgent(<<"later own">>, 1, Sender),
    ok = send_urgent(<<"later call">>, undefined, Sender),
    ?assertEqual({priority, 10, 1, true}, receive_priority()),
    ?assertEqual({priority, 14, 6, true}, receive_priority()),
    nothing_prioritized(),
    trevrpc_message_stream_sender:stop(Sender).

%% A message that waits for credit, with an urgency of its own, keeps it
%% through a change of the call's priority and takes the new flag.
a_waiting_message_keeps_its_urgency_test() ->
    Conn = conn(),
    set(Conn, #{opens => [{error, stream_limit}]}),
    {Sender, Ref} = sender(Conn, #{priority => #{urgency => 3, incremental => false}}),
    Pid = pid(Sender),
    ok = send_urgent(<<"own">>, 0, Sender),
    receive
        {trevrpc_await_uni_credit, Pid, Ref, _Credit, _Epoch} -> ok
    after 5000 -> erlang:error(no_credit_request)
    end,
    ok = trevrpc_message_stream_sender:set_priority(
        #{urgency => 6, incremental => true}, Sender
    ),
    Pid ! {trevrpc_stream, Ref, uni_credit},
    ?assertEqual({priority, 2, 0, true}, receive_priority()),
    trevrpc_message_stream_sender:stop(Sender).

nothing_prioritized() ->
    receive
        {priority, _, _, _} = Priority -> erlang:error({unexpected_priority, Priority})
    after 0 -> ok
    end.

receive_priority() ->
    receive
        {priority, _, _, _} = Priority -> Priority
    after 5000 ->
        erlang:error(no_priority)
    end.

%% The sender stops with its owner, resetting the streams it was writing.
the_sender_stops_with_its_owner_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    Test = self(),
    Owner = spawn(fun() ->
        {Sender, _Ref} = sender(Conn),
        ok = send(<<"waits">>, Sender),
        Test ! {sender, Sender},
        receive
            stop -> ok
        end
    end),
    Sender =
        receive
            {sender, Handle} -> Handle
        after 5000 -> erlang:error(no_sender)
        end,
    ?assertMatch({2, [<<"waits">>], {error, send_queue_full}}, next_write()),
    Owner ! stop,
    await_exit(pid(Sender)),
    ?assertEqual({2, ?CANCELLED}, next_reset()).

%% The sender stops at the call's deadline, resetting what it was writing, and
%% no more is sent. The deadline is erlang's timer, whose message the test
%% sends once the stream waits.
the_sender_stops_at_the_deadline_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, _Ref} = sender(Conn),
    ok = send(<<"waits">>, Sender),
    ?assertMatch({2, [<<"waits">>], {error, send_queue_full}}, next_write()),
    pid(Sender) ! {trevrpc_message_stream_sender, deadline},
    await_exit(pid(Sender)),
    ?assertEqual({2, ?CANCELLED}, next_reset()),
    ?assertEqual({error, closed}, send(<<"late">>, Sender)).

%% A deadline that passed already stops the sender at once, before it takes a
%% message.
a_sender_past_its_deadline_stops_test() ->
    {Sender, _Ref} = sender(conn(), #{deadline => erlang:monotonic_time(millisecond) - 1}),
    await_exit(pid(Sender)),
    ?assertEqual({error, closed}, send(<<"late">>, Sender)),
    nothing_else().

%% The connection closing ends the sender, as it ends the call's writers.
the_sender_stops_when_the_connection_closes_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    ok = send(<<"waits">>, Sender),
    ?assertMatch({2, [<<"waits">>], {error, send_queue_full}}, next_write()),
    pid(Sender) ! {trevrpc_stream, Ref, closed},
    await_exit(pid(Sender)).

%%% The budget: what the peer has not acknowledged

%% A frame of `Size` bytes, whose stream, with its prefix, is a few bytes more.
big(Size) ->
    binary:copy(<<"b">>, Size).

%% The stream whose acknowledgement the sender asked the router to tell it of.
registered(Pid, Ref) ->
    receive
        {trevrpc_await_acked, Pid, Ref, Id} -> Id
    after 5000 -> erlang:error(no_acked_request)
    end.

%% Waits until the sender handled every message sent to it before this call,
%% with the calls to the connection they led to: it handles its messages one
%% at a time, in order, and answers the probe in its turn.
sync(Pid) ->
    Tag = make_ref(),
    Pid ! {trevrpc_message_stream_sender, sync, self(), Tag},
    receive
        {Tag, synced} -> ok
    after 5000 -> erlang:error(no_sync)
    end.

%% The next read of the congestion window.
next_cwnd() ->
    receive
        {cwnd, Cwnd} -> Cwnd
    after 5000 -> erlang:error(no_cwnd_read)
    end.

%% A message waits while the streams that the peer has not acknowledged, with
%% it, exceed two congestion windows, with no stream opened for it, and goes
%% once one is acknowledged. The first message goes without reading the
%% window, as nothing is in flight.
a_message_waits_while_the_unacknowledged_streams_exceed_the_budget_test() ->
    Conn = conn(),
    set(Conn, #{cwnd => 1000}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(big(800), Sender),
    ?assertMatch({2, [_], ok}, next_write()),
    ?assertEqual(2, registered(Pid, Ref)),
    receive
        {cwnd, _} -> erlang:error(window_read_with_nothing_in_flight)
    after 0 -> ok
    end,
    %% 800 bytes in flight, and 1300 more, are over 2 * 1000.
    ok = send(big(1300), Sender),
    ?assertEqual(1000, next_cwnd()),
    ok = sync(Pid),
    nothing_else(),
    %% Messages that come meanwhile do not read the window again: nothing
    %% changed it.
    ok = send(<<"later">>, Sender),
    ok = sync(Pid),
    nothing_else(),
    receive
        {cwnd, _} -> erlang:error(window_read_again)
    after 0 -> ok
    end,
    %% The peer acknowledged the first: the message goes, and then the next,
    %% which fits what is in flight, 1300 + 5 bytes.
    Pid ! {trevrpc_stream, Ref, {released, 2}},
    ?assertMatch({6, [_], ok}, next_write()),
    ?assertMatch({10, [<<"later">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(3)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% A message larger than the budget goes when nothing is in flight, alone.
a_message_larger_than_the_budget_goes_alone_test() ->
    Conn = conn(),
    set(Conn, #{cwnd => 100}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(big(5000), Sender),
    ?assertMatch({2, [_], ok}, next_write()),
    ?assertEqual(2, registered(Pid, Ref)),
    ok = send(<<"small">>, Sender),
    ?assertEqual(100, next_cwnd()),
    ok = sync(Pid),
    nothing_else(),
    Pid ! {trevrpc_stream, Ref, {released, 2}},
    ?assertMatch({6, [<<"small">>], ok}, next_write()),
    trevrpc_message_stream_sender:stop(Sender).

%% A supersede drops the messages the budget holds back, with no stream opened
%% or reset for them, and the newest message, sent after it, waits in turn.
a_supersede_drops_the_messages_that_wait_for_the_budget_and_opens_no_stream_test() ->
    Conn = conn(),
    set(Conn, #{cwnd => 1000}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(big(1500), Sender),
    ?assertMatch({2, [_], ok}, next_write()),
    ?assertEqual(2, registered(Pid, Ref)),
    ok = send(big(600), Sender),
    ok = send(<<"stale">>, Sender),
    ?assertEqual(1000, next_cwnd()),
    ok = sync(Pid),
    ok = trevrpc_message_stream_sender:supersede(Sender),
    ok = send(big(700), Sender),
    ok = sync(Pid),
    %% The stream that was written is not reset, and none was opened for the
    %% messages dropped: the newest one gets the next ID, 6.
    nothing_else(),
    Pid ! {trevrpc_stream, Ref, {released, 2}},
    ?assertMatch({6, [Newest], ok} when byte_size(Newest) =:= 700, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(2)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% The streams the budget holds back count nowhere: finish waits for them
%% to be written, and a supersede drops them from its count.
finish_waits_for_the_budget_test() ->
    Conn = conn(),
    set(Conn, #{cwnd => 1000}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(big(1900), Sender),
    ?assertMatch({2, [_], ok}, next_write()),
    ok = send(big(200), Sender),
    Owner = self(),
    _ = spawn_link(fun() ->
        Owner ! {finished, trevrpc_message_stream_sender:finish(infinity, Sender)}
    end),
    ok = sync(Pid),
    receive
        {finished, _} -> erlang:error(finished_before_the_message_was_written)
    after 0 -> ok
    end,
    Pid ! {trevrpc_stream, Ref, {released, 2}},
    ?assertMatch({6, [_], ok}, next_write()),
    receive
        {finished, Count} ->
            ?assertEqual(
                iolist_to_binary(trevrpc_frame:encode_stream_count(2)), iolist_to_binary(Count)
            )
    after 5000 -> erlang:error(no_finish)
    end.

%% A stream the peer stopped is released like an acknowledged one, and the
%% message that waited for the budget goes.
a_stopped_stream_releases_the_budget_test() ->
    Conn = conn(),
    set(Conn, #{cwnd => 1000}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(big(1900), Sender),
    ?assertMatch({2, [_], ok}, next_write()),
    ok = send(big(200), Sender),
    ?assertEqual(1000, next_cwnd()),
    %% The router says the same of a stream the peer stopped.
    Router = trevrpc_message_streams:new(),
    Registered = trevrpc_message_streams:await_acked(Pid, Ref, 2, Router),
    _ = trevrpc_message_streams:released(2, Registered),
    ?assertMatch({6, [_], ok}, next_write()),
    trevrpc_message_stream_sender:stop(Sender).

%% The peer stopped a stream that waits for the send queue: it is reset
%% and its message dropped, not written when the queue has room.
a_stream_stopped_before_it_is_written_is_not_written_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(<<"stopped">>, Sender),
    ?assertMatch({2, [<<"stopped">>], {error, send_queue_full}}, next_write()),
    ?assertEqual(2, registered(Pid, Ref)),
    Pid ! {trevrpc_stream, Ref, {released, 2}},
    Pid ! {trevrpc_stream, Ref, send_ready},
    ?assertEqual({2, ?CANCELLED}, next_reset()),
    receive
        {trevrpc_cancel_acked, Pid, [2]} -> ok
    after 5000 -> erlang:error(no_cancel)
    end,
    ok = send(<<"next">>, Sender),
    ?assertMatch({6, [<<"next">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% A stream that supersede resets is forgotten by the router, which hears no
%% acknowledgement of a reset stream.
supersede_tells_the_router_to_forget_the_streams_it_resets_test() ->
    Conn = conn(),
    set(Conn, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(<<"1">>, Sender),
    ok = send(<<"2">>, Sender),
    ?assertMatch({2, [<<"1">>], {error, send_queue_full}}, next_write()),
    ?assertEqual(2, registered(Pid, Ref)),
    ?assertEqual(6, registered(Pid, Ref)),
    ok = trevrpc_message_stream_sender:supersede(Sender),
    ?assertEqual([{2, ?CANCELLED}, {6, ?CANCELLED}], lists:sort([next_reset(), next_reset()])),
    receive
        {trevrpc_cancel_acked, Pid, Ids} -> ?assertEqual([2, 6], lists:sort(Ids))
    after 5000 -> erlang:error(no_cancel)
    end,
    trevrpc_message_stream_sender:stop(Sender).

%% A sender that stops leaves nothing in the router: the streams it wrote and
%% the peer has not acknowledged are forgotten.
a_stopped_sender_leaves_the_router_test() ->
    Conn = conn(),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(<<"1">>, Sender),
    ?assertMatch({2, [<<"1">>], ok}, next_write()),
    ?assertEqual(2, registered(Pid, Ref)),
    ok = trevrpc_message_stream_sender:stop(Sender),
    receive
        {trevrpc_cancel_acked, Pid, all} -> ok
    after 5000 -> erlang:error(no_cancel)
    end,
    await_exit(Pid).

%% A connection that cannot tell the owner of the acknowledgement drops the
%% message: its stream is reset, and the next one goes.
a_stream_that_cannot_be_watched_is_dropped_test() ->
    Conn = conn(),
    set(Conn, #{notifies => [{error, unknown_stream}]}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(<<"lost">>, Sender),
    ?assertEqual(2, registered(Pid, Ref)),
    ?assertEqual({2, ?CANCELLED}, next_reset()),
    receive
        {trevrpc_cancel_acked, Pid, [2]} -> ok
    after 5000 -> erlang:error(no_cancel)
    end,
    ok = send(<<"next">>, Sender),
    ?assertMatch({6, [<<"next">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(1)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().

%% The budget held back a message, which a supersede drops: a message sent
%% after it that fits what is in flight goes at once, without waiting for an
%% acknowledgement, as the budget is asked again.
a_message_that_fits_goes_after_a_supersede_dropped_the_one_held_back_test() ->
    Conn = conn(),
    set(Conn, #{cwnd => 1000}),
    {Sender, Ref} = sender(Conn),
    Pid = pid(Sender),
    ok = send(big(1900), Sender),
    ?assertMatch({2, [_], ok}, next_write()),
    ?assertEqual(2, registered(Pid, Ref)),
    %% 1900 bytes in flight and 600 more do not fit 2 * 1000.
    ok = send(big(600), Sender),
    ?assertEqual(1000, next_cwnd()),
    ok = sync(Pid),
    nothing_else(),
    ok = trevrpc_message_stream_sender:supersede(Sender),
    %% One that fits goes, though nothing was acknowledged.
    ok = send(<<"small">>, Sender),
    ?assertMatch({6, [<<"small">>], ok}, next_write()),
    ?assertEqual(
        iolist_to_binary(trevrpc_frame:encode_stream_count(2)),
        iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender))
    ),
    nothing_else().
