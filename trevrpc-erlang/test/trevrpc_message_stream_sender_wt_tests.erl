%% trevrpc_message_stream_sender against a stand-in for the handler of a
%% WebTransport session (see trevrpc_webtransport), which answers the sender's
%% messages as each test scripts: the streams it opens, with their priorities,
%% the writes it takes or refuses, and the streams the sender resets. The
%% test process is also the call's router, which the sender asks to say when
%% stream credit or room in the send queue came. The sender's behaviour
%% over native QUIC is the subject of trevrpc_message_stream_sender_tests.
-module(trevrpc_message_stream_sender_wt_tests).

-include_lib("eunit/include/eunit.hrl").

-define(FLOW, 5).
-define(STREAM, 4).
-define(CANCELLED, 1).

%%% The stand-in session

%% Answers each open with the next result of its open script (the next ID, 3,
%% 7, 11 and so on, once the script runs out) and each write with the next of
%% its write script (ok once it runs out), telling the test of every open,
%% write and reset.
session() ->
    trevrpc_test_support:flush(),
    Test = self(),
    spawn_link(fun() -> loop(#{test => Test, next => 3, opens => [], writes => []}) end).

loop(#{test := Test} = State) ->
    receive
        {trevrpc_wt, {open_uni, Ack, Priority}} ->
            {Result, Next} = open_result(State),
            Test ! {open, Priority, Result},
            Ack ! {trevrpc_wt_sent, Ack, Result},
            loop(Next);
        {trevrpc_wt, {write_uni, Ack, Id, Data}} ->
            {Result, Rest} = next(maps:get(writes, State)),
            Test ! {write, Id, iolist_to_binary(Data), Result},
            Ack ! {trevrpc_wt_sent, Ack, Result},
            loop(State#{writes := Rest});
        {trevrpc_wt, {reset_stream, Id, Code}} ->
            Test ! {reset, Id, Code},
            loop(State);
        {set, Changes} ->
            loop(maps:merge(State, Changes))
    end.

open_result(#{opens := [{ok, Id} = Result | Rest]} = State) ->
    {Result, State#{opens := Rest, next := Id + 4}};
open_result(#{opens := [Result | Rest]} = State) ->
    {Result, State#{opens := Rest}};
open_result(#{next := Id} = State) ->
    {{ok, Id}, State#{next := Id + 4}}.

next([]) -> {ok, []};
next([Result | Rest]) -> {Result, Rest}.

set(Session, Changes) ->
    Session ! {set, Changes},
    ok.

next_open() ->
    receive
        {open, Priority, Result} -> {Priority, Result}
    after 5000 -> erlang:error(no_open)
    end.

%% The next write: its stream, its message and its result.
next_write() ->
    receive
        {write, Id, <<0, ?FLOW, Frames/binary>>, Result} ->
            {ok, [{message, Message}], _} =
                trevrpc_frame:feed(Frames, trevrpc_frame:reader(1 bsl 20)),
            {Id, Message, Result}
    after 5000 -> erlang:error(no_write)
    end.

next_reset() ->
    receive
        {reset, Id, Code} -> {Id, Code}
    after 5000 -> erlang:error(no_reset)
    end.

sender(Session) ->
    sender(Session, #{}).

%% With a congestion window too large for the budget to matter, which the
%% tests of the budget do not use.
sender(Session, Options) ->
    sender(Session, quic(1 bsl 40), Options).

%% A sender whose session runs on the QUIC connection `Quic`.
sender(Session, Quic, Options) ->
    Stream = trevrpc_stream:new(
        {wt, Session, Quic, 1}, ?STREAM, make_ref(), self(), trevrpc_frame:reader(65536)
    ),
    Sender = trevrpc_message_stream_sender:new(
        Stream,
        ?FLOW,
        maps:merge(
            #{deadline => infinity, enabled => true, credit => trevrpc_datagram_flows:credit()},
            Options
        )
    ),
    {Sender, trevrpc_stream:ref(Stream)}.

pid({sender, Pid, _Atomics}) -> Pid.

send(Message, Sender) ->
    trevrpc_message_stream_sender:send(trevrpc_frame:encode(message, Message), infinity, Sender).

count(Sender) ->
    iolist_to_binary(trevrpc_message_stream_sender:finish(infinity, Sender)).

counted(Count) ->
    iolist_to_binary(trevrpc_frame:encode_stream_count(Count)).

%%% Tests

%% A message goes on a stream of its own, which the session opened and which
%% the sender wrote, with the stream's ID.
a_message_goes_on_a_stream_of_its_own_test() ->
    {Sender, _Ref} = sender(session()),
    ok = send(<<"one">>, Sender),
    ok = send(<<"two">>, Sender),
    ?assertMatch({undefined, {ok, 3}}, next_open()),
    ?assertMatch({3, <<"one">>, ok}, next_write()),
    ?assertMatch({undefined, {ok, 7}}, next_open()),
    ?assertMatch({7, <<"two">>, ok}, next_write()),
    ?assertEqual(counted(2), count(Sender)).

%% The stream has the call's priority when the session opens it, or the
%% urgency of its message with the call's incremental flag.
streams_take_a_priority_test() ->
    {Sender, _Ref} = sender(session(), #{priority => #{urgency => 5, incremental => false}}),
    ok = send(<<"call">>, Sender),
    Own = trevrpc_message_options:normalize(#{urgency => 1}),
    ok = trevrpc_message_stream_sender:send(
        trevrpc_frame:encode(message, <<"own">>), Own, infinity, Sender
    ),
    ?assertMatch({#{urgency := 5, incremental := false}, {ok, 3}}, next_open()),
    ?assertMatch({3, <<"call">>, ok}, next_write()),
    ?assertMatch({#{urgency := 1, incremental := false}, {ok, 7}}, next_open()),
    ?assertMatch({7, <<"own">>, ok}, next_write()).

%% A call without a priority leaves its streams to the session's default; a
%% message with an urgency of its own is incremental then, as RFC 9218 has it.
streams_without_a_priority_test() ->
    {Sender, _Ref} = sender(session()),
    Own = trevrpc_message_options:normalize(#{urgency => 2}),
    ok = send(<<"call">>, Sender),
    ok = trevrpc_message_stream_sender:send(
        trevrpc_frame:encode(message, <<"own">>), Own, infinity, Sender
    ),
    ?assertMatch({undefined, {ok, 3}}, next_open()),
    ?assertMatch({3, <<"call">>, ok}, next_write()),
    ?assertMatch({#{urgency := 2, incremental := true}, {ok, 7}}, next_open()),
    ?assertMatch({7, <<"own">>, ok}, next_write()).

%% A stream the session cannot open for the peer's stream credit waits, and
%% opens once the router says the credit came.
a_stream_waits_for_credit_test() ->
    Session = session(),
    set(Session, #{opens => [{error, stream_limit}]}),
    {Sender, Ref} = sender(Session),
    ok = send(<<"waits">>, Sender),
    ?assertMatch({undefined, {error, stream_limit}}, next_open()),
    Pid = pid(Sender),
    receive
        {trevrpc_await_uni_credit, Pid, Ref, _Credit, _Epoch} -> ok
    after 5000 -> erlang:error(no_credit_request)
    end,
    Pid ! {trevrpc_stream, Ref, uni_credit},
    ?assertMatch({undefined, {ok, 3}}, next_open()),
    ?assertMatch({3, <<"waits">>, ok}, next_write()),
    ?assertEqual(counted(1), count(Sender)).

%% A stream the session's send queue refuses to write is open and still being
%% written, until the queue has room.
a_stream_waits_for_the_send_queue_test() ->
    Session = session(),
    set(Session, #{writes => [{error, send_queue_full}]}),
    {Sender, Ref} = sender(Session),
    ok = send(<<"waits">>, Sender),
    ?assertMatch({undefined, {ok, 3}}, next_open()),
    ?assertMatch({3, <<"waits">>, {error, send_queue_full}}, next_write()),
    Pid = pid(Sender),
    receive
        {trevrpc_send_ready, Pid, Ref} -> ok
    after 5000 -> erlang:error(no_ready_request)
    end,
    ?assertEqual(0, trevrpc_message_stream_sender:sent(Sender)),
    Pid ! {trevrpc_stream, Ref, send_ready},
    ?assertMatch({3, <<"waits">>, ok}, next_write()),
    ?assertEqual(counted(1), count(Sender)).

%% Supersede resets, with code 1, the streams still being written, which are
%% open without their message, leaves the one the session took, and counts only
%% that; a message after it goes as usual.
supersede_resets_the_streams_being_written_test() ->
    Session = session(),
    Full = {error, send_queue_full},
    set(Session, #{writes => [ok, Full]}),
    {Sender, Ref} = sender(Session),
    [ok = send(Message, Sender) || Message <- [<<"1">>, <<"2">>, <<"3">>]],
    ?assertMatch({3, <<"1">>, ok}, next_write()),
    %% The send queue is full for the second, which the third does not try.
    ?assertMatch({7, <<"2">>, {error, send_queue_full}}, next_write()),
    ok = trevrpc_message_stream_sender:supersede(Sender),
    ?assertEqual([{7, ?CANCELLED}, {11, ?CANCELLED}], lists:sort([next_reset(), next_reset()])),
    ok = send(<<"4">>, Sender),
    pid(Sender) ! {trevrpc_stream, Ref, send_ready},
    ?assertMatch({15, <<"4">>, ok}, next_write()),
    ?assertEqual(counted(2), count(Sender)).

%% A sender that stops resets the streams that are still being written.
a_stopped_sender_resets_its_open_streams_test() ->
    Session = session(),
    set(Session, #{writes => [{error, send_queue_full}]}),
    {Sender, _Ref} = sender(Session),
    ok = send(<<"1">>, Sender),
    ?assertMatch({3, <<"1">>, {error, send_queue_full}}, next_write()),
    ok = trevrpc_message_stream_sender:stop(Sender),
    ?assertEqual({3, ?CANCELLED}, next_reset()).

%% A write to a stream that is gone drops the message, and resets the stream.
a_write_to_a_gone_stream_drops_the_message_test() ->
    Session = session(),
    set(Session, #{writes => [{error, closed}]}),
    {Sender, _Ref} = sender(Session),
    ok = send(<<"1">>, Sender),
    ?assertMatch({3, <<"1">>, {error, closed}}, next_write()),
    ?assertEqual({3, ?CANCELLED}, next_reset()),
    ?assertEqual([], trevrpc_message_stream_sender:finish(infinity, Sender)).

%% The QUIC connection under the session, with the congestion window it was
%% given.
quic(Cwnd) ->
    spawn_link(fun() -> quic_loop(Cwnd) end).

quic_loop(Cwnd) ->
    receive
        {'$gen_call', From, get_path_stats} ->
            gen:reply(From, {ok, #{cwnd => Cwnd}}),
            quic_loop(Cwnd)
    end.

%% The sender has gone through its messages when it has handled everything
%% sent to it, and the calls to the session they led to.
sync(Sender) ->
    Tag = make_ref(),
    pid(Sender) ! {trevrpc_message_stream_sender, sync, self(), Tag},
    receive
        {Tag, synced} -> ok
    after 5000 -> erlang:error(no_sync)
    end.

no_open() ->
    receive
        {open, _Priority, _Result} = Open -> erlang:error({opened, Open})
    after 0 -> ok
    end.

%% A stream the session wrote counts against the sender's budget until the
%% router says the peer acknowledged it, as a native QUIC stream does: the
%% sender registers it with its router, and the next message, which with it
%% exceeds two congestion windows of the QUIC connection under the session,
%% waits without a stream, where a supersede can drop it.
a_stream_counts_against_the_budget_until_acknowledged_test() ->
    %% This process is the sender's router.
    {Sender, Ref} = sender(session(), quic(1000), #{}),
    Pid = pid(Sender),
    Frame = binary:copy(<<"m">>, 1500),
    ok = send(Frame, Sender),
    ok = send(<<Frame/binary, "2">>, Sender),
    ?assertMatch({undefined, {ok, 3}}, next_open()),
    ?assertMatch({3, Frame, ok}, next_write()),
    ok = sync(Sender),
    receive
        {trevrpc_await_acked, Pid, Ref, 3} -> ok
    after 5000 -> erlang:error(stream_not_registered)
    end,
    %% Nothing is in flight but the first stream, which fills the budget.
    ok = no_open(),
    ?assertEqual(1, trevrpc_message_stream_sender:sent(Sender)),
    Pid ! {trevrpc_stream, Ref, {released, 3}},
    ?assertMatch({undefined, {ok, 7}}, next_open()),
    ?assertMatch({7, <<Frame:1500/binary, "2">>, ok}, next_write()),
    ?assertEqual(counted(2), count(Sender)).

%% A supersede drops the message the budget holds back, with no stream to
%% reset, as over native QUIC.
supersede_drops_what_the_budget_holds_back_test() ->
    {Sender, _Ref} = sender(session(), quic(1000), #{}),
    Frame = binary:copy(<<"m">>, 1500),
    [ok = send(Frame, Sender) || _ <- [1, 2, 3]],
    ?assertMatch({undefined, {ok, 3}}, next_open()),
    ?assertMatch({3, Frame, ok}, next_write()),
    ok = sync(Sender),
    ok = trevrpc_message_stream_sender:supersede(Sender),
    ok = sync(Sender),
    ok = no_open(),
    receive
        {reset, Id, _} -> erlang:error({reset, Id})
    after 0 -> ok
    end,
    %% The stream the session took is counted, and the others are not.
    ?assertEqual(counted(1), count(Sender)).
