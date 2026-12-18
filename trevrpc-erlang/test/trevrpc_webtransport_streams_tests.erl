%% The server's message streams on a WebTransport session, as
%% trevrpc_webtransport hands them to erlang-webtransport and hears of
%% them, called as erlang-webtransport would. The streams themselves are
%% read by trevrpc_message_stream_e2e_tests.
-module(trevrpc_webtransport_streams_tests).

-include_lib("eunit/include/eunit.hrl").

%% A handler whose connection process is this one.
handler() ->
    {ok, State} = trevrpc_webtransport:init(self(), #{}, #{
        conn => self(),
        window => 1000,
        connection_window => 100000,
        quic => self(),
        session_id => 0
    }),
    _ = mailbox(),
    State.

%% The messages waiting here, in order.
mailbox() ->
    receive
        Message -> [Message | mailbox()]
    after 0 -> []
    end.

%% What the writer that has `Alias` got.
answer(Alias) ->
    receive
        {trevrpc_wt_sent, Alias, Result} -> Result
    after 0 -> error(not_answered)
    end.

%% The messages the handler sent itself to answer a writer once the actions of
%% its write ran, in the order they came.
writtens() ->
    [
        Message
     || {trevrpc_wt, Op} = Message <- mailbox(), is_tuple(Op), element(1, Op) =:= written
    ].

%% Asks `State` to open a stream with `Priority`: the action the session is
%% given.
open_action(Priority, State) ->
    Alias = alias(),
    {ok, Opening, [Action]} =
        trevrpc_webtransport:handle_info({trevrpc_wt, {open_uni, Alias, Priority}}, State),
    {Alias, Opening, Action}.

%% Opens stream `Id` as the session would, once the action ran, and returns
%% the handler's state after.
open(Id, State) ->
    {Alias, Opening, _} = open_action(undefined, State),
    {ok, Opened} = trevrpc_webtransport:handle_stream_opened(Alias, Id, Opening),
    ?assertEqual({ok, Id}, answer(Alias)),
    unalias(Alias),
    Opened.

%% Writes `Data` to stream `Id`, and what the writer hears once the session
%% took the action, or refused it for `Refusal`.
write(Id, Data, Refusal, State) ->
    Alias = alias(),
    {ok, Writing, Actions} =
        trevrpc_webtransport:handle_info({trevrpc_wt, {write_uni, Alias, Id, Data}}, State),
    case Actions of
        [{send, Id, Data, fin} = Action] ->
            {ok, Failed} =
                case Refusal of
                    ok -> {ok, Writing};
                    Reason -> trevrpc_webtransport:handle_action_failed(Action, Reason, Writing)
                end,
            %% The handler asks itself to answer once the actions ran.
            [Written] = writtens(),
            {ok, Done, []} = trevrpc_webtransport:handle_info(Written, Failed),
            Result = answer(Alias),
            unalias(Alias),
            {Result, Done};
        [] ->
            Result = answer(Alias),
            unalias(Alias),
            {Result, Writing}
    end.

%% The action that opens a stream has the stream's priority and the writer's
%% alias, asks to be told when the client acknowledged the stream (the session
%% asks before it queues anything, so that no stream can be acknowledged
%% first), and asks for no data and no FIN.
open_action_test_() ->
    State = handler(),
    {Alias, _, Action} = open_action(#{urgency => 2, incremental => false}, State),
    {_, _, Plain} = open_action(undefined, State),
    [
        ?_assertEqual(
            {open_stream, uni, <<>>, nofin, #{
                tag => Alias, notify_acked => true, priority => {2, false}
            }},
            Action
        ),
        ?_assertMatch({open_stream, uni, <<>>, nofin, #{notify_acked := true}}, Plain),
        ?_assertMatch({open_stream, uni, <<>>, nofin, #{tag := _}}, Plain),
        ?_assertNot(maps:is_key(priority, element(5, Plain)))
    ].

%% The writer hears the ID of the stream when the session has opened it.
opened_test() ->
    Opened = open(7, handler()),
    {ok, _, Actions} = trevrpc_webtransport:handle_info({trevrpc_wt, {reset_stream, 7, 1}}, Opened),
    ?assertEqual([{reset_stream, 7, 1}], Actions).

%% A refusal of the open, for stream credit, of the session or of QUIC, or
%% for anything else, is told as such.
open_refused_test_() ->
    [
        ?_assertEqual({error, Told}, refused_open(Reason))
     || {Reason, Told} <- [
            {stream_limit_reached, stream_limit},
            {stream_limit, stream_limit},
            {send_buffer_full, send_queue_full},
            {closed, closed}
        ]
    ].

refused_open(Reason) ->
    {Alias, Opening, Action} = open_action(undefined, handler()),
    {ok, _} = trevrpc_webtransport:handle_action_failed(Action, Reason, Opening),
    Result = answer(Alias),
    unalias(Alias),
    Result.

%% A message the session took is written whole, and its stream is done.
write_test() ->
    Opened = open(7, handler()),
    {Result, Done} = write(7, <<"m">>, ok, Opened),
    ?assertEqual(ok, Result),
    %% Nothing more goes on it.
    ?assertMatch({{error, closed}, _}, write(7, <<"n">>, ok, Done)).

%% A write the session refuses for its send queue leaves the stream open, for
%% the sender to write again.
write_refused_test() ->
    Opened = open(7, handler()),
    {Refused, Waiting} = write(7, <<"m">>, send_queue_full, Opened),
    ?assertEqual({error, send_queue_full}, Refused),
    ?assertMatch({ok, _}, write(7, <<"m">>, ok, Waiting)).

%% Writes `Data` to stream `Id` for a writer of its own, and has the session
%% refuse it for `Refusal`, or take it. The handler's answer to the writer comes
%% with a message the handler sends itself, which queues behind every message
%% that came before it: the answer is left for the caller to handle.
begin_write(Id, Data, Refusal, State) ->
    Alias = alias(),
    {ok, Writing, [Action]} =
        trevrpc_webtransport:handle_info({trevrpc_wt, {write_uni, Alias, Id, Data}}, State),
    {ok, Failed} =
        case Refusal of
            ok -> {ok, Writing};
            Reason -> trevrpc_webtransport:handle_action_failed(Action, Reason, Writing)
        end,
    {Alias, Failed}.

%% Two writers write before the handler handles the answer of either, as when
%% the calls of a session write at once: the first's is taken or refused, as
%% `First` says, and the second's as `Second` says. Each writer hears of its
%% own write, whatever its order, the handler stays up, and it queues nothing
%% for a message stream, which would write its message twice.
interleaved(First, Second) ->
    State = open(11, open(7, handler())),
    {A, AState} = begin_write(7, <<"a">>, First, State),
    {B, BState} = begin_write(11, <<"b">>, Second, AState),
    %% The answers come, after both writes.
    Writtens = writtens(),
    ?assertEqual(2, length(Writtens)),
    Done = lists:foldl(
        fun(Written, Acc) ->
            {ok, Next, []} = trevrpc_webtransport:handle_info(Written, Acc),
            Next
        end,
        BState,
        Writtens
    ),
    Expected = fun
        (ok) -> ok;
        (send_buffer_full) -> {error, send_queue_full};
        (Reason) -> {error, Reason}
    end,
    ?assertEqual(Expected(First), answer(A)),
    ?assertEqual(Expected(Second), answer(B)),
    unalias(A),
    unalias(B),
    %% Nothing waits for a retry, here or in the session's mailbox: a stream the
    %% session refused is open for its writer to try again, and only that.
    receive
        {timeout, _, retry} -> error(retry)
    after 50 -> ok
    end,
    %% Only the settling of a finished stream is left to do.
    ?assertEqual([], [Message || Message <- mailbox(), element(1, element(2, Message)) =/= settle]),
    {Done, Expected}.

interleaved_writes_test_() ->
    [
        {"taken, then refused", fun() ->
            {Done, _} = interleaved(ok, send_queue_full),
            %% The refused write is tried again by its writer, and the taken one
            %% is done.
            ?assertMatch({ok, _}, write(11, <<"b">>, ok, Done)),
            ?assertMatch({{error, closed}, _}, write(7, <<"a">>, ok, Done))
        end},
        {"refused, then taken", fun() ->
            {Done, _} = interleaved(send_queue_full, ok),
            ?assertMatch({ok, _}, write(7, <<"a">>, ok, Done)),
            ?assertMatch({{error, closed}, _}, write(11, <<"b">>, ok, Done))
        end},
        {"both refused", fun() ->
            {Done, _} = interleaved(send_queue_full, send_buffer_full),
            ?assertMatch({ok, _}, write(7, <<"a">>, ok, Done)),
            ?assertMatch({ok, _}, write(11, <<"b">>, ok, Done))
        end},
        {"both taken", fun() ->
            {Done, _} = interleaved(ok, ok),
            ?assertMatch({{error, closed}, _}, write(7, <<"a">>, ok, Done)),
            ?assertMatch({{error, closed}, _}, write(11, <<"b">>, ok, Done))
        end}
    ].

%% An answer for a stream that is gone, as when the peer stopped it before the
%% handler handled the answer, is no crash: the writer hears that it is gone.
an_answer_for_a_gone_stream_test() ->
    State = open(7, handler()),
    {A, Writing} = begin_write(7, <<"a">>, ok, State),
    {ok, Stopped} = trevrpc_webtransport:handle_stream_closed(7, {stop_sending, 1}, Writing),
    %% The handler settles the stream, which drops it, before the answer.
    Messages = mailbox(),
    [Settle] = [Message || {trevrpc_wt, {settle, 7}} = Message <- Messages],
    {ok, Gone, []} = trevrpc_webtransport:handle_info(Settle, Stopped),
    [Written] = [
        Message
     || {trevrpc_wt, Op} = Message <- Messages, is_tuple(Op), element(1, Op) =:= written
    ],
    {ok, _, []} = trevrpc_webtransport:handle_info(Written, Gone),
    ?assertEqual({error, closed}, answer(A)),
    unalias(A).

%% A write to a stream that is being written is refused, and does not write
%% the message twice.
a_second_write_to_a_stream_being_written_test() ->
    State = open(7, handler()),
    {A, Writing} = begin_write(7, <<"a">>, ok, State),
    B = alias(),
    {ok, _, []} =
        trevrpc_webtransport:handle_info({trevrpc_wt, {write_uni, B, 7, <<"b">>}}, Writing),
    ?assertEqual({error, closed}, answer(B)),
    unalias(A),
    unalias(B).

%% A stream that was reset, or that is no stream of the session, takes no
%% write.
write_to_a_reset_stream_test() ->
    Opened = open(7, handler()),
    {ok, Reset, _} = trevrpc_webtransport:handle_info({trevrpc_wt, {reset_stream, 7, 1}}, Opened),
    _ = mailbox(),
    ?assertMatch({{error, closed}, _}, write(7, <<"m">>, ok, Reset)),
    ?assertMatch({{error, closed}, _}, write(11, <<"m">>, ok, Reset)).

%% The peer granting more unidirectional streams is told to the connection
%% process, which tells the senders that wait; bidirectional ones are not its
%% business.
stream_credit_test() ->
    State = handler(),
    Session = self(),
    {ok, State} = trevrpc_webtransport:handle_stream_credit(bidi, State),
    ?assertEqual([], mailbox()),
    {ok, State} = trevrpc_webtransport:handle_stream_credit(uni, State),
    ?assertEqual([{trevrpc_wt, Session, {streams_available, uni}}], mailbox()).

%% The session cannot tell when its send queue drained: the connection process
%% hears `send_ready` shortly after it asked.
send_ready_test() ->
    State = handler(),
    ok = trevrpc_webtransport:notify_send_ready(self()),
    Ready =
        receive
            {trevrpc_wt, send_ready} = Message -> Message
        after 1000 -> error(no_send_ready)
        end,
    {ok, State, []} = trevrpc_webtransport:handle_info(Ready, State),
    ?assertEqual([{trevrpc_wt, self(), send_ready}], mailbox()).

%% The client acknowledged a message stream: the connection process, whose
%% call's sender waits for it, is told, whether the handler still has the
%% stream or has settled it already, as it has once the stream was written.
an_acknowledgement_is_passed_on_test() ->
    Opened = open(7, handler()),
    _ = mailbox(),
    ?assertEqual({ok, Opened}, trevrpc_webtransport:handle_stream_acked(7, Opened)),
    ?assertEqual([{trevrpc_wt, self(), {stream_acked, 7}}], mailbox()),
    ?assertEqual({ok, Opened}, trevrpc_webtransport:handle_stream_acked(11, Opened)),
    ?assertEqual([{trevrpc_wt, self(), {stream_acked, 11}}], mailbox()).

%% A stream the client stopped is told to the connection process too, which
%% ends the sender's wait for it, as erlang_quic never acknowledges it.
a_stop_is_passed_on_test() ->
    Opened = open(7, handler()),
    {ok, _} = trevrpc_webtransport:handle_stream_closed(7, {stop_sending, 3}, Opened),
    ?assert(lists:member({trevrpc_wt, self(), {stop_sending, 7, 3}}, mailbox())).

%% A WebTransport session's streams are watched for acknowledgements as native
%% QUIC's are, and held to the budget of the congestion window of the QUIC
%% connection under the session.
transport_test_() ->
    Quic = spawn_link(fun() -> quic_loop(24000) end),
    Transport = {wt, self(), Quic, 1},
    [
        ?_assert(trevrpc_transport:reports_acked(Transport)),
        ?_assertEqual(ok, trevrpc_transport:notify_stream_acked(Transport, 7)),
        ?_assertEqual({ok, 24000}, trevrpc_transport:congestion_window(Transport)),
        ?_assertEqual(
            error, trevrpc_transport:congestion_window({wt, self(), spawn(fun() -> ok end), 1})
        )
    ].

%% Stands in for the QUIC connection: it has the window it was given.
quic_loop(Cwnd) ->
    receive
        {'$gen_call', From, get_path_stats} ->
            gen:reply(From, {ok, #{cwnd => Cwnd}}),
            quic_loop(Cwnd)
    end.
