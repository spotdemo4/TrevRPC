%% The order qmux_sched gives streams, with a fake sender: each stream has
%% some units to send, and each record room for some.
-module(qmux_sched_tests).

-include_lib("eunit/include/eunit.hrl").

-define(QUANTUM, 2).

%% Streams given no priority take turns of a quantum.
default_streams_take_turns_test() ->
    Sched = push([1, 2, 3], qmux_sched:new()),
    {Order, Next} = take(Sched, #{1 => 4, 2 => 4, 3 => 4}, 100),
    ?assertEqual([1, 2, 3, 1, 2, 3], Order),
    ?assert(qmux_sched:is_empty(Next)),
    ?assertEqual({3, true}, qmux_sched:priority(1, Next)).

%% A more urgent stream sends all it may before a less urgent one sends.
urgency_goes_first_test() ->
    Sched0 = qmux_sched:set_priority(1, 6, true, qmux_sched:new()),
    Sched = push([1, 2, 3], qmux_sched:set_priority(3, 0, true, Sched0)),
    {Order, _} = take(Sched, #{1 => 4, 2 => 4, 3 => 4}, 100),
    ?assertEqual([3, 3, 2, 2, 1, 1], Order).

%% At one urgency, streams that are not incremental send one at a time, in
%% the order they were given their priority, ahead of the incremental ones.
sequential_streams_go_one_at_a_time_test() ->
    Sched0 = qmux_sched:set_priority(5, 3, false, qmux_sched:new()),
    Sched1 = qmux_sched:set_priority(4, 3, false, Sched0),
    Sched = push([1, 4, 5], Sched1),
    {Order, _} = take(Sched, #{1 => 4, 4 => 4, 5 => 4}, 100),
    ?assertEqual([5, 4, 1, 1], Order),
    ?assertEqual({3, false}, qmux_sched:priority(5, Sched)).

%% A full record ends the turns, and the next record goes on with the stream
%% whose turn it was, then those that took theirs.
full_record_keeps_turns_test() ->
    Sched = push([1, 2, 3], qmux_sched:new()),
    Pending = #{1 => 4, 2 => 4, 3 => 4},
    {First, Rest, Sched1} = take(Sched, Pending, 4, ?QUANTUM),
    ?assertEqual([1, 2], First),
    {Second, _, Sched2} = take(Sched1, Rest, 6, ?QUANTUM),
    ?assertEqual([3, 1, 2], Second),
    {Third, _, _} = take(Sched2, Rest#{1 => 0, 2 => 0, 3 => 2}, 100, ?QUANTUM),
    ?assertEqual([3], Third).

%% A full record stops a non-incremental stream, which goes on first in the
%% next one.
full_record_keeps_sequential_test() ->
    Sched = push([1, 2], qmux_sched:set_priority(2, 3, false, qmux_sched:new())),
    {First, Rest, Sched1} = take(Sched, #{1 => 2, 2 => 6}, 4, ?QUANTUM),
    ?assertEqual([2], First),
    {Second, _, _} = take(Sched1, Rest, 100, ?QUANTUM),
    ?assertEqual([2, 1], Second).

%% A queued stream moves to its new priority's place, a non-incremental one
%% behind the others of its urgency, and setting the same priority again
%% keeps its place.
set_priority_moves_a_queued_stream_test() ->
    Sched0 = push([1, 2, 3], qmux_sched:set_priority(1, 3, false, qmux_sched:new())),
    Sched1 = qmux_sched:set_priority(2, 3, false, Sched0),
    Sched2 = qmux_sched:set_priority(1, 3, false, Sched1),
    Sched = qmux_sched:set_priority(3, 7, true, Sched2),
    {Order, _} = take(Sched, #{1 => 2, 2 => 2, 3 => 2}, 100),
    ?assertEqual([1, 2, 3], Order),
    Back = qmux_sched:set_priority(1, 3, true, Sched),
    ?assertEqual({3, true}, qmux_sched:priority(1, Back)),
    {Again, _} = take(Back, #{1 => 2, 2 => 2, 3 => 2}, 100),
    ?assertEqual([2, 1, 3], Again).

%% A stream queued twice is queued once; one that is gone leaves the queue
%% and forgets its priority.
push_and_forget_test() ->
    Sched0 = qmux_sched:set_priority(2, 0, false, push([1, 1], qmux_sched:new())),
    Sched = push([2], Sched0),
    ?assertNot(qmux_sched:is_empty(Sched)),
    {Order, _} = take(Sched, #{1 => 2, 2 => 2}, 100),
    ?assertEqual([2, 1], Order),
    Forgotten = qmux_sched:forget(2, qmux_sched:forget(1, Sched)),
    ?assert(qmux_sched:is_empty(Forgotten)),
    ?assertEqual({3, true}, qmux_sched:priority(2, Forgotten)).

%% A stream that cannot send leaves the queue, and is queued again by push.
done_streams_leave_the_queue_test() ->
    Sched = push([1, 2], qmux_sched:new()),
    {Order, Next} = take(Sched, #{1 => 0, 2 => 2}, 100),
    ?assertEqual([2], Order),
    ?assert(qmux_sched:is_empty(Next)),
    {Again, _} = take(push([1], Next), #{1 => 2}, 100),
    ?assertEqual([1], Again).

%%% Helpers

push(Ids, Sched) ->
    lists:foldl(fun qmux_sched:push/2, Sched, Ids).

%% The streams that sent, in order, with every stream sending a quantum a
%% turn and the record room for Room units.
take(Sched, Pending, Room) ->
    {Order, _, Next} = take(Sched, Pending, Room, ?QUANTUM),
    {Order, Next}.

take(Sched, Pending, Room, Quantum) ->
    Send = fun(Id, Turn, {Left, Space, Log}) ->
        Has = maps:get(Id, Left, 0),
        case min(min(Has, Turn), Space) of
            _ when Space =:= 0 ->
                {no_room, {Left, Space, Log}};
            0 ->
                {done, {Left, Space, Log}};
            N when N < Has ->
                {more, {Left#{Id := Has - N}, Space - N, [Id | Log]}};
            N ->
                {done, {Left#{Id := 0}, Space - N, [Id | Log]}}
        end
    end,
    {Next, {Left, _, Log}} = qmux_sched:take(Sched, Quantum, Send, {Pending, Room, []}),
    {lists:reverse(Log), Left, Next}.
