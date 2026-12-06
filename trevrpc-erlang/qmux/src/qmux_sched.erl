%% The order a session's streams send in: by priority, with the
%% meaning of RFC 9218's urgency and incremental parameters, as quic-go
%% schedules QUIC streams.
%%
%% Urgency runs from 0, most urgent, to 7, least urgent, and a more urgent
%% stream always sends first. At one urgency, streams that are not
%% incremental send one at a time, in the order they were given their
%% priority, each as much as it may, ahead of the incremental streams, which
%% take turns of a quantum of bytes. A stream starts at urgency 3,
%% incremental, as in quic-go, so streams that were given no priority take
%% turns.
%%
%% Priority only orders the data that may be sent: a stream that cannot
%% send, for lack of data or credit, leaves the queue, and the session
%% queues it again once it can.
-module(qmux_sched).
-moduledoc false.

-export([new/0, is_empty/1, push/2, set_priority/4, priority/2, forget/2, take/4]).

-export_type([t/0, result/0]).

-define(DEFAULT_URGENCY, 3).
-define(DEFAULT_INCREMENTAL, true).
-define(URGENCIES, 8).

-record(sched, {
    %% The queued streams of each urgency, the most urgent first: the
    %% non-incremental ones by order, and the incremental ones in turn.
    levels = erlang:make_tuple(?URGENCIES, {[], queue:new()}) :: tuple(),
    queued = #{} :: #{non_neg_integer() => true},
    %% The priority of each stream that was given one other than the
    %% default, with its order when it is not incremental.
    priorities = #{} :: #{non_neg_integer() => {0..7, boolean(), non_neg_integer()}},
    %% The order of the stream last given a non-incremental priority.
    order = 0 :: non_neg_integer()
}).

-opaque t() :: #sched{}.

%% What a stream's turn did: `no_room` when the record is full, which ends
%% the record with the stream still queued; `more` when it sent and has more
%% to send, and stays queued; `done` when it leaves the queue, having sent
%% all it may.
-type result() :: no_room | more | done.

-spec new() -> t().
new() ->
    #sched{}.

-doc "Whether no stream is queued.".
-spec is_empty(t()) -> boolean().
is_empty(#sched{queued = Queued}) ->
    map_size(Queued) =:= 0.

-doc "Queues stream `Id` by its priority, unless it is queued.".
-spec push(non_neg_integer(), t()) -> t().
push(Id, #sched{queued = Queued} = Sched) when is_map_key(Id, Queued) ->
    Sched;
push(Id, #sched{levels = Levels, queued = Queued} = Sched) ->
    Sched#sched{levels = insert(Id, entry(Id, Sched), Levels), queued = Queued#{Id => true}}.

-doc """
Sets the priority of stream `Id`, for the data it has not sent. A
queued stream moves to its new place; a stream given a non-incremental
priority goes after the other non-incremental streams of its urgency.
""".
-spec set_priority(non_neg_integer(), 0..7, boolean(), t()) -> t().
set_priority(Id, Urgency, Incremental, Sched) ->
    case entry(Id, Sched) of
        {Urgency, Incremental, _} ->
            Sched;
        Old ->
            {New, Order} =
                case Incremental of
                    true -> {{Urgency, true, 0}, Sched#sched.order};
                    false -> {{Urgency, false, Sched#sched.order + 1}, Sched#sched.order + 1}
                end,
            Priorities =
                case New of
                    {?DEFAULT_URGENCY, ?DEFAULT_INCREMENTAL, _} ->
                        maps:remove(Id, Sched#sched.priorities);
                    _ ->
                        (Sched#sched.priorities)#{Id => New}
                end,
            Levels =
                case is_map_key(Id, Sched#sched.queued) of
                    true -> insert(Id, New, delete(Id, Old, Sched#sched.levels));
                    false -> Sched#sched.levels
                end,
            Sched#sched{levels = Levels, priorities = Priorities, order = Order}
    end.

-doc "The priority of stream `Id`, as `{Urgency, Incremental}`.".
-spec priority(non_neg_integer(), t()) -> {0..7, boolean()}.
priority(Id, Sched) ->
    {Urgency, Incremental, _} = entry(Id, Sched),
    {Urgency, Incremental}.

-doc "Forgets stream `Id`, which is gone.".
-spec forget(non_neg_integer(), t()) -> t().
forget(Id, #sched{queued = Queued, priorities = Priorities} = Sched) ->
    Levels =
        case is_map_key(Id, Queued) of
            true -> delete(Id, entry(Id, Sched), Sched#sched.levels);
            false -> Sched#sched.levels
        end,
    Sched#sched{
        levels = Levels, queued = maps:remove(Id, Queued), priorities = maps:remove(Id, Priorities)
    }.

-doc """
Gives the queued streams their turns, by priority, until one finds
the record full or none may send more: `Send(Id, Quantum, Acc)` sends
up to `Quantum` bytes of stream `Id`, or as much as it may for
`infinity`, and returns its `t:result/0`.
""".
-spec take(
    t(),
    pos_integer(),
    fun((non_neg_integer(), pos_integer() | infinity, Acc) -> {result(), Acc}),
    Acc
) -> {t(), Acc}.
take(Sched, Quantum, Send, Acc) ->
    take(1, Sched, Quantum, Send, Acc).

take(Level, Sched, _Quantum, _Send, Acc) when Level > ?URGENCIES ->
    {Sched, Acc};
take(Level, #sched{levels = Levels} = Sched, Quantum, Send, Acc0) ->
    {Sequential, Shared} = element(Level, Levels),
    case sequential(Sequential, Send, Acc0, Sched#sched.queued) of
        {full, Kept, Acc, Queued} ->
            {Sched#sched{levels = setelement(Level, Levels, {Kept, Shared}), queued = Queued}, Acc};
        {sent, Acc1, Queued1} ->
            case shared(queue:to_list(Shared), Quantum, Send, Acc1, Queued1) of
                {full, Turns, Acc, Queued} ->
                    {
                        Sched#sched{
                            levels = setelement(Level, Levels, {[], queue:from_list(Turns)}),
                            queued = Queued
                        },
                        Acc
                    };
                {sent, Acc, Queued} ->
                    Next = Sched#sched{
                        levels = setelement(Level, Levels, {[], queue:new()}), queued = Queued
                    },
                    take(Level + 1, Next, Quantum, Send, Acc)
            end
    end.

%% The non-incremental streams of a level, one at a time, each as much as it
%% may before the next.
sequential([], _Send, Acc, Queued) ->
    {sent, Acc, Queued};
sequential([{_Order, Id} | Rest] = Entries, Send, Acc0, Queued) ->
    case Send(Id, infinity, Acc0) of
        {no_room, Acc} -> {full, Entries, Acc, Queued};
        {more, Acc} -> sequential(Entries, Send, Acc, Queued);
        {done, Acc} -> sequential(Rest, Send, Acc, maps:remove(Id, Queued))
    end.

%% The incremental streams of a level, in turns of Quantum bytes, taking
%% turns until the record is full or none of them may send more. Streams
%% that took their turn go after those whose turn has not come.
shared([], _Quantum, _Send, Acc, Queued) ->
    {sent, Acc, Queued};
shared(Turns, Quantum, Send, Acc, Queued) ->
    case turns(Turns, Quantum, Send, Acc, Queued, []) of
        {full, Rest, Again, Next, NextQueued} -> {full, Rest ++ Again, Next, NextQueued};
        {sent, Again, Next, NextQueued} -> shared(Again, Quantum, Send, Next, NextQueued)
    end.

turns([], _Quantum, _Send, Acc, Queued, Again) ->
    {sent, lists:reverse(Again), Acc, Queued};
turns([Id | Rest] = Turns, Quantum, Send, Acc0, Queued, Again) ->
    case Send(Id, Quantum, Acc0) of
        {no_room, Acc} -> {full, Turns, lists:reverse(Again), Acc, Queued};
        {more, Acc} -> turns(Rest, Quantum, Send, Acc, Queued, [Id | Again]);
        {done, Acc} -> turns(Rest, Quantum, Send, Acc, maps:remove(Id, Queued), Again)
    end.

%% A stream's priority and order.
entry(Id, #sched{priorities = Priorities}) ->
    case Priorities of
        #{Id := Entry} -> Entry;
        #{} -> {?DEFAULT_URGENCY, ?DEFAULT_INCREMENTAL, 0}
    end.

insert(Id, {Urgency, Incremental, Order}, Levels) ->
    Level = Urgency + 1,
    {Sequential, Shared} = element(Level, Levels),
    setelement(
        Level,
        Levels,
        case Incremental of
            true -> {Sequential, queue:in(Id, Shared)};
            false -> {ordsets:add_element({Order, Id}, Sequential), Shared}
        end
    ).

delete(Id, {Urgency, Incremental, Order}, Levels) ->
    Level = Urgency + 1,
    {Sequential, Shared} = element(Level, Levels),
    setelement(
        Level,
        Levels,
        case Incremental of
            true -> {Sequential, queue:delete(Id, Shared)};
            false -> {ordsets:del_element({Order, Id}, Sequential), Shared}
        end
    ).
