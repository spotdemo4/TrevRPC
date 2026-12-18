%% The sender of one direction of a call's message streams: each
%% message goes on a unidirectional stream of its own, which is written, with
%% its FIN, in one write once the budget allows.
%%
%% Opening a stream waits for the peer's stream credit, and writing it for the
%% connection's send queue, so both happen in a process of the sender's own,
%% which also keeps the call from waiting for more than one stream at a time:
%% a message handed to `send/3` takes one of 16 slots, and the call
%% waits for a free one, within its deadline, rather than fall back to the
%% call's stream. A message lives in its slot until its stream is written,
%% which is at once unless the peer's credit, the connection's send queue or
%% the budget has no room. The budget is what the peer may have in flight: a
%% message waits for its stream while the call's streams that the peer has not
%% acknowledged, with this one, exceed two congestion windows of the
%% connection (the first goes whatever its size). erlang_quic queues a
%% stream's data with its FIN at once, up to 16 MiB, and a stream it took
%% can no longer be abandoned, so without the budget the messages that a loss
%% holds up would all have been taken already, and a newer one would wait
%% behind them. Those are the streams the application can abandon:
%% `supersede/1` resets, with code 1, every stream that is still being written,
%% and drops the messages that have not got a stream yet, those the budget holds
%% back among them. A message keeps the
%% tag it was sent with (`m:trevrpc_message_options`, never sent to the peer)
%% while it has a slot, and `supersede/2` abandons only the messages whose tag
%% its filters select, leaving the others in their slots, in their order. The
%% tag also has the message's urgency, if it has one of its own: its stream
%% then takes that urgency, with the call's incremental flag, instead of the
%% call's priority, and a change of the call's priority leaves it alone.
%%
%% A `{before_group, Group}` filter lasts: the sender keeps the highest group
%% it was given, its group floor, and drops every message of a lower group it
%% takes afterwards, without a stream, a count, or an error for the send that
%% handed it over: it succeeds as if the message had gone out. That reaches
%% the messages the caller took from the application but had not handed over
%% yet when it superseded, such as those the datagram sender still holds, and
%% those the application sends later. The other filters, and a supersede
%% without any, abandon what the sender holds and leave the floor where it is.
%% A message that waits for a slot is dropped when the floor rises past it.
%% A stream the
%% connection took, FIN included, is never reset, even before the peer
%% acknowledged it, since the receiver may have read it already, and it
%% counts towards the STREAM_COUNT that `finish/2` returns. So the count
%% is exactly the streams the receiver can read to their end.
%%
%% A WebTransport session's streams work the same: the session opens the
%% stream with its priority and tells the handler its ID, and a write its
%% send queue refuses is reported and not queued, so the stream waits here,
%% open, to be written or abandoned (see `m:trevrpc_webtransport`). Its streams
%% are held to the budget too: the session asks as it opens a stream, and its
%% handler passes on the acknowledgement, or the peer's STOP_SENDING, to the
%% connection's owner, which tells the router as for native QUIC.
%%
%% The process asks the process that routes the connection's events (the
%% `Router` of the call's stream, see `m:trevrpc_stream`) to tell it when
%% the connection's send queue drained, as the writes of the call do, and when
%% the peer granted stream credit, with
%% `{trevrpc_await_uni_credit, Pid, Ref}`, which the router answers with
%% `{trevrpc_stream, Ref, uni_credit}` once it hears `{streams_available,
%% uni}` of the connection (it is asked again after each refusal). erlang_quic
%% sends that event once per refused open, and the router counts those that
%% came while nobody waited (see `trevrpc_message_streams:credit_await/3`),
%% so one that came before the sender asked is not lost, and no timer is
%% needed.
%%
%% It also registers each stream it opens with the router, with
%% `{trevrpc_await_acked, Pid, Ref, Id}`, and asks the connection to tell its
%% owner when the peer has acknowledged the stream
%% (`trevrpc_transport:notify_stream_acked/2`). The router answers
%% `{trevrpc_stream, Ref, {released, Id}}` when it hears that, or that the peer
%% stopped the stream, after which erlang_quic never acknowledges it, and the
%% stream stops counting against the budget. The process asks the router to
%% forget the streams it resets, and all of them when it stops, with
%% `{trevrpc_cancel_acked, Pid, Ids}`.
%%
%% The call's process owns the sender and is monitored: the sender resets
%% what it is writing and stops once its owner is gone, at the call's
%% deadline, when the connection closes, and with `stop/1`. Messages
%% from other processes, as the datagram sender hands over those that did
%% not go in a datagram, are taken the same way; only the owner may
%% supersede and finish, and only the owner and the reader of a server
%% call's request stream, which applies the client's priority updates, set
%% the priority.
-module(trevrpc_message_stream_sender).
-moduledoc false.

-export([
    new/3,
    enable/1,
    enabled/1,
    send/3,
    send/4,
    offer/2,
    offer/3,
    supersede/1,
    supersede/2,
    set_priority/2,
    finish/2,
    stop/1
]).
-export([sent/1]).

-export_type([sender/0]).

-define(SLOTS, 16).
%% How many frames offered without waiting wait for a slot, and how many bytes
%% they hold: no more than the queue of the datagram sender they come from
%% holds (128 frames, 64 KiB, see trevrpc_datagram_sender), whose frames are
%% datagrams' that failed, at most a datagram each. The frames of the 16 slots
%% are bounded by the slots, a call's own sends by its one send at a time.
-define(OFFERS, 64).
-define(OFFER_BYTES, 65536).
-define(CANCELLED, 1).
%% How many congestion windows of the call's streams the peer may not have
%% acknowledged yet before the next message waits (see within_budget/2).
-define(BUDGET_WINDOWS, 2).

%% The atomics slots.
-define(ENABLED, 1).
-define(SENT, 2).

-record(sender, {
    pid :: pid(),
    atomics :: atomics:atomics_ref()
}).

-opaque sender() :: #sender{}.

-record(slot, {
    %% The stream's bytes: its type, the flow ID and the frame.
    data :: binary(),
    %% The stream once opened, and whether its write waits for the send queue.
    id :: non_neg_integer() | undefined,
    %% The tag of the message, which supersede selects the slots it abandons
    %% by.
    tag :: trevrpc_message_options:tag(),
    %% Whether the peer stopped the stream before it was written.
    stopped = false :: boolean()
}).

-record(proc, {
    transport :: trevrpc_transport:t(),
    %% The call's stream, whose reference and router the connection's events
    %% for this process go through.
    ref :: reference(),
    router :: pid(),
    prefix :: binary(),
    atomics :: atomics:atomics_ref(),
    %% The call's flow's credit, whose epoch the writer reads before it opens
    %% a stream.
    credit :: trevrpc_datagram_flows:credit(),
    deadline :: trevrpc_stream:deadline(),
    priority :: trevrpc_priority:priority() | undefined,
    owner :: reference() | undefined,
    %% The highest group a supersede abandoned the groups below: a message of
    %% a lower group is dropped when the sender takes it.
    group_floor = 0 :: non_neg_integer(),
    %% The streams written, with their FIN, that the peer has not acknowledged,
    %% by ID with their bytes, and the sum of those. They are the budget's.
    unacked = #{} :: #{non_neg_integer() => pos_integer()},
    outstanding = 0 :: non_neg_integer(),
    %% Whether the budget refused the next message: the sender asks again
    %% when it hears that a stream was acknowledged.
    blocked = false :: boolean(),
    %% The messages that have a slot, oldest first.
    slots = [] :: [#slot{}],
    %% Callers waiting for a slot, oldest first, each with the alias that
    %% hears when it got one, or `none` for a message offered without
    %% waiting, and the tag of its message.
    waiting = queue:new() ::
        queue:queue({reference() | none, binary(), trevrpc_message_options:tag()}),
    %% How many of them were offered without waiting, and their bytes.
    offers = 0 :: non_neg_integer(),
    offer_bytes = 0 :: non_neg_integer(),
    %% Whether the router was asked for stream credit and for the send
    %% queue.
    credit_asked = false :: boolean(),
    ready_asked = false :: boolean(),
    %% Callers of finish/2 waiting for the slots to empty.
    finishing = [] :: [reference()],
    closed = false :: boolean()
}).

-doc """
Starts the sender of the messages of the call whose stream is
`Stream`, on flow `Flow`, for the calling process, the call's owner.
`Options` has the call's `deadline`, its `priority`, the `credit` of its
flow, and whether it `enabled` sending: a client's calls may not send before the server's
ANSWER accepted message streams (see `enable/1`).
""".
-spec new(
    trevrpc_stream:stream(),
    pos_integer(),
    #{
        deadline := trevrpc_stream:deadline(),
        priority => trevrpc_priority:priority() | undefined,
        credit := trevrpc_datagram_flows:credit(),
        enabled := boolean()
    }
) -> sender().
new(Stream, Flow, #{deadline := Deadline, credit := Credit, enabled := Enabled} = Options) ->
    Atomics = atomics:new(2, [{signed, false}]),
    atomics:put(Atomics, ?ENABLED, bool(Enabled)),
    Owner = self(),
    Proc = #proc{
        transport = trevrpc_stream:transport(Stream),
        ref = trevrpc_stream:ref(Stream),
        router = trevrpc_stream:router(Stream),
        prefix = iolist_to_binary(trevrpc_message_stream:encode(Flow, [])),
        atomics = Atomics,
        credit = Credit,
        deadline = Deadline,
        priority = maps:get(priority, Options, undefined)
    },
    Pid = spawn(fun() -> init(Owner, Proc) end),
    #sender{pid = Pid, atomics = Atomics}.

bool(true) -> 1;
bool(false) -> 0.

-doc """
Lets the sender send: the server's ANSWER accepted the call's
message streams.
""".
-spec enable(sender()) -> ok.
enable(#sender{atomics = Atomics}) ->
    atomics:put(Atomics, ?ENABLED, 1).

-doc "Whether the call may send message streams now.".
-spec enabled(sender() | undefined) -> boolean().
enabled(undefined) -> false;
enabled(#sender{atomics = Atomics}) -> atomics:get(Atomics, ?ENABLED) =:= 1.

-doc """
How many streams were written to their end and not abandoned: what
STREAM_COUNT announces.
""".
-spec sent(sender() | undefined) -> non_neg_integer().
sent(undefined) -> 0;
sent(#sender{atomics = Atomics}) -> atomics:get(Atomics, ?SENT).

-doc """
Sends `Frame`, an encoded MESSAGE or ZSTD_MESSAGE frame, on a message
stream of its own. Waits, until `Deadline`, the call's, for a free slot,
and returns `{error, timeout}` if none frees; `{error, closed}` means the
sender stopped, its call is over. The message may still wait for the
peer's stream credit, or the connection's send queue, in its slot. A
message can take a slot just as the deadline passes, and so still be
written after `{error, timeout}`: harmless, as the call fails at its
deadline anyway.
""".
-spec send(iodata(), trevrpc_stream:deadline(), sender()) -> ok | {error, timeout | closed}.
send(Frame, Deadline, Sender) ->
    send(Frame, trevrpc_message_options:default(), Deadline, Sender).

-doc """
`send/3` for a message with the tag `Tag` (see `m:trevrpc_message_options`),
which `supersede/2` selects it by while it is unfinished. `send/3` sends a
message with the default tag, group 0 and layer 0.
""".
-spec send(iodata(), trevrpc_message_options:tag(), trevrpc_stream:deadline(), sender()) ->
    ok | {error, timeout | closed}.
send(Frame, Tag, Deadline, #sender{pid = Pid}) ->
    Alias = monitor(process, Pid, [{alias, reply_demonitor}]),
    Pid ! {?MODULE, send, Alias, iolist_to_binary(Frame), Tag},
    receive
        {Alias, Reply} ->
            Reply;
        {'DOWN', Alias, process, _, _} ->
            {error, closed}
    after trevrpc_stream:timeout(Deadline) ->
        demonitor(Alias, [flush]),
        Pid ! {?MODULE, cancel, Alias},
        {error, timeout}
    end.

-doc """
Hands `Frame` to the sender without waiting for a free slot: it takes
one if there is one, and else waits for one behind the callers that wait,
unless 64 frames offered so, or 64 KiB of them, wait already (a frame that
finds the queue empty always waits, whatever its size). Past that bound it
is dropped, as a datagram that is lost: the datagram sender offers the
frames of its datagrams that failed, whose messages the application sent as
unreliable ones, so that messages that fit a datagram are not held back
behind messages for the streams. Go and Rust make the caller wait instead. The
message takes the default tag (see `offer/3` for one that has its own).
""".
-spec offer(iodata(), sender()) -> ok.
offer(Frame, Sender) ->
    offer(Frame, trevrpc_message_options:default(), Sender).

-doc """
`offer/2` for a message with the tag `Tag` (see `send/4`): the message was sent
as a datagram, which ignores its tag, and goes on a stream only because the
datagram failed, so it keeps the tag it was sent with, and a supersede that
selects it, or dropped its group, abandons it as it does a message sent on a
stream.
""".
-spec offer(iodata(), trevrpc_message_options:tag(), sender()) -> ok.
offer(Frame, Tag, #sender{pid = Pid}) ->
    Pid ! {?MODULE, offer, iolist_to_binary(Frame), Tag},
    ok.

-doc """
Abandons every stream the sender is still writing, and drops the
messages that have no stream yet. A message sent after it is not affected,
and neither is the group floor.
""".
-spec supersede(sender() | undefined) -> ok.
supersede(Sender) ->
    supersede([], Sender).

-doc """
`supersede/1` for the messages that `Filters` select by their tags (see
`m:trevrpc_message_options`): a message is abandoned if any filter selects it,
and the others go on as if nothing happened. No filter selects every message.

A `{before_group, Group}` filter also raises the sender's group floor to
`Group`, if that is higher than it is: a message of a lower group that the
sender takes afterwards is dropped, though the send that handed it over
succeeds (see the module's description). A message sent after the supersede
should therefore carry its group; an untagged one is group 0, which any
`before_group` above 0 drops. The other filters leave the floor alone.
""".
-spec supersede(trevrpc_message_options:selector(), sender() | undefined) -> ok.
supersede(_Filters, undefined) ->
    ok;
supersede(Filters, #sender{pid = Pid}) ->
    Pid ! {?MODULE, supersede, Filters},
    ok.

-doc """
Gives the streams the call's priority, those opened from now on and
those that wait for the send queue, except the streams of messages that have
an urgency of their own (see `m:trevrpc_message_options`): those keep it,
whether the stream is open or not yet.
""".
-spec set_priority(trevrpc_priority:priority(), sender() | undefined) -> ok.
set_priority(_Priority, undefined) ->
    ok;
set_priority(Priority, #sender{pid = Pid}) ->
    Pid ! {?MODULE, priority, Priority},
    ok.

-doc """
Ends the direction: waits, until `Deadline`, for every message to be
written (or dropped), and returns the STREAM_COUNT of a direction that
ended streams, which goes right before its end. The sender takes no more
messages, and stops.
""".
-spec finish(trevrpc_stream:deadline(), sender() | undefined) -> iodata().
finish(_Deadline, undefined) ->
    [];
finish(Deadline, #sender{pid = Pid} = Sender) ->
    Alias = monitor(process, Pid, [{alias, reply_demonitor}]),
    Pid ! {?MODULE, finish, Alias},
    receive
        {Alias, done} ->
            ok;
        {'DOWN', Alias, process, _, _} ->
            ok
    after trevrpc_stream:timeout(Deadline) ->
        demonitor(Alias, [flush]),
        stop_and_wait(Sender)
    end,
    count_frame(sent(Sender)).

%% Stops the sender and waits for it to be gone, so that nothing it was
%% about to write can end a stream after the count is read: a process that
%% does not stop in a second is killed, which leaves a write it was making
%% uncounted.
stop_and_wait(#sender{pid = Pid}) ->
    Monitor = monitor(process, Pid),
    Pid ! {?MODULE, stop},
    receive
        {'DOWN', Monitor, process, _, _} -> ok
    after 1000 ->
        exit(Pid, kill),
        receive
            {'DOWN', Monitor, process, _, _} -> ok
        end
    end.

count_frame(0) -> [];
count_frame(Count) -> trevrpc_frame:encode_stream_count(Count).

-doc "Stops the sender: what it is writing is abandoned.".
-spec stop(sender() | undefined) -> ok.
stop(undefined) ->
    ok;
stop(#sender{pid = Pid}) ->
    Pid ! {?MODULE, stop},
    ok.

%%% The process

init(Owner, #proc{deadline = Deadline} = Proc) ->
    Monitor = monitor(process, Owner),
    loop(arm_deadline(Deadline, Proc#proc{owner = Monitor})).

arm_deadline(infinity, Proc) ->
    Proc;
arm_deadline(Deadline, Proc) ->
    _ = erlang:send_after(
        max(0, Deadline - erlang:monotonic_time(millisecond)), self(), {?MODULE, deadline}
    ),
    Proc.

loop(#proc{ref = Ref, owner = Owner} = Proc) ->
    receive
        {?MODULE, send, Alias, Frame, Tag} ->
            loop(taken(Alias, Frame, Tag, Proc));
        {?MODULE, offer, Frame, Tag} ->
            loop(offered(Frame, Tag, Proc));
        {?MODULE, cancel, Alias} ->
            loop(Proc#proc{
                waiting = queue:filter(fun({A, _, _}) -> A =/= Alias end, Proc#proc.waiting)
            });
        {?MODULE, supersede, Filters} ->
            loop(advance(superseded(Filters, Proc)));
        {?MODULE, priority, Priority} ->
            loop(prioritize(Proc#proc{priority = Priority}));
        {?MODULE, finish, Alias} ->
            loop(finishing(Alias, Proc#proc{closed = true}));
        {?MODULE, stop} ->
            abandon(Proc);
        {trevrpc_stream, Ref, uni_credit} ->
            loop(advance(Proc#proc{credit_asked = false}));
        {trevrpc_stream, Ref, send_ready} ->
            loop(advance(Proc#proc{ready_asked = false}));
        {trevrpc_stream, Ref, {released, Id}} ->
            loop(advance(released(Id, Proc)));
        {trevrpc_stream, Ref, closed} ->
            abandon(Proc);
        {?MODULE, deadline} ->
            abandon(Proc);
        {'DOWN', Owner, process, _, _} ->
            abandon(Proc);
        {trevrpc_stream, Ref, _Late} ->
            %% A wake-up for a wait that ended.
            loop(Proc);
        {?MODULE, sync, From, Tag} ->
            %% A probe, which tests send to know that the process handled every
            %% message before it, with the calls to the connection they led to:
            %% it handles its messages one at a time, in order.
            From ! {Tag, synced},
            loop(Proc);
        _Other ->
            loop(Proc)
    end.

%% A message from a caller takes a slot, or waits for one. One of a group
%% below the floor is dropped, and its send succeeds.
taken(Alias, _Frame, _Tag, #proc{closed = true} = Proc) ->
    Alias ! {Alias, {error, closed}},
    Proc;
taken(Alias, _Frame, Tag, #proc{group_floor = Floor} = Proc) when
    element(1, Tag) < Floor
->
    Alias ! {Alias, ok},
    Proc;
taken(Alias, Frame, Tag, #proc{slots = Slots} = Proc) when length(Slots) < ?SLOTS ->
    Alias ! {Alias, ok},
    advance(Proc#proc{slots = Slots ++ [new_slot(Frame, Tag, Proc)]});
taken(Alias, Frame, Tag, #proc{waiting = Waiting} = Proc) ->
    Proc#proc{waiting = queue:in({Alias, Frame, Tag}, Waiting)}.

new_slot(Frame, Tag, #proc{prefix = Prefix}) ->
    #slot{data = <<Prefix/binary, Frame/binary>>, id = undefined, tag = Tag}.

%% A frame offered without waiting takes a slot, or a place in the queue of
%% those that wait while it has room, and is dropped otherwise.
offered(_Frame, _Tag, #proc{closed = true} = Proc) ->
    Proc;
offered(_Frame, Tag, #proc{group_floor = Floor} = Proc) when element(1, Tag) < Floor ->
    Proc;
offered(Frame, Tag, #proc{slots = Slots} = Proc) when length(Slots) < ?SLOTS ->
    advance(Proc#proc{slots = Slots ++ [new_slot(Frame, Tag, Proc)]});
offered(Frame, Tag, #proc{waiting = Waiting, offers = Offers, offer_bytes = Bytes} = Proc) ->
    Size = byte_size(Frame),
    case Offers < ?OFFERS andalso (Offers =:= 0 orelse Bytes + Size =< ?OFFER_BYTES) of
        true ->
            Proc#proc{
                waiting = queue:in({none, Frame, Tag}, Waiting),
                offers = Offers + 1,
                offer_bytes = Bytes + Size
            };
        false ->
            Proc
    end.

%% Gives the callers that wait the slots that freed up.
refill(#proc{slots = Slots, waiting = Waiting} = Proc) when length(Slots) < ?SLOTS ->
    case queue:out(Waiting) of
        {{value, {Alias, Frame, Tag}}, Rest} ->
            reply(Alias, ok),
            Slot = new_slot(Frame, Tag, Proc),
            refill(left(Alias, Frame, Proc#proc{slots = Slots ++ [Slot], waiting = Rest}));
        {empty, _} ->
            Proc
    end;
refill(Proc) ->
    Proc.

%% A frame left the queue: one offered without waiting is no longer counted.
left(none, Frame, #proc{offers = Offers, offer_bytes = Bytes} = Proc) ->
    Proc#proc{offers = Offers - 1, offer_bytes = Bytes - byte_size(Frame)};
left(_Alias, _Frame, Proc) ->
    Proc.

%% Opens and writes the streams that can go, in order, and asks for what the
%% ones that cannot wait for: the stream credit a stream needs to open, and
%% room in the connection's send queue to be written. Until it hears of
%% either, it tries neither again, so that a message that comes meanwhile
%% costs the connection no call for the streams that wait. Callers waiting
%% for a slot get one as slots free up; a finish completes once none is left.
advance(Proc) ->
    #proc{slots = Slots} = Written = write(Proc#proc.slots, [], Proc),
    Refilled = refill(Written),
    case Refilled#proc.slots =/= Slots of
        true -> advance(Refilled);
        false -> done(Refilled)
    end.

%% Writes the slots in order. The streams that are open come first: a stream
%% that waits for credit holds back the opening of those behind it, as a
%% stream must not overtake an older one.
write([], Kept, Proc) ->
    Proc#proc{slots = lists:reverse(Kept)};
write([#slot{id = undefined} = Slot | Rest] = Slots, Kept, Proc) ->
    case Proc#proc.credit_asked orelse Proc#proc.blocked of
        true ->
            Proc#proc{slots = lists:reverse(Kept, Slots)};
        false ->
            case within_budget(Slot, Proc) of
                false ->
                    Proc#proc{blocked = true, slots = lists:reverse(Kept, Slots)};
                true ->
                    open_and_write(Slot, Rest, Slots, Kept, Proc)
            end
    end;
write([Slot | Rest], Kept, Proc) ->
    write_open(Slot, Rest, Kept, Proc).

open_and_write(Slot, Rest, Slots, Kept, Proc) ->
    case open(Slot, Proc) of
        {ok, Opened} ->
            write_open(Opened, Rest, Kept, Proc#proc{credit_asked = false});
        {no_credit, Epoch} ->
            Asked = Proc#proc{credit_asked = ask_credit(Epoch, Proc)},
            Asked#proc{slots = lists:reverse(Kept, Slots)};
        failed ->
            write(Rest, Kept, Proc)
    end.

%% Whether the peer may have this stream in flight on top of the call's
%% others: all of them within a few congestion windows (the connection's, and
%% not the call's share of it, as the connection does not say which share).
%% The first goes whatever its size, so that a message larger than the budget
%% still goes, alone. The congestion window is read only when something is in
%% flight, which is a call to the connection.
within_budget(_Slot, #proc{outstanding = 0}) ->
    true;
within_budget(#slot{data = Data}, #proc{outstanding = Outstanding, transport = Transport}) ->
    case trevrpc_transport:congestion_window(Transport) of
        {ok, Cwnd} -> Outstanding + byte_size(Data) =< ?BUDGET_WINDOWS * Cwnd;
        error -> true
    end.

%% Writes a stream that is open, unless the send queue is known to be full or
%% the peer stopped it.
write_open(#slot{stopped = true, id = Id}, Rest, Kept, Proc) ->
    gone(Id, Rest, Kept, Proc);
write_open(Slot, Rest, Kept, #proc{ready_asked = true} = Proc) ->
    write(Rest, [Slot | Kept], Proc);
write_open(
    #slot{id = Id, data = Data} = Slot, Rest, Kept, #proc{transport = Transport} = Proc
) ->
    case trevrpc_transport:send_message_stream(Transport, Id, Data) of
        ok ->
            atomics:add(Proc#proc.atomics, ?SENT, 1),
            write(Rest, Kept, written(Id, byte_size(Data), Proc));
        {error, send_queue_full} ->
            write(Rest, [Slot | Kept], Proc#proc{ready_asked = ask_ready(Proc)});
        {error, _Gone} ->
            gone(Id, Rest, Kept, Proc)
    end.

%% The peer stopped the stream, or the connection is going: the message is
%% dropped, and the call has its own way to end.
gone(Id, Rest, Kept, #proc{transport = Transport} = Proc) ->
    _ = trevrpc_transport:reset_stream(Transport, Id, ?CANCELLED),
    ok = cancel_acked([Id], Proc),
    write(Rest, Kept, Proc).

%% The stream is written to its end: it counts against the budget until the
%% peer acknowledges it, or stops it.
written(Id, Size, #proc{transport = Transport} = Proc) ->
    case trevrpc_transport:reports_acked(Transport) of
        true ->
            #proc{unacked = Unacked, outstanding = Outstanding} = Proc,
            Proc#proc{unacked = Unacked#{Id => Size}, outstanding = Outstanding + Size};
        false ->
            %% Nothing would release it.
            Proc
    end.

%% The peer acknowledged stream `Id`, or stopped it: it no longer counts, and
%% what the budget held back may go. A stream that is not written yet is
%% marked, so that it is not written.
released(Id, #proc{unacked = Unacked, outstanding = Outstanding, slots = Slots} = Proc) ->
    case maps:take(Id, Unacked) of
        {Size, Rest} ->
            Proc#proc{unacked = Rest, outstanding = Outstanding - Size, blocked = false};
        error ->
            Proc#proc{slots = [stop_slot(Id, Slot) || Slot <- Slots]}
    end.

stop_slot(Id, #slot{id = Id} = Slot) -> Slot#slot{stopped = true};
stop_slot(_Id, Slot) -> Slot.

%% The router need not tell this process that the streams `Ids` (or `all`)
%% were acknowledged: they were reset, or the process leaves.
cancel_acked(Ids, #proc{router = Router}) ->
    Router ! {trevrpc_cancel_acked, self(), Ids},
    ok.

open(#slot{} = Slot, #proc{transport = Transport, credit = Credit} = Proc) ->
    %% The epoch is read before the open: an event that came after it is one
    %% this refusal, if there is one, can have been waiting for.
    Epoch = trevrpc_datagram_flows:uni_epoch(Credit),
    Priority = stream_priority(Slot#slot.tag, Proc#proc.priority),
    case trevrpc_transport:open_uni_stream(Transport, Priority) of
        {ok, Id} ->
            watch_acked(Slot#slot{id = Id}, Proc);
        {error, stream_limit} ->
            {no_credit, Epoch};
        {error, _} ->
            failed
    end.

%% Has the connection tell the router when the peer has acknowledged the new
%% stream, where it can: the router is told before the connection is, so
%% that it knows the stream when the connection says the peer acknowledged
%% it.
watch_acked(#slot{id = Id} = Slot, #proc{transport = Transport} = Proc) ->
    case trevrpc_transport:reports_acked(Transport) of
        false ->
            {ok, Slot};
        true ->
            Proc#proc.router ! {trevrpc_await_acked, self(), Proc#proc.ref, Id},
            case trevrpc_transport:notify_stream_acked(Transport, Id) of
                ok ->
                    {ok, Slot};
                {error, _} ->
                    _ = trevrpc_transport:reset_stream(Transport, Id, ?CANCELLED),
                    ok = cancel_acked([Id], Proc),
                    failed
            end
    end.

%% The priority of a message's stream: the call's, or, for a message with an
%% urgency of its own, that urgency with the call's incremental flag, which is
%% set for a call without a priority, as RFC 9218 has it.
stream_priority({_Group, _Layer, undefined}, Call) ->
    Call;
stream_priority({_Group, _Layer, Urgency}, undefined) ->
    #{urgency => Urgency, incremental => true};
stream_priority({_Group, _Layer, Urgency}, #{incremental := Incremental}) ->
    #{urgency => Urgency, incremental => Incremental}.

ask_credit(_Epoch, #proc{credit_asked = true}) ->
    true;
ask_credit(Epoch, #proc{router = Router, ref = Ref, credit = Credit}) ->
    Router ! {trevrpc_await_uni_credit, self(), Ref, Credit, Epoch},
    true.

%% Only a stream that is not waiting for the send queue asks for it.
ask_ready(#proc{router = Router, ref = Ref}) ->
    Router ! {trevrpc_send_ready, self(), Ref},
    true.

%% A finish waits for every slot; the sender stops after it.
done(#proc{finishing = Finishing, slots = [], waiting = Waiting} = Proc) when Finishing =/= [] ->
    _ = [Alias ! {Alias, done} || Alias <- Finishing],
    _ = [reply(Alias, {error, closed}) || {Alias, _, _} <- queue:to_list(Waiting)],
    ok = leave(Proc),
    exit(normal),
    Proc;
done(Proc) ->
    Proc.

finishing(Alias, #proc{finishing = Finishing} = Proc) ->
    advance(Proc#proc{finishing = [Alias | Finishing]}).

%% Abandons the messages that `Filters` select (all of them if there is none)
%% and that are being written: the streams opened and not finished are reset,
%% and the messages that did not get one are dropped, those in the slots and
%% the frames offered without waiting that wait for a slot. The others keep
%% their places. A caller of send/4 that waits for a slot, which cannot be the
%% owner that superseded, keeps its place, its send not having returned yet,
%% unless the supersede raised the group floor past its message, which is
%% dropped and its send succeeds. The floor is raised by the filters' highest
%% `before_group`, and by no other.
superseded(Filters, #proc{slots = Slots, transport = Transport, waiting = Waiting} = Proc0) ->
    Proc = Proc0#proc{
        group_floor = max(Proc0#proc.group_floor, trevrpc_message_options:group_floor(Filters))
    },
    Floor = Proc#proc.group_floor,
    Selected = fun(Tag) -> trevrpc_message_options:matches(Filters, Tag) end,
    {Abandoned, Kept} = lists:partition(fun(#slot{tag = Tag}) -> Selected(Tag) end, Slots),
    Reset = [Id || #slot{id = Id} <- Abandoned, Id =/= undefined],
    _ = [trevrpc_transport:reset_stream(Transport, Id, ?CANCELLED) || Id <- Reset],
    ok =
        case Reset of
            [] -> ok;
            _ -> cancel_acked(Reset, Proc)
        end,
    Remaining = queue:filter(
        fun({Alias, _Frame, {Group, _Layer, _Urgency} = Tag}) ->
            case Alias =:= none of
                true ->
                    not Selected(Tag);
                false when Group < Floor ->
                    reply(Alias, ok),
                    false;
                false ->
                    true
            end
        end,
        Waiting
    ),
    Offered = [Frame || {none, Frame, _Tag} <- queue:to_list(Remaining)],
    %% The budget refused the message at the head of the slots, which may be
    %% the one dropped: the next write asks again, whatever is in flight.
    Proc#proc{
        blocked = false,
        slots = Kept,
        waiting = Remaining,
        offers = length(Offered),
        offer_bytes = lists:sum([byte_size(Frame) || Frame <- Offered])
    }.

prioritize(#proc{priority = Priority, slots = Slots, transport = Transport} = Proc) ->
    _ = [
        trevrpc_transport:set_priority(Transport, Id, Priority)
     || #slot{id = Id, tag = {_Group, _Layer, undefined}} <- Slots, Id =/= undefined
    ],
    Proc.

abandon(#proc{finishing = Finishing, waiting = Waiting} = Proc) ->
    #proc{} = superseded([], Proc),
    _ = [Alias ! {Alias, done} || Alias <- Finishing],
    _ = [reply(Alias, {error, closed}) || {Alias, _, _} <- queue:to_list(Waiting)],
    atomics:put(Proc#proc.atomics, ?ENABLED, 0),
    leave(Proc).

%% The router no longer needs to keep the writer that waited for credit, or
%% for the acknowledgement of the streams it wrote.
leave(#proc{credit_asked = Credit, unacked = Unacked, router = Router} = Proc) ->
    _ =
        case Credit of
            true -> Router ! {trevrpc_cancel_uni_credit, self()};
            false -> ok
        end,
    case map_size(Unacked) of
        0 -> ok;
        _ -> cancel_acked(all, Proc)
    end.

reply(none, _Reply) ->
    ok;
reply(Alias, Reply) ->
    Alias ! {Alias, Reply},
    ok.
