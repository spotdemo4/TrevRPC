-module(trevrpc_interop_live).
-moduledoc """
The live frame scenarios of bench/README.md ("Live frames"): the
`LiveBench` server's schedule and the staleness measurement of the bench
client, which share the clock of the frames.

The server sends frame `i` at `i / rate` seconds after its call started,
and stamps it with that time by its wall clock, `due_unix_us`. The client
notes when each frame arrives by its wall clock and, after the run, reads
off how stale the newest frame it had was at every millisecond of the
measured window.

The video scenarios ("Video frames") shape the frames of a call into
groups of pictures: `shape/2` says where a frame stands, `droppable_plan/2`
what the server does before it, and on the client `decodable/2` and
`keyframes/5` read off which frames count and how late the keyframes
were.
""".

-export([frames/2, droppable_frames/2]).
-export([serve/4, due_offset_us/2, analyze/4]).
-export([shape/2, droppable_plan/2, frame_size/2, decodable/2, keyframes/5]).

-export_type([call/0, arrival/0, analysis/0, clock/0, shape/0, plan/0]).

%% The interval between the staleness samples, in microseconds.
-define(SAMPLE_US, 1000).
-define(MAX_PAYLOAD, 4194304).
%% The rates `LiveRequest.rate` may ask for, in frames per second, as in
%% live_bench.proto.
-define(MIN_RATE, 1.0e-3).
-define(MAX_RATE, 1.0e6).

%% A call of a worker, with the frames it received.
-type call() :: #{
    %% When the worker started it, in microseconds since the Unix epoch by
    %% the wall clock.
    started_us := integer(),
    %% When it failed, or `undefined` for a call that ran until the worker
    %% cancelled it.
    ended_us := integer() | undefined,
    %% In the order they arrived.
    arrivals := [arrival()]
}.

%% A frame the client received: when it arrived by the wall clock, in
%% microseconds since the Unix epoch, its index, and its `due_unix_us`.
-type arrival() :: {integer(), non_neg_integer(), integer()}.

-type analysis() :: #{
    %% The staleness of the newest frame at every millisecond of the window
    %% from the first one that had a frame, in microseconds.
    staleness := [non_neg_integer()],
    %% How many of them exceed the slow threshold, if there is one.
    slow := non_neg_integer(),
    %% When each frame that arrived inside the window did, in microseconds
    %% after the window's start.
    arrived := [non_neg_integer()],
    %% The frames due inside the window that never arrived.
    lost := non_neg_integer()
}.

%% Where a frame stands among the frames of a call; see `LiveRequest.gop`.
%% Frames that stand on their own have group 0, layer 0 and no keyframe.
-type shape() :: #{
    group := non_neg_integer(),
    layer := 0 | 1,
    keyframe := boolean()
}.

%% What `DroppableFrames` does right before a frame: supersede the frames
%% still being written that the filters select (all of them, without filters),
%% or none, and send the frame with `options`.
-type plan() :: #{
    supersede := false | {true, [trevrpc_message_options:filter()]},
    options := trevrpc_message_options:options()
}.

%% The clock the server sleeps on: the monotonic time in nanoseconds, a
%% sleep in milliseconds and the wall clock in microseconds.
-type clock() :: #{
    now := fun(() -> integer()),
    sleep := fun((pos_integer()) -> ok),
    wall := fun(() -> integer())
}.

%%% Server

-doc """
`LiveBench.Frames`: every frame on the call's stream, in order. A
send that waits for flow control holds the frames behind it back. The
request's `gop` and `keyframe_size` only shape the payloads.
""".
-spec frames(live_bench_pb:'trevrpc.interop.v1.LiveRequest'(), trevrpc_call:call()) ->
    {error, trevrpc_status:status()}.
frames(Request, Call) ->
    serve(
        Request,
        fun(Frame, Options) -> trevrpc_call:send(Call, Frame, Options) end,
        fun(_Shape) -> #{} end,
        clock()
    ).

-doc """
`LiveBench.DroppableFrames`: every frame on a message stream of its
own, after superseding the frames still being written as `droppable_plan/2`
says, and sent with the options it says.
""".
-spec droppable_frames(live_bench_pb:'trevrpc.interop.v1.LiveRequest'(), trevrpc_call:call()) ->
    {error, trevrpc_status:status()}.
droppable_frames(Request, Call) ->
    serve(
        Request,
        fun(Frame, Options) -> trevrpc_call:send(Call, Frame, Options) end,
        fun(Shape) ->
            #{supersede := Supersede, options := Options} = droppable_plan(Request, Shape),
            case Supersede of
                {true, Filters} -> ok = trevrpc_call:supersede(Call, Filters);
                false -> ok
            end,
            Options
        end,
        clock()
    ).

clock() ->
    #{
        now => fun() -> erlang:monotonic_time(nanosecond) end,
        sleep => fun(Ms) -> timer:sleep(Ms) end,
        wall => fun() -> erlang:system_time(microsecond) end
    }.

-doc """
Where frame `Index` stands in a call whose groups of pictures have `Gop`
frames, or the shape of a frame on its own for `Gop` 0: frame `i` is of group
`i div Gop`, the first frame of a group is a keyframe, and the others are of
layer 1 at an odd position in the group and of layer 0 at an even one.
""".
-spec shape(non_neg_integer(), non_neg_integer()) -> shape().
shape(_Index, 0) ->
    #{group => 0, layer => 0, keyframe => false};
shape(Index, Gop) ->
    Position = Index rem Gop,
    #{group => Index div Gop, layer => Position rem 2, keyframe => Position =:= 0}.

-doc """
What `DroppableFrames` does right before the frame of `Shape`: for frames that
stand on their own (`gop` 0), supersede every frame still being written; for
video-shaped ones, supersede the groups before a keyframe's, and with
`LIVE_SHED_LAYERS` layer 1 and above before a delta frame, and send the frame
with its group and layer, and a keyframe with `keyframe_urgency` if the
request has one, as message options.
""".
-spec droppable_plan(map(), shape()) -> plan().
droppable_plan(Request, Shape) ->
    case maps:get(gop, Request, 0) of
        0 -> #{supersede => {true, []}, options => #{}};
        _Gop -> video_plan(Request, Shape)
    end.

video_plan(Request, #{group := Group, layer := Layer, keyframe := Keyframe}) ->
    Options = #{group => Group, layer => Layer},
    case Keyframe of
        true ->
            %% Nothing of the older groups is worth sending after a keyframe.
            #{
                supersede => {true, [{before_group, Group}]},
                options =>
                    case Request of
                        #{keyframe_urgency := Urgency} -> Options#{urgency => Urgency};
                        #{} -> Options
                    end
            };
        false ->
            Supersede =
                case maps:get(shed, Request, 'LIVE_SHED_KEYFRAMES') of
                    'LIVE_SHED_LAYERS' -> {true, [{from_layer, 1}]};
                    _ -> false
                end,
            #{supersede => Supersede, options => Options}
    end.

-doc """
The payload length of frame `Index` of a call for `Request`: `keyframe_size`
for a keyframe of a video-shaped call, if it has one, else `size`.
""".
-spec frame_size(map(), non_neg_integer()) -> non_neg_integer().
frame_size(Request, Index) ->
    case maps:get(gop, Request, 0) of
        0 ->
            maps:get(size, Request, 0);
        Gop ->
            case {Index rem Gop, maps:get(keyframe_size, Request, 0)} of
                {0, KeyframeSize} when KeyframeSize =/= 0 -> KeyframeSize;
                _ -> maps:get(size, Request, 0)
            end
    end.

-doc """
Sends the frames of a `LiveRequest` with `Send` on the schedule that
starts now by `Clock`: frame `i` of `size` bytes (`keyframe_size` for a
keyframe of a call with a `gop`) when it is due, and every frame already due
at once, in order, when the stream is behind. It calls `Before` with the
frame's shape right before each send, and sends the frame with the options it
returns. It sends until `Send` fails, and returns that failure: the call
never ends with a status of its own.
""".
-spec serve(
    #{size := non_neg_integer(), rate := term(), _ => _},
    fun((map(), trevrpc_message_options:options()) -> ok | {error, trevrpc_status:status()}),
    fun((shape()) -> trevrpc_message_options:options()),
    clock()
) -> {error, trevrpc_status:status()}.
serve(#{size := Size, rate := Rate} = Request, Send, Before, Clock) when
    is_float(Rate), Rate >= ?MIN_RATE, Rate =< ?MAX_RATE, Size =< ?MAX_PAYLOAD
->
    case maps:get(keyframe_size, Request, 0) of
        KeyframeSize when KeyframeSize > ?MAX_PAYLOAD ->
            {error,
                trevrpc_status:new(
                    invalid_argument,
                    iolist_to_binary(
                        io_lib:format("keyframe size ~b exceeds the ~b-byte limit", [
                            KeyframeSize, ?MAX_PAYLOAD
                        ])
                    )
                )};
        KeyframeSize ->
            #{now := Now, wall := Wall} = Clock,
            Base = Now(),
            BaseUs = Wall(),
            Gop = maps:get(gop, Request, 0),
            Payload = binary:copy(<<"x">>, Size),
            Keyframe =
                case Gop =/= 0 andalso KeyframeSize =/= 0 of
                    true -> binary:copy(<<"x">>, KeyframeSize);
                    false -> Payload
                end,
            Schedule = #{
                base => Base,
                base_us => BaseUs,
                rate => Rate,
                gop => Gop,
                payload => Payload,
                keyframe => Keyframe
            },
            send(0, Schedule, Send, Before, Clock)
    end;
serve(#{size := Size}, _Send, _Before, _Clock) when Size > ?MAX_PAYLOAD ->
    {error,
        trevrpc_status:new(
            invalid_argument,
            iolist_to_binary(
                io_lib:format("size ~b exceeds the ~b-byte limit", [Size, ?MAX_PAYLOAD])
            )
        )};
serve(#{rate := Rate}, _Send, _Before, _Clock) ->
    {error,
        trevrpc_status:new(
            invalid_argument,
            iolist_to_binary(
                io_lib:format("rate ~p must be between ~p and ~p frames per second", [
                    Rate, ?MIN_RATE, ?MAX_RATE
                ])
            )
        )}.

send(Index, Schedule, Send, Before, Clock) ->
    #{
        base := Base,
        base_us := BaseUs,
        rate := Rate,
        gop := Gop,
        payload := Payload,
        keyframe := Keyframe
    } = Schedule,
    Offset = due_offset_us(Index, Rate),
    wait(Base + Offset * 1000, Clock),
    Shape = shape(Index, Gop),
    Options = Before(Shape),
    Frame = #{
        index => Index,
        due_unix_us => BaseUs + Offset,
        payload =>
            case Shape of
                #{keyframe := true} -> Keyframe;
                #{} -> Payload
            end
    },
    case Send(Frame, Options) of
        ok -> send(Index + 1, Schedule, Send, Before, Clock);
        {error, _Status} = Error -> Error
    end.

%% Sleeps until the monotonic time `Due`, in nanoseconds, if it is ahead.
wait(Due, #{now := Now, sleep := Sleep} = Clock) ->
    case Due - Now() of
        Left when Left > 0 ->
            %% Rounded up, so that the sender waits instead of spinning
            %% through the last fraction of a millisecond.
            ok = Sleep((Left + 999999) div 1000000),
            wait(Due, Clock);
        _ ->
            ok
    end.

-doc """
Microseconds from the start of a call to the time frame `Index` is
due at `Rate` frames per second, rounded to the nearest.
""".
-spec due_offset_us(non_neg_integer(), float()) -> non_neg_integer().
due_offset_us(Index, Rate) ->
    round(Index * 1.0e6 / Rate).

%% The first frame index due at `OffsetUs` after the start of a call, or
%% later.
first_due_at_or_after(OffsetUs, _Rate) when OffsetUs =< 0 ->
    0;
first_due_at_or_after(OffsetUs, Rate) ->
    %% The estimate is within one of the answer; the rounding of
    %% due_offset_us settles it.
    down(up(ceil(OffsetUs * Rate / 1.0e6), OffsetUs, Rate), OffsetUs, Rate).

down(Index, OffsetUs, Rate) when Index > 0 ->
    case due_offset_us(Index - 1, Rate) >= OffsetUs of
        true -> down(Index - 1, OffsetUs, Rate);
        false -> Index
    end;
down(Index, _OffsetUs, _Rate) ->
    Index.

up(Index, OffsetUs, Rate) ->
    case due_offset_us(Index, Rate) < OffsetUs of
        true -> up(Index + 1, OffsetUs, Rate);
        false -> Index
    end.

%%% Client

-doc """
Reads the staleness, arrivals and losses of the calls of one worker
over the window from `StartUs` to `EndUs`, in microseconds since the Unix
epoch, for frames sent at `Rate` per second. `SlowUs` is the staleness
above which a sample counts as slow, 0 for none.

The staleness of the newest frame at time `t` is `t` minus the largest
`due_unix_us` of the frames that arrived by `t`: a frame older than one
already received changes nothing. It is sampled at every millisecond of
the window from the start, once a frame has arrived.
""".
-spec analyze([call()], {integer(), integer()}, float(), non_neg_integer()) -> analysis().
analyze(Calls, {StartUs, EndUs} = Window, Rate, SlowUs) ->
    Arrivals = lists:keysort(1, lists:append([maps:get(arrivals, Call) || Call <- Calls])),
    {Staleness, Slow} = sample(Arrivals, StartUs, EndUs, SlowUs, undefined, [], 0),
    #{
        staleness => Staleness,
        slow => Slow,
        arrived => [At - StartUs || {At, _Index, _Due} <- Arrivals, At >= StartUs, At < EndUs],
        lost => lists:sum([lost(Call, Window, Rate) || Call <- Calls])
    }.

sample(_Arrivals, At, EndUs, _SlowUs, _Newest, Staleness, Slow) when At >= EndUs ->
    {lists:reverse(Staleness), Slow};
sample(Arrivals, At, EndUs, SlowUs, Newest, Staleness, Slow) ->
    {Rest, Newer} = newest(Arrivals, At, Newest),
    case Newer of
        undefined ->
            sample(Rest, At + ?SAMPLE_US, EndUs, SlowUs, Newer, Staleness, Slow);
        Due ->
            Age = max(0, At - Due),
            Slower =
                case SlowUs > 0 andalso Age > SlowUs of
                    true -> Slow + 1;
                    false -> Slow
                end,
            sample(Rest, At + ?SAMPLE_US, EndUs, SlowUs, Newer, [Age | Staleness], Slower)
    end.

%% The newest due time of `Newest` and the arrivals by `At`, and the
%% arrivals after it.
newest([{ArrivedAt, _Index, Due} | Rest], At, Newest) when ArrivedAt =< At ->
    newest(Rest, At, newest_due(Due, Newest));
newest(Arrivals, _At, Newest) ->
    {Arrivals, Newest}.

newest_due(Due, undefined) -> Due;
newest_due(Due, Newest) -> max(Due, Newest).

%% The frames of `Call` that were due inside the window, while it was
%% running, and never arrived.
lost(#{arrivals := Arrivals} = Call, Window, Rate) ->
    {_Base, First, After} = due_range(Call, Window, Rate),
    Arrived = length([Index || {_At, Index, _Due} <- Arrivals, Index >= First, Index < After]),
    max(0, After - First - Arrived).

%% The start of the schedule of `Call`, in microseconds since the Unix epoch,
%% and the indices [First, After) of its frames due inside the window.
%%
%% The call's schedule starts at its first frame's `due_unix_us` less that
%% frame's offset, or where the client started it if no frame arrived. A call
%% that failed owes only the frames due before it did.
due_range(
    #{started_us := Started, ended_us := Ended, arrivals := Arrivals}, {StartUs, EndUs}, Rate
) ->
    Base =
        case Arrivals of
            [{_At, Index, Due} | _] -> Due - due_offset_us(Index, Rate);
            [] -> Started
        end,
    Until =
        case Ended of
            undefined -> EndUs;
            _ -> min(Ended, EndUs)
        end,
    First = first_due_at_or_after(StartUs - Base, Rate),
    After = first_due_at_or_after(Until - Base, Rate),
    {Base, First, max(After, First)}.

-doc """
The arrivals of video-shaped frames in groups of `Gop` frames that can be
decoded, in the order they could be, each at the time it could be: when it and
every frame it depends on had arrived. A keyframe depends on nothing, a layer 0
delta frame on the layer 0 frames before it in its group, back to the keyframe,
and a layer 1 one on those up to the layer 0 frame right before it. `Arrivals`
are those of one call.
""".
-spec decodable([arrival()], pos_integer()) -> [arrival()].
decodable(Arrivals, Gop) when Gop >= 1 ->
    At = maps:from_list([{Index, ArrivedAt} || {ArrivedAt, Index, _Due} <- Arrivals]),
    Ready = lists:filtermap(
        fun({ArrivedAt, Index, Due}) ->
            Position = Index rem Gop,
            case ready(Index - Position, 0, Position, At, ArrivedAt) of
                {ok, Time} -> {true, {Time, Index, Due}};
                error -> false
            end
        end,
        Arrivals
    ),
    %% Stable, so that frames that became decodable together keep their order.
    lists:keysort(1, Ready).

%% The latest arrival of the layer 0 frames of the group from `First` that a
%% frame at `Position` depends on, from the one at `Offset`, and `Ready`, or
%% `error` if one never arrived.
ready(First, Offset, Position, At, Ready) when Offset < Position ->
    case At of
        #{(First + Offset) := ArrivedAt} ->
            ready(First, Offset + 2, Position, At, max(Ready, ArrivedAt));
        #{} ->
            error
    end;
ready(_First, _Offset, _Position, _At, Ready) ->
    {ok, Ready}.

-doc """
How long after it was due each keyframe of groups of `Gop` frames due inside
the window from `StartUs` to `EndUs` arrived, in microseconds, and how many of
those keyframes never arrived. `Calls` are those of one worker, with the
arrivals that `decodable/2` returns; a keyframe depends on nothing, so it has
arrived if its frame has. A keyframe that never arrived counts at the end of its
call less its due time, a lower bound: when the call failed, or `CutoffUs` for
the call the worker cancelled. The latencies are in the order of the calls, then
of the keyframes. The frames of a call are due as `lost/3` counts them.
""".
-spec keyframes([call()], pos_integer(), {integer(), integer()}, integer(), float()) ->
    {[integer()], non_neg_integer()}.
keyframes(Calls, Gop, Window, CutoffUs, Rate) ->
    Counted = [call_keyframes(Call, Gop, Window, CutoffUs, Rate) || Call <- Calls],
    {
        lists:append([Latencies || {Latencies, _Lost} <- Counted]),
        lists:sum([Lost || {_Latencies, Lost} <- Counted])
    }.

call_keyframes(#{ended_us := Ended, arrivals := Arrivals} = Call, Gop, Window, CutoffUs, Rate) ->
    {Base, First, After} = due_range(Call, Window, Rate),
    At = maps:from_list([{Index, ArrivedAt} || {ArrivedAt, Index, _Due} <- Arrivals]),
    End =
        case Ended of
            undefined -> CutoffUs;
            _ -> Ended
        end,
    keyframe_latencies((First + Gop - 1) div Gop * Gop, After, Gop, Base, Rate, At, End, [], 0).

keyframe_latencies(Index, After, _Gop, _Base, _Rate, _At, _End, Latencies, Lost) when
    Index >= After
->
    {lists:reverse(Latencies), Lost};
keyframe_latencies(Index, After, Gop, Base, Rate, At, End, Latencies, Lost) ->
    Due = Base + due_offset_us(Index, Rate),
    case At of
        #{Index := ArrivedAt} ->
            keyframe_latencies(
                Index + Gop, After, Gop, Base, Rate, At, End, [ArrivedAt - Due | Latencies], Lost
            );
        #{} ->
            keyframe_latencies(
                Index + Gop, After, Gop, Base, Rate, At, End, [End - Due | Latencies], Lost + 1
            )
    end.
