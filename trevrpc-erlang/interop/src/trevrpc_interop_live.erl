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
""".

-export([frames/2, droppable_frames/2]).
-export([serve/4, due_offset_us/2, analyze/4]).

-export_type([call/0, arrival/0, analysis/0, clock/0]).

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
send that waits for flow control holds the frames behind it back.
""".
-spec frames(live_bench_pb:'trevrpc.interop.v1.LiveRequest'(), trevrpc_call:call()) ->
    {error, trevrpc_status:status()}.
frames(Request, Call) ->
    serve(Request, fun(Frame) -> trevrpc_call:send(Call, Frame) end, fun() -> ok end, clock()).

-doc """
`LiveBench.DroppableFrames`: every frame on a message stream of its
own, after superseding the frames still being written.
""".
-spec droppable_frames(live_bench_pb:'trevrpc.interop.v1.LiveRequest'(), trevrpc_call:call()) ->
    {error, trevrpc_status:status()}.
droppable_frames(Request, Call) ->
    serve(
        Request,
        fun(Frame) -> trevrpc_call:send(Call, Frame) end,
        fun() -> ok = trevrpc_call:supersede(Call) end,
        clock()
    ).

clock() ->
    #{
        now => fun() -> erlang:monotonic_time(nanosecond) end,
        sleep => fun(Ms) -> timer:sleep(Ms) end,
        wall => fun() -> erlang:system_time(microsecond) end
    }.

-doc """
Sends the frames of a `LiveRequest` with `Send` on the schedule that
starts now by `Clock`: frame `i` of `size` bytes when it is due, and every
frame already due at once, in order, when the stream is behind. It calls
`Before` right before each send. It sends until `Send` fails, and returns
that failure: the call never ends with a status of its own.
""".
-spec serve(
    #{size := non_neg_integer(), rate := term(), _ => _},
    fun((map()) -> ok | {error, trevrpc_status:status()}),
    fun(() -> ok),
    clock()
) -> {error, trevrpc_status:status()}.
serve(#{size := Size, rate := Rate}, Send, Before, Clock) when
    is_float(Rate), Rate >= ?MIN_RATE, Rate =< ?MAX_RATE, Size =< ?MAX_PAYLOAD
->
    #{now := Now, wall := Wall} = Clock,
    Base = Now(),
    BaseUs = Wall(),
    Payload = binary:copy(<<"x">>, Size),
    send(0, Base, BaseUs, Rate, Payload, Send, Before, Clock);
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

send(Index, Base, BaseUs, Rate, Payload, Send, Before, Clock) ->
    Offset = due_offset_us(Index, Rate),
    wait(Base + Offset * 1000, Clock),
    Before(),
    Frame = #{index => Index, due_unix_us => BaseUs + Offset, payload => Payload},
    case Send(Frame) of
        ok -> send(Index + 1, Base, BaseUs, Rate, Payload, Send, Before, Clock);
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
%%
%% The call's schedule starts at its first frame's `due_unix_us` less that
%% frame's offset, or where the client started it if no frame arrived.
lost(#{started_us := Started, ended_us := Ended, arrivals := Arrivals}, {StartUs, EndUs}, Rate) ->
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
    Arrived = length([Index || {_At, Index, _Due} <- Arrivals, Index >= First, Index < After]),
    max(0, After - First - Arrived).
