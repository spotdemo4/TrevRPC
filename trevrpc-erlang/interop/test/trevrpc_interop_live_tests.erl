%% The schedule of the LiveBench server and the staleness measurement of the
%% bench client (see bench/README.md, "Live frames"), on made-up clocks and
%% arrivals.
-module(trevrpc_interop_live_tests).

-include_lib("eunit/include/eunit.hrl").

-define(MS, 1000).

%%% Schedule

due_offsets_follow_the_rate_and_round_to_the_nearest_microsecond_test() ->
    ?assertEqual(0, trevrpc_interop_live:due_offset_us(0, 60.0)),
    ?assertEqual(16667, trevrpc_interop_live:due_offset_us(1, 60.0)),
    ?assertEqual(1000000, trevrpc_interop_live:due_offset_us(60, 60.0)),
    ?assertEqual(6000000, trevrpc_interop_live:due_offset_us(3, 0.5)).

%% A clock that starts at `StartMs` (monotonic) and `WallUs` (wall clock),
%% moves only when the server sleeps, and notes each sleep.
clock(StartMs, WallUs) ->
    Ref = make_ref(),
    put(Ref, {StartMs * 1000000, []}),
    Now = fun() -> element(1, get(Ref)) end,
    #{
        now => Now,
        sleep => fun(Ms) ->
            {Time, Sleeps} = get(Ref),
            put(Ref, {Time + Ms * 1000000, [Ms | Sleeps]}),
            ok
        end,
        wall => fun() -> WallUs + (Now() - StartMs * 1000000) div 1000 end,
        sleeps => fun() -> lists:reverse(element(2, get(Ref))) end,
        at => fun(Time) -> put(Ref, {Time, element(2, get(Ref))}) end
    }.

%% Serves `Count` frames and then fails the send, as a cancelled call does,
%% returning the frames and the events (frames and the `before` calls) in
%% order.
run(Request, Clock, Count) ->
    Events = make_ref(),
    put(Events, []),
    Note = fun(Event) -> put(Events, [Event | get(Events)]) end,
    Send = fun(Frame) ->
        Note({frame, Frame}),
        case length([frame || {frame, _} <- get(Events)]) of
            Count -> {error, trevrpc_status:new(cancelled, <<"gone">>)};
            _ -> ok
        end
    end,
    Result = trevrpc_interop_live:serve(Request, Send, fun() -> Note(before) end, Clock),
    {Result, lists:reverse(get(Events))}.

frames_come_out_when_they_are_due_test() ->
    #{sleeps := Sleeps} = Clock = clock(1000, 5000000),
    {Result, Events} = run(#{size => 3, rate => 10.0}, Clock, 4),
    ?assertMatch({error, #{code := cancelled}}, Result),
    ?assertEqual(
        [
            #{index => I, due_unix_us => 5000000 + 100000 * I, payload => <<"xxx">>}
         || I <- lists:seq(0, 3)
        ],
        [Frame || {frame, Frame} <- Events]
    ),
    %% Each frame is due 100 ms after the one before: the first is due at once.
    ?assertEqual([100, 100, 100], Sleeps()).

%% A server behind its schedule sends the frames it owes at once, in order,
%% each with its own due time, then waits for the next.
a_stream_behind_its_schedule_sends_the_frames_it_owes_at_once_test() ->
    %% The call starts at 0 ms, but the clock jumps 250 ms when frame 0 is
    %% sent, as a send that waits for flow control would.
    #{at := At, now := Now, sleeps := Sleeps} = Clock = clock(0, 0),
    Events = make_ref(),
    put(Events, []),
    Send = fun(#{index := Index}) ->
        put(Events, [{Index, Now()} | get(Events)]),
        case Index of
            0 -> At(250 * 1000000);
            _ -> ok
        end,
        case Index of
            4 -> {error, trevrpc_status:new(cancelled, <<"gone">>)};
            _ -> ok
        end
    end,
    {error, _} = trevrpc_interop_live:serve(
        #{size => 1, rate => 10.0}, Send, fun() -> ok end, Clock
    ),
    %% Frames 1 and 2 were due at 100 and 200 ms: sent at once at 250 ms, then
    %% frame 3 at 300 ms, which the clock waited 50 ms for, and frame 4 at 400.
    ?assertEqual(
        [{0, 0}, {1, 250000000}, {2, 250000000}, {3, 300000000}, {4, 400000000}],
        lists:reverse(get(Events))
    ),
    ?assertEqual([50, 100], Sleeps()).

before_runs_before_every_frame_test() ->
    {_, Events} = run(#{size => 0, rate => 100.0}, clock(0, 0), 3),
    ?assertMatch(
        [
            before,
            {frame, #{index := 0}},
            before,
            {frame, #{index := 1}},
            before,
            {frame, #{index := 2}}
        ],
        Events
    ).

a_request_that_is_not_servable_is_refused_test() ->
    Clock = clock(0, 0),
    Send = fun(_) -> error(sent) end,
    Before = fun() -> error(before) end,
    lists:foreach(
        fun(Request) ->
            ?assertMatch(
                {error, #{code := invalid_argument}},
                trevrpc_interop_live:serve(Request, Send, Before, Clock)
            )
        end,
        [
            #{size => 1, rate => 0.0},
            #{size => 1, rate => -1.0},
            #{size => 1, rate => 0},
            #{size => 1, rate => 1.0e-300},
            #{size => 1, rate => 9.99e-4},
            #{size => 1, rate => 1.000001e6},
            #{size => 1, rate => 1.0e300},
            #{size => 4194305, rate => 10.0}
        ]
    ).

the_bounds_of_the_rate_are_servable_test() ->
    lists:foreach(
        fun(Rate) ->
            {Result, _Events} = run(#{size => 1, rate => Rate}, clock(0, 0), 1),
            ?assertMatch({error, #{code := cancelled}}, Result)
        end,
        [1.0e-3, 1.0e6]
    ).

%%% Staleness

%% A call that ran to the end, with the arrivals {at ms, index, due ms}.
call(Arrivals) ->
    call(0, undefined, Arrivals).

call(StartedMs, EndedMs, Arrivals) ->
    #{
        started_us => StartedMs * ?MS,
        ended_us =>
            case EndedMs of
                undefined -> undefined;
                _ -> EndedMs * ?MS
            end,
        arrivals => [{At * ?MS, Index, Due * ?MS} || {At, Index, Due} <- Arrivals]
    }.

analyze(Calls, StartMs, EndMs) ->
    analyze(Calls, StartMs, EndMs, 100.0, 0).

analyze(Calls, StartMs, EndMs, Rate, SlowUs) ->
    trevrpc_interop_live:analyze(Calls, {StartMs * ?MS, EndMs * ?MS}, Rate, SlowUs).

in_ms(Us) -> [Us1 div ?MS || Us1 <- Us].

%% Frames arrive steadily every 10 ms, 3 ms after they are due: the newest
%% frame is 3 to 12 ms stale, and each frame counts where it arrived.
staleness_is_the_age_of_the_newest_frame_at_every_millisecond_test() ->
    Arrivals = [{103 + 10 * I, I, 100 + 10 * I} || I <- lists:seq(0, 4)],
    #{staleness := Staleness, arrived := Arrived, lost := Lost} =
        analyze([call(Arrivals)], 100, 140),
    %% Nothing has arrived at 100, 101 and 102 ms.
    ?assertEqual(37, length(Staleness)),
    ?assertEqual([3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 3], in_ms(lists:sublist(Staleness, 11))),
    ?assertEqual(9, lists:last(Staleness) div ?MS),
    ?assertEqual([3, 13, 23, 33], in_ms(Arrived)),
    ?assertEqual(0, Lost).

%% A loss is a ramp that lasts until a newer frame gets through, and a frame
%% older than one received already, which a reliable stream delivers late,
%% changes nothing.
a_loss_is_a_ramp_that_a_late_old_frame_does_not_cut_short_test() ->
    %% Frames 0 and 1 arrive on time; frame 2 is held up and frames 3 and 4
    %% arrive first; frame 2 arrives last and is older than both.
    Arrivals = [{0, 0, 0}, {10, 1, 10}, {40, 3, 30}, {41, 4, 40}, {45, 2, 20}],
    #{staleness := Staleness, arrived := Arrived, lost := Lost} =
        analyze([call(Arrivals)], 0, 50),
    Ms = in_ms(Staleness),
    ?assertEqual(50, length(Ms)),
    ?assertEqual([0, 9, 0, 29, 10, 1, 5, 9], [
        lists:nth(N + 1, Ms)
     || N <- [0, 9, 10, 39, 40, 41, 45, 49]
    ]),
    ?assertEqual(5, length(Arrived)),
    ?assertEqual(0, Lost).

slow_counts_the_samples_staler_than_the_threshold_test() ->
    Calls = [call([{0, 0, 0}, {10, 1, 10}, {40, 2, 20}])],
    %% Frame 1 (due at 10 ms) is 0 to 29 ms stale from 10 to 39 ms, and frame
    %% 2 (due at 20 ms) 20 to 29 ms stale from 40 to 49 ms: 26 to 29 ms is
    %% slow for both.
    ?assertMatch(#{slow := 8}, analyze(Calls, 0, 50, 100.0, 25000)),
    ?assertMatch(#{slow := 0}, analyze(Calls, 0, 50, 100.0, 1000000)),
    ?assertMatch(#{slow := 0}, analyze(Calls, 0, 50, 100.0, 0)).

%% Frames that arrived before the window count toward staleness, not toward
%% the frames of the window; one that arrives after its end counts for
%% neither.
only_frames_inside_the_window_count_but_earlier_ones_set_the_staleness_test() ->
    Arrivals = [{90, 0, 90}, {105, 1, 100}, {130, 2, 120}],
    #{staleness := Staleness, arrived := Arrived} = analyze([call(Arrivals)], 100, 130),
    ?assertEqual(30, length(Staleness)),
    ?assertEqual(10, hd(Staleness) div ?MS),
    ?assertEqual([5], in_ms(Arrived)).

%% A frame due inside the window that arrives after it, while the call is
%% still open, is not lost and counts neither as a frame of the window nor in
%% its staleness.
a_frame_due_at_the_end_of_the_window_that_arrives_after_it_is_not_lost_test() ->
    %% Frames 0 to 4 are due at 0 to 40 ms; the window is 0 to 50 ms and frame 4
    %% arrives at 55 ms.
    Early = [{10 * I + 2, I, 10 * I} || I <- lists:seq(0, 3)],
    #{lost := Lost, arrived := Arrived, staleness := Staleness} =
        analyze([call(Early ++ [{55, 4, 40}])], 0, 50),
    ?assertEqual(0, Lost),
    ?assertEqual(4, length(Arrived)),
    %% Samples from 2 ms, with frame 3 the newest to the end of the window.
    ?assertEqual(48, length(Staleness)),
    ?assertEqual(19, lists:last(Staleness) div ?MS),
    %% Without it, frame 4 was due in the window and never arrived.
    ?assertMatch(#{lost := 1}, analyze([call(Early)], 0, 50)).

no_frames_leave_no_samples_test() ->
    %% The call began at 0 and no frame came: the 5 frames due at 0 to 40 ms
    %% are lost.
    ?assertEqual(
        #{staleness => [], slow => 0, arrived => [], lost => 5},
        analyze([call([])], 0, 50)
    ),
    ?assertEqual(
        #{staleness => [], slow => 0, arrived => [], lost => 0},
        analyze([], 0, 50)
    ).

%% Frames due inside the window that never arrived are lost, whichever ones
%% they are.
lost_counts_the_frames_due_in_the_window_that_never_arrived_test() ->
    %% Frame i is due at 10 i ms. The window is 100 to 200 ms, frames 10 to
    %% 19. Frames 12, 17 and 19 never arrive; frame 5 is not in the window.
    Arrivals = [{10 * I + 2, I, 10 * I} || I <- [5, 10, 11, 13, 14, 15, 16, 18]],
    ?assertMatch(#{lost := 3}, analyze([call(Arrivals)], 100, 200)).

%% A call that failed is held to the frames due before it failed, and the
%% call that replaces it to its own schedule.
a_failed_call_loses_only_the_frames_due_while_it_ran_test() ->
    %% Frames 10 to 14 were due while the first ran, until 150 ms; it
    %% delivered 10 and 11.
    First = call(0, 150, [{102, 10, 100}, {112, 11, 110}]),
    %% The second started at 160 ms: its frame 0 is due at 170 ms, frame 1 at
    %% 180 and frame 2 at 190. Only frame 0 arrives.
    Second = call(160, undefined, [{171, 0, 170}]),
    #{lost := Lost, arrived := Arrived} = analyze([First, Second], 100, 200),
    %% First: the schedule starts at 0, and frames 10 to 14 are due before
    %% 150 ms: 3 lost. Second: its base is 170 ms, so frames 0 to 2 are due in
    %% the window: 2 lost.
    ?assertEqual(3 + 2, Lost),
    ?assertEqual(3, length(Arrived)).

%% The staleness of a worker is the newest frame of any of its calls.
a_worker_reads_the_newest_frame_across_its_calls_test() ->
    First = call(0, 20, [{10, 0, 8}]),
    Second = call(25, undefined, [{40, 0, 36}]),
    #{staleness := Staleness} = analyze([First, Second], 10, 50),
    Ms = in_ms(Staleness),
    ?assertEqual([2, 31, 4, 13], [lists:nth(N + 1, Ms) || N <- [0, 29, 30, 39]]).
