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
    Send = fun(Frame, _Options) ->
        Note({frame, Frame}),
        case length([frame || {frame, _} <- get(Events)]) of
            Count -> {error, trevrpc_status:new(cancelled, <<"gone">>)};
            _ -> ok
        end
    end,
    Before = fun(_Shape) ->
        Note(before),
        #{}
    end,
    Result = trevrpc_interop_live:serve(Request, Send, Before, Clock),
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
    Send = fun(#{index := Index}, _Options) ->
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
        #{size => 1, rate => 10.0}, Send, fun(_Shape) -> #{} end, Clock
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
    Send = fun(_, _) -> error(sent) end,
    Before = fun(_) -> error(before) end,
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
            #{size => 4194305, rate => 10.0},
            #{size => 1, rate => 10.0, gop => 2, keyframe_size => 4194305}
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

%%% Video frames

video_frames_are_grouped_with_keyframes_first_and_odd_positions_on_layer_1_test() ->
    Key = fun(Group) -> #{group => Group, layer => 0, keyframe => true} end,
    Delta = fun(Group, Layer) -> #{group => Group, layer => Layer, keyframe => false} end,
    Alone = #{group => 0, layer => 0, keyframe => false},
    lists:foreach(
        fun({Index, Gop, Want}) ->
            ?assertEqual(Want, trevrpc_interop_live:shape(Index, Gop), {Index, Gop})
        end,
        [
            {0, 0, Alone},
            {7, 0, Alone},
            {0, 4, Key(0)},
            {1, 4, Delta(0, 1)},
            {2, 4, Delta(0, 0)},
            {3, 4, Delta(0, 1)},
            {4, 4, Key(1)},
            {9, 4, Delta(2, 1)},
            {5, 1, Key(5)}
        ]
    ).

video_keyframes_take_their_own_size_test() ->
    Sizes = fun(Request, Count) ->
        {{error, _}, Events} = run(Request#{rate => 1.0e6}, clock(0, 0), Count),
        [byte_size(Payload) || {frame, #{payload := Payload}} <- Events]
    end,
    ?assertEqual([8, 3, 8, 3], Sizes(#{size => 3, gop => 2, keyframe_size => 8}, 4)),
    %% Without a gop, keyframe_size is ignored, and without a keyframe size
    %% the keyframes are the size of the rest.
    ?assertEqual([3, 3], Sizes(#{size => 3, keyframe_size => 8}, 2)),
    ?assertEqual([3, 3, 3], Sizes(#{size => 3, gop => 2}, 3)).

video_frames_are_sized_as_the_request_says_test() ->
    Request = #{size => 3, gop => 2, keyframe_size => 8},
    ?assertEqual(
        [8, 3, 8, 3],
        [trevrpc_interop_live:frame_size(Request, Index) || Index <- lists:seq(0, 3)]
    ),
    ?assertEqual(3, trevrpc_interop_live:frame_size(#{size => 3, keyframe_size => 8}, 0)),
    ?assertEqual(3, trevrpc_interop_live:frame_size(#{size => 3, gop => 2}, 0)).

%% serve/4 sends each frame with the options Before returns for its shape.
frames_are_sent_with_the_options_for_their_shape_test() ->
    Events = make_ref(),
    put(Events, []),
    Send = fun(#{index := Index}, Options) ->
        put(Events, [{Index, Options} | get(Events)]),
        case Index of
            2 -> {error, trevrpc_status:new(cancelled, <<"gone">>)};
            _ -> ok
        end
    end,
    Before = fun(#{group := Group, keyframe := Keyframe}) ->
        #{group => Group, urgency => Keyframe}
    end,
    {error, _} = trevrpc_interop_live:serve(
        #{size => 1, rate => 1.0e6, gop => 2}, Send, Before, clock(0, 0)
    ),
    ?assertEqual(
        [
            {0, #{group => 0, urgency => true}},
            {1, #{group => 0, urgency => false}},
            {2, #{group => 1, urgency => true}}
        ],
        lists:reverse(get(Events))
    ).

droppable_frames_supersede_and_tag_as_the_shed_mode_says_test() ->
    Key = #{group => 3, layer => 0, keyframe => true},
    Delta = #{group => 3, layer => 1, keyframe => false},
    Layers = #{gop => 4, shed => 'LIVE_SHED_LAYERS'},
    lists:foreach(
        fun({Name, Request, Shape, Want}) ->
            ?assertEqual(Want, trevrpc_interop_live:droppable_plan(Request, Shape), Name)
        end,
        [
            {"independent frames", #{}, #{group => 0, layer => 0, keyframe => false}, #{
                supersede => {true, []}, options => #{}
            }},
            {"keyframe", #{gop => 4, shed => 'LIVE_SHED_KEYFRAMES'}, Key, #{
                supersede => {true, [{before_group, 3}]}, options => #{group => 3, layer => 0}
            }},
            {"delta, keyframes only", #{gop => 4, shed => 'LIVE_SHED_KEYFRAMES'}, Delta, #{
                supersede => false, options => #{group => 3, layer => 1}
            }},
            {"delta, layers", Layers, Delta, #{
                supersede => {true, [{from_layer, 1}]}, options => #{group => 3, layer => 1}
            }},
            {"urgent keyframe", Layers#{keyframe_urgency => 0}, Key, #{
                supersede => {true, [{before_group, 3}]},
                options => #{group => 3, layer => 0, urgency => 0}
            }},
            {"urgent delta", #{gop => 4, keyframe_urgency => 0}, Delta, #{
                supersede => false, options => #{group => 3, layer => 1}
            }}
        ]
    ).

%% The plans' options and filters are ones trevrpc_call takes.
video_plans_are_accepted_by_message_options_test() ->
    lists:foreach(
        fun(Index) ->
            Request = #{gop => 3, shed => 'LIVE_SHED_LAYERS', keyframe_urgency => 0},
            #{supersede := Supersede, options := Options} =
                trevrpc_interop_live:droppable_plan(Request, trevrpc_interop_live:shape(Index, 3)),
            _ = trevrpc_message_options:normalize(Options),
            case Supersede of
                {true, Filters} -> _ = trevrpc_message_options:filters(Filters);
                false -> ok
            end
        end,
        lists:seq(0, 8)
    ).

%% Arrivals {at ms, index, due ms}, as the client notes them, in ms.
arrivals(List) ->
    [{At * ?MS, Index, Due * ?MS} || {At, Index, Due} <- List].

%% A call whose groups have four frames: keyframes at 0 and 4, layer 0 deltas
%% at 2 and 6, layer 1 deltas at 1, 3, 5 and 7.
video_frames_count_once_every_frame_they_depend_on_arrived_test() ->
    Arrivals = arrivals([
        %% Frame 2 arrives before the keyframe it depends on: decodable when
        %% the keyframe arrives at 5 ms, and frame 3, which depends on 2, too.
        {4, 3, 3},
        {4, 2, 2},
        {5, 0, 0},
        {6, 1, 1},
        %% Frame 6 depends on 4, which never arrives: neither 6 nor 7 counts,
        %% and nor does 5.
        {7, 5, 5},
        {8, 6, 6},
        {9, 7, 7}
    ]),
    Decodable = trevrpc_interop_live:decodable(Arrivals, 4),
    ?assertEqual([{3, 5}, {2, 5}, {0, 5}, {1, 6}], [{I, At div ?MS} || {At, I, _} <- Decodable]),
    %% Each keeps its own due time.
    ?assertEqual([3, 2, 0, 1], [Due div ?MS || {_, _, Due} <- Decodable]),
    %% Another call has groups of its own, and the same indices.
    Other = arrivals([{10, 4, 4}, {11, 5, 5}]),
    ?assertEqual(
        [{4, 10}, {5, 11}],
        [{I, At div ?MS} || {At, I, _} <- trevrpc_interop_live:decodable(Other, 4)]
    ),
    %% Without a group, every frame stands on its own.
    ?assertEqual(length(Arrivals), length(trevrpc_interop_live:decodable(Arrivals, 1))).

%% A layer 0 delta frame waits for the layer 0 frames before it, but not for the
%% layer 1 frames between them, which nothing depends on.
layer_1_frames_are_not_waited_for_test() ->
    Arrivals = arrivals([{1, 0, 0}, {2, 2, 2}, {3, 4, 4}]),
    ?assertEqual(
        [{0, 1}, {2, 2}, {4, 3}],
        [{I, At div ?MS} || {At, I, _} <- trevrpc_interop_live:decodable(Arrivals, 5)]
    ),
    %% A layer 1 frame waits for the layer 0 frame right before it.
    Late = arrivals([{1, 0, 0}, {2, 3, 3}, {9, 2, 2}]),
    ?assertEqual(
        [{0, 1}, {3, 9}, {2, 9}],
        [{I, At div ?MS} || {At, I, _} <- trevrpc_interop_live:decodable(Late, 5)]
    ).

%% Works out by hand the keyframes of groups of three frames at 100 frames per
%% second in a window of 100 ms. The first call's frames 2 to 6 are due in the
%% window while it ran: keyframe 3 arrived 10 ms after it was due, and keyframe 6
%% never did, so it counts until the call failed at 45 ms, 5 ms after it was due.
%% Its keyframe 12 arrived but was due after the window. The second call's frames
%% 0 to 4 are due in the window: keyframe 0 arrived 5 ms after it was due, and
%% keyframe 3, due at 80 ms, never did, so it counts until the cutoff at 130 ms.
%% The third call started after the window.
video_keyframes_count_the_keyframes_due_in_the_window_arrived_or_not_test() ->
    First = fun(I) -> {I * 10 - 10, I, I * 10 - 20} end,
    Second = fun(I) -> {I * 10 + 55, I, I * 10 + 50} end,
    Call = fun(Started, Ended, Arrivals) ->
        #{started_us => Started * ?MS, ended_us => Ended, arrivals => arrivals(Arrivals)}
    end,
    Calls = [
        Call(-20, 45 * ?MS, [First(I) || I <- [1, 3, 4, 5, 12]]),
        Call(50, undefined, [Second(I) || I <- [0, 1, 2]]),
        Call(150, undefined, [{151, 0, 150}])
    ],
    ?assertEqual(
        {[10 * ?MS, 5 * ?MS, 5 * ?MS, 50 * ?MS], 2},
        trevrpc_interop_live:keyframes(Calls, 3, {0, 100 * ?MS}, 130 * ?MS, 100.0)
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
