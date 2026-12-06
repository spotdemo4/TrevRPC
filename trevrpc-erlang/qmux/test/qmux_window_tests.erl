%% The window qmux_window sizes from how long the writer's writes take, given
%% by the test in microseconds.
-module(qmux_window_tests).

-include_lib("eunit/include/eunit.hrl").

-define(MIN, 16384).
-define(MAX, 262144).

%% A new window is the least, one scheduler quantum.
starts_at_the_least_test() ->
    ?assertEqual(?MIN, qmux_window:size(qmux_window:new())),
    ?assertEqual(?MAX, qmux_window:max_size()).

%% A 50 Mbit/s link, 6.25 bytes a microsecond, drains less than the least in
%% 2 ms: the window stays at the least.
slow_drain_keeps_the_least_test() ->
    ?assertEqual(?MIN, qmux_window:size(write([{16384, 2621}, {16384, 2621}]))).

%% A 100 Mbit/s link, 12.5 bytes a microsecond, drains about 25 KB in 2 ms.
window_is_two_milliseconds_of_drain_test() ->
    ?assert(abs(qmux_window:size(write([{16384, 1311}])) - 25000) < 50).

%% Writes that take next to no time, as over loopback, grow the window to
%% the most, and no further.
fast_writes_grow_to_the_most_test() ->
    ?assertEqual(?MAX, qmux_window:size(write([{16384, 10}, {65536, 50}]))),
    ?assertEqual(?MAX, qmux_window:size(write([{65536, 0}]))).

%% Over a link slower than the writer, a write that the driver queue takes at
%% once alternates with one that waits for it to drain: the rate is the bytes
%% over the time of both, 50 Mbit/s here, not the average of their rates.
alternating_writes_measure_the_drain_test() ->
    Writes = lists:append(lists:duplicate(10, [{262144, 250}, {262144, 83636}])),
    ?assertEqual(?MIN, qmux_window:size(write(Writes))).

%% Older writes count less: a slow write after a fast one halves the window
%% here, as the bytes and time of the fast one weigh 7/8.
older_writes_count_less_test() ->
    Fast = write([{25000, 1000}]),
    ?assertEqual(50000, qmux_window:size(Fast)),
    %% (25000 * 7/8 + 1000) / (1000 * 7/8 + 1000) bytes a microsecond.
    ?assertEqual(24400, qmux_window:size(qmux_window:written(1000, 1000, Fast))).

%% A new window after each {Bytes, Micros} write.
write(Writes) ->
    lists:foldl(
        fun({Bytes, Micros}, W) -> qmux_window:written(Bytes, Micros, W) end,
        qmux_window:new(),
        Writes
    ).
