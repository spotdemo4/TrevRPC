%% The records trevrpc_interop_bench measures with, shared with its tests,
%% which check the paced scenarios' accounting on made-up timestamps.

%% What one worker measured: latencies in nanoseconds, its failed operations
%% and how many failed with each reason, how many latencies exceed
%% --slow-us, and the messages delivered in each bucket of the timeline, by
%% the bucket's index (empty buckets are absent). A burst-stream worker also
%% counts its bursts that finished inside the window, whose latencies are one
%% per echo, and `busy`, the nanoseconds its successful bursts spent inside
%% it. A video scenario's worker also has the latencies of its keyframes
%% due inside the window, in nanoseconds, those that never arrived counted
%% until the end of their call, and how many of them never arrived.
-record(tally, {
    latencies = [] :: [non_neg_integer()],
    keyframes = [] :: [integer()],
    keyframes_lost = 0 :: non_neg_integer(),
    messages = 0 :: non_neg_integer(),
    lost = 0 :: non_neg_integer(),
    errors = 0 :: non_neg_integer(),
    failures = #{} :: #{binary() => pos_integer()},
    slow = 0 :: non_neg_integer(),
    timeline = #{} :: #{non_neg_integer() => pos_integer()},
    operations = 0 :: non_neg_integer(),
    busy = 0 :: non_neg_integer()
}).

%% The window every worker measures, in erlang:monotonic_time(nanosecond)
%% units, and the deadline of every call, in millisecond units. `start_unix_us`
%% is the start by the wall clock, in microseconds since the Unix epoch;
%% `slow_ns` and `bucket_ns` are --slow-us and --timeline-ms in nanoseconds,
%% 0 when off.
-record(window, {
    start :: integer(),
    'end' :: integer(),
    deadline :: integer(),
    start_unix_us :: integer(),
    slow_ns :: non_neg_integer(),
    bucket_ns :: non_neg_integer()
}).
