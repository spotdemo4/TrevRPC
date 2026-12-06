%% The bench client against the Erlang interop server, in one VM, over
%% native QUIC and QMux over TLS: every scenario measures something and
%% fails nothing, and the paced scenarios account for every message they
%% scheduled.
-module(trevrpc_interop_bench_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("trevrpc_interop/src/trevrpc_interop_bench.hrl").

-define(SCENARIOS, [
    "unary",
    "server-stream",
    "client-stream",
    "bidi",
    "unreliable-server-stream",
    "unreliable-client-stream",
    "paced",
    "unreliable-paced",
    "paced-bulk",
    "paced-background",
    "live",
    "live-droppable"
]).
-define(CONCURRENCY, 2).
-define(RATE, 200).
-define(DURATION, 0.5).
-define(WARMUP, 0.1).
%% How many times measured/1 runs a bench that completes no operation in its
%% window, in all: 1 + RETRIES in bench/run.py. Keep RETRIES in step with
%% run.py, the baseline smoke tests, the trevrpc-interop bench tests and the
%% Rust self-interop tests.
-define(ATTEMPTS, 3).

bench_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {
                Scenario ++ " over " ++ Transport,
                {timeout, 60, fun() -> scenario(Env, Transport, Scenario) end}
            }
         || Transport <- ["quic", "tcp"], Scenario <- ?SCENARIOS
        ] ++
            [
                {"records, stream compression, metadata, two channels and two QUIC connections each",
                    {timeout, 60, fun() -> options(Env) end}},
                {"metadata as connection metadata",
                    {timeout, 60, fun() -> connection_metadata(Env) end}},
                {"the validation scenarios, with each rule set",
                    {timeout, 60, fun() -> validation(Env) end}},
                {"what the runtime cannot do is a usage error", fun() -> refusals(Env) end},
                {"the slow count and the timeline are absent unless asked for",
                    {timeout, 60, fun() -> extras_off(Env) end}},
                {"slow counts the operations and messages over the limit",
                    {timeout, 60, fun() -> slow(Env) end}},
                {"the timeline has a bucket for every interval of the window",
                    {timeout, 60, fun() -> timeline_buckets(Env) end}},
                {"the timeline counts the messages of each interval",
                    {timeout, 60, fun() -> timeline_messages(Env) end}},
                {"a negative slow limit or bucket is a usage error", fun() ->
                    extras_refusals(Env)
                end}
            ]
    end}.

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    Dir = string:trim(os:cmd("mktemp -d")),
    San = {'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}]},
    #{cert := Cert, key := Key} = public_key:pkix_test_root_cert("localhost", [
        {key, {namedCurve, secp256r1}}, {digest, sha256}, {extensions, [San]}
    ]),
    CertFile = filename:join(Dir, "cert.pem"),
    KeyFile = filename:join(Dir, "key.pem"),
    ok = file:write_file(CertFile, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])),
    ok = file:write_file(
        KeyFile, public_key:pem_encode([public_key:pem_entry_encode('ECPrivateKey', Key)])
    ),
    {ok, Server} = trevrpc_interop:start_server(#{"cert" => CertFile, "key" => KeyFile}),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Flags = #{
        "addr" => "127.0.0.1:" ++ integer_to_list(Port),
        "tcp-addr" => "127.0.0.1:" ++ integer_to_list(TcpPort),
        "ca" => CertFile,
        "concurrency" => integer_to_list(?CONCURRENCY),
        "messages" => "5",
        "rate" => integer_to_list(?RATE),
        "duration" => float_to_list(?DURATION, [short]),
        "warmup" => float_to_list(?WARMUP, [short])
    },
    %% The VM's first connections and calls load the code and start the
    %% crypto they use. On a loaded machine that outlasts the warmup and the
    %% window: on 2 cores with 16 CPU hogs, the first bench took 1.1 s to
    %% connect and its first call 0.3 s. A short bench over each transport
    %% runs them before the tests, whatever it measures.
    lists:foreach(
        fun(Transport) ->
            _ = trevrpc_interop_bench:bench(Flags#{
                "transport" => Transport,
                "scenario" => "unary",
                "warmup" => "0",
                "duration" => "0.1"
            })
        end,
        ["quic", "tcp"]
    ),
    #{server => Server, dir => Dir, flags => Flags}.

cleanup(#{server := Server, dir := Dir}) ->
    ok = trevrpc_server:stop(Server),
    ok = file:del_dir_r(Dir).

%% Runs the bench the flags describe and returns its result. As run.py does
%% (see bench/README.md), a run in which no operation completed inside the
%% window runs again, up to ATTEMPTS runs in all: on a machine busy with
%% other work, the VM can stall for longer than a call has in a window this
%% short. So does a run that measured something but counted no operation,
%% such as a live run whose frames all arrived before the window, which
%% still has staleness samples. Every other error fails at once, naming the
%% run.
measured(Flags) ->
    measured(fun trevrpc_interop_bench:bench/1, Flags, 1).

measured(Bench, Flags, Attempt) ->
    Run = maps:with(["transport", "scenario"], Flags),
    case Bench(Flags) of
        {ok, #{ops := 0}} when Attempt < ?ATTEMPTS ->
            io:format(
                standard_error, "~p: run ~b of ~b: no operation counted; running it again~n", [
                    Run, Attempt, ?ATTEMPTS
                ]
            ),
            measured(Bench, Flags, Attempt + 1);
        {ok, Result} ->
            Result;
        {error, {unmeasured, Message}} when Attempt < ?ATTEMPTS ->
            io:format(standard_error, "~p: run ~b of ~b: ~ts; running it again~n", [
                Run, Attempt, ?ATTEMPTS, Message
            ]),
            measured(Bench, Flags, Attempt + 1);
        {error, {Reason, Message}} ->
            error({bench_failed, Run, Attempt, Reason, unicode:characters_to_list(Message)})
    end.

%% measured/3 runs a bench again only while it measured nothing, and at
%% most ATTEMPTS times; any other error ends it at once.
measured_test_() ->
    Flags = #{"transport" => "scripted", "scenario" => "retries", "addr" => "x"},
    Run = #{"transport" => "scripted", "scenario" => "retries"},
    %% A bench that returns each of Results in turn, and counts its runs.
    Scripted = fun(Results) ->
        Runs = counters:new(1, []),
        Bench = fun(Got) ->
            ?assertEqual(Flags, Got),
            counters:add(Runs, 1, 1),
            lists:nth(counters:get(Runs, 1), Results)
        end,
        {Bench, fun() -> counters:get(Runs, 1) end}
    end,
    Unmeasured = {error, {unmeasured, ["no operation", " completed"]}},
    [
        {"a measured run is the result", fun() ->
            {Bench, Runs} = Scripted([{ok, #{ops => 1}}]),
            ?assertEqual(#{ops => 1}, measured(Bench, Flags, 1)),
            ?assertEqual(1, Runs())
        end},
        {"runs that measured nothing run again", fun() ->
            {Bench, Runs} = Scripted([Unmeasured, Unmeasured, {ok, #{ops => 1}}]),
            ?assertEqual(#{ops => 1}, measured(Bench, Flags, 1)),
            ?assertEqual(?ATTEMPTS, Runs())
        end},
        {"runs that counted no operation run again", fun() ->
            {Bench, Runs} = Scripted([{ok, #{ops => 0}}, Unmeasured, {ok, #{ops => 1}}]),
            ?assertEqual(#{ops => 1}, measured(Bench, Flags, 1)),
            ?assertEqual(?ATTEMPTS, Runs())
        end},
        {"the last run that counted no operation is the result", fun() ->
            {Bench, Runs} = Scripted([Unmeasured, Unmeasured, {ok, #{ops => 0}}]),
            ?assertEqual(#{ops => 0}, measured(Bench, Flags, 1)),
            ?assertEqual(?ATTEMPTS, Runs())
        end},
        {"the last run that measured nothing fails, naming the run", fun() ->
            {Bench, Runs} = Scripted([Unmeasured, Unmeasured, Unmeasured, {ok, #{}}]),
            ?assertError(
                {bench_failed, Run, ?ATTEMPTS, unmeasured, "no operation completed"},
                measured(Bench, Flags, 1)
            ),
            ?assertEqual(?ATTEMPTS, Runs())
        end},
        {"a run that could not connect fails at once", fun() ->
            {Bench, Runs} = Scripted([{error, {unconnected, "could not connect"}}, {ok, #{}}]),
            ?assertError(
                {bench_failed, Run, 1, unconnected, "could not connect"},
                measured(Bench, Flags, 1)
            ),
            ?assertEqual(1, Runs())
        end}
    ].

scenario(#{flags := Flags}, Transport, Scenario) ->
    Result = measured(Flags#{
        "transport" => Transport, "scenario" => Scenario
    }),
    #{ops := Ops, msgs := Messages, errors := Errors, lost := Lost} = Result,
    ?assert(Ops > 0),
    ?assert(Messages > 0),
    ?assertEqual(0, Errors),
    ?assertEqual(
        case Transport of
            "quic" -> <<"quic">>;
            "tcp" -> <<"qmux">>
        end,
        maps:get(transport, Result)
    ),
    case Scenario of
        "paced" ++ _ -> paced(Result);
        "unreliable-paced" -> paced(Result);
        "live" ++ _ -> live(Result);
        _ -> ?assertEqual(0, Lost)
    end,
    %% A run whose bulk call never moved would pass for paced.
    case lists:member(Scenario, ["paced-bulk", "paced-background"]) of
        true -> ?assert(maps:get(bulk_msgs, Result) > 0);
        false -> ?assertNot(maps:is_key(bulk_msgs, Result))
    end.

%% Each worker schedules RATE messages a second, so the window holds
%% DURATION * RATE of each worker's, give or take the one at its edge, every
%% one either delivered or lost.
paced(#{msgs := Messages, lost := Lost, rate := Rate}) ->
    ?assertEqual(float(?RATE), Rate),
    PerWorker = round(?DURATION * ?RATE),
    Scheduled = Messages + Lost,
    ?assert(Scheduled >= ?CONCURRENCY * (PerWorker - 1)),
    ?assert(Scheduled =< ?CONCURRENCY * (PerWorker + 1)).

%% A live worker's frames are its operations, and the result has no wire
%% bytes. Its messages arrived inside the window and its lost frames were due
%% inside it and never arrived, so they are distinct frames that were due
%% between the start of its call, after the start of the warmup, and the end
%% of the window: at most (WARMUP + DURATION) * RATE of each worker's, give
%% or take the one at the edge. There is no lower bound: a frame due inside
%% the window that arrives after it counts in neither, so a stall at the end
%% of the window takes its frames out of both. trevrpc_interop_live_tests
%% checks the counts exactly, with an injected clock.
live(#{ops := Ops, msgs := Messages, lost := Lost} = Result) ->
    ?assertEqual(Messages, Ops),
    Due = ?CONCURRENCY * (round((?WARMUP + ?DURATION) * ?RATE) + 1),
    ?assert(Messages + Lost =< Due),
    ?assert(Lost =< ?CONCURRENCY * (round(?DURATION * ?RATE) + 1)),
    ?assert(maps:get(p50, maps:get(latency_us, Result)) > 0),
    ?assertEqual(float(?RATE), maps:get(rate, Result)),
    ?assertNot(is_map_key(wire_bytes_per_msg, Result)).

options(#{flags := Flags}) ->
    [
        begin
            Result = measured(Flags#{
                "transport" => Transport,
                "scenario" => Scenario,
                "payload" => "records",
                "size" => "256",
                "compression" => "stream",
                "metadata-size" => "64",
                "connections" => "2",
                "min-quic-connections" => "2"
            }),
            ?assertMatch(
                #{
                    errors := 0,
                    payload := <<"records">>,
                    compression := <<"stream">>,
                    metadata_size := 64,
                    connections := 2
                },
                Result
            ),
            ?assert(maps:get(ops, Result) > 0)
        end
     || Transport <- ["quic", "tcp"], Scenario <- ["unary", "client-stream", "bidi"]
    ].

connection_metadata(#{flags := Flags}) ->
    [
        begin
            Result = measured(Flags#{
                "transport" => Transport,
                "scenario" => "unary",
                "metadata-size" => "1024",
                "metadata-scope" => "connection"
            }),
            ?assertMatch(
                #{errors := 0, metadata_size := 1024, metadata_scope := <<"connection">>}, Result
            ),
            ?assert(maps:get(ops, Result) > 0)
        end
     || Transport <- ["quic", "tcp"]
    ].

%% Every request keeps the rules of its rule set, which the server checks:
%% none fails.
validation(#{flags := Flags}) ->
    [
        begin
            Result = measured(Flags#{
                "transport" => Transport, "scenario" => Scenario, "validation" => Validation
            }),
            ?assertMatch(#{errors := 0, lost := 0}, Result),
            ?assertEqual(list_to_binary(Validation), maps:get(validation, Result)),
            ?assert(maps:get(ops, Result) > 0)
        end
     || Transport <- ["quic", "tcp"],
        Scenario <- ["validation-unary", "validation-client-stream"],
        Validation <- ["none", "standard", "cel"]
    ].

refusals(#{flags := Flags}) ->
    Refused = fun(Extra) ->
        ?assertThrow({usage, _}, trevrpc_interop_bench:bench(maps:merge(Flags, Extra)))
    end,
    Refused(#{"scenario" => "unary", "validation" => "standard"}),
    Refused(#{"scenario" => "validation-unary", "validation" => "nope"}),
    Refused(#{"scenario" => "server-stream", "compression" => "stream"}),
    Refused(#{"scenario" => "unary", "compression" => "dictionary"}),
    Refused(#{"scenario" => "nope"}),
    %% The live scenarios run the repeat payload without compression only,
    %% and their frames are at most 4 MiB.
    Refused(#{"scenario" => "live", "payload" => "records"}),
    Refused(#{"scenario" => "live-droppable", "compression" => "stream"}),
    Refused(#{"scenario" => "live", "size" => "4194305"}).

%% Without --slow-us and --timeline-ms the result has neither field.
extras_off(#{flags := Flags}) ->
    [
        begin
            Result = measured(Flags#{
                "transport" => "quic",
                "scenario" => Scenario,
                "slow-us" => "0",
                "timeline-ms" => "0"
            }),
            ?assertNot(is_map_key(slow, Result)),
            ?assertNot(is_map_key(timeline, Result))
        end
     || Scenario <- ["unary", "paced"]
    ].

%% Every call and message takes longer than a microsecond, and none takes
%% longer than a thousand seconds.
slow(#{flags := Flags}) ->
    [
        begin
            All = measured(Flags#{
                "transport" => "quic", "scenario" => Scenario, "slow-us" => "1"
            }),
            None = measured(Flags#{
                "transport" => "quic", "scenario" => Scenario, "slow-us" => "1000000000"
            }),
            ?assertEqual(maps:get(Counted, All), maps:get(slow, All)),
            ?assertEqual(0, maps:get(slow, None)),
            ?assertNot(is_map_key(timeline, All))
        end
     || {Scenario, Counted} <- [{"unary", ops}, {"server-stream", ops}, {"paced", msgs}]
    ].

%% The window of DURATION seconds holds ceil(DURATION * 1000 / N) buckets of N
%% milliseconds, and starts about when the bench was called, by the wall
%% clock, after the warmup.
timeline_buckets(#{flags := Flags}) ->
    lists:foreach(
        fun({BucketMs, Expected}) ->
            Before = erlang:system_time(microsecond),
            Result = measured(Flags#{
                "transport" => "quic",
                "scenario" => "unary",
                "timeline-ms" => integer_to_list(BucketMs)
            }),
            After = erlang:system_time(microsecond),
            #{timeline := #{start_unix_us := Start, bucket_ms := Bucket, msgs := Counts}} = Result,
            ?assertEqual(BucketMs, Bucket),
            ?assertEqual(Expected, length(Counts)),
            ?assert(lists:all(fun(Count) -> is_integer(Count) andalso Count >= 0 end, Counts)),
            %% The warmup is 0.1 s; the connection takes some time more.
            ?assert(Start >= Before + round(?WARMUP * 1000000)),
            ?assert(Start =< After - round(?DURATION * 1000000)),
            ?assertNot(is_map_key(slow, Result))
        end,
        [{100, 5}, {300, 2}, {500, 1}, {1000, 1}, {7, 72}]
    ).

%% The intervals add up to the window's messages: both count a message when
%% it moved inside the window. Paced messages cross the edges as many at a time
%% as are in flight there, which depends on how long the round trip and the
%% workers' scheduling take, and is unbounded on a loaded machine; but an
%% echo that arrives inside the window is of a message sent before its end,
%% so the timeline holds at most what the workers scheduled from the start
%% of the warmup to the end of the window. paced_tally_test/0 checks the
%% paced accounting exactly. How the messages spread over the intervals is
%% up to the scheduler too, so any interval may be empty.
timeline_messages(#{flags := Flags}) ->
    Scheduled = ?CONCURRENCY * (round((?WARMUP + ?DURATION) * ?RATE) + 1),
    [
        begin
            Result = measured(Flags#{
                "transport" => Transport,
                "scenario" => Scenario,
                "timeline-ms" => "100",
                "slow-us" => "1"
            }),
            #{msgs := Messages, timeline := #{msgs := Counts}} = Result,
            ?assertEqual(5, length(Counts)),
            {Low, High} =
                case Scenario of
                    "paced" -> {0, Scheduled};
                    _ -> {Messages, Messages}
                end,
            ?assertMatch(
                {_, _, Sum, L, H} when Sum >= L andalso Sum =< H,
                {Transport, Scenario, lists:sum(Counts), Low, High}
            )
        end
     || Transport <- ["quic", "tcp"], Scenario <- ["unary", "server-stream", "paced"]
    ].

%% A paced worker's tally on made-up timestamps, with a message every 10 ms
%% from 0 and a window from 100 ms to 200 ms in buckets of 50 ms. The window
%% counts the messages scheduled inside it, whenever their echoes arrive in
%% time; the timeline counts the echoes that arrive in time inside it,
%% whenever their messages were scheduled. The two differ by the messages in
%% flight at the window's edges, as many as the round trip and the worker's
%% delays hold, which is why the bench run above cannot bound the difference.
paced_tally_test() ->
    Ms = fun(N) -> N * 1000000 end,
    Window = #window{
        start = Ms(100),
        'end' = Ms(200),
        deadline = 0,
        start_unix_us = 0,
        slow_ns = Ms(20),
        bucket_ns = Ms(50)
    },
    Schedule = #{base => 0, interval => Ms(10), total => 26},
    %% Message number => {sent, echo arrived}, in ms.
    Messages = #{
        %% Before the window, echoed before it: in neither.
        8 => {80, 99},
        %% Before the window, echoed inside it: in the timeline only.
        9 => {90, 105},
        %% Inside the window and echoed inside it: in both.
        10 => {100, 101},
        %% Inside the window, sent late: its round trip runs from its send.
        14 => {141, 160},
        %% Echoed later than PACED_DEADLINE after its send: lost.
        15 => {150, 750},
        %% Echoed after the window, PACED_DEADLINE after its send: in the
        %% window only, and slow.
        17 => {170, 670},
        %% Inside the window, echoed after it: in the window only.
        19 => {195, 230},
        %% Scheduled at the window's end: in neither.
        20 => {200, 201}
    },
    %% 16 was sent and never echoed; 11, 12, 13 and 18 were never sent.
    Sent = maps:merge(
        #{16 => Ms(160)}, maps:map(fun(_, {At, _}) -> Ms(At) end, Messages)
    ),
    Echoed = maps:map(fun(_, {_, Arrived}) -> Ms(Arrived) end, Messages),
    Tally = trevrpc_interop_bench:paced_tally(
        Window, Schedule, Sent, Echoed, #tally{errors = 3, failures = #{<<"reset">> => 3}}
    ),
    ?assertEqual(4, Tally#tally.messages),
    ?assertEqual(6, Tally#tally.lost),
    ?assertEqual(3, Tally#tally.errors),
    ?assertEqual(#{<<"reset">> => 3}, Tally#tally.failures),
    ?assertEqual(lists:sort([Ms(1), Ms(19), Ms(500), Ms(35)]), lists:sort(Tally#tally.latencies)),
    ?assertEqual(2, Tally#tally.slow),
    ?assertEqual(#{0 => 2, 1 => 1}, Tally#tally.timeline).

%% loop/5 on a clock that moves only when an operation or the error backoff
%% waits on it, kept in the process dictionary, in nanoseconds.
-define(MS, 1000000).

fake_clock() ->
    put(fake_now, 0),
    #{now => fun() -> get(fake_now) end, sleep => fun(Ms) -> advance(Ms * ?MS) end}.

advance(Ns) ->
    put(fake_now, get(fake_now) + Ns).

window(StartMs, EndMs) ->
    #window{
        start = StartMs * ?MS,
        'end' = EndMs * ?MS,
        deadline = 0,
        start_unix_us = 0,
        slow_ns = 0,
        bucket_ns = 100 * ?MS
    }.

%% An operation that takes the time, then fails or carries two messages, as
%% its script of {milliseconds, ok | error} says, and after it 10 s each.
scripted(Script) ->
    put(script, Script),
    fun(State) ->
        {Ms, Outcome} =
            case get(script) of
                [] ->
                    {10000, ok};
                [Step | Rest] ->
                    put(script, Rest),
                    Step
            end,
        advance(Ms * ?MS),
        case Outcome of
            ok -> {ok, 2, 0, [], State};
            error -> {error, <<"scripted">>, State}
        end
    end.

%% An operation that moves `Count` messages one by one, 10 ms apart, noting
%% when each moved, then fails or succeeds, as its script says, and after it
%% succeeds.
streamed(Count, Script) ->
    put(streamed, Script),
    fun(State) ->
        Outcome =
            case get(streamed) of
                [] ->
                    ok;
                [Step | Rest] ->
                    put(streamed, Rest),
                    Step
            end,
        Moments = lists:foldl(
            fun(_, Acc) ->
                advance(10 * ?MS),
                [get(fake_now) | Acc]
            end,
            [],
            lists:seq(1, Count)
        ),
        case Outcome of
            ok -> {ok, Count, 0, Moments, State};
            error -> {error, <<"streamed">>, State}
        end
    end.

loop(Operation, Window) ->
    trevrpc_interop_bench:loop(
        Operation, #{call => undefined}, Window, #tally{}, fake_clock()
    ).

%% The window is [50, 250) ms. One operation straddles its start, two finish
%% inside it around a failure (with the failure's 1 ms backoff), and one
%% straddles its end: they finish 50, 80, 100, 151 and 351 ms into the window.
operations_that_finish_inside_the_window_count_test() ->
    Tally = loop(
        scripted([{100, ok}, {30, ok}, {20, error}, {50, ok}, {200, ok}]), window(50, 250)
    ),
    ?assertEqual([100 * ?MS, 30 * ?MS, 50 * ?MS], lists:reverse(Tally#tally.latencies)),
    ?assertEqual(6, Tally#tally.messages),
    ?assertEqual(1, Tally#tally.errors),
    ?assertEqual(#{<<"scripted">> => 1}, Tally#tally.failures),
    %% The first three finish in the first 100 ms bucket and the fourth in
    %% the second; the last ends after the window.
    ?assertEqual(#{0 => 4, 1 => 2}, Tally#tally.timeline).

%% Each operation moves 100 messages over a second, more than the window
%% [255, 555) ms holds, so none finishes inside it, but the 30 messages that
%% move inside it count, and the result has no latency.
messages_of_operations_longer_than_the_window_count_as_they_move_test() ->
    Window = window(255, 555),
    Tally = loop(streamed(100, []), Window),
    ?assertEqual([], Tally#tally.latencies),
    ?assertEqual(30, Tally#tally.messages),
    ?assertEqual(#{0 => 10, 1 => 10, 2 => 10}, Tally#tally.timeline),
    Config = trevrpc_interop_bench:config(#{
        "scenario" => "server-stream", "duration" => "0.3", "timeline-ms" => "100"
    }),
    {ok, Result} = trevrpc_interop_bench:summarize(Config, Window, quic, [Tally]),
    ?assertMatch(#{ops := 0, msgs := 30, timeline := #{msgs := [10, 10, 10]}}, Result),
    ?assertNot(is_map_key(latency_us, Result)).

%% The first operation moves its 10 messages inside the window [0, 210) ms
%% and fails; the second moves 10 more and succeeds, after the 1 ms backoff,
%% 201 ms in; the third moves its first after the window.
messages_of_a_failed_operation_do_not_count_test() ->
    Tally = loop(streamed(10, [error, ok]), window(0, 210)),
    ?assertEqual(1, Tally#tally.errors),
    ?assertEqual([100 * ?MS], Tally#tally.latencies),
    ?assertEqual(10, Tally#tally.messages).

%% Failures that end outside the window do not count: the one in the warmup
%% ends 20 ms in, before the window [50, 250) ms, the other inside it.
failures_count_inside_the_window_only_test() ->
    Tally = loop(scripted([{20, error}, {40, ok}, {20, error}]), window(50, 250)),
    ?assertEqual(1, Tally#tally.errors),
    ?assertEqual(#{<<"scripted">> => 1}, Tally#tally.failures).

%% The breakdown adds up every worker's failures by reason, most frequent
%% first, and a tie by reason.
failures_add_up_across_workers_test() ->
    ?assertEqual(
        [{<<"flow control error">>, 9}, {<<"connection closed">>, 2}, {<<"timed out">>, 2}],
        trevrpc_interop_bench:failures([
            #tally{failures = #{<<"timed out">> => 2, <<"flow control error">> => 5}},
            #tally{},
            #tally{failures = #{<<"flow control error">> => 4, <<"connection closed">> => 2}}
        ])
    ).

%% A reason names a status by its code and message, and a response by its
%% size, never by what it carried.
failure_test() ->
    Status = trevrpc_status:new(unavailable, <<"channel is reconnecting">>),
    ?assertEqual(
        <<"unavailable: channel is reconnecting">>,
        trevrpc_interop_bench:failure({error, Status})
    ),
    ?assertEqual(
        <<"unavailable: channel is reconnecting">>,
        trevrpc_interop_bench:failure({invalid, Status})
    ),
    ?assertEqual(
        <<"a response of 3 bytes that is not the echo">>,
        trevrpc_interop_bench:failure({ok, #{message => <<"abc">>}})
    ),
    ?assertEqual(
        <<"the call ended before its responses">>,
        trevrpc_interop_bench:failure({eof, #{}})
    ),
    ?assertEqual(<<"why">>, trevrpc_interop_bench:failure({error, <<"why">>})),
    ?assertEqual(<<"timeout">>, trevrpc_interop_bench:failure(timeout)).

%% The transport a bench reports and refuses to run on: every channel must
%% be on the one --transport pins, and a channel that is reconnecting counts
%% as a failed connect, which run.py retries.
connected_transport_test_() ->
    Connected = fun trevrpc_interop_bench:connected_transport/2,
    Message = fun({error, {Reason, Chars}}) -> {Reason, unicode:characters_to_list(Chars)} end,
    [
        ?_assertEqual({ok, quic}, Connected(quic, [quic, quic])),
        ?_assertEqual({ok, qmux}, Connected(tcp, [qmux])),
        ?_assertEqual(
            {unconnected, "could not connect: a channel lost its connection before the run"},
            Message(Connected(quic, [quic, none]))
        ),
        ?_assertEqual(
            {wrong_transport, "--transport quic connected over qmux"},
            Message(Connected(quic, [quic, qmux]))
        ),
        ?_assertEqual(
            {wrong_transport, "--transport tcp connected over quic"},
            Message(Connected(tcp, [quic]))
        )
    ].

%% The watcher logs a channel's changes of state and not its state when
%% subscribed, skips a channel it cannot subscribe to, and logs `unknown`
%% for the transport of a channel that does not answer.
watch_test() ->
    Self = self(),
    Log = fun(Line) -> Self ! {log, unicode:characters_to_binary(Line)} end,
    Channel = fake_channel(quic),
    {Dead, Monitor} = spawn_monitor(fun() -> ok end),
    receive
        {'DOWN', Monitor, process, Dead, _} -> ok
    end,
    Watcher = trevrpc_interop_bench:watch(
        [Channel, Dead], erlang:monotonic_time(nanosecond), Log
    ),
    ?assertEqual(<<"channel 2: not watched: it did not answer">>, next_log()),
    {Pid, _} = Watcher,
    Pid ! {trevrpc_channel, Channel, connecting},
    Pid ! {trevrpc_channel, Channel, {ready, 2}},
    Pid ! {trevrpc_channel, Channel, {ready, 2}},
    ?assertMatch(
        {match, _},
        re:run(next_log(), "^channel 1 at -?[0-9.]+ s: lost its connection, reconnecting$")
    ),
    ?assertMatch(
        {match, _},
        re:run(next_log(), "^channel 1 at -?[0-9.]+ s: ready over quic \\(generation 2\\)$")
    ),
    unlink(Channel),
    exit(Channel, kill),
    Pid ! {trevrpc_channel, Channel, connecting},
    Pid ! {trevrpc_channel, Channel, {ready, 3}},
    ?assertMatch({match, _}, re:run(next_log(), "lost its connection")),
    ?assertMatch({match, _}, re:run(next_log(), "ready over unknown \\(generation 3\\)$")),
    ok = trevrpc_interop_bench:unwatch(Watcher),
    receive
        {log, Extra} -> error({unexpected_log, Extra})
    after 0 -> ok
    end.

next_log() ->
    receive
        {log, Line} -> Line
    after 5000 -> error(no_log)
    end.

%% A channel that answers subscribe/1, with its state ready, and transport/1.
fake_channel(Transport) ->
    spawn_link(fun Loop() ->
        receive
            {'$gen_call', From, {subscribe, Pid}} ->
                Pid ! {trevrpc_channel, self(), {ready, 1}},
                gen_server:reply(From, ok),
                Loop();
            {'$gen_call', From, transport} ->
                gen_server:reply(From, Transport),
                Loop()
        end
    end).

%% The report counts every failure and lists the five most frequent reasons.
failure_report_test() ->
    Lines = fun(Failures) ->
        [unicode:characters_to_list(Line) || Line <- trevrpc_interop_bench:failure_report(Failures)]
    end,
    ?assertEqual([], Lines([])),
    ?assertEqual(
        ["4 operations failed:", "  3 x unavailable: channel is reconnecting", "  1 x b"],
        Lines([{<<"unavailable: channel is reconnecting">>, 3}, {<<"b">>, 1}])
    ),
    Six = [{integer_to_binary(N), 1} || N <- lists:seq(1, 6)],
    ?assertEqual(
        ["6 operations failed:" | ["  1 x " ++ integer_to_list(N) || N <- lists:seq(1, 5)]],
        Lines(Six)
    ).

no_operation_and_no_message_is_unmeasured_test() ->
    Config = trevrpc_interop_bench:config(#{"scenario" => "client-stream"}),
    ?assertMatch(
        {error, {unmeasured, _}},
        trevrpc_interop_bench:summarize(Config, window(0, 1000), quic, [#tally{errors = 3}])
    ).

extras_refusals(#{flags := Flags}) ->
    ?assertThrow(
        {usage, _},
        trevrpc_interop_bench:bench(Flags#{"scenario" => "unary", "slow-us" => "-1"})
    ),
    ?assertThrow(
        {usage, _},
        trevrpc_interop_bench:bench(Flags#{"scenario" => "unary", "timeline-ms" => "-5"})
    ),
    ?assertThrow(
        {usage, _},
        trevrpc_interop_bench:bench(Flags#{"scenario" => "unary", "timeline-ms" => "x"})
    ).

%% A live worker's tally, over the window [100, 300) ms, which starts at
%% 5_100_000 us by the wall clock (the milliseconds below are after 5_000_000
%% us): two calls, the first of which failed at 170 ms, at 100 frames a
%% second. Frame i is due i * 10 ms after its call's start, and arrives 2 ms
%% after.
live_tally_test() ->
    Window = (window(100, 300))#window{start_unix_us = 5100000, bucket_ns = 100 * ?MS},
    Config = trevrpc_interop_bench:config(#{
        "scenario" => "live", "rate" => "100", "duration" => "0.2", "slow-us" => "6000"
    }),
    Ms = 1000,
    Frame = fun(Index, StartMs) ->
        {5000000 + (StartMs + 10 * Index + 2) * Ms, Index, 5000000 + (StartMs + 10 * Index) * Ms}
    end,
    %% The first call started at 100 ms and delivered frames 0 to 5 (100 to
    %% 150 ms), not 6, which was due at 160 ms, before it failed at 170 ms.
    First = #{
        started_us => 5000000 + 100 * Ms,
        ended_us => 5000000 + 170 * Ms,
        arrivals => [Frame(I, 100) || I <- lists:seq(0, 5)]
    },
    %% The second started at 200 ms, and delivered frames 0, 1 and 3 of the
    %% 10 due before the window ended.
    Second = #{
        started_us => 5000000 + 200 * Ms,
        ended_us => undefined,
        arrivals => [Frame(I, 200) || I <- [0, 1, 3]]
    },
    Tally = trevrpc_interop_bench:live_tally(Config, Window, [First, Second], #tally{errors = 1}),
    %% 6 + 3 frames arrived inside the window.
    ?assertEqual(9, Tally#tally.messages),
    %% Frame 6 of the first call, and frames 2 and 4 to 9 of the second.
    ?assertEqual(1 + 7, Tally#tally.lost),
    ?assertEqual(1, Tally#tally.errors),
    %% One sample every ms from the first frame's arrival, at 102 ms, when
    %% the frame is 2 ms stale; a sample counts as slow above 6 ms.
    ?assertEqual(198, length(Tally#tally.latencies)),
    ?assertEqual(2 * ?MS, hd(Tally#tally.latencies)),
    ?assert(Tally#tally.slow > 0),
    %% The timeline counts the frames of each 100 ms bucket: 6 in the first
    %% (100 to 150 ms) and 3 in the second.
    ?assertEqual(#{0 => 6, 1 => 3}, Tally#tally.timeline).

%% A live result reports the frames that arrived as its operations, even
%% though its samples are staleness, and echoes the rate.
live_summary_test() ->
    Config = trevrpc_interop_bench:config(#{
        "scenario" => "live-droppable", "rate" => "100", "duration" => "1"
    }),
    Tally = #tally{latencies = [1000, 2000, 3000], messages = 7, lost = 2},
    {ok, Result} = trevrpc_interop_bench:summarize(Config, window(0, 1000), quic, [Tally]),
    ?assertMatch(#{ops := 7, msgs := 7, lost := 2, scenario := <<"live-droppable">>}, Result),
    ?assertMatch(#{latency_us := #{p50 := 2.0, p999 := 3.0}}, Result),
    ?assertEqual(100.0, maps:get(rate, Result)),
    ?assertNot(is_map_key(wire_bytes_per_msg, Result)),
    %% No frame arrived, but a sample exists: still a measurement.
    ?assertMatch(
        {ok, #{ops := 0, msgs := 0}},
        trevrpc_interop_bench:summarize(Config, window(0, 1000), quic, [
            #tally{latencies = [1000]}
        ])
    ),
    ?assertMatch(
        {error, {unmeasured, _}},
        trevrpc_interop_bench:summarize(Config, window(0, 1000), quic, [#tally{}])
    ).
