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
    "unreliable-paced"
]).
-define(CONCURRENCY, 2).
-define(RATE, 200).
-define(DURATION, 0.5).
-define(WARMUP, 0.1).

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
    #{
        server => Server,
        dir => Dir,
        flags => #{
            "addr" => "127.0.0.1:" ++ integer_to_list(Port),
            "tcp-addr" => "127.0.0.1:" ++ integer_to_list(TcpPort),
            "ca" => CertFile,
            "concurrency" => integer_to_list(?CONCURRENCY),
            "messages" => "5",
            "rate" => integer_to_list(?RATE),
            "duration" => float_to_list(?DURATION, [short]),
            "warmup" => float_to_list(?WARMUP, [short])
        }
    }.

cleanup(#{server := Server, dir := Dir}) ->
    ok = trevrpc_server:stop(Server),
    ok = file:del_dir_r(Dir).

scenario(#{flags := Flags}, Transport, Scenario) ->
    {ok, Result} = trevrpc_interop_bench:bench(Flags#{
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
        _ -> ?assertEqual(0, Lost)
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

options(#{flags := Flags}) ->
    [
        begin
            {ok, Result} = trevrpc_interop_bench:bench(Flags#{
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
            {ok, Result} = trevrpc_interop_bench:bench(Flags#{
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

refusals(#{flags := Flags}) ->
    Refused = fun(Extra) ->
        ?assertThrow({usage, _}, trevrpc_interop_bench:bench(maps:merge(Flags, Extra)))
    end,
    Refused(#{"scenario" => "validation-unary"}),
    Refused(#{"scenario" => "server-stream", "compression" => "stream"}),
    Refused(#{"scenario" => "unary", "compression" => "dictionary"}),
    Refused(#{"scenario" => "nope"}).

%% Without --slow-us and --timeline-ms the result has neither field.
extras_off(#{flags := Flags}) ->
    [
        begin
            {ok, Result} = trevrpc_interop_bench:bench(Flags#{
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
            {ok, All} = trevrpc_interop_bench:bench(Flags#{
                "transport" => "quic", "scenario" => Scenario, "slow-us" => "1"
            }),
            {ok, None} = trevrpc_interop_bench:bench(Flags#{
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
            {ok, Result} = trevrpc_interop_bench:bench(Flags#{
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

%% The intervals add up to the window's messages, give or take what crosses
%% its edges. A worker runs one operation at a time, so at most one of its
%% operations started before the window and finished inside it, which only
%% the timeline counts, and at most one finished exactly at its end, which
%% only the window counts. Paced messages cross the edges as many at a time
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
            {ok, Result} = trevrpc_interop_bench:bench(Flags#{
                "transport" => Transport,
                "scenario" => Scenario,
                "timeline-ms" => "100",
                "slow-us" => "1"
            }),
            #{msgs := Messages, timeline := #{msgs := Counts}} = Result,
            ?assertEqual(5, length(Counts)),
            %% A server-stream operation carries five messages (--messages).
            {Low, High} =
                case Scenario of
                    "unary" -> {Messages - ?CONCURRENCY, Messages + ?CONCURRENCY};
                    "server-stream" -> {Messages - ?CONCURRENCY * 5, Messages + ?CONCURRENCY * 5};
                    "paced" -> {0, Scheduled}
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
    Tally = trevrpc_interop_bench:paced_tally(Window, Schedule, Sent, Echoed, 3),
    ?assertEqual(4, Tally#tally.messages),
    ?assertEqual(6, Tally#tally.lost),
    ?assertEqual(3, Tally#tally.errors),
    ?assertEqual(lists:sort([Ms(1), Ms(19), Ms(500), Ms(35)]), lists:sort(Tally#tally.latencies)),
    ?assertEqual(2, Tally#tally.slow),
    ?assertEqual(#{0 => 2, 1 => 1}, Tally#tally.timeline).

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
