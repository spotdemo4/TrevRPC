-module(trevrpc_bench_baseline_tests).
-moduledoc """
The smoke tests: a server in the test VM, and the bench client as the
benchmark runs it, in a VM of its own, against it.
""".

-include_lib("eunit/include/eunit.hrl").

%% bench/payload.py's GOLDEN_SHA256: the SHA-256 of the messages of sizes 64,
%% 256, 1024 and 4096, in that order, from worker 0's seed.
-define(GOLDEN, <<"1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98">>).

records_match_the_reference_test() ->
    Payload = trevrpc_bench_baseline_payload:new(records, 0, 0),
    {Messages, _} = lists:mapfoldl(
        fun(Size, P) ->
            {Message, Next} = trevrpc_bench_baseline_payload:next(P, Size),
            ?assertEqual(Size, byte_size(Message)),
            {Message, Next}
        end,
        Payload,
        [64, 256, 1024, 4096]
    ),
    ?assertEqual(?GOLDEN, binary:encode_hex(crypto:hash(sha256, Messages), lowercase)).

config_refuses_what_grpcbox_lacks_test() ->
    Flags = #{"addr" => "127.0.0.1:1", "ca" => "ca.pem", "scenario" => "unary"},
    ?assertThrow({usage, _}, trevrpc_bench_baseline_bench:config(Flags#{"compression" => "zstd"})),
    ?assertThrow({usage, _}, trevrpc_bench_baseline_bench:config(Flags#{"transport" => "connect"})),
    ?assertThrow(
        {usage, _},
        trevrpc_bench_baseline_bench:config(Flags#{
            "scenario" => "server-stream", "compression" => "gzip"
        })
    ),
    ?assertThrow({usage, _}, trevrpc_bench_baseline_bench:config(Flags#{"scenario" => "paced"})).

smoke_test_() ->
    {setup, fun start/0, fun stop/1, fun(Server) ->
        {timeout, 120,
            [
                ?_test(scenario(Server, Scenario, []))
             || Scenario <- ["unary", "server-stream", "client-stream", "bidi"]
            ] ++
                [
                    ?_test(
                        scenario(Server, Scenario, [
                            "--payload",
                            "records",
                            "--compression",
                            "gzip",
                            "--metadata-size",
                            "64",
                            "--slow-us",
                            "1",
                            "--timeline-ms",
                            "100"
                        ])
                    )
                 || Scenario <- ["unary", "client-stream", "bidi"]
                ] ++
                [?_test(unconnected(Server))]}
    end}.

%% Runs a scenario briefly and checks its JSON line.
scenario(#{addr := Addr, ca := Ca}, Scenario, Extra) ->
    {0, Output} = bench(
        [
            "--addr",
            Addr,
            "--ca",
            Ca,
            "--scenario",
            Scenario,
            "--duration",
            "0.5",
            "--warmup",
            "0.2",
            "--concurrency",
            "2",
            "--messages",
            "5",
            "--size",
            "256"
        ] ++ Extra
    ),
    Result = json:decode(Output),
    ?assertMatch(
        #{
            <<"transport">> := <<"grpc">>,
            <<"errors">> := 0,
            <<"latency_us">> := #{<<"p50">> := _, <<"p99">> := _},
            <<"size">> := 256,
            <<"concurrency">> := 2
        },
        Result
    ),
    ?assertEqual(list_to_binary(Scenario), maps:get(<<"scenario">>, Result)),
    ?assert(maps:get(<<"ops">>, Result) > 0),
    ?assert(maps:get(<<"msgs">>, Result) >= maps:get(<<"ops">>, Result)),
    ?assert(maps:get(<<"wire_bytes_per_msg">>, Result) > 0),
    case lists:member("--timeline-ms", Extra) of
        true ->
            #{<<"timeline">> := #{<<"bucket_ms">> := 100, <<"msgs">> := Buckets}} = Result,
            ?assertEqual(5, length(Buckets)),
            ?assertEqual(maps:get(<<"msgs">>, Result), lists:sum(Buckets)),
            ?assertEqual(maps:get(<<"ops">>, Result), maps:get(<<"slow">>, Result));
        false ->
            ?assertNot(maps:is_key(<<"timeline">>, Result))
    end.

%% A client that cannot connect says so, as run.py retries it on.
unconnected(#{ca := Ca}) ->
    {Status, _} = bench(["--addr", "127.0.0.1:1", "--ca", Ca, "--scenario", "unary"]),
    ?assertEqual(1, Status).

%% Runs `bench Args` in a VM of its own with this one's code path, returning
%% its exit status and stdout; its stderr is this VM's.
bench(Args) ->
    Erl = os:find_executable("erl"),
    Paths = [Path || Path <- code:get_path(), not lists:prefix(code:root_dir(), Path)],
    Port = open_port({spawn_executable, Erl}, [
        {args,
            ["-noshell"] ++ lists:append([["-pa", Path] || Path <- Paths]) ++
                ["-s", "trevrpc_bench_baseline", "main", "-extra", "bench" | Args]},
        exit_status,
        binary
    ]),
    collect(Port, []).

collect(Port, Acc) ->
    receive
        {Port, {data, Data}} -> collect(Port, [Data | Acc]);
        {Port, {exit_status, Status}} -> {Status, iolist_to_binary(lists:reverse(Acc))}
    after 60000 -> error(timeout)
    end.

%% A CA and a certificate for localhost it signed, and the server with them.
start() ->
    Dir = string:trim(os:cmd("mktemp -d")),
    #{server_config := ServerConfig} = public_key:pkix_test_data(#{
        server_chain => #{
            root => [{key, {namedCurve, secp256r1}}, {digest, sha256}],
            peer => [
                {key, {namedCurve, secp256r1}},
                {digest, sha256},
                {extensions, [{'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}]}]}
            ]
        },
        client_chain => #{
            root => [{key, {namedCurve, secp256r1}}],
            peer => [{key, {namedCurve, secp256r1}}]
        }
    }),
    Cert = proplists:get_value(cert, ServerConfig),
    {'ECPrivateKey', Key} = proplists:get_value(key, ServerConfig),
    CaCerts = proplists:get_value(cacerts, ServerConfig),
    CertFile = filename:join(Dir, "cert.pem"),
    KeyFile = filename:join(Dir, "key.pem"),
    CaFile = filename:join(Dir, "ca.pem"),
    ok = file:write_file(CertFile, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])),
    ok = file:write_file(KeyFile, public_key:pem_encode([{'ECPrivateKey', Key, not_encrypted}])),
    ok = file:write_file(
        CaFile, public_key:pem_encode([{'Certificate', Der, not_encrypted} || Der <- CaCerts])
    ),
    {ok, Server} = trevrpc_bench_baseline_server:start(#{"cert" => CertFile, "key" => KeyFile}),
    unlink(Server),
    Port = trevrpc_bench_baseline_server:port(Server),
    #{server => Server, dir => Dir, ca => CaFile, addr => "127.0.0.1:" ++ integer_to_list(Port)}.

stop(#{server := Server, dir := Dir}) ->
    Monitor = monitor(process, Server),
    exit(Server, shutdown),
    receive
        {'DOWN', Monitor, process, Server, _} -> ok
    end,
    ok = file:del_dir_r(Dir).
