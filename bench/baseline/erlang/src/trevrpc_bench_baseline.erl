-module(trevrpc_bench_baseline).
-moduledoc """
The grpcbox baseline of TrevRPC's load benchmarks; see README.md.

```text
trevrpc-bench-baseline-erlang server --cert <pem> --key <pem> [--host 127.0.0.1] [--port 0]
trevrpc-bench-baseline-erlang bench  --addr <host:port> --ca <pem> [--server-name localhost]
                                     [--transport grpc] --scenario <name> [--size N]
                                     [--concurrency N] [--duration S] [--warmup S]
                                     [--messages N] [--metadata-size N]
                                     [--payload repeat|records] [--compression none|gzip]
                                     [--slow-us N] [--timeline-ms N] [--tcp-addr <ignored>]
```

The `server` subcommand serves `trevrpc.interop.v1.Echo` over gRPC with
grpcbox (see `m:trevrpc_bench_baseline_server`), and the `bench`
subcommand is the load client of bench/baseline/README.md, on a grpcbox
channel (see `m:trevrpc_bench_baseline_bench`).
""".

-export([main/0, flags/2]).

-define(USAGE, "usage: trevrpc-bench-baseline-erlang server|bench [--flag value]...").

-doc "Runs the command line after `-extra`, and halts with its status.".
-spec main() -> no_return().
main() ->
    %% Diagnostics go to stderr; stdout carries only the contract's lines.
    _ = logger:remove_handler(default),
    ok = logger:add_handler(default, logger_std_h, #{config => #{type => standard_error}}),
    halt(
        try
            run(init:get_plain_arguments())
        catch
            throw:{usage, Message} ->
                io:format(standard_error, "trevrpc-bench-baseline-erlang: ~ts~n", [Message]),
                2;
            throw:{error, Message} ->
                io:format(standard_error, "trevrpc-bench-baseline-erlang: ~ts~n", [Message]),
                1;
            Class:Reason:Stack ->
                io:format(standard_error, "trevrpc-bench-baseline-erlang: ~p~n", [
                    {Class, Reason, Stack}
                ]),
                1
        end
    ).

run(["server" | Args]) ->
    trevrpc_bench_baseline_server:run(flags(Args, trevrpc_bench_baseline_server:flags()));
run(["bench" | Args]) ->
    trevrpc_bench_baseline_bench:run(flags(Args, trevrpc_bench_baseline_bench:flags()));
run(_) ->
    throw({usage, ?USAGE}).

-doc """
The `--name value` pairs of `Args`, by name, refusing a flag not in
`Allowed`, a flag without a value and a positional argument.
""".
-spec flags([string()], [string()]) -> #{string() => string()}.
flags(Args, Allowed) ->
    flags(Args, Allowed, #{}).

flags([], _Allowed, Acc) ->
    Acc;
flags(["--" ++ Name, Value | Rest], Allowed, Acc) ->
    case lists:member(Name, Allowed) of
        true -> flags(Rest, Allowed, Acc#{Name => Value});
        false -> throw({usage, "unknown flag --" ++ Name})
    end;
flags(["--" ++ Name], _Allowed, _Acc) ->
    throw({usage, "flag --" ++ Name ++ " needs a value"});
flags([Arg | _], _Allowed, _Acc) ->
    throw({usage, "unexpected argument " ++ Arg}).
