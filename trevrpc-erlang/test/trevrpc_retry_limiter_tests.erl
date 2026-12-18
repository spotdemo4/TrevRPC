-module(trevrpc_retry_limiter_tests).

-include_lib("eunit/include/eunit.hrl").

-define(MS, 1000000).

%% A clock that the test moves, in nanoseconds.
clock() ->
    Time = atomics:new(1, [{signed, true}]),
    atomics:put(Time, 1, -5000 * ?MS),
    {Time, fun() -> atomics:get(Time, 1) end}.

advance(Time, Nanoseconds) ->
    atomics:add(Time, 1, Nanoseconds).

attempts(Limiter, Count) ->
    [trevrpc_retry_limiter:should_retry(Limiter) || _ <- lists:seq(1, Count)].

%% A second's worth of attempts goes through, the one past it is asked to
%% validate, and the bucket refills over time, in steps of a token.
burst_then_retry_test() ->
    {Time, Clock} = clock(),
    Limiter = trevrpc_retry_limiter:new(2, Clock),
    ?assertEqual([false, false, true, true], attempts(Limiter, 4)),
    advance(Time, 400 * ?MS),
    ?assertEqual([true], attempts(Limiter, 1)),
    advance(Time, 100 * ?MS),
    ?assertEqual([false, true], attempts(Limiter, 2)),
    advance(Time, 1000 * ?MS),
    ?assertEqual([false, false, true], attempts(Limiter, 3)).

%% Quiet time refills the bucket up to a second's worth, not more.
refill_is_capped_test() ->
    {Time, Clock} = clock(),
    Limiter = trevrpc_retry_limiter:new(3, Clock),
    ?assertEqual([false, false, false, true], attempts(Limiter, 4)),
    advance(Time, 3600 * 1000 * ?MS),
    ?assertEqual([false, false, false, true], attempts(Limiter, 4)).

%% A rate of 1 lets one attempt through each second.
one_a_second_test() ->
    {Time, Clock} = clock(),
    Limiter = trevrpc_retry_limiter:new(1, Clock),
    ?assertEqual([false, true], attempts(Limiter, 2)),
    advance(Time, 999 * ?MS),
    ?assertEqual([true], attempts(Limiter, 1)),
    advance(Time, 1 * ?MS),
    ?assertEqual([false, true], attempts(Limiter, 2)).

%% An attempt that is asked to validate does not spend a token, so a flood
%% does not push back the time the next honest attempt gets through.
retries_cost_nothing_test() ->
    {Time, Clock} = clock(),
    Limiter = trevrpc_retry_limiter:new(1, Clock),
    ?assertEqual([false], attempts(Limiter, 1)),
    ?assertEqual(lists:duplicate(1000, true), attempts(Limiter, 1000)),
    advance(Time, 1000 * ?MS),
    ?assertEqual([false], attempts(Limiter, 1)).

%% A rate is from 1 to a billion a second: past that an attempt would cost
%% less than a nanosecond and the bucket would hold more than a second's
%% worth.
rates_are_bounded_test() ->
    ?assert(trevrpc_retry_limiter:valid_rate(1)),
    ?assert(trevrpc_retry_limiter:valid_rate(1000000000)),
    [
        ?assertNot(trevrpc_retry_limiter:valid_rate(Rate))
     || Rate <- [0, -1, 1000000001, 1.0, infinity, <<"1">>]
    ],
    {_Time, Clock} = clock(),
    ?assertError(function_clause, trevrpc_retry_limiter:new(1000000001, Clock)),
    %% At the top of the range an attempt costs a nanosecond, and a second's
    %% worth is a billion of them.
    Limiter = trevrpc_retry_limiter:new(1000000000, Clock),
    ?assertEqual([false, false, false], attempts(Limiter, 3)).

%% The function erlang_quic calls ignores the address.
decision_test() ->
    {_Time, Clock} = clock(),
    Decide = trevrpc_retry_limiter:decision(trevrpc_retry_limiter:new(1, Clock)),
    ?assertEqual(false, Decide({{127, 0, 0, 1}, 4433})),
    ?assertEqual(true, Decide({{127, 0, 0, 1}, 4433})),
    ?assertEqual(true, Decide({{10, 0, 0, 1}, 5000})).

%% Listeners call the function from processes of their own: the bucket
%% lets exactly its burst through whatever the interleaving.
shared_by_processes_test() ->
    {_Time, Clock} = clock(),
    Limiter = trevrpc_retry_limiter:new(1000, Clock),
    Self = self(),
    Workers = [
        spawn_link(fun() -> Self ! {self(), attempts(Limiter, 500)} end)
     || _ <- lists:seq(1, 8)
    ],
    Passed = lists:sum([
        receive
            {Worker, Results} -> length([R || R <- Results, R =:= false])
        end
     || Worker <- Workers
    ]),
    ?assertEqual(1000, Passed).
