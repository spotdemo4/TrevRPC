%% The rate-limit interceptor: its buckets, how it names clients, how it
%% bounds its table, and its options. The hooks tests check a rejected call
%% over the network.
-module(trevrpc_rate_limit_tests).

-include_lib("eunit/include/eunit.hrl").

-define(LOGIN, <<"/example.auth.Auth/Login">>).
-define(SEARCH, <<"/example.search.Search/Query">>).
-define(OTHER, <<"/example.search.Search/Other">>).
-define(SECOND, 1000000000).
-define(MILLISECOND, 1000000).

%%% Helpers

%% A settable clock, in nanoseconds, and the option that reads it.
clock() ->
    Clock = atomics:new(1, [{signed, true}]),
    {Clock, fun() -> atomics:get(Clock, 1) end}.

advance(Clock, Nanos) ->
    atomics:add(Clock, 1, Nanos).

%% Starts a limiter with Options, linked to the test, and returns its
%% interceptor with the limiter.
limiter(Options) ->
    {ok, Pid} = trevrpc_rate_limit:start_link(Options),
    {trevrpc_rate_limit:interceptor(Pid), Pid}.

%% Runs Interceptor for a call to Method from Address, an IP address, or
%% `undefined` for an unknown one.
call(Interceptor, Method, Address) ->
    call(Interceptor, Method, Address, #{}).

call(Interceptor, Method, Address, Extra) ->
    {Service, Name} = trevrpc_wire:method_names(Method),
    Peer =
        case Address of
            undefined -> undefined;
            _ -> {Address, 4433}
        end,
    Base = #{
        method => Method,
        service => Service,
        method_name => Name,
        kind => unary,
        metadata => #{},
        peer => Peer,
        deadline => infinity,
        context => #{}
    },
    Interceptor(maps:merge(Base, Extra)).

allowed(Interceptor, Method, Address, Calls) ->
    [?assertEqual(ok, call(Interceptor, Method, Address)) || _ <- lists:seq(1, Calls)],
    ok.

%% The next call fails with `resource_exhausted` and says to retry after
%% Delay milliseconds.
rejected(Interceptor, Method, Address, Delay) ->
    {error, Status} = call(Interceptor, Method, Address),
    ?assertEqual(resource_exhausted, trevrpc_status:code(Status)),
    ?assertEqual({ok, Delay}, trevrpc_status:retry_delay(Status)).

%%% Buckets

burst_then_refill_test() ->
    {Clock, Now} = clock(),
    %% One token every second, up to three.
    {Limit, _} = limiter(#{default => #{requests => 3, window => 3000}, clock => Now}),
    A = {192, 0, 2, 1},
    allowed(Limit, ?SEARCH, A, 3),
    rejected(Limit, ?SEARCH, A, 1000),

    %% A rejection does not spend anything, and the delay shrinks as time
    %% passes.
    advance(Clock, 400 * ?MILLISECOND),
    rejected(Limit, ?SEARCH, A, 600),
    advance(Clock, 600 * ?MILLISECOND),
    allowed(Limit, ?SEARCH, A, 1),
    rejected(Limit, ?SEARCH, A, 1000),

    %% Two tokens refill in two seconds.
    advance(Clock, 2 * ?SECOND),
    allowed(Limit, ?SEARCH, A, 2),
    rejected(Limit, ?SEARCH, A, 1000),

    %% An idle client gets the burst again, and no more.
    advance(Clock, 3600 * ?SECOND),
    allowed(Limit, ?SEARCH, A, 3),
    rejected(Limit, ?SEARCH, A, 1000).

retry_delay_rounds_up_test() ->
    {Clock, Now} = clock(),
    %% One token every 333,333,333 ns.
    {Limit, _} = limiter(#{default => #{requests => 3, window => 1000}, clock => Now}),
    A = {192, 0, 2, 1},
    allowed(Limit, ?SEARCH, A, 3),
    rejected(Limit, ?SEARCH, A, 334),
    %% Waiting for the delay is always enough.
    advance(Clock, 334 * ?MILLISECOND),
    allowed(Limit, ?SEARCH, A, 1).

rejection_test() ->
    {_, Now} = clock(),
    {Limit, _} = limiter(#{
        policies => #{
            ?LOGIN => #{requests => 1, window => 60000}, ?SEARCH => #{requests => 1, window => 1500}
        },
        clock => Now
    }),
    ok = call(Limit, ?LOGIN, {192, 0, 2, 1}),
    {error, Status} = call(Limit, ?LOGIN, {192, 0, 2, 1}),
    ?assertMatch(
        #{
            code := resource_exhausted,
            message := <<"rate limit exceeded: 1 requests per 60s">>,
            details := [#{type := <<"google.rpc.RetryInfo">>}]
        },
        Status
    ),
    ?assertEqual({ok, 60000}, trevrpc_status:retry_delay(Status)),
    ok = call(Limit, ?SEARCH, {192, 0, 2, 1}),
    ?assertMatch(
        {error, #{message := <<"rate limit exceeded: 1 requests per 1500ms">>}},
        call(Limit, ?SEARCH, {192, 0, 2, 1})
    ).

policies_and_default_test() ->
    {_, Now} = clock(),
    {Limit, _} = limiter(#{
        policies => #{?LOGIN => #{requests => 1, window => 60000}},
        default => #{requests => 2, window => 1000},
        clock => Now
    }),
    A = {192, 0, 2, 1},
    allowed(Limit, ?LOGIN, A, 1),
    rejected(Limit, ?LOGIN, A, 60000),
    %% Every method without a policy has a bucket of its own.
    allowed(Limit, ?SEARCH, A, 2),
    rejected(Limit, ?SEARCH, A, 500),
    allowed(Limit, ?OTHER, A, 2),
    rejected(Limit, ?OTHER, A, 500).

unlimited_without_default_test() ->
    {_, Now} = clock(),
    {Limit, Pid} = limiter(#{
        policies => #{?LOGIN => #{requests => 1, window => 60000}}, clock => Now
    }),
    allowed(Limit, ?SEARCH, {192, 0, 2, 1}, 1000),
    %% They have no buckets.
    ?assertEqual(0, buckets(Pid)).

%%% Clients

ipv4_by_address_test() ->
    {_, Now} = clock(),
    {Limit, _} = limiter(#{default => #{requests => 1, window => 1000}, clock => Now}),
    allowed(Limit, ?SEARCH, {192, 0, 2, 1}, 1),
    rejected(Limit, ?SEARCH, {192, 0, 2, 1}, 1000),
    allowed(Limit, ?SEARCH, {192, 0, 2, 2}, 1),
    %% An IPv4-mapped IPv6 address is the IPv4 address.
    rejected(Limit, ?SEARCH, {0, 0, 0, 0, 0, 16#ffff, 16#c000, 16#0201}, 1000).

ipv6_by_prefix_test() ->
    {_, Now} = clock(),
    {Limit, _} = limiter(#{default => #{requests => 1, window => 1000}, clock => Now}),
    allowed(Limit, ?SEARCH, {16#2001, 16#db8, 1, 2, 0, 0, 0, 1}, 1),
    %% Another address in the same /64.
    rejected(Limit, ?SEARCH, {16#2001, 16#db8, 1, 2, 16#ffff, 1, 2, 3}, 1000),
    %% Another /64.
    allowed(Limit, ?SEARCH, {16#2001, 16#db8, 1, 3, 0, 0, 0, 1}, 1).

ipv6_prefix_option_test() ->
    {_, Now} = clock(),
    {Limit, _} = limiter(#{
        default => #{requests => 1, window => 1000}, ipv6_prefix => 48, clock => Now
    }),
    allowed(Limit, ?SEARCH, {16#2001, 16#db8, 1, 2, 0, 0, 0, 1}, 1),
    rejected(Limit, ?SEARCH, {16#2001, 16#db8, 1, 3, 0, 0, 0, 1}, 1000),
    allowed(Limit, ?SEARCH, {16#2001, 16#db8, 2, 2, 0, 0, 0, 1}, 1),
    %% Every bit of a /128.
    {Single, _} = limiter(#{
        default => #{requests => 1, window => 1000}, ipv6_prefix => 128, clock => Now
    }),
    allowed(Single, ?SEARCH, {16#2001, 16#db8, 1, 2, 0, 0, 0, 1}, 1),
    allowed(Single, ?SEARCH, {16#2001, 16#db8, 1, 2, 0, 0, 0, 2}, 1),
    rejected(Single, ?SEARCH, {16#2001, 16#db8, 1, 2, 0, 0, 0, 2}, 1000).

unknown_address_test() ->
    {_, Now} = clock(),
    {Limit, _} = limiter(#{default => #{requests => 1, window => 1000}, clock => Now}),
    allowed(Limit, ?SEARCH, undefined, 1),
    rejected(Limit, ?SEARCH, undefined, 1000),
    %% One bucket per method.
    allowed(Limit, ?OTHER, undefined, 1).

key_test() ->
    {_, Now} = clock(),
    Key = fun(#{context := Context}) -> maps:get(user, Context, <<"anonymous">>) end,
    {Limit, _} = limiter(#{default => #{requests => 1, window => 1000}, key => Key, clock => Now}),
    Alice = #{context => #{user => <<"alice">>}},
    Bob = #{context => #{user => <<"bob">>}},
    ?assertEqual(ok, call(Limit, ?SEARCH, {192, 0, 2, 1}, Alice)),
    %% Alice from elsewhere is still Alice.
    ?assertMatch({error, _}, call(Limit, ?SEARCH, {192, 0, 2, 2}, Alice)),
    %% Bob from Alice's address is not.
    ?assertEqual(ok, call(Limit, ?SEARCH, {192, 0, 2, 1}, Bob)),
    %% Any term names a client.
    {Terms, _} = limiter(#{
        default => #{requests => 1, window => 1000},
        key => fun(#{context := #{user := User}}) -> {user, User} end,
        clock => Now
    }),
    ?assertEqual(ok, call(Terms, ?SEARCH, undefined, #{context => #{user => 7}})),
    ?assertMatch({error, _}, call(Terms, ?SEARCH, undefined, #{context => #{user => 7}})),
    ?assertEqual(ok, call(Terms, ?SEARCH, undefined, #{context => #{user => 8}})).

%% A bucket's key holds no part of a larger binary, such as the REQUEST
%% frame a call's method and metadata came in, however deep in the key.
%% ETS copies the parts of up to 64 bytes itself, so these are longer.
keys_copied_test() ->
    {_, Now} = clock(),
    Frame = binary:copy(<<"x">>, 100000),
    Part = binary:part(Frame, 10, 100),
    Path = <<"/example.search.v1.SearchServiceWithALongName/QueryEverythingEverywhereAtOnce">>,
    Method = <<Frame/binary, Path/binary>>,
    Sub = binary:part(Method, byte_size(Frame), byte_size(Path)),
    Keys = [Part, {user, Part}, [Part, {Part}], #{Part => Part}],
    [
        begin
            {Limit, Pid} = limiter(#{
                default => #{requests => 2, window => 1000}, key => fun(_) -> Key end, clock => Now
            }),
            ok = call(Limit, Sub, undefined),
            [{{StoredPath, Stored}, _, _}] = [
                Row
             || Row <- ets:tab2list(element(2, sys:get_state(Pid))), tuple_size(Row) =:= 3
            ],
            ?assertEqual({Path, Key}, {StoredPath, Stored}),
            [
                ?assertEqual(byte_size(B), binary:referenced_byte_size(B))
             || B <- binaries({StoredPath, Stored})
            ]
        end
     || Key <- Keys
    ].

binaries(Binary) when is_binary(Binary) -> [Binary];
binaries(Tuple) when is_tuple(Tuple) -> binaries(tuple_to_list(Tuple));
binaries(List) when is_list(List) -> lists:append([binaries(Term) || Term <- List]);
binaries(Map) when is_map(Map) -> binaries(maps:to_list(Map));
binaries(_Term) -> [].

%%% The table

%% The buckets the limiter holds, once it has made room if a call asked it
%% to: a call sends that request before it returns, so the reply to a
%% request made after it comes after the room is made. The table is the
%% first field of the limiter's state.
buckets(Limiter) ->
    ets:info(element(2, sys:get_state(Limiter)), size) - 1.

bounded_test_() ->
    [
        {integer_to_list(Max), fun() -> bounded(Max) end}
     || Max <- [1, 2, 10, 100, 1000]
    ].

bounded(Max) ->
    {_, Now} = clock(),
    {Limit, Pid} = limiter(#{
        default => #{requests => 2, window => 1000}, max_buckets => Max, clock => Now
    }),
    %% Each client spends a token, so no bucket is full and every one that
    %% goes forgets something.
    lists:foreach(
        fun(I) ->
            ok = call(Limit, ?SEARCH, {10, I bsr 16, (I bsr 8) band 255, I band 255}),
            ?assert(buckets(Pid) =< Max)
        end,
        lists:seq(1, 3 * Max + 5)
    ).

fullest_make_room_test() ->
    {Clock, Now} = clock(),
    {Limit, Pid} = limiter(#{
        default => #{requests => 10, window => 10000}, max_buckets => 10, clock => Now
    }),
    %% Ten clients, the first having spent all ten tokens, the others one.
    Busy = {192, 0, 2, 0},
    allowed(Limit, ?SEARCH, Busy, 10),
    [ok = call(Limit, ?SEARCH, {192, 0, 2, I}) || I <- lists:seq(1, 9)],
    ?assertEqual(10, buckets(Pid)),
    %% A new client: as no bucket is full, those closest to full go, down
    %% to nine tenths of the bound, which are two of the clients that spent
    %% one token.
    advance(Clock, ?MILLISECOND),
    ok = call(Limit, ?SEARCH, {192, 0, 2, 100}),
    ?assertEqual(9, buckets(Pid)),
    %% The busy client's bucket is still empty.
    rejected(Limit, ?SEARCH, Busy, 999),

    %% Once the others refill, they are dropped first, which forgets
    %% nothing, and the busy client keeps what it spent: one token and a
    %% half refilled, not ten.
    advance(Clock, 1500 * ?MILLISECOND),
    [ok = call(Limit, ?SEARCH, {192, 0, 3, I}) || I <- lists:seq(1, 2)],
    ?assertEqual(3, buckets(Pid)),
    allowed(Limit, ?SEARCH, Busy, 1),
    rejected(Limit, ?SEARCH, Busy, 499).

concurrent_test() ->
    %% A clock that stands still: exactly the bucket's tokens go to the
    %% callers, however their calls interleave.
    {_, Now} = clock(),
    {Limit, _} = limiter(#{default => #{requests => 100, window => 1000}, clock => Now}),
    Test = self(),
    Callers = [
        spawn_link(fun() ->
            Results = [call(Limit, ?SEARCH, {192, 0, 2, 1}) || _ <- lists:seq(1, 50)],
            Test ! {self(), length([ok || ok <- Results])}
        end)
     || _ <- lists:seq(1, 8)
    ],
    Allowed = lists:sum([
        receive
            {Caller, Count} -> Count
        end
     || Caller <- Callers
    ]),
    ?assertEqual(100, Allowed).

concurrent_eviction_test() ->
    {_, Now} = clock(),
    {Limit, Pid} = limiter(#{
        default => #{requests => 1, window => 1000}, max_buckets => 50, clock => Now
    }),
    Test = self(),
    Callers = [
        spawn_link(fun() ->
            [ok = call(Limit, ?SEARCH, {10, N, I bsr 8, I band 255}) || I <- lists:seq(1, 500)],
            Test ! {self(), done}
        end)
     || N <- lists:seq(1, 8)
    ],
    [
        receive
            {Caller, done} -> ok
        end
     || Caller <- Callers
    ],
    %% Once the limiter got to them, the bound holds again. A sweep that the
    %% callers outran asks for another as it ends, which the call below
    %% doesn't ask for while that one is pending: waiting for the limiter
    %% first lets buckets/1 wait for the sweep it asks for.
    _ = sys:get_state(Pid),
    _ = call(Limit, ?SEARCH, {10, 9, 9, 9}),
    ?assert(buckets(Pid) =< 50).

named_restart_test() ->
    process_flag(trap_exit, true),
    {_, Now} = clock(),
    Options = #{default => #{requests => 1, window => 1000}, clock => Now},
    {ok, Pid} = trevrpc_rate_limit:start_link(trevrpc_rate_limit_named, Options),
    Limit = trevrpc_rate_limit:interceptor(trevrpc_rate_limit_named),
    allowed(Limit, ?SEARCH, {192, 0, 2, 1}, 1),
    rejected(Limit, ?SEARCH, {192, 0, 2, 1}, 1000),
    %% A restarted limiter starts with empty buckets, under the same
    %% interceptor.
    exit(Pid, kill),
    receive
        {'EXIT', Pid, killed} -> ok
    end,
    gone(trevrpc_rate_limit_named),
    {ok, Again} = trevrpc_rate_limit:start_link(trevrpc_rate_limit_named, Options),
    allowed(Limit, ?SEARCH, {192, 0, 2, 1}, 1),
    rejected(Limit, ?SEARCH, {192, 0, 2, 1}, 1000),
    ok = trevrpc_rate_limit:stop(Again),
    process_flag(trap_exit, false).

%% Waits until the limiter's name and table are free.
gone(Name) ->
    case whereis(Name) =:= undefined andalso ets:info(Name) =:= undefined of
        true ->
            ok;
        false ->
            timer:sleep(1),
            gone(Name)
    end.

%%% Options

invalid_options_test_() ->
    Policy = #{requests => 1, window => 1000},
    [
        ?_assertEqual({error, {invalid_option, Name}}, trevrpc_rate_limit:start_link(Options))
     || {Options, Name} <- [
            {nope, options},
            {#{policies => #{<<"Login">> => Policy}}, policies},
            {#{policies => #{<<"/example.auth.Auth">> => Policy}}, policies},
            {#{policies => #{<<"/example.auth.Auth/Login/More">> => Policy}}, policies},
            {#{policies => #{<<"//Login">> => Policy}}, policies},
            {#{policies => #{"/example.auth.Auth/Login" => Policy}}, policies},
            {#{policies => #{?LOGIN => #{requests => 0, window => 1000}}}, policies},
            {#{policies => #{?LOGIN => #{requests => 1}}}, policies},
            {#{policies => [{?LOGIN, Policy}]}, policies},
            {#{default => #{requests => 1, window => 0}}, default},
            %% Less than a nanosecond for each request.
            {#{default => #{requests => 1000001, window => 1}}, default},
            {#{key => fun() -> x end}, key},
            {#{ipv6_prefix => 0}, ipv6_prefix},
            {#{ipv6_prefix => 129}, ipv6_prefix},
            {#{max_buckets => 0}, max_buckets},
            {#{clock => fun(_) -> 0 end}, clock}
        ]
    ].

%% The shortest window that works: a nanosecond for each request. Its bucket
%% holds a million tokens and a call takes one, so emptying it takes a
%% million calls, well under a second on an idle machine but more than
%% eunit's default 5 s on a loaded CI runner.
nanosecond_window_test_() ->
    {timeout, 60, fun nanosecond_window/0}.

nanosecond_window() ->
    {_, Now} = clock(),
    {Limit, _} = limiter(#{default => #{requests => 1000000, window => 1}, clock => Now}),
    allowed(Limit, ?SEARCH, {192, 0, 2, 1}, 1000000),
    rejected(Limit, ?SEARCH, {192, 0, 2, 1}, 1).
