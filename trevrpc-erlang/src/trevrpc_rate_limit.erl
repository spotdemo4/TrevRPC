%% @doc A rate-limit interceptor: a token bucket per method and client, as
%% the Go and Rust runtimes have.
%%
%% A limiter is a process that owns its buckets' table, so it belongs in the
%% application's supervision tree, before the server whose interceptor it
%% is:
%%
%% ```
%% {ok, _} = trevrpc_rate_limit:start_link(my_limiter, #{
%%     policies => #{<<"/example.auth.Auth/Login">> => #{requests => 5, window => 60000}},
%%     default => #{requests => 100, window => 1000}
%% }),
%% trevrpc_server:start_link(#{interceptors => [trevrpc_rate_limit:interceptor(my_limiter)], ...})
%% '''
%%
%% It is an interceptor, not an authorizer: the server authorizes a call
%% again when the client replays it after the server refused its optimistic
%% stream compression, so an authorizer would charge such a call two tokens,
%% while an interceptor runs once per handler invocation.
%%
%% A call that finds its bucket empty fails with `resource_exhausted' and a
%% `google.rpc.RetryInfo' detail that says when a token is next available,
%% rounded up to a millisecond; every TrevRPC client reads it (see {@link
%% trevrpc_status:retry_delay/1}).
%%
%% By default a client is the call's `peer' address, IPv4 addresses (and
%% IPv4-mapped IPv6 ones) each on their own and IPv6 addresses by their
%% first `ipv6_prefix' bits, as a client with a /64 could otherwise change
%% its address with every call. Calls whose address is not known share one
%% bucket per method. A `key' function names the client instead, such as
%% the user an authorizer put in the context.
%%
%% Buckets live in a public ETS table, which the call processes update with
%% one `ets:update_counter/4' each, without a message to the limiter. A new
%% client starts with a full bucket. Once the table holds more than
%% `max_buckets', the limiter's process drops the buckets that are full,
%% which forgets nothing, then, if that is not enough to get back under nine
%% tenths of the bound, the buckets closest to full. A client whose bucket
%% was dropped starts again with a full one, so a flood of calls from many
%% networks can reset an abusive client's limit: set the bound large enough
%% for the clients you expect, and limit abusive networks at the edge too.
%% Until the limiter's process gets to it, the table may hold a few buckets
%% beyond the bound.
-module(trevrpc_rate_limit).

-behaviour(gen_server).

-export([start_link/1, start_link/2, interceptor/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-export_type([options/0, policy/0, limiter/0]).

%% A token bucket: a client may make `requests' calls at once, and the bucket
%% refills at `requests' per `window' milliseconds, one token every `window
%% / requests'. The window must be at least a nanosecond for each request.
-type policy() :: #{requests := pos_integer(), window := pos_integer()}.

%% `policies' limit the methods they name, by path, such as
%% `/example.auth.Auth/Login'; `default' every other method, which are
%% unlimited without it. Every method has a bucket of its own for each
%% client, even when several methods have the same policy.
%%
%% `key' names the client a call is counted against, in place of its
%% address: it gets the call's {@link trevrpc_server:call_info()}, context
%% included. The key is kept as long as its bucket is, so it must not be
%% unbounded text the client chooses without a check; the binaries in its
%% tuples, lists and maps are copied, so that it keeps nothing else of the
%% call. `ipv6_prefix' is the
%% length, from 1 to 128 bits, of the IPv6 prefix whose addresses share a
%% bucket, 64 by default; it is not used with a `key'. `max_buckets' is the
%% number of buckets kept, 10,000 by default. `clock' returns the time in
%% nanoseconds, `erlang:monotonic_time(nanosecond)' by default, for tests.
-type options() :: #{
    policies => #{binary() => policy()},
    default => policy(),
    key => fun((trevrpc_server:call_info()) -> term()),
    ipv6_prefix => 1..128,
    max_buckets => pos_integer(),
    clock => fun(() -> integer())
}.

%% A limiter: the registered name it was started with, or its pid.
-type limiter() :: atom() | pid().

-define(DEFAULT_IPV6_PREFIX, 64).
-define(DEFAULT_MAX_BUCKETS, 10000).
-define(NANOS_PER_MILLISECOND, 1000000).

%% The table's row that says whether the limiter's process has been asked to
%% make room: its counter is 0 when it has not.
-define(SWEEP, sweep).

%% A policy in the form the buckets use: the nanoseconds one token takes to
%% refill, those a full bucket takes, and the status of a rejected call.
-record(limit, {
    interval :: pos_integer(),
    burst :: pos_integer(),
    status :: trevrpc_status:status()
}).

%% What a call needs of its limiter: its table and how to reach its process,
%% both by name when it has one, so that an interceptor outlives a restart.
-record(config, {
    table :: ets:table(),
    owner :: atom() | pid(),
    policies :: #{binary() => {binary(), #limit{}}},
    default :: #limit{} | undefined,
    key :: fun((trevrpc_server:call_info()) -> term()) | undefined,
    ipv6_prefix :: 1..128,
    max_buckets :: pos_integer(),
    clock :: fun(() -> integer()) | undefined
}).

%% @doc Starts a limiter, linked to the calling process. Its table goes with
%% it, so an interceptor made from a limiter started this way fails every
%% call it limits once the limiter is gone; {@link start_link/2} names one
%% that a supervisor can restart under the interceptor. Returns `{error,
%% {invalid_option, Name}}' for an option that cannot work, such as a policy
%% for something that is not a method path.
-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options) ->
    maybe
        {ok, Config} ?= config(Options),
        gen_server:start_link(?MODULE, {undefined, Config}, [])
    end.

%% @doc Starts a limiter registered locally as `Name', whose table is the
%% named table `Name'. An interceptor made from it reaches it by name, so it
%% goes on working when a supervisor restarts the limiter, with empty
%% buckets.
-spec start_link(atom(), options()) -> {ok, pid()} | {error, term()}.
start_link(Name, Options) when is_atom(Name) ->
    maybe
        {ok, Config} ?= config(Options),
        gen_server:start_link({local, Name}, ?MODULE, {Name, Config}, [])
    end.

%% @doc The interceptor of a running limiter, for a server's `interceptors'
%% (see {@link trevrpc_server:interceptor()}). Put it before the
%% interceptors whose work a rejected call should not cost, and after one,
%% such as a tracing interceptor, that should see the rejection. A call to a
%% method without a policy, when there is no default, costs one map lookup.
-spec interceptor(limiter()) -> trevrpc_server:interceptor().
interceptor(Limiter) ->
    Config = gen_server:call(Limiter, config),
    fun(Info) -> intercept(Config, Info) end.

%% @doc Stops a limiter.
-spec stop(limiter()) -> ok.
stop(Limiter) ->
    gen_server:stop(Limiter).

%%% Options

config(Options) when is_map(Options) ->
    maybe
        {ok, Policies} ?= policies(maps:get(policies, Options, #{})),
        {ok, Default} ?= default(Options),
        ok ?= check(key, maps:get(key, Options, undefined), fun is_key/1),
        ok ?=
            check(
                ipv6_prefix, maps:get(ipv6_prefix, Options, ?DEFAULT_IPV6_PREFIX), fun is_prefix/1
            ),
        ok ?=
            check(
                max_buckets, maps:get(max_buckets, Options, ?DEFAULT_MAX_BUCKETS), fun is_count/1
            ),
        ok ?= check(clock, maps:get(clock, Options, undefined), fun is_clock/1),
        {ok, #config{
            policies = Policies,
            default = Default,
            key = maps:get(key, Options, undefined),
            ipv6_prefix = maps:get(ipv6_prefix, Options, ?DEFAULT_IPV6_PREFIX),
            max_buckets = maps:get(max_buckets, Options, ?DEFAULT_MAX_BUCKETS),
            clock = maps:get(clock, Options, undefined)
        }}
    end;
config(_Options) ->
    {error, {invalid_option, options}}.

policies(Policies) when is_map(Policies) ->
    Limits = [{Method, is_method(Method) andalso limit(Policy)} || Method := Policy <- Policies],
    case [Method || {Method, Result} <- Limits, not is_tuple(Result)] of
        [] -> {ok, #{Method => {Method, Limit} || {Method, {ok, Limit}} <- Limits}};
        _ -> {error, {invalid_option, policies}}
    end;
policies(_Policies) ->
    {error, {invalid_option, policies}}.

default(#{default := Policy}) ->
    case limit(Policy) of
        {ok, Limit} -> {ok, Limit};
        error -> {error, {invalid_option, default}}
    end;
default(#{}) ->
    {ok, undefined}.

check(Name, Value, Valid) ->
    case Valid(Value) of
        true -> ok;
        false -> {error, {invalid_option, Name}}
    end.

is_key(Key) -> Key =:= undefined orelse is_function(Key, 1).
is_prefix(Bits) -> is_integer(Bits) andalso Bits >= 1 andalso Bits =< 128.
is_count(Count) -> is_integer(Count) andalso Count >= 1.
is_clock(Clock) -> Clock =:= undefined orelse is_function(Clock, 0).

%% Whether `Method' is a method path, `/<service>/<method>'.
is_method(<<"/", Path/binary>>) ->
    case binary:split(Path, <<"/">>, [global]) of
        [Service, Name] -> Service =/= <<>> andalso Name =/= <<>>;
        _ -> false
    end;
is_method(_Method) ->
    false.

limit(#{requests := Requests, window := Window}) when
    is_integer(Requests), Requests > 0, is_integer(Window), Window > 0
->
    case Window * ?NANOS_PER_MILLISECOND div Requests of
        0 ->
            error;
        Interval ->
            Message = iolist_to_binary(
                io_lib:format("rate limit exceeded: ~b requests per ~ts", [
                    Requests, window(Window)
                ])
            ),
            {ok, #limit{
                interval = Interval,
                burst = Interval * Requests,
                status = trevrpc_status:new(resource_exhausted, Message)
            }}
    end;
limit(_Policy) ->
    error.

window(Milliseconds) when Milliseconds rem 1000 =:= 0 ->
    io_lib:format("~bs", [Milliseconds div 1000]);
window(Milliseconds) ->
    io_lib:format("~bms", [Milliseconds]).

%%% Calls

intercept(#config{policies = Policies, default = Default} = Config, #{method := Method} = Info) ->
    %% The call's method is part of its REQUEST frame, which a bucket's key
    %% must not keep: a policy's bucket takes the policy's path, and the
    %% default's a copy.
    case Policies of
        #{Method := {Path, Limit}} ->
            take(Config, {Path, client(Config, Info)}, Limit);
        #{} when Default =:= undefined ->
            ok;
        #{} ->
            take(Config, {binary:copy(Method), client(Config, Info)}, Default)
    end.

%% The client a call is counted against.
client(#config{key = undefined, ipv6_prefix = Bits}, #{peer := Peer}) ->
    network(Peer, Bits);
client(#config{key = Key}, Info) ->
    %% Like the method, a key may hold parts of the call's metadata.
    copy(Key(Info)).

%% `Term' with each binary in its tuples, lists and maps copied, so that it
%% holds no part of a larger binary, such as the frame its metadata came
%% in, which a client fills.
copy(Binary) when is_binary(Binary) -> binary:copy(Binary);
copy(Tuple) when is_tuple(Tuple) -> list_to_tuple(copy(tuple_to_list(Tuple)));
copy([Head | Tail]) -> [copy(Head) | copy(Tail)];
copy(Map) when is_map(Map) -> maps:from_list(copy(maps:to_list(Map)));
copy(Term) -> Term.

%% The network a client's address belongs to: an IPv4 address (an
%% IPv4-mapped IPv6 address as IPv4) as it is, an IPv6 address as its first
%% `Bits' bits, and `undefined' for an unknown address.
network({{_, _, _, _} = Address, _Port}, _Bits) ->
    Address;
network({{0, 0, 0, 0, 0, 16#ffff, High, Low}, _Port}, _Bits) ->
    {High bsr 8, High band 16#ff, Low bsr 8, Low band 16#ff};
network({{A, B, C, D, E, F, G, H}, _Port}, Bits) ->
    <<Network:Bits/bitstring, _/bitstring>> =
        <<A:16, B:16, C:16, D:16, E:16, F:16, G:16, H:16>>,
    Network;
network(_Peer, _Bits) ->
    undefined.

%% Takes a token from the bucket of `Key', or leaves the bucket as it is and
%% rejects the call with how long until a token is available.
%%
%% A bucket is `{Key, Full, Seen}', where `Full' is one nanosecond past the
%% time at which the bucket is full again, the theoretical arrival time of
%% the generic cell rate algorithm: a bucket that holds n tokens is full
%% `(requests - n) * interval' from now. A call advances that time by one
%% interval, from now if it has passed, and is allowed unless that leaves it
%% more than a full bucket's refill ahead of now. The counter ops do this in
%% one atomic step: the first takes the time back by the nanosecond and up
%% to now, as a counter can only be raised to a value when it falls below
%% one, and the second adds the interval and the nanosecond back. `Seen' is
%% 1 in a bucket the call created.
take(#config{table = Table, clock = Clock} = Config, Key, Limit) ->
    #limit{interval = Interval, burst = Burst} = Limit,
    Now = now(Clock),
    [Seen, _, Full] = ets:update_counter(
        Table, Key, [{3, 1, 2, 2}, {2, -1, Now, Now}, {2, Interval + 1}], {Key, Now, 0}
    ),
    Seen =:= 1 andalso created(Config),
    case Full - 1 - Burst - Now of
        Wait when Wait =< 0 ->
            ok;
        Wait ->
            %% Give the token back. A call to the same bucket in between
            %% saw it spent, and one that found the bucket full and moved it
            %% up to now loses its charge, which only lets a token through.
            _ = ets:update_counter(Table, Key, {2, -Interval}, {Key, Now + Interval, 2}),
            {error, rejection(Limit, Wait)}
    end.

now(undefined) -> erlang:monotonic_time(nanosecond);
now(Clock) -> Clock().

%% Asks the limiter's process to make room once the table holds more
%% buckets than it should, unless it has been asked already.
created(#config{table = Table, owner = Owner, max_buckets = Max}) ->
    case ets:info(Table, size) - 1 > Max andalso ets:update_counter(Table, ?SWEEP, {2, 1}) of
        1 -> Owner ! ?SWEEP;
        _ -> ok
    end.

%% The status of a call that has to wait `Wait' nanoseconds. The delay is
%% rounded up to a whole millisecond, which is what JavaScript clients count
%% in, so a client that waits it never retries too soon.
rejection(#limit{status = Status}, Wait) ->
    Delay = (Wait + ?NANOS_PER_MILLISECOND - 1) div ?NANOS_PER_MILLISECOND,
    trevrpc_status:with_retry_delay(Status, Delay).

%%% The process

-spec init({atom() | undefined, #config{}}) -> {ok, #config{}}.
init({Name, Config}) ->
    Shared = [set, public, {write_concurrency, auto}],
    {Table, Owner} =
        case Name of
            undefined -> {ets:new(?MODULE, Shared), self()};
            _ -> {ets:new(Name, [named_table | Shared]), Name}
        end,
    true = ets:insert(Table, {?SWEEP, 0}),
    {ok, Config#config{table = Table, owner = Owner}}.

-spec handle_call(term(), gen_server:from(), #config{}) -> {reply, term(), #config{}}.
handle_call(config, _From, Config) ->
    {reply, Config, Config};
handle_call(_Request, _From, Config) ->
    {reply, {error, unknown_call}, Config}.

-spec handle_cast(term(), #config{}) -> {noreply, #config{}}.
handle_cast(_Request, Config) ->
    {noreply, Config}.

-spec handle_info(term(), #config{}) -> {noreply, #config{}}.
handle_info(?SWEEP, #config{table = Table, max_buckets = Max, clock = Clock} = Config) ->
    sweep(Table, Max, now(Clock)),
    true = ets:insert(Table, {?SWEEP, 0}),
    %% Calls that made buckets meanwhile did not ask again.
    created(Config),
    {noreply, Config};
handle_info(_Info, Config) ->
    {noreply, Config}.

%% Drops the buckets that are full, then, while more than nine tenths of
%% `Max' remain, those closest to full.
sweep(Table, Max, Now) ->
    _ = ets:select_delete(Table, [{{'_', '$1', '_'}, [{'=<', '$1', Now + 1}], [true]}]),
    case ets:info(Table, size) - 1 - (Max - Max div 10) of
        Excess when Excess > 0 ->
            Buckets = lists:sort(ets:select(Table, [{{'$1', '$2', '_'}, [], [{{'$2', '$1'}}]}])),
            lists:foreach(
                fun({_, Key}) -> ets:delete(Table, Key) end, lists:sublist(Buckets, Excess)
            );
        _ ->
            ok
    end.
