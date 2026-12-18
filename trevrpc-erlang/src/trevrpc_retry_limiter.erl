-module(trevrpc_retry_limiter).
-moduledoc """
Decides which QUIC connection attempts must prove their address with a
Retry: those that arrive faster than a rate, as the Go and Rust servers do
with `AddressValidationRate` and `AddressValidation::AboveRate`.

The limiter is a token bucket that lets `Rate` attempts a second through,
and bursts of up to a second's worth. `Rate` is from 1 to 1,000,000,000. The attempts past it are asked to
validate their address. `decision/1` makes the function that erlang_quic's
`address_validation` option takes: the listener calls it only for an
Initial without a valid address validation token, so a client that kept the
token of an earlier connection never takes one from the bucket.

Every listener of the server's pool calls the function from its own
process, so the bucket is one atomic counter that they share, with no lock
and no message. It holds the time at which the bucket is full again, the
theoretical arrival time of the generic cell rate algorithm (see
`trevrpc_rate_limit`), and an attempt moves it ahead by one interval, with
a compare-and-exchange that retries if another listener moved it first.
""".

-export([new/1, new/2, valid_rate/1, should_retry/1, decision/1]).

-export_type([limiter/0]).

%% A second, in nanoseconds: how much the bucket holds at most.
-define(SECOND, 1000000000).

-record(limiter, {
    %% One atomic: the nanosecond at which the bucket is full again.
    full :: atomics:atomics_ref(),
    %% What an attempt costs, in nanoseconds.
    interval :: pos_integer(),
    %% How far ahead of now the bucket may be, `Rate` intervals.
    window :: pos_integer(),
    clock :: fun(() -> integer())
}).

-opaque limiter() :: #limiter{}.

%% Whether `Rate` is one a limiter takes: from 1 to a billion a second, as an
%% attempt costs a whole number of nanoseconds, and more than that would
%% make the bucket hold more than a second's worth.
-spec valid_rate(term()) -> boolean().
valid_rate(Rate) ->
    is_integer(Rate) andalso Rate >= 1 andalso Rate =< ?SECOND.

%% A limiter that lets `Rate` attempts through every second.
-spec new(pos_integer()) -> limiter().
new(Rate) ->
    new(Rate, fun() -> erlang:monotonic_time(nanosecond) end).

%% A limiter on `Clock`, which returns nanoseconds, for tests.
-spec new(pos_integer(), fun(() -> integer())) -> limiter().
new(Rate, Clock) when is_integer(Rate), Rate >= 1, Rate =< ?SECOND, is_function(Clock, 0) ->
    Interval = max(1, ?SECOND div Rate),
    Full = atomics:new(1, [{signed, true}]),
    atomics:put(Full, 1, Clock()),
    #limiter{full = Full, interval = Interval, window = Rate * Interval, clock = Clock}.

%% Whether an attempt from an address that is not validated must validate
%% it. An attempt that may go without costs a token.
-spec should_retry(limiter()) -> boolean().
should_retry(#limiter{full = Full, clock = Clock} = Limiter) ->
    take(Limiter, Clock(), atomics:get(Full, 1)).

take(#limiter{full = Full, interval = Interval, window = Window} = Limiter, Now, Seen) ->
    Next = max(Seen, Now) + Interval,
    case Next - Now > Window of
        true ->
            true;
        false ->
            case atomics:compare_exchange(Full, 1, Seen, Next) of
                ok -> false;
                Changed -> take(Limiter, Now, Changed)
            end
    end.

%% The function for erlang_quic's `address_validation` option.
-spec decision(limiter()) -> fun((term()) -> boolean()).
decision(Limiter) ->
    fun(_Address) -> should_retry(Limiter) end.
