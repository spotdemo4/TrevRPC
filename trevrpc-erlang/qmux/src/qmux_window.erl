%% How many bytes a session lets wait between its scheduler and the
%% socket: the bytes it handed its writer and the writer has not written
%% yet. The scheduler can no longer reorder those, and below them, the
%% socket's driver queue holds about as many again, which the writer
%% already wrote. A call next to a bulk call therefore waits behind about
%% twice the window.
%%
%% The window is what the socket drains in ?QUEUE_TIME microseconds, as the
%% writer measures it: the bytes it wrote over the time its writes took. The
%% driver queue takes a whole write while it is below its low watermark, and
%% the write after it blocks until that drained, so on a link slower than
%% the writer the writes take turns: one at once, the next after the drain.
%% Only bytes over time across writes gives the drain rate; the rates of
%% single writes would average to about half the fast ones. Older writes
%% count less: each weighs 1 - 1 / ?DECAY of the one after it.
%%
%% Writes that never block show how fast the writer can go, which the
%% socket keeps up with, and the window grows. Between ?MIN_WINDOW, one
%% scheduler quantum, and ?MAX_WINDOW: on a 50 Mbit/s link it stays at the
%% least, about 2.6 ms of data, and over loopback or a 1 Gbit/s link at the
%% most, which batches writes as before.
-module(qmux_window).
-moduledoc false.

-export([new/0, size/1, max_size/0, written/3]).

-export_type([t/0]).

-define(MIN_WINDOW, 16384).
-define(MAX_WINDOW, 262144).
-define(QUEUE_TIME, 2000).
-define(DECAY, 8).

-record(window, {
    size = ?MIN_WINDOW :: pos_integer(),
    %% The bytes written and the microseconds the writes took, each write's
    %% weighing less as more follow.
    bytes = 0.0 :: float(),
    time = 0.0 :: float()
}).

-opaque t() :: #window{}.

%% A window at the least, which the first writes grow.
-spec new() -> t().
new() ->
    #window{}.

%% The bytes the writer may hold.
-spec size(t()) -> pos_integer().
size(#window{size = Size}) ->
    Size.

%% The most the window grows to: the most a writer coalesces into a write.
-spec max_size() -> pos_integer().
max_size() ->
    ?MAX_WINDOW.

%% The writer wrote Bytes in a write that took Micros microseconds.
-spec written(pos_integer(), non_neg_integer(), t()) -> t().
written(Bytes, Micros, #window{bytes = B0, time = T0} = Window) ->
    Keep = 1 - 1 / ?DECAY,
    B = B0 * Keep + Bytes,
    T = T0 * Keep + max(1, Micros),
    Size = min(?MAX_WINDOW, max(?MIN_WINDOW, round(B / T * ?QUEUE_TIME))),
    Window#window{size = Size, bytes = B, time = T}.
