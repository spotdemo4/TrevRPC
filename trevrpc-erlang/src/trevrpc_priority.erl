-module(trevrpc_priority).
-moduledoc """
A call's priority: how it ranks against the other calls on its
connection, with the meaning of RFC 9218's urgency and incremental
parameters.

Urgency runs from 0, most urgent, to 7, least urgent. An incremental call
shares bandwidth with the other incremental calls of its urgency, while a
call that is not incremental goes ahead of them, one at a time. A call
without a priority ranks as urgency 3, incremental, which is round robin
with the other calls of that rank.

The client schedules its request stream by a call's priority, and the
server its response stream. Priority is advisory: it orders the data a
sender has queued, and never holds data back while the connection has
room. erlang_quic orders its streams by urgency, and shares the connection
among the streams of one urgency as RFC 9218 Section 10 describes:
incremental streams take turns of 16 KiB, and non-incremental ones go one
at a time, lowest stream ID first. It applies a stream's urgency to its data
as the data is queued, so over native QUIC, HTTP/3 and WebTransport data
queued before a change keeps its urgency. QMux sessions honour both
parameters too.

A message of a droppable or unreliable direction can have an urgency of
its own (the `urgency` option of `trevrpc_client:send/3` and
`trevrpc_call:send/3`), which its message stream takes with the call's
incremental flag. A change of the call's priority leaves such a stream alone.
""".

-export([new/1]).

-export_type([priority/0, spec/0]).

%% A priority, normalized: as the REQUEST carries it.
-type priority() :: trevrpc_wire:priority().

%% A priority as applications give one: `urgency` is 3 when left out, and
%% values above 7 count as 7; `incremental` is `false` when left out, as in
%% RFC 9218.
-type spec() :: #{urgency => non_neg_integer(), incremental => boolean()}.

-define(DEFAULT_URGENCY, 3).
-define(MAX_URGENCY, 7).

-doc """
The priority `Spec` describes, or `error` when it is not a
`t:spec/0`.
""".
-spec new(term()) -> {ok, priority()} | error.
new(#{} = Spec) ->
    Urgency = maps:get(urgency, Spec, ?DEFAULT_URGENCY),
    Incremental = maps:get(incremental, Spec, false),
    Known = maps:size(maps:without([urgency, incremental], Spec)) =:= 0,
    case Known andalso is_integer(Urgency) andalso Urgency >= 0 andalso is_boolean(Incremental) of
        true -> {ok, #{urgency => min(Urgency, ?MAX_URGENCY), incremental => Incremental}};
        false -> error
    end;
new(_Spec) ->
    error.
