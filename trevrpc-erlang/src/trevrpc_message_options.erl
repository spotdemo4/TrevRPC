%% The options of the messages of a droppable or unreliable direction, and the
%% filters a supersede selects them by.
%%
%% A message's group and layer, its tag, stay with the sender and are never
%% sent: the message stream sender (see `m:trevrpc_message_stream_sender`)
%% keeps them with each message that has a slot, so that a supersede can
%% abandon some of the unfinished messages instead of all of them. So does the
%% message's urgency of its own, if it has one, which its stream takes
%% instead of the call's. The public form is a map with the keys `group`,
%% `layer` and `urgency`, and a list of `{before_group, Group}` and
%% `{from_layer, Layer}` filters; both are checked, and made into the compact
%% forms the sender keeps, in the process of the caller, so that a bad one
%% raises `badarg` there and not in the sender.
-module(trevrpc_message_options).
-moduledoc false.

-export([default/0, normalize/1, filters/1, matches/2, group_floor/1]).

-export_type([options/0, filter/0, tag/0, selector/0]).

-type options() :: #{
    group => non_neg_integer(),
    layer => 0..255,
    urgency => non_neg_integer()
}.
-type filter() :: {before_group, non_neg_integer()} | {from_layer, 0..255}.

%% A message's options as the sender keeps them: its group, its layer, and
%% its urgency (0 to 7), or `undefined` for a message that takes the call's
%% priority.
-type tag() ::
    {Group :: non_neg_integer(), Layer :: 0..255, Urgency :: 0..7 | undefined}.

%% The filters of a supersede, which select every message when there is none.
-type selector() :: [filter()].

-define(MAX_GROUP, 16#FFFFFFFFFFFFFFFF).
-define(MAX_URGENCY, 7).

-doc """
The options of a message sent without any: group 0, layer 0, and the call's
priority.
""".
-spec default() -> tag().
default() ->
    {0, 0, undefined}.

-doc """
Checks `Options`, a map with the `group` (an unsigned 64-bit integer, 0 if
absent), the `layer` (0 to 255, 0 if absent) and the `urgency` (0, most
urgent, to 7, with the meaning of a call priority's urgency, for which larger
integers count as 7; absent for a message that takes the call's priority) of a
message, and returns them as the sender keeps them. Raises `badarg` for
anything else, unknown keys included.
""".
-spec normalize(options()) -> tag().
normalize(Options) when is_map(Options) ->
    case maps:keys(Options) -- [group, layer, urgency] of
        [] -> ok;
        _ -> erlang:error(badarg)
    end,
    {
        group(maps:get(group, Options, 0)),
        layer(maps:get(layer, Options, 0)),
        urgency(maps:get(urgency, Options, undefined))
    };
normalize(_Options) ->
    erlang:error(badarg).

-doc """
Checks `Filters`, a list of `{before_group, Group}` and `{from_layer, Layer}`,
and returns them. Raises `badarg` for anything else.
""".
-spec filters([filter()]) -> selector().
filters(Filters) when is_list(Filters) ->
    [filter(Filter) || Filter <- Filters];
filters(_Filters) ->
    erlang:error(badarg).

filter({before_group, Group}) -> {before_group, group(Group)};
filter({from_layer, Layer}) -> {from_layer, layer(Layer)};
filter(_Filter) -> erlang:error(badarg).

group(Group) when is_integer(Group), Group >= 0, Group =< ?MAX_GROUP -> Group;
group(_Group) -> erlang:error(badarg).

layer(Layer) when is_integer(Layer), Layer >= 0, Layer =< 255 -> Layer;
layer(_Layer) -> erlang:error(badarg).

urgency(undefined) -> undefined;
urgency(Urgency) when is_integer(Urgency), Urgency >= 0 -> min(Urgency, ?MAX_URGENCY);
urgency(_Urgency) -> erlang:error(badarg).

-doc """
Whether a supersede with `Filters` abandons a message of tag `Tag`: any filter
that selects it does, and no filter selects every message.
""".
-spec matches(selector(), tag()) -> boolean().
matches([], _Tag) ->
    true;
matches(Filters, {Group, Layer, _Urgency}) ->
    lists:any(
        fun
            ({before_group, Before}) -> Group < Before;
            ({from_layer, From}) -> Layer >= From
        end,
        Filters
    ).

-doc """
The group floor `Filters` set: the highest group of their `before_group`
filters, or 0 without one. The sender drops every message of a lower group
that it takes from then on, besides the unfinished ones the filters select
(see `m:trevrpc_message_stream_sender`); `from_layer` filters, and a supersede
without filters, set none.
""".
-spec group_floor(selector()) -> non_neg_integer().
group_floor(Filters) ->
    lists:max([0 | [Group || {before_group, Group} <- Filters]]).
