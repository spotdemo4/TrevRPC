%% The tags of messages and the filters of a supersede.
-module(trevrpc_message_options_tests).

-include_lib("eunit/include/eunit.hrl").

normalize_test_() ->
    [
        ?_assertEqual({0, 0, undefined}, trevrpc_message_options:default()),
        ?_assertEqual({0, 0, undefined}, trevrpc_message_options:normalize(#{})),
        ?_assertEqual({7, 0, undefined}, trevrpc_message_options:normalize(#{group => 7})),
        ?_assertEqual({0, 255, undefined}, trevrpc_message_options:normalize(#{layer => 255})),
        ?_assertEqual(
            {16#FFFFFFFFFFFFFFFF, 3, undefined},
            trevrpc_message_options:normalize(#{group => 16#FFFFFFFFFFFFFFFF, layer => 3})
        ),
        %% The message's own urgency: 0 to 7, larger integers count as 7, as in
        %% a call's priority.
        ?_assertEqual({0, 0, 0}, trevrpc_message_options:normalize(#{urgency => 0})),
        ?_assertEqual(
            {1, 2, 5}, trevrpc_message_options:normalize(#{group => 1, layer => 2, urgency => 5})
        ),
        ?_assertEqual({0, 0, 7}, trevrpc_message_options:normalize(#{urgency => 7})),
        ?_assertEqual({0, 0, 7}, trevrpc_message_options:normalize(#{urgency => 200})),
        ?_assertError(badarg, trevrpc_message_options:normalize(#{urgency => -1})),
        ?_assertError(badarg, trevrpc_message_options:normalize(#{urgency => 1.0})),
        ?_assertError(badarg, trevrpc_message_options:normalize(#{urgency => high})),
        ?_assertError(
            badarg, trevrpc_message_options:normalize(#{urgency => undefined, extra => 1})
        ),
        %% Out of range, of the wrong type, or unknown.
        ?_assertError(badarg, trevrpc_message_options:normalize(#{group => -1})),
        ?_assertError(badarg, trevrpc_message_options:normalize(#{group => 1 bsl 64})),
        ?_assertError(badarg, trevrpc_message_options:normalize(#{layer => 256})),
        ?_assertError(badarg, trevrpc_message_options:normalize(#{layer => -1})),
        ?_assertError(badarg, trevrpc_message_options:normalize(#{group => 1.0})),
        ?_assertError(badarg, trevrpc_message_options:normalize(#{priority => 1})),
        ?_assertError(badarg, trevrpc_message_options:normalize([{group, 1}]))
    ].

filters_test_() ->
    [
        ?_assertEqual([], trevrpc_message_options:filters([])),
        ?_assertEqual(
            [{before_group, 2}, {from_layer, 1}],
            trevrpc_message_options:filters([{before_group, 2}, {from_layer, 1}])
        ),
        ?_assertError(badarg, trevrpc_message_options:filters([{before_group, -1}])),
        ?_assertError(badarg, trevrpc_message_options:filters([{from_layer, 256}])),
        ?_assertError(badarg, trevrpc_message_options:filters([{after_group, 1}])),
        ?_assertError(badarg, trevrpc_message_options:filters(not_a_list))
    ].

matches_test_() ->
    Matches = fun trevrpc_message_options:matches/2,
    [
        %% No filter selects every message.
        ?_assert(Matches([], {5, 3, undefined})),
        ?_assert(Matches([], {0, 0, undefined})),
        %% before_group selects the groups below it, in every layer.
        ?_assert(Matches([{before_group, 2}], {1, 7, undefined})),
        ?_assertNot(Matches([{before_group, 2}], {2, 0, undefined})),
        ?_assertNot(Matches([{before_group, 0}], {0, 0, undefined})),
        %% from_layer selects the layers from it up, in every group.
        ?_assert(Matches([{from_layer, 1}], {9, 1, undefined})),
        ?_assertNot(Matches([{from_layer, 1}], {9, 0, undefined})),
        ?_assert(Matches([{from_layer, 0}], {0, 0, undefined})),
        %% Any filter that selects a message abandons it.
        ?_assert(Matches([{before_group, 2}, {from_layer, 3}], {1, 0, undefined})),
        ?_assert(Matches([{before_group, 2}, {from_layer, 3}], {5, 3, undefined})),
        ?_assertNot(Matches([{before_group, 2}, {from_layer, 3}], {2, 2, undefined})),
        %% The urgency does not take part.
        ?_assert(Matches([{before_group, 2}], {1, 0, 0})),
        ?_assertNot(Matches([{before_group, 2}], {2, 0, 0}))
    ].
