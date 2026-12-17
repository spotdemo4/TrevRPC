%% Field compression's codec, checked against testdata/fields-golden-vectors.txt.
-module(trevrpc_fields_tests).

-include_lib("eunit/include/eunit.hrl").

-export([vectors/0, sequence/2, messages/1]).

-define(MAX, 4194304).

%% The entries of fields-golden-vectors.txt, hex-decoded, in file order.
vectors() ->
    Dir =
        case os:getenv("TREVRPC_TESTDATA") of
            false -> filename:join("..", "testdata");
            Path -> Path
        end,
    {ok, Bin} = file:read_file(filename:join(Dir, "fields-golden-vectors.txt")),
    [
        {Name, binary:decode_hex(Value)}
     || Line <- binary:split(Bin, <<"\n">>, [global]),
        Line =/= <<>>,
        binary:first(Line) =/= $#,
        [Name, Value] <- [[string:trim(Part) || Part <- binary:split(Line, <<"=">>)]]
    ].

%% The names of the sequences of `Kind` (`<<"fields">>`, `<<"zfields">>` or
%% `<<"bad">>`), in file order.
names(Kind) ->
    lists:foldl(
        fun({Key, _}, Acc) ->
            case binary:split(Key, <<".">>, [global]) of
                [Kind, Name | _] ->
                    case lists:member(Name, Acc) of
                        true -> Acc;
                        false -> Acc ++ [Name]
                    end;
                _ ->
                    Acc
            end
        end,
        [],
        vectors()
    ).

%% The payloads and messages of the sequence `Prefix` (`<<"fields.quote">>`),
%% in order; a sequence without messages has none.
sequence(Prefix, Vectors) ->
    sequence(Prefix, 0, maps:from_list(Vectors)).

sequence(Prefix, I, Vectors) ->
    Key = <<Prefix/binary, ".", (integer_to_binary(I))/binary>>,
    case Vectors of
        #{<<Key/binary, ".payload">> := Payload} ->
            Message = maps:get(<<Key/binary, ".message">>, Vectors, undefined),
            [{Payload, Message} | sequence(Prefix, I + 1, Vectors)];
        #{} ->
            []
    end.

%% The messages of the `fields.*` sequence `Name`.
messages(Name) ->
    [Message || {_, Message} <- sequence(<<"fields.", Name/binary>>, vectors())].

decode_all(State, []) ->
    State;
decode_all(State, [{Payload, Message} | Rest]) ->
    {ok, Decoded, Next} = trevrpc_fields:decode(State, Payload, ?MAX),
    ?assertEqual(Message, Decoded),
    decode_all(Next, Rest).

receivers_follow_the_golden_vectors_test_() ->
    Vectors = vectors(),
    [
        {binary_to_list(Name), fun() ->
            Sequence = sequence(<<"fields.", Name/binary>>, Vectors),
            ?assert(length(Sequence) >= 1),
            decode_all(trevrpc_fields:new(), Sequence)
        end}
     || Name <- names(<<"fields">>)
    ].

receivers_reject_the_bad_vectors_test_() ->
    Vectors = vectors(),
    [
        {binary_to_list(Name), fun() ->
            Sequence = sequence(<<"bad.", Name/binary>>, Vectors),
            {Accepted, [{Last, _}]} = lists:split(length(Sequence) - 1, Sequence),
            State = lists:foldl(
                fun({Payload, _}, Acc) ->
                    {ok, _, Next} = trevrpc_fields:decode(Acc, Payload, ?MAX),
                    Next
                end,
                trevrpc_fields:new(),
                Accepted
            ),
            ?assertMatch({error, {invalid, _}}, trevrpc_fields:decode(State, Last, ?MAX))
        end}
     || Name <- names(<<"bad">>)
    ].

a_message_past_the_limit_is_too_large_test() ->
    [{Payload, Message} | _] = sequence(<<"fields.nested">>, vectors()),
    Size = byte_size(Message),
    ?assertMatch(
        {error, {too_large, _}}, trevrpc_fields:decode(trevrpc_fields:new(), Payload, Size - 1)
    ),
    ?assertMatch({ok, Message, _}, trevrpc_fields:decode(trevrpc_fields:new(), Payload, Size)).

%%% Sender

tag(Field, Wire) -> trevrpc_pb:encode_varint((Field bsl 3) bor Wire).

varint_field(Field, Value) -> <<(tag(Field, 0))/binary, (trevrpc_pb:encode_varint(Value))/binary>>.

fixed64_field(Field, Bits) -> <<(tag(Field, 1))/binary, Bits:64/little>>.

delimited(Field, Value) ->
    <<(tag(Field, 2))/binary, (trevrpc_pb:encode_varint(byte_size(Value)))/binary, Value/binary>>.

double_bits(Float) ->
    <<Bits:64>> = <<Float:64/float>>,
    Bits.

%% A random canonical message: varints, doubles, floats, strings, bytes and
%% nested messages, with fields repeated and values that repeat across
%% messages.
random_message(Depth) ->
    iolist_to_binary([random_field(Depth) || _ <- lists:seq(1, rand:uniform(8) - 1)]).

random_field(Depth) ->
    Field = rand:uniform(6),
    case
        rand:uniform(
            case Depth < 3 of
                true -> 6;
                false -> 5
            end
        )
    of
        1 ->
            Value =
                case rand:uniform(3) of
                    1 -> rand:uniform(4) - 1;
                    2 -> rand:uniform(1000) + 1790000000000;
                    3 -> rand:uniform(1 bsl 64) - 1
                end,
            varint_field(Field, Value);
        2 ->
            Bits =
                case rand:uniform(4) of
                    1 -> double_bits((rand:uniform(100000) - 1) / 100);
                    2 -> 16#7ff8000000000000;
                    3 -> 16#8000000000000000;
                    4 -> rand:uniform(1 bsl 64) - 1
                end,
            fixed64_field(Field, Bits);
        3 ->
            <<Bits:32>> = <<((rand:uniform(1000) - 1) / 10):32/float>>,
            <<(tag(Field, 5))/binary, Bits:32/little>>;
        4 ->
            Value =
                case rand:uniform(3) of
                    1 -> <<"value-", (integer_to_binary(rand:uniform(5)))/binary>>;
                    2 -> rand:bytes(rand:uniform(80) - 1);
                    3 -> <<"line one\nline two">>
                end,
            delimited(Field, Value);
        5 ->
            delimited(Field, binary:copy(<<"x">>, rand:uniform(200) + 99));
        6 ->
            delimited(Field, random_message(Depth + 1))
    end.

%% Encodes `Messages` as one direction and decodes them, checking each one
%% round-trips; the sizes of the payloads, and the encoder.
round_trip(Messages) ->
    {Sizes, Encoder, _Decoder} = lists:foldl(
        fun(Message, {Sizes, Encoder, Decoder}) ->
            {ok, Payload, Encoder1} = trevrpc_fields_encoder:encode(Encoder, Message),
            Bin = iolist_to_binary(Payload),
            {ok, Decoded, Decoder1} = trevrpc_fields:decode(Decoder, Bin, 1 bsl 20),
            ?assertEqual(Message, Decoded),
            Held = trevrpc_fields_encoder:held(Encoder1),
            ?assert(Held > 0),
            ?assertEqual(trevrpc_fields_encoder:recount(Encoder1), Held),
            {[byte_size(Bin) | Sizes], Encoder1, Decoder1}
        end,
        {[], trevrpc_fields_encoder:new(), trevrpc_fields:new()},
        Messages
    ),
    {lists:reverse(Sizes), Encoder}.

the_sender_reproduces_the_golden_messages_test_() ->
    [
        {binary_to_list(Name), fun() -> round_trip(messages(Name)) end}
     || Name <- names(<<"fields">>)
    ].

random_messages_round_trip_test_() ->
    {timeout, 120, fun() ->
        [
            begin
                rand:seed(exsss, {Seed, 1, 1}),
                lists:foldl(
                    fun(_, {Encoder, Decoder}) ->
                        Message = random_message(0),
                        case trevrpc_fields_encoder:encode(Encoder, Message) of
                            {ok, Payload, Encoder1} ->
                                {ok, Decoded, Decoder1} = trevrpc_fields:decode(
                                    Decoder, iolist_to_binary(Payload), 1 bsl 20
                                ),
                                ?assertEqual(Message, Decoded),
                                ?assertEqual(
                                    trevrpc_fields_encoder:recount(Encoder1),
                                    trevrpc_fields_encoder:held(Encoder1)
                                ),
                                {Encoder1, Decoder1};
                            {declined, Encoder1} ->
                                %% Random structures use up the slots.
                                ?assert(trevrpc_fields_encoder:usable(Encoder1)),
                                {Encoder1, Decoder}
                        end
                    end,
                    {trevrpc_fields_encoder:new(), trevrpc_fields:new()},
                    lists:seq(1, 300)
                )
            end
         || Seed <- lists:seq(0, 39)
        ]
    end}.

a_correlated_stream_shrinks_test() ->
    %% A clock, a price in cents, a constant name and a repeated nested label.
    Messages = [
        begin
            Label = <<(delimited(1, <<"host">>))/binary, (delimited(2, <<"web-01">>))/binary>>,
            <<
                (delimited(1, <<"AAPL1">>))/binary,
                (varint_field(2, 1790000000000 + I * 1000))/binary,
                (fixed64_field(3, double_bits((10000 + I rem 7) / 100)))/binary,
                (delimited(4, Label))/binary
            >>
        end
     || I <- lists:seq(0, 499)
    ],
    {Sizes, _} = round_trip(Messages),
    ?assert(lists:last(Sizes) * 4 =< byte_size(lists:last(Messages))).

the_sender_declines_what_it_cannot_reproduce_test() ->
    Encoder = trevrpc_fields_encoder:new(),
    %% An overlong varint, a group, a truncated field, field number 0.
    [
        ?assertMatch({declined, _}, trevrpc_fields_encoder:encode(Encoder, Message))
     || Message <- [<<16#08, 16#81, 16#00>>, <<16#0b, 16#0c>>, <<16#0a, 5, "a">>, <<0, 1>>]
    ],
    ?assertMatch({ok, _, _}, trevrpc_fields_encoder:encode(Encoder, <<16#08, 16#01>>)).

nested_message_lengths_widen_test() ->
    round_trip([
        delimited(6, delimited(1, binary:copy(<<16#ff>>, N)))
     || N <- [125, 126, 127, 128, 300, 20000]
    ]).

storing_starts_and_stops_test() ->
    %% 400 random IDs, then four values repeating, then random IDs again.
    rand:seed(exsss, {7, 1, 1}),
    Messages = [
        case I >= 400 andalso I < 1200 of
            true -> delimited(5, <<(I rem 4):64/little>>);
            false -> delimited(5, rand:bytes(8))
        end
     || I <- lists:seq(0, 1599)
    ],
    {Sizes, _} = round_trip(Messages),
    %% Stored again: a layout reference and a value reference.
    ?assertEqual(2, lists:nth(1200, Sizes)),
    %% Back to literals: the reference, the length and eight bytes.
    ?assertEqual(10, lists:nth(1600, Sizes)).

%% The order in which an encoder applies a slot's change of encoding and
%% introduces the slots of a new layout: the receiver reads the layout first,
%% and the number of slots that store decides the encoding a new slot starts
%% with.
announcements_follow_the_layout_test_() ->
    [
        {"stopping=" ++ atom_to_list(Stopping), fun() -> announcements(Stopping) end}
     || Stopping <- [true, false]
    ].

announcements(Stopping) ->
    rand:seed(exsss, {3, 3, 3}),
    %% Fields 1 to `Fields`, constant but the sixteenth, whose value is random
    %% or the constant "shadow".
    Message = fun(Fields, Random) ->
        iolist_to_binary([
            delimited(
                Field,
                case Field of
                    16 when Random -> rand:bytes(8);
                    16 -> <<"shadow">>;
                    _ -> <<"constant-", (integer_to_binary(Field))/binary>>
                end
            )
         || Field <- lists:seq(1, Fields)
        ])
    end,
    Send = fun(Message1, {Encoder, Decoder}) ->
        {ok, Payload, Encoder1} = trevrpc_fields_encoder:encode(Encoder, Message1),
        {ok, Decoded, Decoder1} = trevrpc_fields:decode(
            Decoder, iolist_to_binary(Payload), 1 bsl 20
        ),
        ?assertEqual(Message1, Decoded),
        {Encoder1, Decoder1}
    end,
    %% The first sixteen string slots store, the sixteenth of them without a
    %% hit, which makes the sender announce that it stops storing it once its
    %% table is full, with every value a miss.
    State0 = lists:foldl(
        fun(_, State) -> Send(Message(16, true), State) end,
        {trevrpc_fields_encoder:new(), trevrpc_fields:new()},
        lists:seq(1, 128)
    ),
    case Stopping of
        true ->
            %% That announcement comes with a message that has a new field,
            %% whose slot starts literal on the receiver's side, where it follows
            %% the layout, and on the sender's, where the slot that stops is still
            %% counted.
            {Encoder, _} = Send(Message(17, true), State0),
            ?assertEqual(0, maps:get(16, trevrpc_fields_encoder:slot_modes(Encoder)));
        false ->
            %% The sixteenth slot, now literal, sees its values hit its shadow
            %% table, which makes the sender want to announce that it stores
            %% again, with a message that has a new field. The new slot starts
            %% storing, since only fifteen do when the receiver reads the layout,
            %% and the announcement, which would make a seventeenth store, is not
            %% made.
            State1 = lists:foldl(
                fun(_, State) -> Send(Message(16, false), State) end,
                State0,
                lists:seq(1, 8)
            ),
            {Encoder, _} = Send(Message(17, false), State1),
            Modes = trevrpc_fields_encoder:slot_modes(Encoder),
            ?assertEqual(1, maps:get(16, Modes)),
            ?assertEqual(0, maps:get(15, Modes))
    end.

too_large_stops_decoding_test() ->
    Message = iolist_to_binary([delimited(1, binary:copy(<<"z">>, 60)) || _ <- lists:seq(1, 50)]),
    {ok, Payload, _} = trevrpc_fields_encoder:encode(trevrpc_fields_encoder:new(), Message),
    Bin = iolist_to_binary(Payload),
    ?assertMatch({error, {too_large, _}}, trevrpc_fields:decode(trevrpc_fields:new(), Bin, 1000)),
    ?assertMatch(
        {ok, Message, _}, trevrpc_fields:decode(trevrpc_fields:new(), Bin, byte_size(Message))
    ),
    ?assertMatch(
        {error, {too_large, _}},
        trevrpc_fields:decode(trevrpc_fields:new(), Bin, byte_size(Message) - 1)
    ).

corrupt_payloads_never_crash_test_() ->
    {timeout, 120, fun() ->
        rand:seed(exsss, {99, 1, 1}),
        {Payloads, _} = lists:mapfoldl(
            fun(_, Encoder) ->
                {ok, Payload, Next} = trevrpc_fields_encoder:encode(Encoder, random_message(0)),
                {iolist_to_binary(Payload), Next}
            end,
            trevrpc_fields_encoder:new(),
            lists:seq(1, 200)
        ),
        [
            begin
                Corrupt = rand:uniform(length(Payloads)),
                run_corrupted(Trial rem 3, Corrupt, Payloads)
            end
         || Trial <- lists:seq(1, 2000)
        ]
    end}.

run_corrupted(Kind, Corrupt, Payloads) ->
    run_corrupted(Kind, Corrupt, 1, Payloads, trevrpc_fields:new()).

run_corrupted(_Kind, _Corrupt, _I, [], _State) ->
    ok;
run_corrupted(Kind, Corrupt, I, [Payload0 | Rest], State) ->
    Payload =
        case I =:= Corrupt andalso byte_size(Payload0) > 0 of
            false -> Payload0;
            true -> corrupt(Kind, Payload0)
        end,
    case trevrpc_fields:decode(State, Payload, 1 bsl 16) of
        {ok, _, Next} -> run_corrupted(Kind, Corrupt, I + 1, Rest, Next);
        {error, _} -> ok
    end.

corrupt(0, Payload) ->
    At = rand:uniform(byte_size(Payload)) - 1,
    <<Before:At/binary, Byte, After/binary>> = Payload,
    <<Before/binary, (Byte bxor (1 bsl (rand:uniform(8) - 1))), After/binary>>;
corrupt(1, Payload) ->
    binary:part(Payload, 0, rand:uniform(byte_size(Payload)) - 1);
corrupt(2, Payload) ->
    <<Payload/binary, (rand:uniform(256) - 1)>>.

zigzag_and_varints_test() ->
    [
        begin
            ?assertEqual(X, trevrpc_fields:unzigzag(trevrpc_fields:zigzag(X))),
            ?assertEqual({X, <<>>}, trevrpc_pb:decode_varint(trevrpc_pb:encode_varint(X)))
        end
     || X <- [
            0,
            1,
            127,
            128,
            300,
            16#ffffffff,
            16#7fffffffffffffff,
            16#8000000000000000,
            16#ffffffffffffffff
        ]
    ],
    ?assertEqual(1, trevrpc_fields:zigzag(16#ffffffffffffffff)),
    ?assertEqual(16#fffffffffffffffe, trevrpc_fields:zigzag(16#7fffffffffffffff)),
    ?assertEqual(16#ffffffffffffffff, trevrpc_fields:unzigzag(1)).

decimals_use_binary_rounding_test() ->
    %% n / 10^e in binary64, and for a float rounded again to binary32.
    Bits32 = fun(F) ->
        <<B:32>> = <<F:32/float>>,
        B
    end,
    [
        ?assertEqual(Want, trevrpc_fields:unscale(Width, N, Exp))
     || {Width, N, Exp, Want} <- [
            {8, 12345, 2, double_bits(123.45)},
            {8, -1, 9, double_bits(-1.0e-9)},
            {4, 12345, 2, Bits32(123.45)},
            {4, 1, 1, Bits32(0.1)},
            {8, 0, 3, 0},
            %% Past 2^53, where an integer has no exact float: rounds to even.
            {8, 9007199254740993, 0, double_bits(9007199254740992.0)},
            {8, 9007199254740995, 0, double_bits(9007199254740996.0)},
            {8, 9223372036854775807, 0, double_bits(9223372036854775808.0)}
        ]
    ].

a_table_drops_the_oldest_values_test() ->
    {Table, _} = lists:foldl(
        fun(I, {Table, Index}) ->
            Value = iolist_to_binary(io_lib:format("value-~3..0b", [I])),
            {Pushed, Dropped} = trevrpc_fields:table_push(Value, Table, 128, 4096),
            ?assert(trevrpc_fields:table_len(Pushed) =< 128),
            ?assert(element(4, Pushed) =< 4096),
            ?assertEqual({ok, 0}, trevrpc_fields:table_age(I, Pushed)),
            {Pushed, Index + length(Dropped)}
        end,
        {{table, 0, 0, 0, #{}}, 0},
        lists:seq(0, 299)
    ),
    ?assertEqual(128, trevrpc_fields:table_len(Table)),
    ?assertEqual(error, trevrpc_fields:table_age(299 - 128, Table)),
    %% Large values drop several at once.
    {Big, Dropped} = trevrpc_fields:table_push(binary:copy(<<"x">>, 4096), Table, 128, 4096),
    ?assertEqual(1, trevrpc_fields:table_len(Big)),
    ?assertEqual(128, length(Dropped)).

%% What the sender wrote is not what it writes today: nothing is held to the
%% bytes of the golden payloads, which the Rust sender wrote, but the Go, Rust
%% and Erlang senders make the same choices, so the Erlang sender reproduces
%% every payload of every sequence. A change to its heuristics that breaks this
%% makes its payloads differ from the other clients'.
the_sender_writes_the_golden_payloads_test_() ->
    Vectors = vectors(),
    [
        {binary_to_list(Name), fun() ->
            lists:foldl(
                fun({Payload, Message}, Encoder) ->
                    {ok, Out, Next} = trevrpc_fields_encoder:encode(Encoder, Message),
                    ?assertEqual(Payload, iolist_to_binary(Out)),
                    Next
                end,
                trevrpc_fields_encoder:new(),
                sequence(<<"fields.", Name/binary>>, Vectors)
            )
        end}
     || Name <- names(<<"fields">>)
    ].

%% Noise is rejected, never a crash, as a first payload and as a later one.
random_payloads_never_crash_test() ->
    rand:seed(exsss, {11, 1, 1}),
    [{First, _} | _] = sequence(<<"fields.quote">>, vectors()),
    {ok, _, Warm} = trevrpc_fields:decode(trevrpc_fields:new(), First, ?MAX),
    [
        begin
            Payload = rand:bytes(rand:uniform(64) - 1),
            ?assert(
                decoded_or_rejected(trevrpc_fields:decode(trevrpc_fields:new(), Payload, 1 bsl 16))
            ),
            ?assert(decoded_or_rejected(trevrpc_fields:decode(Warm, Payload, 1 bsl 16)))
        end
     || _ <- lists:seq(1, 5000)
    ].

decoded_or_rejected({ok, Message, _State}) when is_binary(Message) -> true;
decoded_or_rejected({error, {too_large, Size}}) when is_integer(Size) -> true;
decoded_or_rejected({error, {invalid, Reason}}) when is_binary(Reason) -> true;
decoded_or_rejected(_) -> false.
