%% Stream compression, checked against testdata/zstd-golden-vectors.txt.
-module(trevrpc_zstd_stream_tests).

-include_lib("eunit/include/eunit.hrl").

-define(MAX, 4194304).

vectors() -> trevrpc_zstd_tests:vectors().

config() -> trevrpc_zstd_tests:config().

%% The payloads and messages of the golden sequence `Name`, in order.
sequence(Name) ->
    Vectors = vectors(),
    sequence(Name, 0, Vectors).

sequence(Name, I, Vectors) ->
    Key = <<"stream.", Name/binary, ".", (integer_to_binary(I))/binary>>,
    case Vectors of
        #{<<Key/binary, ".payload">> := Payload, <<Key/binary, ".message">> := Message} ->
            [{Payload, Message} | sequence(Name, I + 1, Vectors)];
        #{} ->
            []
    end.

decode_all(Decoder, []) ->
    Decoder;
decode_all(Decoder, [{Payload, Message} | Rest]) ->
    {ok, Decoded, Next} = trevrpc_zstd_stream:decode(Decoder, Payload, ?MAX),
    ?assertEqual(Message, Decoded),
    decode_all(Next, Rest).

receivers_follow_the_golden_vectors_test_() ->
    [
        {binary_to_list(Name), fun() ->
            Sequence = sequence(Name),
            ?assert(length(Sequence) >= 2),
            decode_all(trevrpc_zstd_stream:decoder(config(), all), Sequence)
        end}
     || Name <- [<<"plain">>, <<"seeded">>, <<"reset">>, <<"empty">>]
    ].

receivers_reject_the_bad_vectors_test() ->
    Vectors = vectors(),
    Decoder = trevrpc_zstd_stream:decoder(config(), all),
    Bad = [P || K := P <- Vectors, binary:part(K, 0, min(11, byte_size(K))) =:= <<"stream_bad.">>],
    ?assert(length(Bad) >= 9),
    [?assertMatch({error, {invalid, _}}, trevrpc_zstd_stream:decode(Decoder, P, ?MAX)) || P <- Bad],
    ?assertMatch(
        {error, {too_large, _}},
        trevrpc_zstd_stream:decode(
            Decoder, maps:get(<<"stream_too_large.zeros.payload">>, Vectors), ?MAX
        )
    ).

a_seeded_frame_needs_an_accepted_dictionary_test() ->
    [{Payload, _} | _] = sequence(<<"seeded">>),
    ?assertMatch(
        {error, {invalid, _}},
        trevrpc_zstd_stream:decode(trevrpc_zstd_stream:decoder(config(), [0]), Payload, ?MAX)
    ).

a_chunk_must_decompress_to_its_size_test() ->
    [{<<_:2, _:14, Chunk/binary>>, Message} | _] = sequence(<<"plain">>),
    Decoder = trevrpc_zstd_stream:decoder(config(), all),
    Size = byte_size(Message),
    [
        ?assertMatch(
            {error, {invalid, _}},
            trevrpc_zstd_stream:decode(
                Decoder, <<(qmux_varint:encode(S))/binary, Chunk/binary>>, ?MAX
            )
        )
     || S <- [Size - 1, Size + 1]
    ],
    %% A chunk that continues a frame no one opened.
    [_, {Second, _} | _] = sequence(<<"plain">>),
    ?assertMatch({error, {invalid, _}}, trevrpc_zstd_stream:decode(Decoder, Second, ?MAX)).

%% What an encoder's parameters fix in a stream payload, whichever libzstd
%% version writes its blocks: the message size, the frame header when the
%% chunk starts a frame, and what the chunk reveals about its frame.
shape(Payload, AtFrameStart) ->
    {Size, Chunk} = qmux_varint:decode(Payload),
    Parsed = trevrpc_zstd_stream:parse_chunk(Chunk, AtFrameStart),
    Header =
        case {Parsed, Chunk} of
            {{true, _, _}, <<_:6, DictFlag:2, _/binary>>} ->
                binary:part(Chunk, 0, 2 + element(DictFlag + 1, {0, 1, 2, 4}));
            _ ->
                <<>>
        end,
    {Size, Header, Parsed}.

senders_write_the_golden_frame_headers_and_chunks_test_() ->
    %% Other libzstd versions may write other blocks than the vectors'
    %% libzstd did, so the encoder is held to what its parameters fix, and a
    %% fresh decoder must decode its chunks.
    [
        {binary_to_list(Name), fun() ->
            {ok, Encoder} = trevrpc_zstd_stream:encoder(config(), Seed, 1),
            Decoder = trevrpc_zstd_stream:decoder(config(), all),
            lists:foldl(
                fun({Payload, Message}, {Enc, Dec, AtFrameStart}) ->
                    {Out, NextEnc} = trevrpc_zstd_stream:encode(Enc, Message),
                    Written = iolist_to_binary(Out),
                    Expected = shape(Payload, AtFrameStart),
                    ?assertEqual(Expected, shape(Written, AtFrameStart)),
                    {ok, Message, NextDec} = trevrpc_zstd_stream:decode(Dec, Written, ?MAX),
                    Next =
                        case Expected of
                            {0, _, _} -> AtFrameStart;
                            {_, _, {_, _, Ends}} -> Ends
                        end,
                    {NextEnc, NextDec, Next}
                end,
                {Encoder, Decoder, true},
                sequence(Name)
            )
        end}
     || {Name, Seed} <- [{<<"plain">>, 0}, {<<"seeded">>, 1}, {<<"empty">>, 0}]
    ].

message(I) ->
    iolist_to_binary(
        io_lib:format(
            "{\"service\":\"search\",\"region\":\"us-east-1\",\"status\":404,\"latency_ms\":~b}",
            [I + 100]
        )
    ).

%% Sends `Messages` through `Sender`, decoding what goes stream-compressed,
%% and returns how many did.
round_trip(Sender0, Messages, Account) ->
    Config = config(),
    {_, _, Streamed} = lists:foldl(
        fun(Message, {Sender, Decoder, Count}) ->
            case trevrpc_zstd_stream:next(Sender, Message, Config, 0, Account) of
                {stream, Payload, Next} ->
                    {ok, Message, Decoded} = trevrpc_zstd_stream:decode(
                        Decoder, iolist_to_binary(Payload), ?MAX
                    ),
                    {Next, Decoded, Count + 1};
                {message, Next} ->
                    {Next, Decoder, Count}
            end
        end,
        {Sender0, trevrpc_zstd_stream:decoder(Config, all), 0},
        Messages
    ),
    Streamed.

senders_start_at_the_third_message_once_enabled_test() ->
    Yes = fun(_, _) -> true end,
    Messages = [message(I) || I <- lists:seq(1, 10)],
    ?assertEqual(8, round_trip(trevrpc_zstd_stream:sender(true), Messages, Yes)),
    ?assertEqual(0, round_trip(trevrpc_zstd_stream:sender(false), Messages, Yes)),
    %% A spent budget keeps the direction per message.
    ?assertEqual(0, round_trip(trevrpc_zstd_stream:sender(true), Messages, fun(_, _) -> false end)),
    %% Enabled late, it starts with the next message.
    Config = config(),
    {message, S1} = trevrpc_zstd_stream:next(
        trevrpc_zstd_stream:sender(false), <<"a">>, Config, 0, Yes
    ),
    {message, S2} = trevrpc_zstd_stream:next(S1, <<"b">>, Config, 0, Yes),
    {message, S3} = trevrpc_zstd_stream:next(S2, <<"c">>, Config, 0, Yes),
    ?assertMatch(
        {stream, _, _},
        trevrpc_zstd_stream:next(trevrpc_zstd_stream:enable(S3), <<"d">>, Config, 0, Yes)
    ).

an_empty_message_is_an_empty_chunk_even_before_the_frame_header_test() ->
    {ok, Encoder} = trevrpc_zstd_stream:encoder(config(), 0, 1),
    {Empty, E1} = trevrpc_zstd_stream:encode(Encoder, <<>>),
    ?assertEqual(<<0>>, iolist_to_binary(Empty)),
    {First, _} = trevrpc_zstd_stream:encode(E1, message(1)),
    Decoder = trevrpc_zstd_stream:decoder(config(), all),
    {ok, <<>>, D1} = trevrpc_zstd_stream:decode(Decoder, <<0>>, ?MAX),
    ?assertMatch({ok, _, _}, trevrpc_zstd_stream:decode(D1, iolist_to_binary(First), ?MAX)).

senders_end_frames_before_the_window_wraps_test() ->
    {ok, Encoder} = trevrpc_zstd_stream:encoder(config(), 1, 1),
    Decoder = trevrpc_zstd_stream:decoder(config(), all),
    %% 20 KiB messages: the third brings the frame to 60 KiB and ends it, so
    %% the fourth starts a new frame, again from the dictionary.
    Messages = [crypto:strong_rand_bytes(20480) || _ <- lists:seq(1, 4)],
    {_, _, Starts} = lists:foldl(
        fun(Message, {Enc, Dec, Acc}) ->
            {Out, NextEnc} = trevrpc_zstd_stream:encode(Enc, Message),
            Payload = iolist_to_binary(Out),
            {ok, Message, NextDec} = trevrpc_zstd_stream:decode(Dec, Payload, ?MAX),
            {_, Chunk} = qmux_varint:decode(Payload),
            %% A frame header carrying Dictionary_ID 1: descriptor with a
            %% one-byte ID, a window descriptor, then the ID.
            Start =
                case Chunk of
                    <<1, _Window, 1, _/binary>> -> 1;
                    _ -> 0
                end,
            {NextEnc, NextDec, [Start | Acc]}
        end,
        {Encoder, Decoder, []},
        Messages
    ),
    ?assertEqual([1, 0, 0, 1], lists:reverse(Starts)).

budgets_reserve_and_release_test() ->
    ?assertEqual(undefined, trevrpc_zstd_stream:budget(0)),
    ?assertNot(trevrpc_zstd_stream:reserve(undefined, 1)),
    Budget = trevrpc_zstd_stream:budget(1000),
    ?assert(trevrpc_zstd_stream:reserve(Budget, 600)),
    ?assertNot(trevrpc_zstd_stream:reserve(Budget, 600)),
    ok = trevrpc_zstd_stream:release(Budget, 600),
    ?assert(trevrpc_zstd_stream:reserve(Budget, 1000)),
    ?assertNot(trevrpc_zstd_stream:reserve(Budget, 1)).

%%% Field compression

%% Sends `Messages` through `Sender` with `Account`, decoding every frame with
%% a receiver of everything, and returns the kinds of the frames in order, the
%% sender, and what `Account` was asked.
field_round_trip(Sender0, Messages, Account) ->
    Config = config(),
    {Kinds, Sender, _} = lists:foldl(
        fun(Message, {Kinds, Sender, Decoder}) ->
            case trevrpc_zstd_stream:next(Sender, Message, Config, 0, Account) of
                {message, Next} ->
                    {[message | Kinds], Next, Decoder};
                {Kind, Payload, Next} ->
                    Type = trevrpc_zstd_stream:frame_type(Kind),
                    ?assert(trevrpc_zstd_stream:takes(Type, Decoder)),
                    {ok, Message, Decoded} = trevrpc_zstd_stream:decode(
                        Type, Decoder, iolist_to_binary(Payload), ?MAX
                    ),
                    {[Kind | Kinds], Next, Decoded}
            end
        end,
        {[], Sender0, trevrpc_zstd_stream:with_fields(trevrpc_zstd_stream:decoder(Config, all))},
        Messages
    ),
    {lists:reverse(Kinds), Sender}.

%% An account that takes everything, and tells the test what it was asked.
account(Reply) ->
    Self = self(),
    fun(What, Cost) ->
        Self ! {account, What, Cost},
        Reply(What)
    end.

accounted() ->
    receive
        {account, What, Cost} -> [{What, Cost} | accounted()]
    after 0 -> []
    end.

fields_sender(Enabled) ->
    trevrpc_zstd_stream:with_fields(trevrpc_zstd_stream:sender(true), 1 bsl 20, Enabled).

quotes() -> trevrpc_fields_tests:messages(<<"quote">>).

field_senders_take_the_messages_once_enabled_test() ->
    Yes = account(fun(_) -> true end),
    Quotes = quotes(),
    {Kinds, _} = field_round_trip(fields_sender(true), Quotes, Yes),
    %% Field-compressed from the first message, and with zstd once its context
    %% starts at the third while it pays.
    ?assertMatch([field, field | _], Kinds),
    ?assert(lists:all(fun(Kind) -> Kind =:= field orelse Kind =:= zstd_field end, Kinds)),
    ?assert(lists:member(zstd_field, Kinds)),
    %% Not enabled yet, they go as they did before.
    {Before, _} = field_round_trip(fields_sender(false), Quotes, Yes),
    ?assertEqual([], [Kind || Kind <- Before, Kind =:= field orelse Kind =:= zstd_field]),
    ?assertMatch([message, message, stream | _], Before),
    %% Enabled late, with the next message.
    Sender = fields_sender(false),
    {message, S1} = trevrpc_zstd_stream:next(Sender, hd(Quotes), config(), 0, Yes),
    ?assertMatch(
        {field, _, _},
        trevrpc_zstd_stream:next(
            trevrpc_zstd_stream:enable_fields(S1), lists:nth(2, Quotes), config(), 0, Yes
        )
    ),
    %% A sender without field compression ignores the answer.
    ?assertMatch(
        {message, _},
        trevrpc_zstd_stream:next(
            trevrpc_zstd_stream:enable_fields(trevrpc_zstd_stream:sender(false)),
            hd(Quotes),
            config(),
            0,
            Yes
        )
    ).

field_senders_send_what_the_field_encoder_declines_another_way_test() ->
    Yes = account(fun(_) -> true end),
    Quotes = quotes(),
    %% JSON is not protobuf, so it goes per message, and the zstd context takes
    %% it from the third; the field state is left as it was.
    Mixed = lists:append([[Quote, message(I)] || {I, Quote} <- lists:enumerate(Quotes)]),
    {Kinds, _} = field_round_trip(fields_sender(true), Mixed, Yes),
    ?assertEqual(
        length(Quotes), length([Kind || Kind <- Kinds, Kind =:= field orelse Kind =:= zstd_field])
    ),
    ?assertMatch([field, message, zstd_field, stream | _], Kinds).

field_senders_stop_past_the_frame_size_test() ->
    Yes = account(fun(_) -> true end),
    Sender = trevrpc_zstd_stream:with_fields(trevrpc_zstd_stream:sender(true), 8, true),
    %% The payload is larger than the receiver takes, and the encoder has seen
    %% the message the receiver never will, so no later message is
    %% field-compressed.
    {Kinds, _} = field_round_trip(Sender, quotes(), Yes),
    ?assertEqual([], [Kind || Kind <- Kinds, Kind =:= field orelse Kind =:= zstd_field]).

field_senders_reserve_what_their_state_holds_in_steps_test() ->
    Step = trevrpc_zstd_stream:field_step(),
    %% 100 fields of random values, which the sender keeps a view of.
    rand:seed(exsss, {5, 5, 5}),
    Wide = fun() ->
        iolist_to_binary([
            <<((Field bsl 3) bor 2), 40, (rand:bytes(40))/binary>>
         || Field <- lists:seq(1, 15)
        ])
    end,
    Messages = [Wide() || _ <- lists:seq(1, 40)],
    Yes = account(fun(_) -> true end),
    {Kinds, _} = field_round_trip(fields_sender(true), Messages, Yes),
    ?assert(lists:all(fun(Kind) -> Kind =/= message end, Kinds)),
    Reserved = [Cost || {reserve, Cost} <- accounted(), Cost =:= Step],
    %% A step covers the first message; the tables take more.
    ?assert(length(Reserved) >= 3),
    %% A budget with room for one step and the zstd context stops field
    %% compression when the state outgrows the step, and gives back what the
    %% direction reserved. The message that crossed still goes out as a field
    %% message, and the ones after it go another way.
    Budget = trevrpc_zstd_stream:budget(Step + trevrpc_zstd_stream:encoder_cost()),
    Spent = fun
        (reserve, Cost) -> trevrpc_zstd_stream:reserve(Budget, Cost);
        (release, Cost) -> trevrpc_zstd_stream:release(Budget, Cost) =:= ok
    end,
    {Stopped, _} = field_round_trip(fields_sender(true), Messages, Spent),
    ?assertMatch([field | _], Stopped),
    Fields = length([Kind || Kind <- Stopped, Kind =:= field orelse Kind =:= zstd_field]),
    ?assert(Fields > 0 andalso Fields < length(Messages)),
    %% What it gave back is what it held: the zstd context's cost remains.
    ?assert(trevrpc_zstd_stream:reserve(Budget, Step)),
    ?assertNot(trevrpc_zstd_stream:reserve(Budget, 1)).

field_gate_tries_zstd_again_every_32_messages_test() ->
    Yes = account(fun(_) -> true end),
    %% Random text zstd cannot shrink: unique values of 40 bytes.
    rand:seed(exsss, {6, 6, 6}),
    Messages = [<<10, 40, (rand:bytes(40))/binary>> || _ <- lists:seq(1, 140)],
    {Kinds, _} = field_round_trip(fields_sender(true), Messages, Yes),
    Zstd = [I || {I, zstd_field} <- lists:enumerate(Kinds)],
    %% It tries from the third message, which starts the context, while it
    %% pays, and then once every 33 messages.
    ?assertMatch([3 | _], Zstd),
    Later = [I || I <- Zstd, I > 10],
    ?assert(length(Later) >= 3),
    ?assertEqual(
        [33], lists:usort([B - A || {A, B} <- lists:zip(lists:droplast(Later), tl(Later))])
    ).

decoders_take_the_frames_of_their_directions_test() ->
    Zstd = trevrpc_zstd_stream:decoder(config(), all),
    Fields = trevrpc_zstd_stream:field_decoder(),
    Both = trevrpc_zstd_stream:with_fields(Zstd),
    Takes = fun(Decoder) ->
        [
            trevrpc_zstd_stream:takes(Type, Decoder)
         || Type <- [zstd_stream_message, field_message, zstd_field_message]
        ]
    end,
    ?assertEqual([true, false, false], Takes(Zstd)),
    ?assertEqual([false, true, false], Takes(Fields)),
    ?assertEqual([true, true, true], Takes(Both)).

receivers_follow_the_golden_field_vectors_test_() ->
    Vectors = trevrpc_fields_tests:vectors(),
    [
        {binary_to_list(Name), fun() ->
            Sequence = trevrpc_fields_tests:sequence(<<"zfields.", Name/binary>>, Vectors),
            ?assert(length(Sequence) >= 2),
            lists:foldl(
                fun({Payload, Message}, Decoder) ->
                    {ok, Message, Next} = trevrpc_zstd_stream:decode(
                        zstd_field_message, Decoder, Payload, ?MAX
                    ),
                    Next
                end,
                trevrpc_zstd_stream:with_fields(trevrpc_zstd_stream:decoder(config(), all)),
                Sequence
            )
        end}
     || Name <- [<<"quote">>, <<"metric">>]
    ].

a_field_message_size_is_checked_before_it_is_decompressed_test() ->
    [{Payload, _} | _] = trevrpc_fields_tests:sequence(
        <<"zfields.quote">>, trevrpc_fields_tests:vectors()
    ),
    Decoder = trevrpc_zstd_stream:with_fields(trevrpc_zstd_stream:decoder(config(), all)),
    ?assertMatch(
        {error, {too_large, _}}, trevrpc_zstd_stream:decode(zstd_field_message, Decoder, Payload, 4)
    ),
    %% A payload that does not decode as fields, though it decompresses.
    {ok, Encoder} = trevrpc_zstd_stream:encoder(config(), 0, 1),
    {Garbage, _} = trevrpc_zstd_stream:encode(Encoder, <<12, 12, 12>>),
    ?assertMatch(
        {error, {invalid, _}},
        trevrpc_zstd_stream:decode(zstd_field_message, Decoder, iolist_to_binary(Garbage), ?MAX)
    ).
