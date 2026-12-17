-module(trevrpc_fields_encoder).
-moduledoc """
The sender of field compression: it encodes the messages of one direction
of a call as FIELD_MESSAGE payloads (see `m:trevrpc_fields` for the format
and the receiver).

The format leaves a sender its choices, and this one makes them as the Go
and Rust senders do, so every client compresses alike. It classifies
length-delimited values (text is a string, a value that parses as a message
a nested message, anything else bytes), chooses each slot's encoding from
what each would have cost its recent values and announces every change,
stores a string, bytes or message slot's values while that pays, and tracks
what its state holds so that its caller can reserve exactly that much
memory.

The state is one value, which `encode/2` returns with each payload.
""".

-include("trevrpc_fields.hrl").

-type kind() :: ?KIND_TYPE.

-export([new/0, encode/2, held/1, usable/1]).

-ifdef(TEST).
-export([recount/1, slot_modes/1]).
-endif.

-export_type([encoder/0]).

%% Sender limits, not part of the format: the string, bytes and message slots
%% whose would-be hits the sender tracks while they are literal, in shadow
%% tables of their own (slots beyond them only store while they start out
%% storing), and what a shadow table holds, enough to see whether a slot's
%% values repeat, which is all it is for.
-define(MAX_SHADOWED, 32).
-define(SHADOW_ENTRIES, 32).
-define(SHADOW_BYTES, 1024).

%% What the sender counts toward what its state holds (`held`) for each slot,
%% each layout and each layout field, the size of a layout's step in the
%% other runtimes included.
-define(SLOT_COST, 192).
-define(LAYOUT_COST, 96).
-define(LAYOUT_FIELD_COST, 40).

%% How much cheaper, in the units of the costs (eighths of a byte), a
%% candidate must have been than a slot's encoding before the sender switches
%% to it: about half a byte per value.
-define(SWITCH_MARGIN, 32).
%% A string, bytes or message slot starts storing again once this many of a
%% window of its values would have been found in its table.
-define(STORE_WINDOW, 8).
-define(STORE_HITS, 2).
%% How many values in a row a storing slot whose table is full may miss it
%% before it stops. While the table has room, misses only fill it.
-define(STOP_AFTER, 32).
%% How many values a fixed-width slot skips looking for a decimal exponent
%% after a search failed.
-define(EXP_BACKOFF, 16).

-define(MAX_COST_LENGTH, (16#FFFFFFFF bsr 8)).

%% What the sender alone tracks about a slot, to choose its encoding: the
%% decaying costs of up to five candidate encodings, a fixed-width slot's
%% decimal exponent with its previous value's decimal integer at it and how
%% long to skip searching for one, and for a string, bytes or message slot the
%% index of its active table (its own while storing, a shadow table while
%% literal) from value to number, and what its values would have hit.
-record(stats, {
    costs = {0, 0, 0, 0, 0} :: {
        non_neg_integer(),
        non_neg_integer(),
        non_neg_integer(),
        non_neg_integer(),
        non_neg_integer()
    },
    exp = 0 :: 0..9,
    exp_prev = 0 :: integer(),
    exp_prev_ok = false :: boolean(),
    backoff = 0 :: non_neg_integer(),
    index = #{} :: #{binary() => non_neg_integer()},
    shadow = #table{} :: #table{},
    shadowed = false :: boolean(),
    seen = 0 :: non_neg_integer(),
    hits = 0 :: non_neg_integer(),
    misses = 0 :: non_neg_integer()
}).

%% A field of the message being encoded: the type of the message it is in (-1
%% for one not introduced yet), its tag and kind, its value (a varint's, a
%% fixed-width one's bits, a string's, bytes' or nested message's bytes), and
%% a nested message's own fields.
-record(node, {
    ty :: integer(),
    kind :: kind(),
    tag :: non_neg_integer(),
    value :: non_neg_integer() | binary(),
    children :: [#node{}] | undefined
}).

-record(encoder, {
    state :: #fields{},
    stats = #{} :: #{non_neg_integer() => #stats{}},
    %% Finds a layout the encoder sent by its type and its tags and kinds, and
    %% the position it holds in the layout table.
    layouts = #{} :: #{{non_neg_integer(), [{non_neg_integer(), kind()}]} => non_neg_integer()},
    %% The slots that keep a shadow table.
    shadowed = 0 :: non_neg_integer(),
    %% About how much memory the state holds, in bytes: its slots, layouts and
    %% stored values, counted as they come and go, so that a sender can reserve
    %% what it holds as it grows instead of the most it could ever hold.
    held = 0 :: non_neg_integer(),
    %% Set when encoding failed partway, after which the state no longer
    %% matches the receiver's.
    broken = false :: boolean()
}).

-opaque encoder() :: #encoder{}.

-doc "The sender of a direction that has sent no field-compressed message yet.".
-spec new() -> encoder().
new() ->
    #encoder{state = trevrpc_fields:new()}.

-doc """
About how many bytes the encoder's state holds now, which never exceeds
the memory a direction's sender can hold.
""".
-spec held(encoder()) -> non_neg_integer().
held(#encoder{held = Held}) -> Held.

-doc "Whether the encoder can encode messages: its state matches the receiver's.".
-spec usable(encoder()) -> boolean().
usable(#encoder{broken = Broken}) -> not Broken.

-doc """
Encodes `Message` as a FIELD_MESSAGE payload, or declines it, which leaves
the encoder as it was: the message is not canonical protobuf (minimal
varints, no groups), has too many fields at its top level, or would
introduce more slots or types than are left. The caller then sends it in
another frame.
""".
-spec encode(encoder(), binary()) -> {ok, iodata(), encoder()} | {declined, encoder()}.
encode(#encoder{broken = true} = Encoder, _Message) ->
    {declined, Encoder};
encode(#encoder{state = State} = Encoder, Message) ->
    case parse(0, Message, 0, State) of
        {ok, Nodes} ->
            case fits(Nodes, State) of
                true ->
                    case encode_top(Nodes, Encoder) of
                        {ok, Out, Next} ->
                            {ok, Out, Next};
                        error ->
                            %% Not reached: fits checked every limit. The state
                            %% may have changed without the receiver seeing it,
                            %% so the direction sends no more field-compressed
                            %% messages.
                            {declined, Encoder#encoder{broken = true}}
                    end;
                false ->
                    {declined, Encoder}
            end;
        error ->
            {declined, Encoder}
    end.

%%% Parsing

%% A protobuf varint in its minimal encoding, which writing it back
%% reproduces.
canonical(<<0:1, Value:7, Rest/binary>>) -> {Value, Rest};
canonical(Bin) -> canonical(Bin, 0, 0).

canonical(<<0:1, 0:7, _/binary>>, _Shift, _Acc) ->
    error;
canonical(<<0:1, B:7, Rest/binary>>, Shift, Acc) when Shift < 63; B =< 1 ->
    {Acc bor (B bsl Shift), Rest};
canonical(<<1:1, B:7, Rest/binary>>, Shift, Acc) when Shift < 63 ->
    canonical(Rest, Shift + 7, Acc bor (B bsl Shift));
canonical(_, _, _) ->
    error.

%% Whether `Value` reads as text: valid UTF-8 without control characters.
%% Such a value is sent as a string even when it also parses as a message.
looks_like_text(<<>>) ->
    false;
looks_like_text(Value) ->
    case text(Value, ascii) of
        ascii -> true;
        wide -> trevrpc_pb:valid_utf8(Value);
        control -> false
    end.

%% Whether `Value` has a control character, and else whether it needs the
%% UTF-8 check: only a value with a byte past ASCII does.
text(<<>>, Kind) -> Kind;
text(<<B, Rest/binary>>, Kind) when B >= 16#20, B < 16#7f -> text(Rest, Kind);
text(<<B, Rest/binary>>, _Kind) when B >= 16#80 -> text(Rest, wide);
text(_, _Kind) -> control.

%% Whether `Value` parses as a canonical protobuf message, its own fields
%% only.
parses_as_message(<<>>) ->
    true;
parses_as_message(Value) ->
    case canonical(Value) of
        {Tag, Rest} when Tag bsr 3 =/= 0 ->
            case Tag band 7 of
                0 ->
                    case canonical(Rest) of
                        {_, Next} -> parses_as_message(Next);
                        error -> false
                    end;
                1 ->
                    case Rest of
                        <<_:8/binary, Next/binary>> -> parses_as_message(Next);
                        _ -> false
                    end;
                5 ->
                    case Rest of
                        <<_:4/binary, Next/binary>> -> parses_as_message(Next);
                        _ -> false
                    end;
                2 ->
                    case canonical(Rest) of
                        {Length, Data} when Length =< byte_size(Data) ->
                            <<_:Length/binary, Next/binary>> = Data,
                            parses_as_message(Next);
                        _ ->
                            false
                    end;
                _ ->
                    false
            end;
        _ ->
            false
    end.

%% The kind of a length-delimited field with tag `Tag` in type `Ty` (-1 if not
%% introduced yet) and `Value`. A field the type has only as a string or bytes
%% stays one; otherwise text is a string, a value that parses is a message, and
%% anything else is bytes.
classify(Ty, Tag, Value, #fields{keys = Keys}) ->
    {Message, Bytes} =
        case Ty >= 0 of
            true -> {is_map_key({Ty, message, Tag}, Keys), is_map_key({Ty, bytes, Tag}, Keys)};
            false -> {false, false}
        end,
    if
        Bytes, not Message ->
            bytes;
        true ->
            case looks_like_text(Value) of
                true ->
                    bytes;
                false ->
                    case
                        (Message andalso parses_as_message(Value)) orelse
                            (not Bytes andalso Value =/= <<>> andalso parses_as_message(Value))
                    of
                        true -> message;
                        false -> bytes
                    end
            end
    end.

%% The fields of a message of type `Ty` (-1 for a type not introduced yet) at
%% depth `Depth`, with those of its nested messages. A value that only looked
%% like a message, or nests too deeply, becomes bytes.
parse(Ty, Message, Depth, State) ->
    case fields(Ty, Message, State, [], 0) of
        {ok, Nodes} -> {ok, [nest(Node, Depth, State) || Node <- Nodes]};
        error -> error
    end.

fields(_Ty, <<>>, _State, Acc, _Count) ->
    {ok, lists:reverse(Acc)};
fields(_Ty, _Rest, _State, _Acc, Count) when Count >= ?MAX_LAYOUT_FIELDS ->
    error;
fields(Ty, In, State, Acc, Count) ->
    case field(Ty, In, State) of
        {ok, Node, Rest} -> fields(Ty, Rest, State, [Node | Acc], Count + 1);
        error -> error
    end.

field(Ty, In0, State) ->
    case canonical(In0) of
        {Tag, In1} when Tag bsr 3 =/= 0 ->
            case Tag band 7 of
                0 ->
                    case canonical(In1) of
                        {Value, Rest} -> {ok, node(Ty, varint, Tag, Value), Rest};
                        error -> error
                    end;
                1 ->
                    case In1 of
                        <<Value:64/little, Rest/binary>> -> {ok, node(Ty, i64, Tag, Value), Rest};
                        _ -> error
                    end;
                5 ->
                    case In1 of
                        <<Value:32/little, Rest/binary>> -> {ok, node(Ty, i32, Tag, Value), Rest};
                        _ -> error
                    end;
                2 ->
                    case canonical(In1) of
                        {Length, Data} when Length =< byte_size(Data) ->
                            <<Value:Length/binary, Rest/binary>> = Data,
                            {ok, node(Ty, classify(Ty, Tag, Value, State), Tag, Value), Rest};
                        _ ->
                            error
                    end;
                _ ->
                    error
            end;
        _ ->
            error
    end.

node(Ty, Kind, Tag, Value) ->
    #node{ty = Ty, kind = Kind, tag = Tag, value = Value}.

%% A field that holds a message gets its own fields parsed, as the type its
%% slot has, if it has one.
nest(#node{kind = message, ty = Ty, tag = Tag, value = Value} = Node, Depth, State) ->
    Child =
        case Ty >= 0 andalso State#fields.keys of
            #{{Ty, message, Tag} := Slot} ->
                (map_get(Slot, State#fields.slots))#slot.child;
            _ ->
                -1
        end,
    case Depth < ?MAX_DEPTH andalso parse(Child, Value, Depth + 1, State) of
        {ok, Children} -> Node#node{children = Children};
        _ -> Node#node{kind = bytes}
    end;
nest(Node, _Depth, _State) ->
    Node.

%% Whether encoding the parsed message stays within the limits on slots and
%% types. A field of a type not introduced yet counts as a new slot every time,
%% so the count may be high, never low.
fits(Nodes, #fields{keys = Keys, count = Count, types = Types}) ->
    {Slots, NewTypes, _Seen} = new_keys(Nodes, Keys, {0, 0, #{}}),
    Count + Slots =< ?MAX_SLOTS andalso Types + NewTypes =< ?MAX_TYPES.

new_keys(undefined, _Keys, Acc) ->
    Acc;
new_keys([], _Keys, Acc) ->
    Acc;
new_keys([#node{ty = Ty, kind = Kind, tag = Tag, children = Children} | Rest], Keys, {S, T, Seen}) ->
    Key = {Ty, Kind, Tag},
    {Missing, Seen1} =
        if
            Ty < 0 -> {true, Seen};
            is_map_key(Key, Keys) -> {false, Seen};
            is_map_key(Key, Seen) -> {false, Seen};
            true -> {true, Seen#{Key => true}}
        end,
    Acc1 =
        case {Missing, Kind} of
            {true, message} -> {S + 1, T + 1, Seen1};
            {true, _} -> {S + 1, T, Seen1};
            {false, _} -> {S, T, Seen1}
        end,
    new_keys(Rest, Keys, new_keys(Children, Keys, Acc1)).

%%% Layouts

%% The tags and kinds of a message's fields: what its layout is.
key(Nodes) ->
    [{Tag, Kind} || #node{tag = Tag, kind = Kind} <- Nodes].

%% The body of a new layout: a count, then each field's tag and, for
%% length-delimited fields, kind.
layout_body(Nodes) ->
    [
        trevrpc_pb:encode_varint(length(Nodes))
        | [
            case Kind of
                bytes -> [trevrpc_pb:encode_varint(Tag), 0];
                message -> [trevrpc_pb:encode_varint(Tag), 1];
                _ -> trevrpc_pb:encode_varint(Tag)
            end
         || #node{tag = Tag, kind = Kind} <- Nodes
        ]
    ].

%% Makes the new layout of `Nodes`, of type `Ty` and with `Key`, the encoder's
%% own: its slots are introduced and it takes the next position of the layout
%% table, like the receiver does when it reads the layout.
introduce(Ty, Key, Nodes, #encoder{} = Encoder0) ->
    maybe
        {ok, Steps, Encoder1} ?= introduce_slots(Ty, Nodes, Encoder0, []),
        #encoder{state = State, layouts = Layouts, held = Held0} = Encoder1,
        Position = State#fields.next_layout,
        %% The layout it replaces, if any, is forgotten.
        {Layouts1, Held1} =
            case element(Position + 1, State#fields.layouts) of
                undefined ->
                    {Layouts, Held0};
                #layout{type = OldTy, key = OldKey} ->
                    Cost = ?LAYOUT_COST + length(OldKey) * ?LAYOUT_FIELD_COST,
                    {
                        case Layouts of
                            #{{OldTy, OldKey} := Position} -> maps:remove({OldTy, OldKey}, Layouts);
                            _ -> Layouts
                        end,
                        Held0 - Cost
                    }
            end,
        Layout = #layout{type = Ty, steps = Steps, key = Key},
        {ok, Layout, Encoder1#encoder{
            state = trevrpc_fields:push_layout(Layout, State),
            layouts = Layouts1#{{Ty, Key} => Position},
            held = Held1 + ?LAYOUT_COST + length(Key) * ?LAYOUT_FIELD_COST
        }}
    end.

introduce_slots(_Ty, [], Encoder, Steps) ->
    {ok, lists:reverse(Steps), Encoder};
introduce_slots(
    Ty, [#node{tag = Tag, kind = Kind} | Nodes], #encoder{state = State} = Encoder, Acc
) ->
    case trevrpc_fields:slot(Ty, Tag, Kind, State) of
        {Slot, Next} ->
            Step = {trevrpc_pb:encode_varint(Tag), Slot},
            introduce_slots(Ty, Nodes, with_stats(Slot, Kind, Encoder#encoder{state = Next}), [
                Step | Acc
            ]);
        error ->
            error
    end.

%% Gives a slot the sender introduced for the first time its statistics.
with_stats(Slot, Kind, #encoder{stats = Stats, shadowed = Shadowed, held = Held} = Encoder) ->
    case is_map_key(Slot, Stats) of
        true ->
            Encoder;
        false ->
            Shadow = trevrpc_fields:stores(Kind) andalso Shadowed < ?MAX_SHADOWED,
            Encoder#encoder{
                stats = Stats#{Slot => #stats{shadowed = Shadow}},
                shadowed =
                    case Shadow of
                        true -> Shadowed + 1;
                        false -> Shadowed
                    end,
                held = Held + ?SLOT_COST
            }
    end.

%%% Encoding

%% Encodes the direction's message. The receiver reads the layout, which may
%% introduce slots, before the announcements, so the encoder introduces them in
%% that order too: an announcement that changes how many slots store would
%% otherwise change the encoding a new slot starts with on one side only.
encode_top(Nodes, #encoder{layouts = Layouts, state = State} = Encoder0) ->
    Key = key(Nodes),
    maybe
        {ok, Reference, Body, Layout, Encoder1} ?=
            case Layouts of
                #{{0, Key} := Position} ->
                    {ok, Position + 1, [], element(Position + 1, State#fields.layouts), Encoder0};
                #{} ->
                    case introduce(0, Key, Nodes, Encoder0) of
                        {ok, New, Introduced} -> {ok, 0, layout_body(Nodes), New, Introduced};
                        error -> error
                    end
            end,
        {Updates, Encoder2} = announce(Encoder1),
        Flag =
            case Updates of
                [] -> 0;
                _ -> 1
            end,
        Head = [Updates, Body, trevrpc_pb:encode_varint((Reference bsl 1) bor Flag)],
        {ok, Out, Encoder3} ?= encode_fields(Layout#layout.steps, Nodes, Encoder2, Head),
        {ok, lists:reverse(Out), Encoder3}
    end.

%% Encodes a nested message of type `Ty`: its layout, or a reference to one,
%% and its fields, which the receiver writes behind a length of its own.
encode_nested(Ty, Nodes, #encoder{layouts = Layouts, state = State} = Encoder0, Acc) ->
    Key = key(Nodes),
    maybe
        {ok, Layout, Acc1, Encoder1} ?=
            case Layouts of
                #{{Ty, Key} := Position} ->
                    {ok, element(Position + 1, State#fields.layouts),
                        [trevrpc_pb:encode_varint(Position + 1) | Acc], Encoder0};
                #{} ->
                    case introduce(Ty, Key, Nodes, Encoder0) of
                        {ok, New, Introduced} ->
                            {ok, New, [layout_body(Nodes), 0 | Acc], Introduced};
                        error ->
                            error
                    end
            end,
        encode_fields(Layout#layout.steps, Nodes, Encoder1, Acc1)
    end.

encode_fields([], [], Encoder, Acc) ->
    {ok, Acc, Encoder};
encode_fields([{_Tag, Slot} | Steps], [Node | Nodes], Encoder, Acc) ->
    case encode_field(Slot, Node, Encoder, Acc) of
        {ok, Acc1, Encoder1} -> encode_fields(Steps, Nodes, Encoder1, Acc1);
        error -> error
    end;
encode_fields(_Steps, _Nodes, _Encoder, _Acc) ->
    error.

encode_field(Index, #node{value = V, kind = varint}, Encoder, Acc) ->
    #encoder{state = #fields{slots = Slots} = State, stats = AllStats} = Encoder,
    #{Index := #slot{mode = Mode, prev = Prev, delta = Delta, zdelta = ZDelta} = Slot} = Slots,
    #{Index := Stats} = AllStats,
    D = (V - Prev) band ?UINT64,
    ZD = (trevrpc_fields:unzigzag(V) - trevrpc_fields:unzigzag(Prev)) band ?UINT64,
    Codes = {
        V,
        trevrpc_fields:zigzag(D),
        trevrpc_fields:zigzag((D - Delta) band ?UINT64),
        trevrpc_fields:zigzag(ZD),
        trevrpc_fields:zigzag((ZD - ZDelta) band ?UINT64)
    },
    Out = trevrpc_pb:encode_varint(element(Mode + 1, Codes)),
    Costs = update_costs(Stats#stats.costs, [
        varint_size(element(I, Codes))
     || I <- [1, 2, 3, 4, 5]
    ]),
    Next = Slot#slot{prev = V, delta = D, zdelta = ZD},
    {ok, [Out | Acc], Encoder#encoder{
        state = State#fields{slots = Slots#{Index := Next}},
        stats = AllStats#{Index := Stats#stats{costs = Costs}}
    }};
encode_field(Index, #node{value = Value, kind = Kind}, Encoder, Acc) when
    Kind =:= i64; Kind =:= i32
->
    #encoder{state = #fields{slots = Slots} = State, stats = AllStats} = Encoder,
    #{Index := Slot} = Slots,
    #{Index := Stats} = AllStats,
    Width =
        case Kind of
            i64 -> 8;
            i32 -> 4
        end,
    {Out, Next, Stats1} = encode_fixed(Width, Value, Slot, Stats),
    {ok, [Out | Acc], Encoder#encoder{
        state = State#fields{slots = Slots#{Index := Next}},
        stats = AllStats#{Index := Stats1}
    }};
encode_field(Index, #node{kind = Kind, value = Value} = Node, Encoder, Acc) ->
    #encoder{state = #fields{slots = Slots}, stats = AllStats} = Encoder,
    #{Index := #slot{mode = Mode, table = Own}} = Slots,
    #{Index := Stats} = AllStats,
    Limit =
        case Kind of
            message -> ?MAX_STORED_MESSAGE;
            bytes -> ?MAX_STORED_BYTES
        end,
    Hashed = byte_size(Value) =< Limit,
    Stored = Mode =:= ?STORED,
    Table =
        case Stored of
            true -> Own;
            false -> Stats#stats.shadow
        end,
    Hit =
        case Hashed andalso Stats#stats.index of
            #{Value := Number} ->
                case trevrpc_fields:table_age(Number, Table) of
                    {ok, Age} -> {hit, Age};
                    error -> miss
                end;
            _ ->
                miss
        end,
    Observed = Encoder#encoder{
        stats = AllStats#{Index := observe(Stored, Hit =/= miss, Stats)}
    },
    Length = byte_size(Value),
    case {Kind, Stored, Hit} of
        {bytes, true, {hit, Age1}} ->
            remembered(Index, Hashed, Hit, Value, Observed, [
                trevrpc_pb:encode_varint(Age1 bsl 1) | Acc
            ]);
        {bytes, true, miss} ->
            remembered(Index, Hashed, Hit, Value, Observed, [
                Value, trevrpc_pb:encode_varint((Length bsl 1) bor 1) | Acc
            ]);
        {bytes, false, _} ->
            remembered(Index, Hashed, Hit, Value, Observed, [
                Value, trevrpc_pb:encode_varint(Length) | Acc
            ]);
        {message, true, {hit, Age1}} ->
            remembered(Index, Hashed, Hit, Value, Observed, [
                trevrpc_pb:encode_varint(Age1 + 1) | Acc
            ]);
        {message, _, _} ->
            %% The nested layouts may introduce slots, so the slots are found
            %% again afterwards.
            Child = (map_get(Index, Slots))#slot.child,
            Start =
                case Stored of
                    true -> [0 | Acc];
                    false -> Acc
                end,
            case encode_nested(Child, Node#node.children, Observed, Start) of
                {ok, Out, Nested} -> remembered(Index, Hashed, Hit, Value, Nested, Out);
                error -> error
            end
    end.

remembered(Index, true, miss, Value, Encoder, Acc) ->
    {ok, Acc, remember(Index, Value, Encoder)};
remembered(_Index, _Hashed, _Hit, _Value, Encoder, Acc) ->
    {ok, Acc, Encoder}.

%% Counts a value of a string, bytes or message slot, and whether its table had
%% it.
observe(true, true, Stats) ->
    Stats#stats{misses = 0};
observe(true, false, #stats{misses = Misses} = Stats) ->
    Stats#stats{misses = Misses + 1};
observe(false, Hit, #stats{seen = Seen, hits = Hits} = Stats) ->
    Stats#stats{
        seen = Seen + 1,
        hits =
            case Hit of
                true -> Hits + 1;
                false -> Hits
            end
    }.

%% Stores `Value` in the slot's table while it stores, or in its shadow table
%% while it is literal, and indexes it.
remember(
    Index, Message, #encoder{state = #fields{slots = Slots} = State, stats = AllStats} = Encoder
) ->
    #{Index := #slot{mode = Mode, table = Own} = Slot} = Slots,
    #{Index := #stats{index = Indexed, shadow = Shadow, shadowed = Shadowed} = Stats} = AllStats,
    Stored = Mode =:= ?STORED,
    case Stored orelse Shadowed of
        false ->
            Encoder;
        true ->
            {Table, Entries, Bytes} =
                case Stored of
                    true -> {Own, ?MAX_TABLE_ENTRIES, ?MAX_TABLE_BYTES};
                    false -> {Shadow, ?SHADOW_ENTRIES, ?SHADOW_BYTES}
                end,
            %% The table and its index keep the value alone, not the message it
            %% is part of.
            Value = binary:copy(Message),
            Number = Table#table.next,
            {Pushed, Dropped} = trevrpc_fields:table_push(Value, Table, Entries, Bytes),
            First = Pushed#table.first,
            Index1 = lists:foldl(
                fun(Old, Acc) ->
                    case Acc of
                        #{Old := N} when N < First -> maps:remove(Old, Acc);
                        _ -> Acc
                    end
                end,
                Indexed,
                Dropped
            ),
            DroppedBytes = lists:sum([byte_size(Old) || Old <- Dropped]),
            Held =
                Encoder#encoder.held + byte_size(Value) + 64 - DroppedBytes - length(Dropped) * 64,
            Stats1 = Stats#stats{index = Index1#{Value => Number}},
            {Slot1, Stats2} =
                case Stored of
                    true -> {Slot#slot{table = Pushed}, Stats1};
                    false -> {Slot, Stats1#stats{shadow = Pushed}}
                end,
            Encoder#encoder{
                state = State#fields{slots = Slots#{Index := Slot1}},
                stats = AllStats#{Index := Stats2},
                held = Held
            }
    end.

%%% Fixed-width values

%% Writes a double's or float's bits in the slot's encoding, and updates the
%% sender's view.
encode_fixed(Width, Value, #slot{mode = Mode, prev = Prev, prev_n = PrevN} = Slot, Stats) ->
    X = Value bxor Prev,
    {Control, Mid, Trail} = xor_control(X, Width),
    {Out, PrevN1} =
        case Mode of
            ?FIXED_RAW ->
                {<<Value:Width/little-unit:8>>, PrevN};
            ?FIXED_XOR ->
                {[Control, <<(X bsr (Trail * 8)):Mid/unit:8>>], PrevN};
            _ ->
                case exact_decimal(Width, Value, Mode - ?FIXED_DECIMAL) of
                    {ok, N} ->
                        Code = trevrpc_fields:zigzag((N - PrevN) band ?UINT64) bsl 1,
                        {trevrpc_pb:encode_varint(Code), N};
                    error ->
                        {[1, <<Value:Width/little-unit:8>>], PrevN}
                end
        end,
    %% The sender's view: the decimal candidate at its own exponent.
    #stats{exp = Exp, exp_prev = ExpPrev, exp_prev_ok = ExpPrevOk} = Stats,
    Decimal = exact_decimal(Width, Value, Exp),
    DecimalLength =
        case Decimal of
            {ok, N1} ->
                Before =
                    case ExpPrevOk of
                        true -> ExpPrev;
                        false -> 0
                    end,
                varint_size(trevrpc_fields:zigzag((N1 - Before) band ?UINT64) bsl 1);
            error ->
                Width + 1
        end,
    Costs = update_costs(Stats#stats.costs, [Width, Mid + 1, DecimalLength]),
    Stats1 =
        case Decimal of
            {ok, N2} ->
                Stats#stats{costs = Costs, exp_prev = N2, exp_prev_ok = true};
            error ->
                search_exponent(Width, Value, Stats#stats{
                    costs = Costs, exp_prev = 0, exp_prev_ok = false
                })
        end,
    {Out, Slot#slot{prev = Value, prev_n = PrevN1}, Stats1}.

%% A value with no decimal integer at the slot's exponent looks for another
%% exponent that has one, unless an earlier search failed not long ago.
search_exponent(_Width, _Value, #stats{backoff = Backoff} = Stats) when Backoff > 0 ->
    Stats#stats{backoff = Backoff - 1};
search_exponent(Width, Value, Stats) ->
    search_exponent(Width, Value, Stats, 0).

search_exponent(_Width, _Value, Stats, Exp) when Exp > ?MAX_EXP ->
    Stats#stats{backoff = ?EXP_BACKOFF};
search_exponent(Width, Value, Stats, Exp) ->
    case exact_decimal(Width, Value, Exp) of
        {ok, N} -> Stats#stats{exp = Exp, exp_prev = N, exp_prev_ok = true};
        error -> search_exponent(Width, Value, Stats, Exp + 1)
    end.

%% The decimal integer that unscales exactly to the bits `Raw` at `Exp`, if
%% there is one.
exact_decimal(Width, Raw, Exp) ->
    Float =
        case Width of
            8 ->
                case <<Raw:64>> of
                    <<F:64/float>> -> F;
                    _ -> error
                end;
            4 ->
                case <<Raw:32>> of
                    <<F:32/float>> -> F;
                    _ -> error
                end
        end,
    %% NaN and infinities have no float to match; a larger value has no
    %% decimal integer below 2^53.
    case Float of
        F1 when is_float(F1), F1 > -1.0e16, F1 < 1.0e16 ->
            N = round(F1 * trevrpc_fields:pow10(Exp)),
            case N > -9007199254740992 andalso N < 9007199254740992 of
                true ->
                    case trevrpc_fields:unscale(Width, N, Exp) of
                        Raw -> {ok, N};
                        _ -> error
                    end;
                false ->
                    error
            end;
        _ ->
            error
    end.

%% The XOR encoding of `X` at `Width` bytes: the control byte (leading zero
%% bytes in the high nibble, trailing ones in the low), how many bytes follow
%% it, and the trailing zero bytes.
xor_control(0, 8) ->
    {16#80, 0, 0};
xor_control(0, 4) ->
    {16#40, 0, 0};
xor_control(X, Width) ->
    Lead = max(leading_zero_bytes(X) - (8 - Width), 0),
    Trail = trailing_zero_bytes(X, 0),
    {(Lead bsl 4) bor Trail, max(Width - Lead - Trail, 0), Trail}.

leading_zero_bytes(X) when X >= 1 bsl 56 -> 0;
leading_zero_bytes(X) when X >= 1 bsl 48 -> 1;
leading_zero_bytes(X) when X >= 1 bsl 40 -> 2;
leading_zero_bytes(X) when X >= 1 bsl 32 -> 3;
leading_zero_bytes(X) when X >= 1 bsl 24 -> 4;
leading_zero_bytes(X) when X >= 1 bsl 16 -> 5;
leading_zero_bytes(X) when X >= 1 bsl 8 -> 6;
leading_zero_bytes(_X) -> 7.

trailing_zero_bytes(X, N) when X band 16#FF =:= 0 -> trailing_zero_bytes(X bsr 8, N + 1);
trailing_zero_bytes(_X, N) -> N.

%%% Costs

%% The size of a varint.
varint_size(X) when X < 1 bsl 7 -> 1;
varint_size(X) when X < 1 bsl 14 -> 2;
varint_size(X) when X < 1 bsl 21 -> 3;
varint_size(X) when X < 1 bsl 28 -> 4;
varint_size(X) when X < 1 bsl 35 -> 5;
varint_size(X) when X < 1 bsl 42 -> 6;
varint_size(X) when X < 1 bsl 49 -> 7;
varint_size(X) when X < 1 bsl 56 -> 8;
varint_size(X) when X < 1 bsl 63 -> 9;
varint_size(_X) -> 10.

%% The costs of the candidate encodings, in eighths of a byte, decaying by an
%% eighth per value, after a value that would have taken `Lengths` bytes with
%% each.
update_costs(Costs, Lengths) ->
    update_costs(Lengths, Costs, 1).

update_costs([], Costs, _I) ->
    Costs;
update_costs([Length | Rest], Costs, I) ->
    Cost = element(I, Costs),
    Decayed = Cost - (Cost bsr 3),
    Sum = min(Decayed + min(Length, ?MAX_COST_LENGTH) * 8, 16#FFFFFFFF),
    update_costs(Rest, setelement(I, Costs, Sum), I + 1).

%% The candidate among the first `N` to switch to from `Current` (counted from
%% 0), if one has been clearly cheaper.
switch_to(N, Current, Costs) ->
    Best = cheapest(N, 1, 0, Costs),
    case
        Best =/= Current andalso
            element(Best + 1, Costs) + ?SWITCH_MARGIN < element(Current + 1, Costs)
    of
        true -> {ok, Best};
        false -> none
    end.

cheapest(N, I, Best, _Costs) when I >= N ->
    Best;
cheapest(N, I, Best, Costs) ->
    case element(I + 1, Costs) < element(Best + 1, Costs) of
        true -> cheapest(N, I + 1, I, Costs);
        false -> cheapest(N, I + 1, Best, Costs)
    end.

%%% Announcements

%% Decides each slot's encoding for the next message, switches the slots that
%% change, and returns their announcements: their count, then each slot's number
%% and new encoding.
announce(#encoder{state = #fields{count = Count}} = Encoder0) ->
    {Changes, Encoder1} = propose(0, Count, Encoder0, []),
    {Accepted, Encoder2} = apply_changes(Changes, Encoder1, []),
    Encoder3 = lists:foldl(fun reset_stats/2, Encoder2, Accepted),
    case Accepted of
        [] ->
            {[], Encoder3};
        _ ->
            Updates = [
                trevrpc_pb:encode_varint(length(Accepted))
                | [[trevrpc_pb:encode_varint(Slot), Mode] || {Slot, Mode} <- Accepted]
            ],
            {Updates, Encoder3}
    end.

propose(Count, Count, Encoder, Acc) ->
    {lists:reverse(Acc), Encoder};
propose(Index, Count, #encoder{state = #fields{slots = Slots}, stats = AllStats} = Encoder, Acc) ->
    #{Index := Slot} = Slots,
    #{Index := Stats} = AllStats,
    case propose_mode(Slot, Stats) of
        {{ok, Mode}, Stats1} ->
            propose(
                Index + 1, Count, Encoder#encoder{stats = AllStats#{Index := Stats1}}, [
                    {Index, Mode} | Acc
                ]
            );
        {none, Stats} ->
            propose(Index + 1, Count, Encoder, Acc);
        {none, Stats1} ->
            propose(Index + 1, Count, Encoder#encoder{stats = AllStats#{Index := Stats1}}, Acc)
    end.

%% The encoding a slot should switch to before the next message, if any.
propose_mode(#slot{kind = varint, mode = Mode}, #stats{costs = Costs} = Stats) ->
    {switch_to(5, Mode, Costs), Stats};
propose_mode(#slot{kind = Kind, mode = Mode}, #stats{costs = Costs, exp = Exp} = Stats) when
    Kind =:= i64; Kind =:= i32
->
    Current = min(Mode, ?FIXED_DECIMAL),
    Best =
        case switch_to(3, Current, Costs) of
            {ok, Switch} -> Switch;
            none -> Current
        end,
    Proposed =
        case Best of
            ?FIXED_DECIMAL -> ?FIXED_DECIMAL + Exp;
            _ -> Best
        end,
    case Proposed =/= Mode of
        true -> {{ok, Proposed}, Stats};
        false -> {none, Stats}
    end;
propose_mode(
    #slot{mode = ?LITERAL}, #stats{seen = Seen, hits = Hits} = Stats
) when Seen >= ?STORE_WINDOW ->
    Reset = Stats#stats{seen = 0, hits = 0},
    case Hits >= ?STORE_HITS of
        true -> {{ok, ?STORED}, Reset};
        false -> {none, Reset}
    end;
propose_mode(#slot{mode = ?STORED} = Slot, #stats{misses = Misses} = Stats) when
    Misses >= ?STOP_AFTER
->
    case trevrpc_fields:table_full(Slot) of
        true -> {{ok, ?LITERAL}, Stats};
        false -> {none, Stats}
    end;
propose_mode(_Slot, Stats) ->
    {none, Stats}.

%% Switches the slots as the announcements say, in order, dropping those the
%% format does not allow, such as one that would make a seventeenth slot store.
apply_changes([], Encoder, Accepted) ->
    {lists:reverse(Accepted), Encoder};
apply_changes([{Index, Mode} = Change | Rest], Encoder, Accepted) ->
    #encoder{state = #fields{slots = Slots} = State, held = Held} = Encoder,
    #{Index := #slot{table = Table}} = Slots,
    case trevrpc_fields:announce(Index, Mode, State) of
        {ok, Next} ->
            %% A slot that switches empties its table.
            Freed =
                case Table of
                    undefined -> 0;
                    _ -> trevrpc_fields:table_cost(Table)
                end,
            apply_changes(
                Rest, Encoder#encoder{state = Next, held = Held - Freed}, [Change | Accepted]
            );
        error ->
            apply_changes(Rest, Encoder, Accepted)
    end.

%% Both sides start a storing slot from an empty table, so its sender's view of
%% what its values would have hit starts over.
reset_stats({Index, _Mode}, #encoder{state = #fields{slots = Slots}, stats = AllStats} = Encoder) ->
    case Slots of
        #{Index := #slot{table = #table{}}} ->
            #{Index := #stats{shadow = Shadow} = Stats} = AllStats,
            Reset = Stats#stats{
                index = #{},
                shadow = #table{},
                seen = 0,
                hits = 0,
                misses = 0
            },
            Encoder#encoder{
                stats = AllStats#{Index := Reset},
                held = Encoder#encoder.held - trevrpc_fields:table_cost(Shadow)
            };
        #{} ->
            Encoder
    end.

-ifdef(TEST).
%% What the encoder's state holds, recounted from scratch as `held` counts it
%% as the state changes.
recount(#encoder{state = #fields{slots = Slots, layouts = Layouts}, stats = AllStats}) ->
    maps:size(AllStats) * ?SLOT_COST +
        lists:sum([
            ?LAYOUT_COST + length(Key) * ?LAYOUT_FIELD_COST
         || #layout{key = Key} <- tuple_to_list(Layouts)
        ]) +
        lists:sum([
            case Table of
                undefined -> 0;
                _ -> trevrpc_fields:table_cost(Table)
            end
         || #slot{table = Table} <- maps:values(Slots)
        ]) +
        lists:sum([
            trevrpc_fields:table_cost(Shadow)
         || #stats{shadow = Shadow} <- maps:values(AllStats)
        ]).

%% The slots' encodings, by slot number.
slot_modes(#encoder{state = #fields{slots = Slots}}) ->
    #{Index => Mode || Index := #slot{mode = Mode} <- Slots}.
-endif.
