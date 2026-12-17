-module(trevrpc_fields).
-moduledoc """
Field compression: FIELD_MESSAGE payloads, which encode a serialized
protobuf message field by field against the earlier messages of its
direction of a call. The format is the wire spec's (Field Compression in
Protocol and Wire Format); this module holds the receiver, which is its
reference here as it is in the Go and Rust runtimes, and the state the
sender (`m:trevrpc_fields_encoder`) keeps alike. The golden vectors in
`testdata/fields-golden-vectors.txt` lock the format.

A payload is the message's layout (its tags and their kinds, or a
reference to a layout sent before) and then each field's value, encoded by
the field's slot: integers raw or as deltas, doubles and floats raw,
combined by XOR with the previous value or as decimal deltas, strings,
bytes and nested messages literally or as references to the slot's stored
values.

The receiver needs no schema: layouts say what kind each field is, and
slots and nested types are numbered in the order layouts introduce them.
It keeps no statistics either: the sender decides each slot's encoding and
announces changes at the start of a message.

A receiver is its state, which `decode/3` returns with each message. A
payload that fails leaves the direction unusable, so nothing is returned
for it.
""".

-include("trevrpc_fields.hrl").

-type kind() :: ?KIND_TYPE.

-export([new/0, decode/3, decoder_memory/0]).

%% Used by trevrpc_fields_encoder.
-export([
    slot/4,
    announce/3,
    push_layout/2,
    stores/1,
    table_len/1,
    table_cost/1,
    table_full/1,
    table_push/4,
    table_age/2,
    zigzag/1,
    unzigzag/1,
    unscale/3,
    to_float/1,
    pow10/1
]).

-export_type([state/0]).

-type state() :: #fields{}.

%% The most memory a direction's receiver can hold, in bytes: its stored
%% values, layouts and slots at their limits, with allocation overhead. The
%% budget of stream compression reserves it up front.
-define(DECODER_MEMORY,
    (?MAX_STORING * (?MAX_TABLE_BYTES + ?MAX_TABLE_ENTRIES * 40) +
        ?LAYOUTS * (?MAX_LAYOUT_FIELDS * 16 + 64) + ?MAX_SLOTS * 128 + 4096)
).

-define(TWO53, 9007199254740992).

-define(INVALID(Reason), throw({invalid, Reason})).

-doc "The memory a receiver reserves from the stream compression budget.".
-spec decoder_memory() -> pos_integer().
decoder_memory() -> ?DECODER_MEMORY.

-doc "The state of a direction that has sent no field-compressed message yet.".
-spec new() -> state().
new() ->
    #fields{layouts = erlang:make_tuple(?LAYOUTS, undefined)}.

%%% Conversions

-doc false.
-spec zigzag(non_neg_integer()) -> non_neg_integer().
zigzag(X) when X >= 16#8000000000000000 -> ((X bsl 1) band ?UINT64) bxor ?UINT64;
zigzag(X) -> X bsl 1.

-doc false.
-spec unzigzag(non_neg_integer()) -> non_neg_integer().
unzigzag(X) when X band 1 =:= 1 -> (X bsr 1) bxor ?UINT64;
unzigzag(X) -> X bsr 1.

-doc false.
-spec stores(kind()) -> boolean().
stores(bytes) -> true;
stores(message) -> true;
stores(_) -> false.

-doc false.
-spec pow10(0..9) -> float().
pow10(Exp) ->
    element(Exp + 1, {1.0e0, 1.0e1, 1.0e2, 1.0e3, 1.0e4, 1.0e5, 1.0e6, 1.0e7, 1.0e8, 1.0e9}).

%% An integer as the nearest double, ties to even, which libc does for
%% anything below 2^59 and the VM does not for bignums.
-doc false.
-spec to_float(integer()) -> float().
to_float(N) when N >= -?TWO53, N =< ?TWO53 ->
    float(N);
to_float(N) when N < 0 ->
    -to_float(-N);
to_float(N) ->
    Shift = bit_length(N, 0) - 53,
    Mantissa = N bsr Shift,
    Rest = N band ((1 bsl Shift) - 1),
    Half = 1 bsl (Shift - 1),
    Rounded =
        case Rest > Half orelse (Rest =:= Half andalso Mantissa band 1 =:= 1) of
            true -> Mantissa + 1;
            false -> Mantissa
        end,
    float(Rounded) * float(1 bsl Shift).

bit_length(0, Length) -> Length;
bit_length(N, Length) -> bit_length(N bsr 1, Length + 1).

%% The value n / 10^exp as a double's bits (`Width` 8) or a float's (4): n
%% converted to binary64, divided in binary64 and, for a float, converted to
%% binary32, all rounding to the nearest, ties to even.
-doc false.
-spec unscale(4 | 8, integer(), 0..9) -> non_neg_integer().
unscale(8, N, Exp) ->
    <<Bits:64>> = <<(to_float(N) / pow10(Exp)):64/float>>,
    Bits;
unscale(4, N, Exp) ->
    <<Bits:32>> = <<(to_float(N) / pow10(Exp)):32/float>>,
    Bits.

%% A signed 64-bit integer from its low 64 bits.
signed(X) ->
    case X band ?UINT64 of
        Y when Y >= 16#8000000000000000 -> Y - 16#10000000000000000;
        Y -> Y
    end.

%%% Tables

-doc false.
-spec table_len(#table{}) -> non_neg_integer().
table_len(#table{first = First, next = Next}) -> Next - First.

%% What the table counts toward what the sender's state holds: its values
%% and an entry and an index entry for each.
-doc false.
-spec table_cost(#table{}) -> non_neg_integer().
table_cost(#table{bytes = Bytes} = Table) -> Bytes + table_len(Table) * 64.

%% Whether the slot's table has no room for a value of the longest size it
%% stores without dropping one.
-doc false.
-spec table_full(#slot{}) -> boolean().
table_full(#slot{table = undefined}) ->
    false;
table_full(#slot{kind = Kind, table = #table{bytes = Bytes} = Table}) ->
    Longest =
        case Kind of
            message -> ?MAX_STORED_MESSAGE;
            _ -> ?MAX_STORED_BYTES
        end,
    table_len(Table) >= ?MAX_TABLE_ENTRIES orelse Bytes + Longest > ?MAX_TABLE_BYTES.

%% Stores `Value`, first dropping the oldest values until both limits leave
%% room for it, and returns the table and the values it dropped.
-doc false.
-spec table_push(binary(), #table{}, pos_integer(), pos_integer()) -> {#table{}, [binary()]}.
table_push(Value, #table{} = Table, MaxEntries, MaxBytes) ->
    evict(Value, Table, MaxEntries, MaxBytes, []).

evict(
    Value,
    #table{first = First, next = Next, bytes = Bytes, entries = Entries} = Table,
    MaxEntries,
    MaxBytes,
    Dropped
) when
    Next > First, (Next - First >= MaxEntries orelse Bytes + byte_size(Value) > MaxBytes)
->
    {Old, Rest} = maps:take(First, Entries),
    Next1 = Table#table{first = First + 1, bytes = Bytes - byte_size(Old), entries = Rest},
    evict(Value, Next1, MaxEntries, MaxBytes, [Old | Dropped]);
evict(Value, #table{next = Next, bytes = Bytes, entries = Entries} = Table, _, _, Dropped) ->
    {
        Table#table{
            next = Next + 1,
            bytes = Bytes + byte_size(Value),
            entries = Entries#{Next => Value}
        },
        Dropped
    }.

%% The age of the value numbered `Number`, if it is still stored.
-doc false.
-spec table_age(non_neg_integer(), #table{}) -> {ok, non_neg_integer()} | error.
table_age(Number, #table{first = First, next = Next}) when Number >= First, Number < Next ->
    {ok, Next - Number - 1};
table_age(_Number, _Table) ->
    error.

%% The value of age `Age`.
get(Age, #table{first = First, next = Next, entries = Entries}) when
    Age < Next - First
->
    map_get(Next - Age - 1, Entries);
get(_Age, _Table) ->
    ?INVALID(<<"reference to a value that does not exist">>).

%%% Slots and layouts, which the sender introduces as the receiver does

%% The slot of `Tag` in type `Ty` with `Kind`, introduced if new: a new
%% string, bytes or message slot stores its values while fewer than
%% ?MAX_STORING slots do.
-doc false.
-spec slot(non_neg_integer(), non_neg_integer(), kind(), #fields{}) ->
    {non_neg_integer(), #fields{}} | error.
slot(Ty, Tag, Kind, #fields{keys = Keys} = State) ->
    case Keys of
        #{{Ty, Kind, Tag} := Slot} ->
            {Slot, State};
        _ ->
            introduce(Ty, Tag, Kind, State)
    end.

introduce(_Ty, _Tag, _Kind, #fields{count = Count}) when Count >= ?MAX_SLOTS ->
    error;
introduce(_Ty, _Tag, message, #fields{types = Types}) when Types >= ?MAX_TYPES ->
    error;
introduce(Ty, Tag, Kind, State) ->
    #fields{slots = Slots, count = Count, keys = Keys, types = Types, storing = Storing} = State,
    {Child, Types1} =
        case Kind of
            message -> {Types, Types + 1};
            _ -> {0, Types}
        end,
    {Mode, Storing1} =
        case stores(Kind) andalso Storing < ?MAX_STORING of
            true -> {?STORED, Storing + 1};
            false -> {?LITERAL, Storing}
        end,
    New = #slot{
        kind = Kind,
        mode = Mode,
        child = Child,
        table =
            case stores(Kind) of
                true -> #table{};
                false -> undefined
            end
    },
    {Count, State#fields{
        slots = Slots#{Count => New},
        count = Count + 1,
        keys = Keys#{{Ty, Kind, Tag} => Count},
        types = Types1,
        storing = Storing1
    }}.

-doc false.
-spec push_layout(#layout{}, #fields{}) -> #fields{}.
push_layout(Layout, #fields{layouts = Layouts, next_layout = Next} = State) ->
    State#fields{
        layouts = setelement(Next + 1, Layouts, Layout),
        next_layout = (Next + 1) rem ?LAYOUTS
    }.

%% Whether `Mode` is an encoding of slots of `Kind`.
valid_mode(varint, Mode) -> Mode =< ?INT_ZIGZAG_DELTA2;
valid_mode(Kind, Mode) when Kind =:= i64; Kind =:= i32 -> Mode =< ?FIXED_DECIMAL + ?MAX_EXP;
valid_mode(_Kind, Mode) -> Mode =< ?STORED.

%% Applies an announcement that slot `Index` switches to encoding `Mode`. An
%% invalid one, including one that would make too many slots store, changes
%% nothing.
-doc false.
-spec announce(non_neg_integer(), non_neg_integer(), #fields{}) -> {ok, #fields{}} | error.
announce(Index, Mode, #fields{slots = Slots, storing = Storing} = State) ->
    case Slots of
        #{Index := #slot{kind = Kind, mode = Old} = Slot} ->
            case valid_mode(Kind, Mode) of
                false ->
                    error;
                true ->
                    Was = stores(Kind) andalso Old =:= ?STORED,
                    Will = stores(Kind) andalso Mode =:= ?STORED,
                    case Will andalso not Was andalso Storing >= ?MAX_STORING of
                        true ->
                            error;
                        false ->
                            Storing1 =
                                if
                                    Will, not Was -> Storing + 1;
                                    Was, not Will -> Storing - 1;
                                    true -> Storing
                                end,
                            {ok, State#fields{
                                slots = Slots#{Index := switch(Slot, Mode)},
                                storing = Storing1
                            }}
                    end
            end;
        _ ->
            error
    end.

%% A slot in encoding `Mode`: a change empties its table or resets its
%% decimal integer, on both sides.
switch(#slot{mode = Mode} = Slot, Mode) ->
    Slot;
switch(#slot{table = #table{}} = Slot, Mode) ->
    Slot#slot{mode = Mode, table = #table{}};
switch(#slot{kind = Kind} = Slot, Mode) when Kind =:= i64; Kind =:= i32 ->
    Slot#slot{mode = Mode, prev_n = 0};
switch(Slot, Mode) ->
    Slot#slot{mode = Mode}.

%%% Decoding

-doc """
Decodes the payload of a FIELD_MESSAGE as the direction's next message.
A message that would be larger than `Max` is rejected with `too_large`
as soon as decoding passes that size, and any other fault is `invalid`.
The direction cannot continue after either.
""".
-spec decode(state(), binary(), non_neg_integer()) ->
    {ok, binary(), state()}
    | {error, {too_large, non_neg_integer()} | {invalid, binary()}}.
decode(#fields{} = State, Payload, Max) ->
    try
        {Out, Size, Rest, Next} = message(0, 0, Payload, State, Max, 0),
        Rest =:= <<>> orelse ?INVALID(<<"FIELD_MESSAGE payload has bytes after its message">>),
        Size =< Max orelse throw({too_large, Size}),
        {ok, iolist_to_binary(Out), Next}
    catch
        throw:{invalid, Reason} -> {error, {invalid, Reason}};
        throw:{too_large, Size1} -> {error, {too_large, Size1}}
    end.

%% A message of type `Ty` at `Depth`, written as protobuf does, after
%% `Base` bytes of the whole message: its iodata and size, what is left of
%% the payload, and the state.
message(_Ty, Depth, _In, _State, _Max, _Base) when Depth > ?MAX_DEPTH ->
    ?INVALID(<<"messages nest too deeply">>);
message(Ty, Depth, In0, State0, Max, Base) ->
    {Reference, In1} = varint(In0),
    %% Only the direction's message can announce, which its reference's lowest
    %% bit says.
    {Announced, Position} =
        case Depth of
            0 -> {Reference band 1 =:= 1, Reference bsr 1};
            _ -> {false, Reference}
        end,
    {Layout, In2, State1} = layout(Position, Ty, In1, State0),
    {In3, State2} =
        case Announced of
            true -> announcements(In2, State1);
            false -> {In2, State1}
        end,
    fields(Layout#layout.steps, In3, State2, Max, Base, Depth, [], 0).

layout(0, Ty, In, State) ->
    read_layout(Ty, In, State);
layout(Position, Ty, In, #fields{layouts = Layouts} = State) when Position =< ?LAYOUTS ->
    case element(Position, Layouts) of
        undefined ->
            ?INVALID(<<"reference to a layout that does not exist">>);
        #layout{type = Ty} = Layout ->
            {Layout, In, State};
        #layout{} ->
            ?INVALID(<<"reference to a layout of another type">>)
    end;
layout(_Position, _Ty, _In, _State) ->
    ?INVALID(<<"reference to a layout that does not exist">>).

%% Reads a new layout of type `Ty`, introducing its slots and nested types.
read_layout(Ty, In0, State0) ->
    {Count, In1} = varint(In0),
    Count > ?MAX_LAYOUT_FIELDS andalso ?INVALID(<<"layout has too many fields">>),
    {Entries, In2} = entries(Count, In1, []),
    {Steps, State1} = lists:mapfoldl(
        fun({Tag, Kind}, State) ->
            case slot(Ty, Tag, Kind, State) of
                {Slot, Next} -> {{trevrpc_pb:encode_varint(Tag), Slot}, Next};
                error -> ?INVALID(<<"layout introduces too many slots or types">>)
            end
        end,
        State0,
        Entries
    ),
    Layout = #layout{type = Ty, steps = Steps},
    {Layout, In2, push_layout(Layout, State1)}.

entries(0, In, Acc) ->
    {lists:reverse(Acc), In};
entries(Count, In0, Acc) ->
    {Tag, In1} = varint(In0),
    {Kind, In2} =
        case Tag band 7 of
            0 ->
                {varint, In1};
            1 ->
                {i64, In1};
            5 ->
                {i32, In1};
            2 ->
                case In1 of
                    <<0, Rest/binary>> -> {bytes, Rest};
                    <<1, Rest/binary>> -> {message, Rest};
                    <<_, _/binary>> -> ?INVALID(<<"layout field has an unknown kind">>);
                    <<>> -> ?INVALID(<<"invalid FIELD_MESSAGE payload">>)
                end;
            _ ->
                ?INVALID(<<"layout field has an unsupported wire type">>)
        end,
    Tag bsr 3 =:= 0 andalso ?INVALID(<<"layout field has field number 0">>),
    entries(Count - 1, In2, [{Tag, Kind} | Acc]).

announcements(In0, State0) ->
    {Count, In1} = varint(In0),
    announcements(Count, In1, State0).

announcements(0, In, State) ->
    {In, State};
announcements(Count, In0, State0) ->
    {Slot, In1} = varint(In0),
    case In1 of
        <<Mode, In2/binary>> ->
            case announce(Slot, Mode, State0) of
                {ok, State1} -> announcements(Count - 1, In2, State1);
                error -> ?INVALID(<<"announcement names no slot, or an encoding it lacks">>)
            end;
        <<>> ->
            ?INVALID(<<"invalid FIELD_MESSAGE payload">>)
    end.

%% The fields of a layout in order, whose tags are written and whose values
%% are read from the payload by their slots.
fields([], In, State, _Max, _Base, _Depth, Acc, Size) ->
    {lists:reverse(Acc), Size, In, State};
fields([{Tag, Index} | Steps], In0, #fields{slots = Slots} = State0, Max, Base, Depth, Acc, Size) ->
    #{Index := Slot} = Slots,
    Start = Base + Size + byte_size(Tag),
    {Value, ValueSize, In1, State1} = value(Slot, Index, In0, State0, Max, Start, Depth),
    Size1 = Size + byte_size(Tag) + ValueSize,
    Base + Size1 > Max andalso throw({too_large, Base + Size1}),
    fields(Steps, In1, State1, Max, Base, Depth, [Value, Tag | Acc], Size1).

%% The value of the slot's field as protobuf writes it, with its size, after
%% `Start` bytes of the whole message.
value(#slot{kind = varint, mode = Mode} = Slot, Index, In0, State, _Max, _Start, _Depth) ->
    {Code, In1} = varint(In0),
    #slot{prev = Prev, delta = Delta, zdelta = ZDelta} = Slot,
    Value = int_value(Mode, Code, Prev, Delta, ZDelta),
    Next = Slot#slot{
        prev = Value,
        delta = (Value - Prev) band ?UINT64,
        zdelta = (unzigzag(Value) - unzigzag(Prev)) band ?UINT64
    },
    Bytes = trevrpc_pb:encode_varint(Value),
    {Bytes, byte_size(Bytes), In1, put_slot(Index, Next, State)};
value(#slot{kind = Kind} = Slot, Index, In0, State, _Max, _Start, _Depth) when
    Kind =:= i64; Kind =:= i32
->
    Width =
        case Kind of
            i64 -> 8;
            i32 -> 4
        end,
    {Bits, Raw, In1, PrevN} = fixed(Slot, Width, In0),
    Bytes =
        case Raw of
            undefined -> <<Bits:Width/little-unit:8>>;
            _ -> Raw
        end,
    Next = Slot#slot{prev = Bits, prev_n = PrevN},
    {Bytes, Width, In1, put_slot(Index, Next, State)};
value(#slot{kind = bytes} = Slot, Index, In, State, _Max, _Start, _Depth) ->
    bytes(Slot, Index, In, State);
value(#slot{kind = message} = Slot, Index, In0, State, Max, Start, Depth) ->
    Stored = Slot#slot.mode =:= ?STORED,
    {Code, In1} =
        case Stored of
            true -> varint(In0);
            false -> {0, In0}
        end,
    case Code of
        0 ->
            %% The length takes at least one byte.
            {Out, Size, In2, State1} = message(
                Slot#slot.child, Depth + 1, In1, State, Max, Start + 1
            ),
            Body = iolist_to_binary(Out),
            State2 =
                case Stored andalso Size =< ?MAX_STORED_MESSAGE of
                    true -> store(Index, Body, State1);
                    false -> State1
                end,
            Length = trevrpc_pb:encode_varint(Size),
            {[Length, Body], byte_size(Length) + Size, In2, State2};
        _ ->
            Value = get(Code - 1, Slot#slot.table),
            Length = trevrpc_pb:encode_varint(byte_size(Value)),
            {[Length, Value], byte_size(Length) + byte_size(Value), In1, State}
    end.

put_slot(Index, Slot, #fields{slots = Slots} = State) ->
    State#fields{slots = Slots#{Index := Slot}}.

%% Stores `Value` in the table of slot `Index`, which the slots may have
%% grown past since the caller read it.
store(Index, Value, #fields{slots = Slots} = State) ->
    #{Index := #slot{table = Table} = Slot} = Slots,
    {Next, _Dropped} = table_push(Value, Table, ?MAX_TABLE_ENTRIES, ?MAX_TABLE_BYTES),
    put_slot(Index, Slot#slot{table = Next}, State).

int_value(0, Code, _Prev, _Delta, _ZDelta) ->
    Code;
int_value(1, Code, Prev, _Delta, _ZDelta) ->
    (Prev + unzigzag(Code)) band ?UINT64;
int_value(2, Code, Prev, Delta, _ZDelta) ->
    (Prev + Delta + unzigzag(Code)) band ?UINT64;
int_value(3, Code, Prev, _Delta, _ZDelta) ->
    zigzag((unzigzag(Prev) + unzigzag(Code)) band ?UINT64);
int_value(4, Code, Prev, _Delta, ZDelta) ->
    zigzag((unzigzag(Prev) + ZDelta + unzigzag(Code)) band ?UINT64).

%% A double's or float's bits in the slot's encoding: the bits, the bytes the
%% payload wrote them as if it did, what is left of it, and the slot's
%% decimal integer.
fixed(#slot{mode = ?FIXED_RAW, prev_n = PrevN}, Width, In) ->
    case In of
        <<Raw:Width/binary, Rest/binary>> ->
            <<Bits:Width/little-unit:8>> = Raw,
            {Bits, Raw, Rest, PrevN};
        _ ->
            ?INVALID(<<"invalid FIELD_MESSAGE payload">>)
    end;
fixed(#slot{mode = ?FIXED_XOR, prev = Prev, prev_n = PrevN}, Width, <<Control, In/binary>>) ->
    Lead = Control bsr 4,
    Trail = Control band 15,
    if
        Lead =:= Width, Trail =:= 0 ->
            {Prev, undefined, In, PrevN};
        true ->
            Mid = Width - (Lead + Trail),
            Mid =< 0 andalso ?INVALID(<<"XOR control byte out of range">>),
            case In of
                <<X:Mid/unit:8, Rest/binary>> ->
                    {Prev bxor (X bsl (Trail * 8)), undefined, Rest, PrevN};
                _ ->
                    ?INVALID(<<"invalid FIELD_MESSAGE payload">>)
            end
    end;
fixed(#slot{mode = Mode, prev_n = PrevN}, Width, In0) when Mode >= ?FIXED_DECIMAL ->
    {Code, In1} = varint(In0),
    if
        Code =:= 1 ->
            case In1 of
                <<Raw:Width/binary, Rest/binary>> ->
                    <<Bits:Width/little-unit:8>> = Raw,
                    {Bits, Raw, Rest, PrevN};
                _ ->
                    ?INVALID(<<"invalid FIELD_MESSAGE payload">>)
            end;
        Code band 1 =:= 0 ->
            N = signed(PrevN + unzigzag(Code bsr 1)),
            {unscale(Width, N, Mode - ?FIXED_DECIMAL), undefined, In1, N};
        true ->
            ?INVALID(<<"decimal code is odd">>)
    end;
fixed(_Slot, _Width, _In) ->
    ?INVALID(<<"invalid FIELD_MESSAGE payload">>).

%% A string or bytes value in the slot's encoding, written length-prefixed.
bytes(#slot{mode = ?STORED, table = Table}, Index, In0, State) ->
    {Code, In1} = varint(In0),
    case Code band 1 of
        1 ->
            Length = Code bsr 1,
            {Value, In2} = take(Length, In1),
            State1 =
                case Length =< ?MAX_STORED_BYTES of
                    true -> store(Index, binary:copy(Value), State);
                    false -> State
                end,
            Prefix = trevrpc_pb:encode_varint(Length),
            {[Prefix, Value], byte_size(Prefix) + Length, In2, State1};
        0 ->
            Value = get(Code bsr 1, Table),
            Prefix = trevrpc_pb:encode_varint(byte_size(Value)),
            {[Prefix, Value], byte_size(Prefix) + byte_size(Value), In1, State}
    end;
bytes(#slot{}, _Index, In0, State) ->
    {Length, In1} = varint(In0),
    {Value, In2} = take(Length, In1),
    Prefix = trevrpc_pb:encode_varint(Length),
    {[Prefix, Value], byte_size(Prefix) + Length, In2, State}.

take(Length, In) when Length =< byte_size(In) ->
    <<Value:Length/binary, Rest/binary>> = In,
    {Value, Rest};
take(_Length, _In) ->
    ?INVALID(<<"invalid FIELD_MESSAGE payload">>).

%% A protobuf varint, in any encoding of at most 10 bytes whose value fits
%% 64 bits.
varint(<<0:1, Value:7, Rest/binary>>) ->
    {Value, Rest};
varint(In) ->
    case trevrpc_pb:decode_varint(In) of
        error -> ?INVALID(<<"invalid FIELD_MESSAGE payload">>);
        Decoded -> Decoded
    end.
