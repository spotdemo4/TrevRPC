-module(trevrpc_zstd_stream).
-moduledoc """
Stream compression: ZSTD_STREAM_MESSAGE frames, which carry a message
compressed with the zstd context of its direction of a call, so each
message compresses against the direction's earlier ones, and the field
compression of a direction (FIELD_MESSAGE and ZSTD_FIELD_MESSAGE frames,
see `m:trevrpc_fields`), which shares its budget and its negotiation. See
the wiki's Stream Compression and Field Compression sections of Protocol and
Wire Format.

A direction's messages, in order, are chunks of a sequence of magicless
zstd frames with a 64 KiB window. A sender flushes after each message
(`zstd:flush/1`, OTP 29), so every chunk is whole blocks, and ends a frame
with the message that brings it to 60 KiB of messages. A receiver checks a
chunk's declared size and its frame header and block headers before
decompressing it, and decompresses no more than the declared size.

A direction that field-compresses encodes each message field by field
first, and sends it as a FIELD_MESSAGE, or as a ZSTD_FIELD_MESSAGE, the
payload compressed with the direction's zstd context, while zstd has been
saving bytes (a gate tries it again every 32 messages when it has not). A
message the field encoder declines goes as a ZSTD_STREAM_MESSAGE or a plain
frame, and leaves the field state alone.

Contexts and field state cost memory for as long as the call lasts, so each
server and channel has a budget (`budget/1`); the process that owns the
connection reserves from it for its streams and gives the reservations
back when they end. A direction's field encoder reserves what its state holds
in steps as it grows, and stops field-compressing, giving the memory back,
when the budget has no room for the next step.
""".

-ifdef(TEST).
-export([parse_chunk/2]).
-endif.

-export([
    budget/1,
    reserve/2,
    has_room/2,
    release/2,
    encoder_cost/0,
    decoder_cost/0,
    field_step/0,
    frame_type/1,
    encoder/3,
    encode/2,
    decoder/2,
    field_decoder/0,
    with_fields/1,
    takes/2,
    decode/3,
    decode/4,
    sender/1,
    with_fields/3,
    enable/1,
    enable_fields/1,
    next/5
]).

-export_type([budget/0, encoder/0, decoder/0, sender/0, account/0, frame/0]).

%% The steps in which a field sender reserves memory for what its state holds.
-define(FIELD_STEP, 32768).
%% The gate starts with zstd saving a little, so the first messages try it,
%% and tries it again every this many messages while it does not.
-define(GATE_START, 16).
-define(GATE_PROBE_EVERY, 32).

%% The bytes a server's or channel's stream compression contexts may still
%% take.
-type budget() :: atomics:atomics_ref().

-record(encoder, {
    context :: zstd:context(),
    %% The bytes of the messages in the current frame.
    in_frame = 0 :: non_neg_integer(),
    %% No frame is open: the next non-empty chunk starts one.
    at_frame_start = true :: boolean()
}).

%% A direction's receiver: the zstd context, if the direction takes
%% ZSTD_STREAM_MESSAGE and ZSTD_FIELD_MESSAGE frames, and its field state, if
%% it takes FIELD_MESSAGE ones too.
-record(decoder, {
    config :: trevrpc_zstd:config() | undefined,
    accept :: trevrpc_zstd:accept() | undefined,
    %% The context of the open frame, created when a frame starts.
    context :: zstd:context() | undefined,
    at_frame_start = true :: boolean(),
    zstd = true :: boolean(),
    fields :: trevrpc_fields:state() | undefined
}).

%% A direction's field compression, from its sender's side. The encoder's
%% memory is reserved in steps as its state grows, `reserved` being what it
%% holds so far.
-record(field_sender, {
    encoder :: trevrpc_fields_encoder:encoder(),
    %% The receiver enabled field compression for the direction.
    enabled :: boolean(),
    %% The largest payload the receiver takes.
    max_frame :: pos_integer(),
    %% The bytes zstd has saved per message, in sixteenths, decaying by an
    %% eighth per compressed message, and the messages sent since zstd last
    %% ran.
    savings = ?GATE_START :: integer(),
    skipped = 0 :: non_neg_integer(),
    reserved = 0 :: non_neg_integer(),
    %% No more field-compressed messages: a payload came out too large to
    %% send, so the encoder's state has a message the receiver never sees, or
    %% the budget could not grow to cover what the state holds.
    stopped = false :: boolean()
}).

-record(sender, {
    %% The receiver enabled the direction.
    enabled :: boolean(),
    %% The messages the direction has sent so far, in any frame.
    sent = 0 :: non_neg_integer(),
    %% No context yet, the running context, or off for good: the budget
    %% was spent, or compressing failed.
    state = waiting :: waiting | {active, #encoder{}} | off,
    fields :: #field_sender{} | undefined
}).

-opaque encoder() :: #encoder{}.
-opaque decoder() :: #decoder{}.
-opaque sender() :: #sender{}.

%% How the sender of a direction pays for what it reserves: `reserve` takes
%% that many bytes from the budget and says whether it could, `release` gives
%% them back.
-type account() :: fun((reserve | release, non_neg_integer()) -> boolean()).

%% The frame a message goes in.
-type frame() :: stream | field | zstd_field.

%% The window, as a base-2 logarithm, that the protocol fixes at 64 KiB.
-define(WINDOW_LOG, 16).
%% A frame ends with the message that brings it to this many bytes:
%% libzstd's streaming buffer wraps once a 64 KiB window has filled, and
%% matches in two pieces after, which costs a quarter more CPU per message.
-define(FRAME_LIMIT, 61440).
%% A direction's context starts at this message; earlier ones go per
%% message, so short streams cost nothing.
-define(FIRST_STREAMED_MESSAGE, 3).
%% libzstd's own estimates for a 64 KiB window, which OTP cannot measure.
-define(ENCODER_COST, 614400).
-define(DECODER_COST, 368640).
-define(FRAME_MAGIC, <<16#28, 16#B5, 16#2F, 16#FD>>).

%%% Memory

-doc """
A budget of `Bytes`, or `undefined` for zero, which turns stream
compression off.
""".
-spec budget(non_neg_integer()) -> budget() | undefined.
budget(0) ->
    undefined;
budget(Bytes) when is_integer(Bytes), Bytes > 0 ->
    Budget = atomics:new(1, [{signed, true}]),
    atomics:put(Budget, 1, Bytes),
    Budget.

-doc "Takes `Cost` bytes from `Budget`, if it has that many left.".
-spec reserve(budget() | undefined, non_neg_integer()) -> boolean().
reserve(undefined, _Cost) ->
    false;
reserve(Budget, Cost) ->
    Available = atomics:get(Budget, 1),
    Available >= Cost andalso
        (atomics:compare_exchange(Budget, 1, Available, Available - Cost) =:= ok orelse
            reserve(Budget, Cost)).

-doc "Whether `Budget` has `Cost` bytes left now, without taking them.".
-spec has_room(budget() | undefined, non_neg_integer()) -> boolean().
has_room(undefined, _Cost) -> false;
has_room(Budget, Cost) -> atomics:get(Budget, 1) >= Cost.

-doc "Gives `Cost` bytes back to `Budget`.".
-spec release(budget() | undefined, non_neg_integer()) -> ok.
release(undefined, _Cost) ->
    ok;
release(_Budget, 0) ->
    ok;
release(Budget, Cost) ->
    atomics:add(Budget, 1, Cost).

-doc "What one direction's compressing context costs.".
-spec encoder_cost() -> pos_integer().
encoder_cost() -> ?ENCODER_COST.

-doc "What one direction's decompressing context costs.".
-spec decoder_cost() -> pos_integer().
decoder_cost() -> ?DECODER_COST.

-doc "The frame type of a frame `next/5` chose.".
-spec frame_type(frame()) -> zstd_stream_message | field_message | zstd_field_message.
frame_type(stream) -> zstd_stream_message;
frame_type(field) -> field_message;
frame_type(zstd_field) -> zstd_field_message.

-doc """
The first step of memory a direction's field sender reserves, and the
steps it grows by.
""".
-spec field_step() -> pos_integer().
field_step() -> ?FIELD_STEP.

%%% Compressing

-doc """
A context that writes the chunks of magicless frames with the
stream compression window, without checksum or content size, starting
every frame from dictionary `Seed` (none for 0) of `Config`.
""".
-spec encoder(trevrpc_zstd:config(), non_neg_integer(), integer()) -> {ok, encoder()} | error.
encoder(Config, Seed, Level) ->
    case trevrpc_zstd:dictionaries(Config, Seed) of
        {CDict, _DDict} ->
            Options = #{
                compressionLevel => Level,
                windowLog => ?WINDOW_LOG,
                checksumFlag => false,
                contentSizeFlag => false,
                dictIDFlag => true
            },
            try
                {ok, Context} = zstd:context(compress, Options),
                ok =
                    case CDict of
                        undefined -> ok;
                        _ -> zstd:set_parameter(Context, dictionary, CDict)
                    end,
                {ok, #encoder{context = Context}}
            catch
                error:_ -> error
            end;
        error ->
            error
    end.

-doc """
The ZSTD_STREAM_MESSAGE payload of the next message. A failed
message may have changed the context without reaching the receiver, so
the encoder must not be used after `error`.
""".
-spec encode(encoder(), iodata()) -> {iodata(), encoder()} | error.
encode(Encoder, Message) ->
    case iolist_size(Message) of
        0 ->
            %% libzstd writes nothing for an empty message, not even a frame
            %% header, so it never touches the context.
            {<<0>>, Encoder};
        Size ->
            #encoder{context = Context, in_frame = InFrame, at_frame_start = Start} = Encoder,
            End = InFrame + Size >= ?FRAME_LIMIT,
            try compress_chunk(Context, Message, End) of
                Chunk ->
                    Body =
                        case Start of
                            true ->
                                <<Magic:4/binary, Rest/binary>> = Chunk,
                                ?FRAME_MAGIC = Magic,
                                Rest;
                            false ->
                                Chunk
                        end,
                    Next =
                        case End of
                            true ->
                                Encoder#encoder{in_frame = 0, at_frame_start = true};
                            false ->
                                Encoder#encoder{in_frame = InFrame + Size, at_frame_start = false}
                        end,
                    {[qmux_varint:encode(Size), Body], Next}
            catch
                error:_ -> error
            end
    end.

%% Compresses `Message` and flushes it, or with `End` ends the frame.
compress_chunk(Context, Message, true) ->
    {done, Out} = zstd:finish(Context, Message),
    iolist_to_binary(Out);
compress_chunk(Context, Message, false) ->
    In = feed(Context, Message, []),
    {continue, Flushed} = zstd:flush(Context),
    iolist_to_binary([In, Flushed]).

feed(Context, Data, Acc) ->
    case zstd:stream(Context, Data) of
        {continue, Out} -> lists:reverse(Acc, [Out]);
        {continue, Rest, Out} -> feed(Context, Rest, [Out | Acc])
    end.

%%% One direction's sender

-doc "A direction's sender, whose receiver enabled it already or not yet.".
-spec sender(boolean()) -> sender().
sender(Enabled) ->
    #sender{enabled = Enabled}.

-doc """
Gives the direction field compression, whose receiver takes payloads of
up to `MaxFrame` bytes and enabled it already or not yet (`Enabled`). The
sender reserves memory for it as its state grows.
""".
-spec with_fields(sender(), pos_integer(), boolean()) -> sender().
with_fields(Sender, MaxFrame, Enabled) ->
    Sender#sender{
        fields = #field_sender{
            encoder = trevrpc_fields_encoder:new(), enabled = Enabled, max_frame = MaxFrame
        }
    }.

-doc "The receiver enabled the direction.".
-spec enable(sender()) -> sender().
enable(Sender) ->
    Sender#sender{enabled = true}.

-doc "The receiver enabled field compression for the direction.".
-spec enable_fields(sender()) -> sender().
enable_fields(#sender{fields = undefined} = Sender) ->
    Sender;
enable_fields(#sender{fields = Fields} = Sender) ->
    Sender#sender{fields = Fields#field_sender{enabled = true}}.

-doc """
Encodes the direction's next message: `{stream, Payload, Sender}` for a
ZSTD_STREAM_MESSAGE once its context runs, `{field, Payload, Sender}` for a
FIELD_MESSAGE or `{zstd_field, Payload, Sender}` for a ZSTD_FIELD_MESSAGE
once the receiver enabled field compression, or `{message, Sender}` when it
goes per message. The zstd context starts at the third message once the
receiver enabled the direction, from dictionary `Seed`, if `Account` finds
room for it in the budget.
""".
-spec next(sender(), iodata(), trevrpc_zstd:config(), non_neg_integer(), account()) ->
    {frame(), iodata(), sender()} | {message, sender()}.
next(#sender{sent = Sent} = Sender0, Message, Config, Seed, Account) ->
    Sender = Sender0#sender{sent = Sent + 1},
    case Sender#sender.fields of
        #field_sender{enabled = true, stopped = false} = Fields ->
            case field(Fields, Sender, Message, Config, Seed, Account) of
                {Kind, Payload, Next} -> {Kind, Payload, Next};
                {declined, Next} -> zstd(Next, Message, Config, Seed, Account)
            end;
        _ ->
            zstd(Sender, Message, Config, Seed, Account)
    end.

%% The message as a ZSTD_STREAM_MESSAGE once the context runs, or per message.
zstd(Sender0, Message, Config, Seed, Account) ->
    Sender = start(Sender0, Config, Seed, Account),
    case Sender of
        #sender{state = {active, Encoder}} ->
            case encode(Encoder, Message) of
                {Payload, Next} -> {stream, Payload, Sender#sender{state = {active, Next}}};
                error -> {message, Sender#sender{state = off}}
            end;
        _ ->
            {message, Sender}
    end.

start(#sender{state = waiting, enabled = true, sent = Sent} = Sender, Config, Seed, Account) when
    Sent >= ?FIRST_STREAMED_MESSAGE
->
    case Account(reserve, ?ENCODER_COST) of
        true ->
            case encoder(Config, Seed, trevrpc_zstd:level(Config)) of
                {ok, Encoder} ->
                    Sender#sender{state = {active, Encoder}};
                error ->
                    _ = Account(release, ?ENCODER_COST),
                    Sender#sender{state = off}
            end;
        false ->
            Sender#sender{state = off}
    end;
start(Sender, _Config, _Seed, _Account) ->
    Sender.

%% The message as a FIELD_MESSAGE, or as a ZSTD_FIELD_MESSAGE while the zstd
%% context runs and pays, if the field encoder takes it; `declined` when it
%% does not, which changes nothing, or its payload is too large to send, which
%% stops field compression for the direction.
field(
    #field_sender{encoder = Encoder0, max_frame = MaxFrame} = Fields,
    Sender,
    Message,
    Config,
    Seed,
    Account
) ->
    case trevrpc_fields_encoder:encode(Encoder0, iolist_to_binary(Message)) of
        {declined, Encoder} ->
            {declined, Sender#sender{fields = Fields#field_sender{encoder = Encoder}}};
        {ok, Payload, Encoder} ->
            Size = iolist_size(Payload),
            case Size > MaxFrame of
                true ->
                    %% The receiver would refuse the frame, and has not seen the
                    %% message, so the direction sends no more field-compressed
                    %% messages.
                    {declined, Sender#sender{fields = stop(Fields, Account)}};
                false ->
                    Covered = cover(Fields#field_sender{encoder = Encoder}, Account),
                    gated(Covered, Sender, Payload, Size, Config, Seed, Account)
            end
    end.

%% Sends a payload the field encoder produced, with zstd when the gate says to
%% try it and the context runs.
gated(Fields0, Sender0, Payload, Size, Config, Seed, Account) ->
    {Compress, Fields} = gate(Fields0),
    Sender1 = Sender0#sender{fields = Fields},
    case Compress of
        false ->
            {field, Payload, Sender1};
        true ->
            case start(Sender1, Config, Seed, Account) of
                #sender{state = {active, Encoder}} = Sender2 ->
                    case encode(Encoder, Payload) of
                        {Chunk, Next} ->
                            Recorded = record(Fields, Size, iolist_size(Chunk)),
                            {zstd_field, Chunk, Sender2#sender{
                                state = {active, Next}, fields = Recorded
                            }};
                        error ->
                            {field, Payload, Sender2#sender{state = off}}
                    end;
                Sender2 ->
                    {field, Payload, Sender2}
            end
    end.

%% Whether to try zstd on the next field-compressed message: while it has been
%% saving bytes, and every ?GATE_PROBE_EVERY messages while it has not. The
%% choice travels as the frame type, so it costs no bytes, and messages sent
%% without zstd never enter its context.
gate(#field_sender{savings = Savings, skipped = Skipped} = Fields) ->
    case Savings > 0 orelse Skipped >= ?GATE_PROBE_EVERY of
        true -> {true, Fields#field_sender{skipped = 0}};
        false -> {false, Fields#field_sender{skipped = Skipped + 1}}
    end.

%% Counts a message of `Plain` bytes that zstd made `Compressed` bytes.
record(#field_sender{savings = Savings} = Fields, Plain, Compressed) ->
    Fields#field_sender{savings = Savings - Savings div 8 + (Plain - Compressed) * 2}.

%% Grows the reservation to cover what the encoder's state holds, or stops the
%% direction when the budget cannot: the message just encoded still goes out,
%% and the ones after it in other frames.
cover(#field_sender{encoder = Encoder, reserved = Reserved} = Fields, Account) ->
    cover(trevrpc_fields_encoder:held(Encoder), Reserved, Fields, Account).

cover(Held, Reserved, Fields, _Account) when Reserved >= Held ->
    Fields#field_sender{reserved = Reserved};
cover(Held, Reserved, Fields, Account) ->
    case Account(reserve, ?FIELD_STEP) of
        true -> cover(Held, Reserved + ?FIELD_STEP, Fields, Account);
        false -> stop(Fields#field_sender{reserved = Reserved}, Account)
    end.

%% Stops field compression for the rest of the direction, freeing the
%% encoder's state and giving back what it reserved.
stop(#field_sender{reserved = Reserved} = Fields, Account) ->
    _ =
        case Reserved of
            0 -> ok;
            _ -> Account(release, Reserved)
        end,
    Fields#field_sender{
        encoder = trevrpc_fields_encoder:new(), reserved = 0, stopped = true
    }.

%%% Decompressing

-doc """
A direction's receiver of ZSTD_STREAM_MESSAGE frames, whose frames may
start from the dictionaries `Accept` allows.
""".
-spec decoder(trevrpc_zstd:config(), trevrpc_zstd:accept()) -> decoder().
decoder(Config, Accept) ->
    #decoder{config = Config, accept = Accept}.

-doc """
A direction's receiver of FIELD_MESSAGE frames only, which has no zstd
context.
""".
-spec field_decoder() -> decoder().
field_decoder() ->
    #decoder{zstd = false, fields = trevrpc_fields:new()}.

-doc """
Makes a direction's receiver take FIELD_MESSAGE frames too, and
ZSTD_FIELD_MESSAGE frames if it takes zstd.
""".
-spec with_fields(decoder()) -> decoder().
with_fields(Decoder) ->
    Decoder#decoder{fields = trevrpc_fields:new()}.

-doc """
Whether the receiver takes frames of type `Type`: `zstd_stream_message`,
`field_message` or `zstd_field_message`.
""".
-spec takes(zstd_stream_message | field_message | zstd_field_message, decoder()) -> boolean().
takes(zstd_stream_message, #decoder{zstd = Zstd}) ->
    Zstd;
takes(field_message, #decoder{fields = Fields}) ->
    Fields =/= undefined;
takes(zstd_field_message, #decoder{zstd = Zstd, fields = Fields}) ->
    Zstd andalso Fields =/= undefined.

-doc """
Decompresses the payload of a ZSTD_STREAM_MESSAGE. A message larger
than `Max` is rejected before it is decompressed. The direction cannot
continue after a rejection.
""".
-spec decode(decoder(), binary(), non_neg_integer()) ->
    {ok, binary(), decoder()}
    | {error, {too_large, non_neg_integer()} | {invalid, binary()}}.
decode(Decoder, Payload, Max) ->
    decode(zstd_stream_message, Decoder, Payload, Max).

-doc """
Decodes the payload of a frame of type `Type`, one the receiver takes (see
`takes/2`). A message larger than `Max` is rejected, before it is
decompressed for a ZSTD_STREAM_MESSAGE, and as soon as decoding passes that
size for the others. The direction cannot continue after a rejection.
""".
-spec decode(
    zstd_stream_message | field_message | zstd_field_message, decoder(), binary(), non_neg_integer()
) ->
    {ok, binary(), decoder()}
    | {error, {too_large, non_neg_integer()} | {invalid, binary()}}.
decode(zstd_stream_message, Decoder, Payload, Max) ->
    case qmux_varint:decode(Payload) of
        more ->
            invalid();
        {Size, _Chunk} when Size > Max ->
            {error, {too_large, Size}};
        {Size, Chunk} ->
            case parse_chunk(Chunk, Decoder#decoder.at_frame_start) of
                error -> invalid();
                {empty} when Size =:= 0 -> {ok, <<>>, Decoder};
                {empty} -> invalid();
                {Starts, DictId, Ends} -> inflate(Decoder, Chunk, Size, Starts, DictId, Ends)
            end
    end;
decode(field_message, #decoder{fields = Fields} = Decoder, Payload, Max) ->
    case trevrpc_fields:decode(Fields, Payload, Max) of
        {ok, Message, Next} -> {ok, Message, Decoder#decoder{fields = Next}};
        {error, _} = Error -> Error
    end;
decode(zstd_field_message, Decoder, Payload, Max) ->
    case decode(zstd_stream_message, Decoder, Payload, Max) of
        {ok, FieldPayload, Inflated} -> decode(field_message, Inflated, FieldPayload, Max);
        {error, _} = Error -> Error
    end.

invalid() ->
    {error, {invalid, <<"invalid ZSTD_STREAM_MESSAGE payload">>}}.

inflate(Decoder, Chunk, Size, true, DictId, Ends) ->
    case frame_context(Decoder, DictId) of
        {ok, Context} ->
            inflate(Decoder#decoder{context = Context}, [?FRAME_MAGIC, Chunk], Size, Ends);
        {error, _} = Error ->
            Error
    end;
inflate(#decoder{context = undefined}, _Chunk, _Size, false, _DictId, _Ends) ->
    invalid();
inflate(Decoder, Chunk, Size, false, _DictId, Ends) ->
    inflate(Decoder, Chunk, Size, Ends).

inflate(#decoder{context = Context} = Decoder, Chunk, Size, Ends) ->
    try decompress(Context, iolist_to_binary(Chunk), Size, 0, []) of
        {ok, Message} when byte_size(Message) =:= Size ->
            {ok, Message, Decoder#decoder{at_frame_start = Ends}};
        _ ->
            {error, {invalid, <<"ZSTD_STREAM_MESSAGE decompressed to the wrong size">>}}
    catch
        error:_ ->
            {error, {invalid, <<"ZSTD_STREAM_MESSAGE chunk is corrupt">>}}
    end.

%% Each call returns at most one output buffer, so a chunk that would
%% decompress to more than declared is stopped one buffer past it. Once the
%% input is taken, what libzstd still holds back comes out with empty
%% input.
decompress(_Context, _In, Size, Total, _Acc) when Total > Size ->
    too_long;
decompress(Context, <<>>, Size, Total, Acc) ->
    case zstd:stream(Context, <<>>) of
        {continue, <<>>} -> {ok, iolist_to_binary(lists:reverse(Acc))};
        {continue, Out} -> decompress(Context, <<>>, Size, Total + byte_size(Out), [Out | Acc])
    end;
decompress(Context, In, Size, Total, Acc) ->
    case zstd:stream(Context, In) of
        {continue, Rest, Out} ->
            decompress(Context, Rest, Size, Total + byte_size(Out), [Out | Acc]);
        {continue, Out} ->
            decompress(Context, <<>>, Size, Total + byte_size(Out), [Out | Acc])
    end.

%% A context for a frame that starts from dictionary `DictId`, or from
%% nothing for 0.
frame_context(#decoder{config = Config, accept = Accept}, DictId) ->
    Dictionary =
        case DictId of
            0 ->
                {ok, undefined};
            _ ->
                case trevrpc_zstd:accepted(Config, Accept, DictId) of
                    true ->
                        {_CDict, DDict} = trevrpc_zstd:dictionaries(Config, DictId),
                        {ok, DDict};
                    false ->
                        {error,
                            {invalid,
                                iolist_to_binary(
                                    io_lib:format(
                                        "stream-compressed frame uses dictionary ~b, which is not accepted",
                                        [DictId]
                                    )
                                )}}
                end
        end,
    case Dictionary of
        {ok, DDict0} ->
            Options =
                case DDict0 of
                    undefined -> #{windowLogMax => ?WINDOW_LOG};
                    _ -> #{windowLogMax => ?WINDOW_LOG, dictionary => DDict0}
                end,
            {ok, Context} = zstd:context(decompress, Options),
            {ok, Context};
        {error, _} = Error ->
            Error
    end.

%% Validates a chunk: with no frame open, a non-empty chunk starts with a
%% frame header without Single_Segment_flag, Frame_Content_Size_flag,
%% Content_Checksum_flag or the reserved bit, whose window is at most 64 KiB.
%% The chunk must then be whole blocks, and a Last_Block ends it. Returns
%% whether it starts a frame, the frame's Dictionary_ID, and whether it ends
%% the frame.
parse_chunk(<<>>, _AtFrameStart) ->
    {empty};
parse_chunk(Chunk, true) ->
    case frame_header(Chunk) of
        {ok, DictId, Blocks} ->
            case walk(Blocks, false) of
                {ok, Ends} -> {true, DictId, Ends};
                error -> error
            end;
        error ->
            error
    end;
parse_chunk(Chunk, false) ->
    case walk(Chunk, false) of
        {ok, Ends} -> {false, 0, Ends};
        error -> error
    end.

frame_header(<<0:2, 0:1, _Unused:1, 0:1, 0:1, DictFlag:2, Exponent:5, Mantissa:3, Rest/binary>>) ->
    Base = 1 bsl (Exponent + 10),
    Window = Base + (Base div 8) * Mantissa,
    DictLength = element(DictFlag + 1, {0, 1, 2, 4}),
    case Rest of
        <<DictId:DictLength/little-unit:8, Blocks/binary>> when Window =< 1 bsl ?WINDOW_LOG ->
            {ok, DictId, Blocks};
        _ ->
            error
    end;
frame_header(_) ->
    error.

%% Walks whole blocks to the end of the chunk; a Last_Block must end it.
walk(<<>>, Last) ->
    {ok, Last};
walk(<<Header:24/little, Rest/binary>>, false) ->
    Size = Header bsr 3,
    Length =
        case (Header bsr 1) band 3 of
            0 -> Size;
            2 -> Size;
            1 -> 1;
            3 -> reserved
        end,
    case Rest of
        _ when Length =:= reserved -> error;
        <<_:Length/binary, Next/binary>> -> walk(Next, Header band 1 =:= 1);
        _ -> error
    end;
walk(_, _) ->
    error.
