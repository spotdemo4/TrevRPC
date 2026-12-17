-module(trevrpc_message_stream).
-moduledoc """
Message streams: the unidirectional stream a droppable direction's
message travels on, which is the stream type (varint 0), the call's flow
ID as a varint, and TrevRPC frames to FIN, exactly one of which is a
MESSAGE or ZSTD_MESSAGE. Unknown frames are skipped.

`encode/2` writes one. A `t:receiver/0` reads one in chunks of
any size, as they come off a QUIC receive stream (after the WebTransport
stream header, if any): `feed/2` until it stops the stream or the
stream ends, and then `finish/1`. `decode/2` does both for a
stream already read whole. Nothing here sends or receives a stream: that
is the transports' job.

A receiver can enforce the call's cumulative byte limit, as the frame
reader does for the call's own stream (`trevrpc_frame:reader/2`
with `max_bytes` and `charge_messages`): a MESSAGE costs its size and
each unknown frame it skips its header and payload, charged when the
frame's header is known, before its payload is read. The budget is what
is left of the call's limit, and the bytes charged are reported with the
message, for the call to deduct from the limit its message streams share.
A ZSTD_MESSAGE costs nothing here: whoever decompresses it charges its
decompressed size with `charge/2`.

What a receiver makes of a stream:

- `ok`: the flow, the message frame, `{message, Payload}` or
  `{zstd_message, Payload}` as `t:trevrpc_datagram:message/0`, and
  the bytes charged. A timed receiver (`new/3`) returns the frame with the
  `t:trevrpc_arrival:arrival/0` of its bytes, as a
  `t:trevrpc_datagram:timed_message/0`: the frame only, not the stream's type
  and flow ID.
- `ignored`: a stream of an unknown type, one that ends before its
  flow ID, or one on flow 0. It belongs to no call: the receiver stops
  it (QUIC `STOP_SENDING` code 1) and goes on.
- `invalid`: a protocol error that fails the call: a stream that ends
  without exactly one message frame, ends inside a frame, or holds any
  other known frame, ZSTD_STREAM_MESSAGE, FIELD_MESSAGE and
  ZSTD_FIELD_MESSAGE included.
- `{frame_too_large, Length}`: a frame longer than the frame size
  limit.
- `{body_too_large, Budget}`: the stream would cost more than the
  budget (`resource_exhausted`).
""".

-export([
    encode/2,
    new/1,
    new/2,
    new/3,
    feed/2,
    feed/3,
    finish/1,
    flow/1,
    charged/1,
    charge/2,
    decode/2,
    decode/3
]).

-export_type([receiver/0, stop/0]).

%% The stream type of a message stream.
-define(TYPE, 0).

%% A stream a receiver does not read further.
-type stop() ::
    ignored
    | invalid
    | {frame_too_large, non_neg_integer()}
    | {body_too_large, non_neg_integer()}.

-record(receiver, {
    max :: non_neg_integer(),
    budget :: non_neg_integer() | infinity,
    %% `header` while the stream type and flow ID are being read, with the
    %% bytes of them so far (at most 16); then the frames.
    state = {header, <<>>} ::
        {header, binary()} | {frames, non_neg_integer(), trevrpc_frame:reader()},
    flow :: non_neg_integer() | undefined,
    message :: trevrpc_datagram:message() | trevrpc_datagram:timed_message() | undefined,
    %% Whether the frame reader records when the bytes arrived.
    timed = false :: boolean()
}).

-opaque receiver() :: #receiver{}.

-doc """
The bytes of a message stream: its type, the flow ID, and `Frame`,
an encoded MESSAGE or ZSTD_MESSAGE frame.
""".
-spec encode(non_neg_integer(), iodata()) -> iodata().
encode(Flow, Frame) ->
    [qmux_varint:encode(?TYPE), qmux_varint:encode(Flow), Frame].

-doc """
A receiver for one stream, rejecting frames whose payload is longer
than `MaxFrameSize` bytes, with no cumulative limit.
""".
-spec new(non_neg_integer()) -> receiver().
new(MaxFrameSize) ->
    new(MaxFrameSize, infinity).

-doc """
A receiver for one stream, rejecting frames whose payload is longer
than `MaxFrameSize` bytes, and a stream that costs more than `Budget`
bytes.
""".
-spec new(non_neg_integer(), non_neg_integer() | infinity) -> receiver().
new(MaxFrameSize, Budget) ->
    new(MaxFrameSize, Budget, false).

-doc """
A receiver as `new/2` makes one, which, if `Timed` is set, takes the time
each chunk arrived with `feed/3` and returns it with the message.
""".
-spec new(non_neg_integer(), non_neg_integer() | infinity, boolean()) -> receiver().
new(MaxFrameSize, Budget, Timed) when
    is_integer(MaxFrameSize), MaxFrameSize >= 0, Budget =:= infinity;
    is_integer(MaxFrameSize), MaxFrameSize >= 0, is_integer(Budget), Budget >= 0
->
    #receiver{max = MaxFrameSize, budget = Budget, timed = Timed}.

-doc "The flow ID of the stream, once it has been read.".
-spec flow(receiver()) -> {ok, non_neg_integer()} | undefined.
flow(#receiver{flow = undefined}) -> undefined;
flow(#receiver{flow = Flow}) -> {ok, Flow}.

-doc """
Reads the next bytes of the stream. The result is the receiver to
feed the bytes after these to, or why the stream is not read further: the
receiver must not be used after that.
""".
-spec feed(binary(), receiver()) -> {more, receiver()} | stop().
feed(Data, Receiver) ->
    feed(Data, undefined, Receiver).

-doc """
Reads the next bytes of the stream, which arrived at `At`, as `feed/2`
does. A receiver that is not timed ignores `At`.
""".
-spec feed(binary(), integer() | undefined, receiver()) -> {more, receiver()} | stop().
feed(Data, At, #receiver{state = {header, Buf}} = Receiver) ->
    header(<<Buf/binary, Data/binary>>, At, Receiver);
feed(Data, At, #receiver{state = {frames, _, _}} = Receiver) ->
    frames(Data, At, Receiver).

%% The type, then the flow ID: each is a varint of at most 8 bytes, which
%% stays buffered until it is whole.
header(Bin, At, #receiver{max = Max, budget = Budget, timed = Timed} = Receiver) ->
    case qmux_varint:decode(Bin) of
        more ->
            {more, Receiver#receiver{state = {header, Bin}}};
        {?TYPE, Rest} ->
            case qmux_varint:decode(Rest) of
                more ->
                    {more, Receiver#receiver{state = {header, Bin}}};
                {0, _} ->
                    ignored;
                {Flow, Frames} ->
                    Reading = Receiver#receiver{
                        state =
                            {frames, Flow,
                                trevrpc_frame:reader(Max, #{
                                    max_bytes => counted(Budget),
                                    charge_messages => true,
                                    timed => Timed
                                })},
                        flow = Flow
                    },
                    frames(Frames, At, Reading)
            end;
        {_Unknown, _} ->
            ignored
    end.

%% The frame reader counts the bytes charged only against a limit, which
%% a stream with none gets as large as a varint goes.
counted(infinity) -> qmux_varint:max();
counted(Budget) -> Budget.

frames(Data, At, #receiver{state = {frames, Flow, Reader}, timed = Timed} = Receiver) ->
    Fed =
        case Timed of
            true -> trevrpc_frame:feed(Data, At, Reader);
            false -> trevrpc_frame:feed(Data, Reader)
        end,
    case Fed of
        {ok, Frames, Next} -> known(Frames, Receiver#receiver{state = {frames, Flow, Next}});
        {error, Reason} -> Reason
    end.

known([], Receiver) ->
    {more, Receiver};
known([{Type, _} = Frame | Rest], #receiver{message = undefined} = Receiver) when
    Type =:= message; Type =:= zstd_message
->
    known(Rest, Receiver#receiver{message = Frame});
known([{Type, _, _} = Frame | Rest], #receiver{message = undefined} = Receiver) when
    Type =:= message; Type =:= zstd_message
->
    known(Rest, Receiver#receiver{message = Frame});
known(_Frames, #receiver{}) ->
    %% A second message, or another known frame.
    invalid.

-doc "The bytes charged against the budget so far.".
-spec charged(receiver()) -> non_neg_integer().
charged(#receiver{state = {header, _}}) -> 0;
charged(#receiver{state = {frames, _, Reader}}) -> trevrpc_frame:charged(Reader).

-doc """
Charges `Bytes`, the decompressed size of a ZSTD_MESSAGE, against
the budget.
""".
-spec charge(non_neg_integer(), receiver()) ->
    {ok, receiver()} | {body_too_large, non_neg_integer()}.
charge(Bytes, #receiver{state = {frames, Flow, Reader}} = Receiver) ->
    case trevrpc_frame:charge(Bytes, Reader) of
        {ok, Next} -> {ok, Receiver#receiver{state = {frames, Flow, Next}}};
        {error, {body_too_large, _} = Reason} -> Reason
    end.

-doc """
The message of a stream that ended with FIN after the bytes fed so
far, with the flow and the bytes it was charged.
""".
-spec finish(receiver()) ->
    {
        ok,
        non_neg_integer(),
        trevrpc_datagram:message() | trevrpc_datagram:timed_message(),
        non_neg_integer()
    }
    | ignored
    | invalid.
finish(#receiver{state = {header, _}}) ->
    ignored;
finish(#receiver{state = {frames, Flow, Reader}, message = Message}) ->
    case trevrpc_frame:at_boundary(Reader) of
        true when Message =/= undefined -> {ok, Flow, Message, trevrpc_frame:charged(Reader)};
        _ -> invalid
    end.

-doc "Reads a stream that was received whole, as `feed/2` and `finish/1` do, with no cumulative limit.".
-spec decode(binary(), non_neg_integer()) ->
    {ok, non_neg_integer(), trevrpc_datagram:message(), non_neg_integer()} | stop().
decode(Stream, MaxFrameSize) ->
    decode(Stream, MaxFrameSize, infinity).

-doc "Reads a stream that was received whole, as `feed/2` and `finish/1` do, within `Budget` bytes.".
-spec decode(binary(), non_neg_integer(), non_neg_integer() | infinity) ->
    {ok, non_neg_integer(), trevrpc_datagram:message(), non_neg_integer()} | stop().
decode(Stream, MaxFrameSize, Budget) ->
    case feed(Stream, new(MaxFrameSize, Budget)) of
        {more, Receiver} -> finish(Receiver);
        Stop -> Stop
    end.
