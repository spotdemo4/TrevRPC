-module(trevrpc_arrival).
-moduledoc """
When a received response message arrived, for calls that opted in with
the `message_timing` option (see `m:trevrpc_client`).

An `t:arrival/0` is the compact form of a `t:timing/0` that travels with a
message until the caller takes it with `trevrpc_client:recv_timed/1,2`, which
turns it into the map. The untimed path never builds either.

The times are integers in `erlang:monotonic_time(microsecond)` units, taken
by the process that routes the connection's events (`m:trevrpc_channel`),
which is one hop after the QUIC or QMux process that read the bytes off the
socket: a read that waited in that process's mailbox is stamped when the
channel gets to it. Only their differences, and differences to other
`erlang:monotonic_time(microsecond)` readings in the same VM, mean anything.
""".

-export([new/4, datagram/3, timing/1]).

-export_type([arrival/0, timing/0]).

%% When the read that brought the first byte of a message's frame arrived,
%% when the read that brought its last byte did, and the frame's size and how
%% many of its bytes came after the first read.
-type arrival() ::
    {
        First :: integer(),
        Last :: integer(),
        WireSize :: pos_integer(),
        LaterBytes :: non_neg_integer()
    }.

-type timing() :: #{
    first_byte_at := integer(),
    last_byte_at := integer(),
    wire_size := pos_integer(),
    later_bytes := non_neg_integer()
}.

-doc "The arrival of a frame of `WireSize` bytes whose reads arrived at `First` and `Last`.".
-spec new(integer(), integer(), pos_integer(), non_neg_integer()) -> arrival().
new(First, Last, WireSize, LaterBytes) ->
    {First, Last, WireSize, LaterBytes}.

-doc """
The arrival of a message frame of type `Type` with `Payload` in a
datagram that arrived at `At`: it arrived at once. Its size is that of the
frame with minimal length encodings, which every sender uses.
""".
-spec datagram(integer(), trevrpc_frame:type(), binary()) -> arrival().
datagram(At, Type, Payload) ->
    {At, At, trevrpc_frame:encoded_size(Type, byte_size(Payload)), 0}.

-doc "The public timing of an arrival: `none` for a message that recorded nothing.".
-spec timing(arrival() | undefined) -> timing() | none.
timing(undefined) ->
    none;
timing({First, Last, WireSize, LaterBytes}) ->
    #{
        first_byte_at => First,
        last_byte_at => Last,
        wire_size => WireSize,
        later_bytes => LaterBytes
    }.
