-module(trevrpc_stream).
-moduledoc """
One end of an RPC's bidirectional stream (a QUIC or QMux stream, or
an HTTP request stream), as the process that reads and writes it sees
it: a server's call process or a client's calling process.

erlang_quic delivers every event of a connection to the one process that
owns it, and so do quic_h3 and erlang_h2. That process (`trevrpc_server_conn` or `trevrpc_channel`) routes
a stream's events to the process using the stream as
`{trevrpc_stream, Ref, Event}` messages:

- `{data, Bin, Fin}`: stream data, and whether the peer finished.
  A call that opted in to message timing (a stream whose frame reader is
  timed) gets `{data, Bin, Fin, At}`, with the time the channel routed it, in
  `erlang:monotonic_time(microsecond)` units.
- `{reset, Code}`: the peer reset its sending side.
- `{stop_sending, Code}`: the peer stopped reading.
- `closed`: the connection closed.
- `send_ready`: the connection's send queue drained, after a
  `send/4` found it full.
- `{datagram, Messages, Bytes}`: the messages of a datagram of the
  call's flow (see `m:trevrpc_datagram_flows`), read only once
  `datagrams/2` enabled them. A timed call's flow sends
  `{datagram, Messages, Bytes, At}` instead.
- `datagrams_arrived`: the datagrams `end_datagrams/4` waits
  for arrived.

`next_frame/2` returns the datagrams read, in the order they
arrived, after the frames read before them, and before the end of the
stream. They never block the stream: the connection drops datagrams for
a reader that falls behind.

The message streams of the call's flow reach the reader as
`{trevrpc_uni, Ref, Event}` messages (see `m:trevrpc_message_streams`)
once `message_streams/3` enabled them, and `next_frame/2`
returns their messages as `stream_message`, merged with the frames and
datagrams in the order they arrive: `{data, Id, Bytes, Fin}` for a
stream's bytes, and `{reset, Id}` for one the peer reset. Those events are
kept apart from the stream's own, so that reading the stream never takes
a message stream's bytes off the mailbox. The reader reads them as the
call takes its messages, so a call that does not read leaves them in
flow control (see `m:trevrpc_message_stream_reader`).

On a timed stream, the frames, datagram messages and stream messages
`next_frame/2` returns are the three-element `{Type, Payload, Arrival}` for
messages, with the `t:trevrpc_arrival:arrival/0` of the read that brought them.
`peek/1,2` returns the frame without it.

The stream is in manual flow control: the peer may send one window past
the bytes returned with `trevrpc_transport:consume/3`. Bytes are returned as they are
read into the frame reader, which is only fed when the decoded frames
have all been taken, so a slow reader holds the peer back. They are
returned in batches while more data is already waiting, and at once
before the reader waits.
""".

-export([
    new/5,
    transport/1,
    id/1,
    ref/1,
    router/1,
    finished/1,
    peer_finished/1,
    consumed/1,
    stopped/1,
    charge_messages/2,
    charge_message/2,
    next_frame/2,
    message_streams/3,
    hold_message_streams/2,
    next_stream_message/3,
    end_message_streams/1,
    stop_message_streams/1,
    message_streams_counted/1,
    deliver_datagram/4,
    deliver_datagram/5,
    peek/1,
    peek/2,
    datagrams/2,
    end_datagrams/4,
    take_datagrams/1,
    send/4,
    send/5,
    abort/2,
    release/1,
    flush_events/1,
    timeout/1,
    event/2,
    hand_over/1,
    writer/1,
    set_async_window/2
]).

-export_type([stream/0, deadline/0, read_error/0]).

%% An absolute deadline in `erlang:monotonic_time(millisecond)` units.
-type deadline() :: integer() | infinity.

-type read_error() ::
    trevrpc_frame:error()
    | truncated
    | invalid_message_stream
    | {reset, non_neg_integer()}
    %% The server rejected the 0-RTT early data that carried the stream.
    | {reset, early_data_rejected}
    | closed
    | timeout.

%% A QUIC write that does not end the stream is queued without waiting for
%% the connection while the writes since the last that waited came to at
%% most this many bytes and that was less than ?ASYNC_MS ago. The write
%% that waits is the one that learns whether the stream is still open and
%% whether the connection's send queue has room, so a writer is never more
%% than ?ASYNC_BYTES ahead of the connection's process, and a stream that
%% writes slowly learns at every write. Waiting for a reply costs the
%% connection's process one message to each writer, and a small message
%% costs it little more than that to send: over one QUIC connection, a
%% server that streams 64-byte messages sends about 3 times as many of
%% them in a second with one handler, and a fourth more with 64, than it
%% did when every write waited.
-define(ASYNC_BYTES, 4096).
-define(ASYNC_MS, 50).

-record(stream, {
    transport :: trevrpc_transport:t(),
    id :: non_neg_integer(),
    ref :: reference(),
    %% The process that routes this stream's events, asked for send_ready.
    router :: pid(),
    reader :: trevrpc_frame:reader(),
    %% Frames read and not taken yet, in order.
    frames = [] :: [trevrpc_frame:frame()],
    %% Bytes read and not returned to the peer as credit yet.
    unconsumed = 0 :: non_neg_integer(),
    %% Bytes returned to the peer as credit so far.
    consumed = 0 :: non_neg_integer(),
    %% The peer finished sending (FIN).
    fin = false :: boolean(),
    %% The peer stopped reading (STOP_SENDING); sends are pointless.
    stopped = false :: boolean(),
    %% Why reading ended, once it failed.
    error :: read_error() | undefined,
    %% The credit of the call's flow while its datagrams are read, and the
    %% datagrams read and not taken yet, as `{Messages, Bytes}`.
    credit :: trevrpc_datagram_flows:credit() | undefined,
    datagrams = queue:new() :: queue:queue({[trevrpc_datagram:message()], non_neg_integer()}),
    %% The call's message streams while they are read: their reader, the
    %% credit of the flow that ends them, and whether reading waits (for the
    %% headers of a client's response).
    uni :: trevrpc_message_stream_reader:reader() | undefined,
    uni_credit :: trevrpc_datagram_flows:credit() | undefined,
    uni_held = false :: boolean(),
    %% The bytes written to a QUIC connection without waiting for it since
    %% the last write that waited, and when that was, in milliseconds (none
    %% before the first).
    unsynced = 0 :: non_neg_integer(),
    synced_at :: integer() | undefined,
    %% ?ASYNC_MS, which tests change with set_async_window/2.
    async_ms = ?ASYNC_MS :: non_neg_integer()
}).

-opaque stream() :: #stream{}.

%% Returned credit is batched up to this many bytes while more data is
%% already waiting, and returned at once before the reader blocks.
-define(CONSUME_BATCH, 65536).

-doc """
A stream of connection `Transport`, whose events `Router` sends tagged
with `Ref`, read with `Reader`.
""".
-spec new(trevrpc_transport:t(), non_neg_integer(), reference(), pid(), trevrpc_frame:reader()) ->
    stream().
new(Transport, Id, Ref, Router, Reader) ->
    #stream{transport = Transport, id = Id, ref = Ref, router = Router, reader = Reader}.

-spec transport(stream()) -> trevrpc_transport:t().
transport(#stream{transport = Transport}) -> Transport.

-spec id(stream()) -> non_neg_integer().
id(#stream{id = Id}) -> Id.

-spec ref(stream()) -> reference().
ref(#stream{ref = Ref}) -> Ref.

-doc "The process that routes the stream's events.".
-spec router(stream()) -> pid().
router(#stream{router = Router}) -> Router.

-doc "Whether the peer finished sending and every frame it sent was taken.".
-spec finished(stream()) -> boolean().
finished(#stream{fin = Fin, frames = Frames}) -> Fin andalso Frames =:= [].

-doc """
Whether the peer finished sending, whether or not every frame it
sent was taken.
""".
-spec peer_finished(stream()) -> boolean().
peer_finished(#stream{fin = Fin}) -> Fin.

-doc "The bytes returned to the peer as credit so far.".
-spec consumed(stream()) -> non_neg_integer().
consumed(#stream{consumed = Consumed}) -> Consumed.

-doc "Whether the peer stopped reading.".
-spec stopped(stream()) -> boolean().
stopped(#stream{stopped = Stopped}) -> Stopped.

-doc """
Sets whether MESSAGE payloads read from now on count towards the
reader's cumulative limit.
""".
-spec charge_messages(boolean(), stream()) -> stream().
charge_messages(Enabled, #stream{reader = Reader} = Stream) ->
    Stream#stream{reader = trevrpc_frame:charge_messages(Enabled, Reader)}.

-doc """
Charges `Bytes`, the decompressed size of a compressed message,
against the reader's cumulative limit, if messages count towards it. A
stream past its limit fails, as if the reader had found it.
""".
-spec charge_message(non_neg_integer(), stream()) ->
    {ok, stream()} | {error, read_error(), stream()}.
charge_message(Bytes, #stream{reader = Reader} = Stream) ->
    case trevrpc_frame:charge_message(Bytes, Reader) of
        {ok, Next} -> {ok, Stream#stream{reader = Next}};
        {error, Reason} -> fail(Reason, Stream)
    end.

-doc """
The next frame the peer sent, if it has arrived, without taking it
and without waiting.
""".
-spec peek(stream()) -> {{trevrpc_frame:type(), binary()} | none, stream()}.
peek(#stream{frames = [{_, _} = Frame | _]} = Stream) ->
    {Frame, Stream};
peek(#stream{frames = [{Type, Payload, _Arrival} | _]} = Stream) ->
    {{Type, Payload}, Stream};
peek(#stream{error = undefined, fin = false, ref = Ref} = Stream) ->
    receive
        {trevrpc_stream, Ref, Event} -> peek(event(Event, Stream))
    after 0 -> {none, Stream}
    end;
peek(Stream) ->
    {none, Stream}.

-doc """
The next frame the peer sent, without taking it, waiting for it
until `Deadline`. `none` means none will come: the peer finished or the
stream failed, which `next_frame/2` reports.
""".
-spec peek(stream(), deadline()) ->
    {{trevrpc_frame:type(), binary()} | none | timeout, stream()}.
peek(#stream{frames = [{_, _} = Frame | _]} = Stream, _Deadline) ->
    {Frame, Stream};
peek(#stream{frames = [{Type, Payload, _Arrival} | _]} = Stream, _Deadline) ->
    {{Type, Payload}, Stream};
peek(#stream{error = undefined, fin = false, ref = Ref} = Stream, Deadline) ->
    receive
        {trevrpc_stream, Ref, Event} -> peek(event(Event, Stream), Deadline)
    after 0 ->
        Flushed = flush_credit(Stream),
        receive
            {trevrpc_stream, Ref, Event} -> peek(event(Event, Flushed), Deadline)
        after timeout(Deadline) ->
            {timeout, Flushed}
        end
    end;
peek(Stream, _Deadline) ->
    {none, Stream}.

-doc """
Takes the next frame the peer sent, or the messages of the next
datagram, waiting for them until `Deadline`. `eof` means the peer
finished at a frame boundary.
""".
-spec next_frame(stream(), deadline()) ->
    {ok, trevrpc_frame:frame(), stream()}
    | {datagram, [trevrpc_datagram:message() | trevrpc_datagram:timed_message()], stream()}
    | {stream_message, trevrpc_datagram:message() | trevrpc_datagram:timed_message(), stream()}
    | {eof, stream()}
    | {error, read_error(), stream()}.
next_frame(#stream{frames = [Frame | Rest]} = Stream, _Deadline) ->
    {ok, Frame, Stream#stream{frames = Rest}};
next_frame(#stream{error = Error} = Stream, _Deadline) when Error =/= undefined ->
    {error, Error, Stream};
next_frame(#stream{datagrams = Datagrams, credit = Credit} = Stream, Deadline) ->
    case queue:out(Datagrams) of
        {{value, {Messages, Bytes}}, Rest} ->
            _ =
                case Credit of
                    undefined -> ok;
                    _ -> trevrpc_datagram_flows:take(Credit, length(Messages), Bytes)
                end,
            {datagram, Messages, Stream#stream{datagrams = Rest}};
        {empty, _} ->
            next_message_stream_message(Stream, Deadline)
    end.

%% A message a message stream completed, if any, before the stream's own
%% next frame.
next_message_stream_message(#stream{uni = undefined} = Stream, Deadline) ->
    next_stream_frame(Stream, Deadline);
next_message_stream_message(#stream{uni_held = true} = Stream, Deadline) ->
    next_stream_frame(Stream, Deadline);
next_message_stream_message(Stream, Deadline) ->
    case taken(Stream) of
        {ok, Message, Next} -> {stream_message, Message, Next};
        {error, Reason, Next} -> fail(Reason, Next);
        none -> next_stream_frame(Stream, Deadline)
    end.

next_stream_frame(#stream{fin = true, reader = Reader} = Stream, _Deadline) ->
    case trevrpc_frame:at_boundary(Reader) of
        true -> {eof, Stream};
        false -> fail(truncated, Stream)
    end;
next_stream_frame(#stream{ref = Ref, uni = Uni, uni_held = false} = Stream, Deadline) when
    Uni =/= undefined
->
    receive
        {trevrpc_stream, Ref, Event} -> next_frame(event(Event, Stream), Deadline);
        {trevrpc_uni, Ref, Event} -> next_frame(uni_event(Event, Stream), Deadline)
    after 0 ->
        Flushed = flush_credit(Stream),
        receive
            {trevrpc_stream, Ref, Event} -> next_frame(event(Event, Flushed), Deadline);
            {trevrpc_uni, Ref, Event} -> next_frame(uni_event(Event, Flushed), Deadline)
        after timeout(Deadline) ->
            {error, timeout, Flushed}
        end
    end;
next_stream_frame(#stream{ref = Ref} = Stream, Deadline) ->
    receive
        {trevrpc_stream, Ref, Event} -> next_frame(event(Event, Stream), Deadline)
    after 0 ->
        Flushed = flush_credit(Stream),
        receive
            {trevrpc_stream, Ref, Event} -> next_frame(event(Event, Flushed), Deadline)
        after timeout(Deadline) ->
            {error, timeout, Flushed}
        end
    end.

%%% Message streams

-doc """
Reads the message streams of the call's flow, whose credit is
`Credit`, from now on: frames of up to `MaxFrameSize` bytes.
""".
-spec message_streams(trevrpc_datagram_flows:credit(), non_neg_integer(), stream()) -> stream().
message_streams(Credit, MaxFrameSize, #stream{transport = Transport, reader = Reader} = Stream) ->
    Stream#stream{
        uni = trevrpc_message_stream_reader:new(
            Transport, MaxFrameSize, trevrpc_frame:timed(Reader)
        ),
        uni_credit = Credit
    }.

-doc """
Sets whether reading message streams waits: a held stream returns
none of their messages, and leaves their bytes unread, in flow control,
until it is released. The client holds them until it has read the
response's headers.
""".
-spec hold_message_streams(boolean(), stream()) -> stream().
hold_message_streams(Held, Stream) ->
    Stream#stream{uni_held = Held}.

-doc "How many message streams were read to their end so far.".
-spec message_streams_counted(stream()) -> non_neg_integer().
message_streams_counted(#stream{uni = undefined}) -> 0;
message_streams_counted(#stream{uni = Uni}) -> trevrpc_message_stream_reader:counted(Uni).

-doc """
Takes the next message of a message stream, for a direction whose
STREAM_COUNT announced `Count` streams: waiting, until `Deadline`, for the
streams that are missing, while the stream's other events (its failure
included) are taken as `next_frame/2` takes them. `done` means every
announced stream was read and its message taken, and the direction can
end; the stream stops the streams that arrive after it.
""".
-spec next_stream_message(non_neg_integer(), stream(), deadline()) ->
    {ok, trevrpc_datagram:message() | trevrpc_datagram:timed_message(), stream()}
    | {done, stream()}
    | {error, read_error(), stream()}.
next_stream_message(_Count, #stream{error = Error} = Stream, _Deadline) when Error =/= undefined ->
    {error, Error, Stream};
next_stream_message(Count, #stream{uni = Uni, ref = Ref} = Stream, Deadline) ->
    case taken(Stream#stream{uni_held = false}) of
        {ok, Message, Next} ->
            {ok, Message, Next};
        {error, Reason, Next} ->
            fail(Reason, Next);
        none ->
            case trevrpc_message_stream_reader:counted(Uni) >= Count of
                true ->
                    {done, end_message_streams(Stream)};
                false ->
                    receive
                        {trevrpc_uni, Ref, Event} ->
                            next_stream_message(Count, uni_event(Event, Stream), Deadline);
                        {trevrpc_stream, Ref, Event} ->
                            next_stream_message(Count, event(Event, Stream), Deadline)
                    after timeout(Deadline) ->
                        {error, timeout, Stream}
                    end
            end
    end.

-doc """
Ends the call's message streams: those being read and those that
wait are stopped, and so are the ones that arrive after.
""".
-spec end_message_streams(stream()) -> stream().
end_message_streams(#stream{uni = undefined} = Stream) ->
    Stream;
end_message_streams(#stream{uni = Uni, uni_credit = Credit} = Stream) ->
    ok = trevrpc_datagram_flows:close_streams(Credit),
    Stream#stream{uni = trevrpc_message_stream_reader:stop(Uni)}.

-doc """
Ends the call's message streams as `end_message_streams/1`
does, and stops those that are on their way to the reader too: the call
is over, and nothing reads the message streams' events that are still
among its messages.
""".
-spec stop_message_streams(stream()) -> stream().
stop_message_streams(#stream{uni = undefined} = Stream) ->
    Stream;
stop_message_streams(#stream{ref = Ref} = Stream) ->
    drain_uni(Ref, end_message_streams(Stream)).

drain_uni(Ref, Stream) ->
    receive
        {trevrpc_uni, Ref, Event} -> drain_uni(Ref, uni_event(Event, Stream))
    after 0 ->
        Stream
    end.

%% The next message of a message stream the reader has, once it counts
%% towards the call's cumulative byte limit.
taken(#stream{uni = Uni, reader = Reader} = Stream) ->
    case trevrpc_message_stream_reader:take(trevrpc_frame:remaining(Reader), Uni) of
        {ok, Message, Charged, Next} ->
            case trevrpc_frame:charge(Charged, Reader) of
                {ok, Charging} ->
                    {ok, Message, Stream#stream{uni = Next, reader = Charging}};
                {error, {body_too_large, _} = Reason} ->
                    {error, Reason, Stream#stream{uni = Next}}
            end;
        none ->
            none;
        {error, Failure, Next} ->
            {error, failure(Failure), Stream#stream{uni = Next}}
    end.

uni_event(Event, #stream{uni = Uni, reader = Reader} = Stream) ->
    case trevrpc_message_stream_reader:event(Event, trevrpc_frame:remaining(Reader), Uni) of
        {ok, Next} -> Stream#stream{uni = Next};
        {error, Failure, Next} -> (fail_stream(failure(Failure), Stream))#stream{uni = Next}
    end.

failure(invalid) -> invalid_message_stream;
failure({frame_too_large, _} = Failure) -> Failure;
failure({body_too_large, _} = Failure) -> Failure.

fail_stream(Reason, Stream) ->
    Stream#stream{error = Reason, frames = []}.

-doc """
Sends the process reading the stream `Ref`, `Pid`, the messages of
a datagram of its call's flow, `Bytes` long, which `next_frame/2`
returns once `datagrams/2` enabled them.
""".
-spec deliver_datagram(pid(), reference(), [trevrpc_datagram:message()], non_neg_integer()) -> ok.
deliver_datagram(Pid, Ref, Messages, Bytes) ->
    Pid ! {trevrpc_stream, Ref, {datagram, Messages, Bytes}},
    ok.

-doc """
Sends a datagram as `deliver_datagram/4` does, for a call that reads when
its messages arrived: `At` is when the datagram did, in
`erlang:monotonic_time(microsecond)` units.
""".
-spec deliver_datagram(
    pid(), reference(), [trevrpc_datagram:message()], non_neg_integer(), integer()
) -> ok.
deliver_datagram(Pid, Ref, Messages, Bytes, At) ->
    Pid ! {trevrpc_stream, Ref, {datagram, Messages, Bytes, At}},
    ok.

-doc """
Reads the datagrams of the call's flow, whose credit is `Credit`,
from now on.
""".
-spec datagrams(trevrpc_datagram_flows:credit(), stream()) -> stream().
datagrams(Credit, Stream) ->
    Stream#stream{credit = Credit}.

-doc """
Ends the datagrams of the call's flow `Flow` as the end of the
stream's direction arrived, announcing `Count` datagrams in its
DATAGRAM_COUNT (0 for none): waits until that many arrived, `Until`
passes, or the stream fails, then reads no more datagrams. Those read by
then are still returned by `next_frame/2`, before the end.
""".
-spec end_datagrams(pos_integer(), non_neg_integer(), deadline(), stream()) -> stream().
end_datagrams(_Flow, _Count, _Until, #stream{credit = undefined} = Stream) ->
    Stream;
end_datagrams(Flow, Count, Until, #stream{credit = Credit, ref = Ref, router = Router} = Stream) ->
    Waited =
        case Count of
            0 ->
                Stream;
            _ ->
                Router ! {trevrpc_await_datagrams, self(), Ref, Flow, Count},
                await_datagrams(Stream, Until)
        end,
    ok = trevrpc_datagram_flows:close(Credit),
    %% What the connection sent before the credit closed is the call's.
    (drain_datagrams(Waited))#stream{credit = undefined}.

-doc """
Takes the messages of every datagram read and not taken yet, in
order: those of a direction whose datagrams ended.
""".
-spec take_datagrams(stream()) -> {[[trevrpc_datagram:message()]], stream()}.
take_datagrams(#stream{datagrams = Datagrams, credit = undefined} = Stream) ->
    {[Messages || {Messages, _Bytes} <- queue:to_list(Datagrams)], Stream#stream{
        datagrams = queue:new()
    }}.

await_datagrams(#stream{ref = Ref} = Stream, Until) ->
    receive
        {trevrpc_stream, Ref, datagrams_arrived} ->
            Stream;
        {trevrpc_stream, Ref, Event} ->
            case event(Event, Stream) of
                #stream{error = undefined} = Next -> await_datagrams(Next, Until);
                Failed -> Failed
            end
    after timeout(Until) ->
        Stream
    end.

drain_datagrams(#stream{ref = Ref} = Stream) ->
    receive
        {trevrpc_stream, Ref, {datagram, _, _} = Event} -> drain_datagrams(event(Event, Stream));
        {trevrpc_stream, Ref, {datagram, _, _, _} = Event} -> drain_datagrams(event(Event, Stream))
    after 0 -> Stream
    end.

-doc """
Takes an event the router sent for the stream, `Event` of a
`{trevrpc_stream, Ref, Event}` message, as `next_frame/2` would, for a
reader that waits for other messages too: `next_frame/2` returns the
frames it completed, after any not taken yet.
""".
-spec event(term(), stream()) -> stream().
event({data, Bin, Fin}, #stream{reader = Reader} = Stream) ->
    read(trevrpc_frame:feed(Bin, Reader), Bin, Fin, Stream);
event({data, Bin, Fin, At}, #stream{reader = Reader} = Stream) ->
    read(trevrpc_frame:feed(Bin, At, Reader), Bin, Fin, Stream);
event({reset, Code}, Stream) ->
    Stream#stream{error = {reset, Code}};
event({stop_sending, _Code}, Stream) ->
    Stream#stream{stopped = true};
event(closed, Stream) ->
    Stream#stream{error = closed};
event(send_ready, Stream) ->
    %% A stale wake-up from an earlier full send queue.
    Stream;
event({datagram, _Messages, _Bytes}, #stream{credit = undefined} = Stream) ->
    %% The call reads no datagrams, or no more.
    Stream;
event({datagram, Messages, Bytes}, #stream{datagrams = Datagrams} = Stream) ->
    Stream#stream{datagrams = queue:in({Messages, Bytes}, Datagrams)};
event({datagram, _Messages, _Bytes, _At}, #stream{credit = undefined} = Stream) ->
    Stream;
event({datagram, Messages, Bytes, At}, #stream{datagrams = Datagrams} = Stream) ->
    %% The messages of a datagram arrived at once.
    Timed = [
        {Type, Payload, trevrpc_arrival:datagram(At, Type, Payload)}
     || {Type, Payload} <- Messages
    ],
    Stream#stream{datagrams = queue:in({Timed, Bytes}, Datagrams)};
event(datagrams_arrived, Stream) ->
    %% A late answer to a wait that timed out.
    Stream.

%% The frames the bytes of a data event completed, after any not taken yet,
%% which only hand_over/1 leaves.
read({ok, Frames, Next}, Bin, Fin, #stream{unconsumed = Unconsumed, frames = Before} = Stream) ->
    batch_credit(Stream#stream{
        unconsumed = Unconsumed + byte_size(Bin),
        fin = Fin,
        reader = Next,
        frames = Before ++ Frames
    });
read({error, Reason}, Bin, Fin, #stream{unconsumed = Unconsumed} = Stream) ->
    Stream#stream{
        unconsumed = Unconsumed + byte_size(Bin), fin = Fin, error = Reason, frames = []
    }.

fail(Reason, Stream) ->
    {error, Reason, Stream#stream{error = Reason, frames = []}}.

batch_credit(#stream{unconsumed = Unconsumed} = Stream) when Unconsumed >= ?CONSUME_BATCH ->
    flush_credit(Stream);
batch_credit(Stream) ->
    Stream.

flush_credit(#stream{unconsumed = 0} = Stream) ->
    Stream;
flush_credit(#stream{transport = Transport, id = Id, unconsumed = Unconsumed} = Stream) ->
    %% The stream may already be gone (finished or reset); its credit no
    %% longer matters then.
    _ = trevrpc_transport:consume(Transport, Id, Unconsumed),
    Stream#stream{unconsumed = 0, consumed = Stream#stream.consumed + Unconsumed}.

-doc """
Writes `Data` to the stream, finishing it with `Fin`. When the
connection's send queue is full, or over HTTP/2 the peer's window, waits
until `Deadline` for it to drain. Over QUIC, a write that does not finish the
stream may be queued without waiting for the connection, which a later write
then tells that the stream or the connection was gone, as the finishing write
does.
""".
-spec send(stream(), iodata(), boolean(), deadline()) ->
    {ok, stream()} | {error, timeout | stopped | closed | term(), stream()}.
send(Stream, Data, Fin, Deadline) ->
    send(Stream, Data, Fin, Deadline, undefined).

-doc """
Writes `Data` as `send/4` does, for a process other than the
stream's reader, which gets none of its events: a wait for the send
queue also ends, with `abandoned`, when `Monitor`, a monitor that
process holds, goes down. Wake-ups the router sends after the wait ended
are left in the mailbox, for the writer to drop. Such a process always waits
for the connection: the stream's reader may write after it, and the two are
only in order if the first write has reached the connection.
""".
-spec send(stream(), iodata(), boolean(), deadline(), reference() | undefined) ->
    {ok, stream()} | {error, timeout | stopped | closed | abandoned | term(), stream()}.
send(#stream{stopped = true} = Stream, _Data, _Fin, _Deadline, _Monitor) ->
    {error, stopped, Stream};
send(#stream{transport = {quic, _}} = Stream, Data, false, Deadline, undefined) ->
    Now = erlang:monotonic_time(millisecond),
    case window_open(Stream, iolist_size(Data), Now) of
        true ->
            #stream{transport = Transport, id = Id, unsynced = Unsynced} = Stream,
            _ = trevrpc_transport:send_data_async(Transport, Id, Data, false),
            {ok, Stream#stream{unsynced = Unsynced + iolist_size(Data)}};
        false ->
            send_sync(
                Stream#stream{unsynced = 0, synced_at = Now}, Data, false, Deadline, undefined
            )
    end;
send(Stream, Data, Fin, Deadline, Monitor) ->
    send_sync(Stream, Data, Fin, Deadline, Monitor).

%% Whether a write of Size bytes at Now can go without waiting (see
%% ?ASYNC_BYTES).
window_open(#stream{unsynced = Unsynced, synced_at = At, async_ms = Ms}, Size, Now) ->
    is_integer(At) andalso Unsynced + Size =< ?ASYNC_BYTES andalso Now - At < Ms.

%% Sets how long after a write that waited the writes that follow may go
%% without waiting, ?ASYNC_MS by default, so that tests do not depend on how
%% fast the machine runs them.
-doc false.
-spec set_async_window(stream(), non_neg_integer()) -> stream().
set_async_window(Stream, Ms) ->
    Stream#stream{async_ms = Ms}.

send_sync(#stream{transport = Transport, id = Id} = Stream, Data, Fin, Deadline, Monitor) ->
    case trevrpc_transport:send_data(Transport, Id, Data, Fin, timeout(Deadline)) of
        ok -> {ok, Stream};
        {error, send_queue_full} -> wait_send_ready(Stream, Data, Fin, Deadline, Monitor);
        {error, Reason} -> {error, Reason, Stream}
    end.

%% quic_h3 tells the writer it refused itself.
wait_send_ready(
    #stream{transport = {h3, H3, _}, id = Id, ref = Ref} = Stream, Data, Fin, Deadline, Monitor
) ->
    receive
        {quic_h3, H3, {send_ready, Id}} ->
            send_sync(Stream, Data, Fin, Deadline, Monitor);
        {trevrpc_stream, Ref, closed} ->
            {error, closed, Stream#stream{error = closed}};
        {trevrpc_stream, Ref, {stop_sending, _}} ->
            {error, stopped, Stream#stream{stopped = true}};
        {'DOWN', Monitor, process, _, _} ->
            {error, abandoned, Stream}
    after timeout(Deadline) ->
        {error, timeout, Stream}
    end;
wait_send_ready(#stream{ref = Ref, router = Router} = Stream, Data, Fin, Deadline, Monitor) ->
    Router ! {trevrpc_send_ready, self(), Ref},
    receive
        {trevrpc_stream, Ref, send_ready} ->
            send_sync(Stream, Data, Fin, Deadline, Monitor);
        {trevrpc_stream, Ref, closed} ->
            {error, closed, Stream#stream{error = closed}};
        {trevrpc_stream, Ref, {stop_sending, _}} ->
            {error, stopped, Stream#stream{stopped = true}};
        {'DOWN', Monitor, process, _, _} ->
            {error, abandoned, Stream}
    after timeout(Deadline) ->
        {error, timeout, Stream}
    end.

-doc """
Abandons the stream: resets the sending side and stops the receiving
side, both with `Code`. Errors are ignored, as the stream or the whole
connection may already be gone.
""".
-spec abort(stream(), non_neg_integer()) -> ok.
abort(#stream{transport = Transport, id = Id} = Stream, Code) ->
    _ = trevrpc_transport:reset_stream(Transport, Id, Code),
    _ = trevrpc_transport:stop_sending(Transport, Id, Code),
    _ = stop_message_streams(Stream),
    flush_events(Stream).

-doc """
Hands reading the stream over to another process, once the router sends
the stream's data events to it: the stream for that process, with the
frames read and not taken yet, the credit not returned yet, and the data
events still in the calling process's mailbox, which it takes; and the
stream the calling process keeps for writing (see `writer/1`). The stream's
other events, such as `send_ready`, still come to the calling process.
""".
-spec hand_over(stream()) -> {stream(), stream()}.
hand_over(#stream{ref = Ref} = Stream) ->
    {take_data(Ref, Stream), writer(Stream)}.

take_data(Ref, Stream) ->
    receive
        {trevrpc_stream, Ref, {data, _, _} = Event} -> take_data(Ref, event(Event, Stream));
        {trevrpc_stream, Ref, {data, _, _, _} = Event} -> take_data(Ref, event(Event, Stream))
    after 0 -> Stream
    end.

-doc """
The stream for a process that only writes it, as another process reads
it: without the frames read and the credit not returned yet, which are the
reader's, so that `release/1` gives back only the credit of the data
events in the writer's own mailbox.
""".
-spec writer(stream()) -> stream().
writer(Stream) ->
    Stream#stream{frames = [], unconsumed = 0}.

-doc """
Gives up reading: returns the credit of every byte read or routed
here and not consumed, those the reader holds and those of the data
events still in the mailbox, which it drops with the stream's other
events. The peer's data that nothing will read then does not hold back
the connection's receive window while the stream lingers.
""".
-spec release(stream()) -> ok.
release(#stream{ref = Ref, unconsumed = Unconsumed} = Stream) ->
    Stopped = stop_message_streams(Stream),
    _ = flush_credit(Stopped#stream{unconsumed = Unconsumed + pending_data(Ref, 0)}),
    ok.

pending_data(Ref, Bytes) ->
    receive
        {trevrpc_stream, Ref, {data, Bin, _Fin}} -> pending_data(Ref, Bytes + byte_size(Bin));
        {trevrpc_stream, Ref, {data, Bin, _Fin, _At}} -> pending_data(Ref, Bytes + byte_size(Bin));
        {trevrpc_stream, Ref, _Other} -> pending_data(Ref, Bytes)
    after 0 -> Bytes
    end.

-doc "Drops the stream's events still in the mailbox.".
-spec flush_events(stream() | reference()) -> ok.
flush_events(#stream{ref = Ref}) ->
    flush_events(Ref);
flush_events(Ref) when is_reference(Ref) ->
    receive
        {trevrpc_stream, Ref, _} -> flush_events(Ref)
    after 0 -> ok
    end.

-doc "The milliseconds left until `Deadline`, for a `receive ... after`.".
-spec timeout(deadline()) -> timeout().
timeout(infinity) ->
    infinity;
timeout(Deadline) when is_integer(Deadline) ->
    max(0, Deadline - erlang:monotonic_time(millisecond)).
