-module(trevrpc_call).
-moduledoc """
A server call, as its handler sees it.

A handler runs in a process of its own, and only that process can read
and write the call. The server ends the process when the call's deadline
passes, when the client cancels it, when the server shuts down (giving
handlers that trap exits its graceful shutdown timeout first), and, with
a `stream_idle_timeout`, when a streaming handler sends no response
message for that long, not counting its waits for requests.

```erlang
%% A bidirectional handler echoing every request.
fun(Call) -> echo(Call) end.

echo(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Request} ->
            ok = trevrpc_call:send(Call, Request),
            echo(Call);
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.
```
""".

-include("trevrpc_call.hrl").

-export([
    method/1,
    metadata/1,
    deadline/1,
    context/1,
    peer/1,
    transport/1,
    early_data/1,
    connection_stats/1,
    request_priority/1,
    set_priority/2,
    supersede/1,
    supersede/2,
    recv/1,
    send/2,
    send/3,
    send_headers/2,
    set_trailers/2,
    trailers/1,
    compressed_received/1,
    datagrams_received/1,
    message_streams_received/1
]).

%% Used by trevrpc_server_call.
-export([
    state/1,
    put_state/2,
    read/2,
    read_status/2,
    decode/3,
    encode_message/2,
    send_answer/1,
    busy/1,
    waiting/1,
    priority_cell/1
]).

-export_type([call/0]).

%% Opaque to handlers; trevrpc_server_call builds it.
-type call() :: #call{}.

-doc "The method path, `/package.Service/Method`.".
-spec method(call()) -> binary().
method(#call{method = Method}) -> Method.

-doc "The request metadata, with the connection metadata merged in.".
-spec metadata(call()) -> trevrpc_metadata:metadata().
metadata(#call{metadata = Metadata}) -> Metadata.

-doc """
The call's deadline in `erlang:monotonic_time(millisecond)` units,
or `infinity`.
""".
-spec deadline(call()) -> trevrpc_stream:deadline().
deadline(#call{deadline = Deadline}) -> Deadline.

-doc """
What the server's authorizer and interceptors passed on to the
handler, such as the user an authorizer found for the request's
credentials: the maps they returned, merged in the order they ran, so
a later one wins for a key both have. Empty without them; see
`t:trevrpc_server:authorizer/0`.
""".
-spec context(call()) -> map().
context(#call{context = Context}) -> Context.

-doc """
The client's address: the source address of its QUIC or TCP
connection, or `undefined` when the transport does not know it.
""".
-spec peer(call()) -> {inet:ip_address(), inet:port_number()} | undefined.
peer(#call{peer = Peer}) -> Peer.

-doc """
What the call travelled over: `quic` or `qmux` for native TrevRPC,
`http3` or `http2` for the HTTP mapping, `webtransport` for browsers
with WebTransport and `websocket` for QMux over WebSocket (see `t:trevrpc:transport/0`). `qmux`, `http2` and `websocket` are TCP
fallbacks, so a handler can tell a client that fell back from UDP.
""".
-spec transport(call()) -> trevrpc:transport().
transport(#call{transport = Transport}) -> Transport.

-doc """
Whether the call runs from 0-RTT early data, before the handshake of its
connection completed, so that anyone on the path could have replayed it,
from any source address. Only a call of a route with `early_data => true`
runs so, on a server with `early_data => true` and a native QUIC
connection whose handshake was still pending when the call arrived. Every
other call waits for the handshake first, and a call on another transport
has none: it gets `false`. Do not key rate limits or authorization on
`peer/1` when this is `true`.
""".
-spec early_data(call()) -> boolean().
early_data(#call{early_data = EarlyData}) -> EarlyData.

-doc """
A snapshot of the stats of the connection the call runs on, read now:
its round-trip time, congestion window, and what the server sent and
lost, as a map whose RTTs are in microseconds and which lacks the fields
the transport does not know (see `t:trevrpc_connection_stats:stats/0`
for what each transport reports). Any process may call it.

Over TCP a read is one getsockopt. Over QUIC it is two synchronous calls
to the connection's process, which also handles every packet of the
connection and every call on it, without a timeout, so a read waits
while that process is busy, and its RTTs and its packet count come from
two moments. Read the stats of a QUIC call on a timer, such as every
100 ms or every second, rather than for every message.
""".
-spec connection_stats(call()) -> trevrpc_connection_stats:stats().
connection_stats(#call{stats = Source, transport = Transport}) ->
    trevrpc_connection_stats:read(Source, Transport).

-doc """
The priority the client gave the call (see `m:trevrpc_priority`): the
latest the server read, which is the one its request carries until the
client changes it with a priority update, or `undefined` when neither
carries one. Any process may call it.
""".
-spec request_priority(call()) -> trevrpc_priority:priority() | undefined.
request_priority(#call{priority = Cell}) ->
    case atomics:get(Cell, 1) of
        0 -> undefined;
        Encoded -> #{urgency => (Encoded - 1) bsr 1, incremental => (Encoded - 1) band 1 =:= 1}
    end.

-doc """
Changes the priority of the call's response stream (see `m:trevrpc_priority`), for the response data not sent yet, so it matters to
streaming responses; it may be called any number of times. The response
starts with the request's priority, or else the route's default. The latest
change wins: a priority update the client sends afterwards replaces it, as it
replaces the client's earlier ones. HTTP/2 ignores it. Raises `badarg` for a
priority that is not a `t:trevrpc_priority:spec/0`.
""".
-spec set_priority(call(), trevrpc_priority:spec()) -> ok.
set_priority(Call, Spec) ->
    case trevrpc_priority:new(Spec) of
        {ok, Priority} -> prioritize(Priority, state(Call));
        error -> erlang:error(badarg)
    end.

%% Gives the call's response stream and its response message streams
%% `Priority`, from whichever process applies it: the call's, or the reader
%% of its request stream. The latest change wins: each reaches the transport,
%% and the message stream sender, as it is made.
prioritize(Priority, #call_state{stream = Stream, message_sender = Sender}) ->
    ok = trevrpc_message_stream_sender:set_priority(Priority, Sender),
    trevrpc_transport:set_priority(
        trevrpc_stream:transport(Stream), trevrpc_stream:id(Stream), Priority
    ).

%% Applies a PRIORITY_UPDATE the client sent: the response streams take it,
%% and then request_priority/1 returns it, so a handler that sees the new
%% priority there finds its stream at it already.
update_priority(Priority, #call_state{priority = Cell} = State) ->
    ok = prioritize(Priority, State),
    atomics:put(Cell, 1, encode_priority(Priority)).

%% The atomics that keep a call's client priority, starting with `Priority`,
%% the one its REQUEST carries, if any.
-doc false.
-spec priority_cell(trevrpc_priority:priority() | undefined) -> atomics:atomics_ref().
priority_cell(Priority) ->
    Cell = atomics:new(1, [{signed, false}]),
    atomics:put(Cell, 1, encode_priority(Priority)),
    Cell.

%% 0 for none, else 1 + urgency * 2 + incremental.
encode_priority(undefined) ->
    0;
encode_priority(#{urgency := Urgency, incremental := Incremental}) ->
    1 + Urgency * 2 +
        case Incremental of
            true -> 1;
            false -> 0
        end.

-doc """
Abandons the response messages that are still being written on
message streams, which a newer message makes worthless, such as a fresh
snapshot of state or the next video frame: each message stream of the
response direction that has not been written to its end yet is reset
(QUIC `RESET_STREAM`, code 1), so the client drops its message, and
does not count towards the STREAM_COUNT that ends the responses. That is
the messages the call sent while the connection had no room for another
stream, or no stream credit, or while the client had not acknowledged the
streams before them, which are more than two congestion windows; a stream
the connection took, its FIN included, is not reset, even before the client
acknowledged it, so its message still arrives. It affects only the messages `send/2` already
put on message streams, never those it sends afterwards (but see
`{before_group, Group}` in `supersede/2`), and does nothing
where the call has no message streams: on a route whose responses are not
`droppable` or `unreliable`, when the client did not ask for message
streams, on transports other than native QUIC, and on WebTransport.
`supersede/2` abandons only the messages that tags select.
""".
-spec supersede(call()) -> ok.
supersede(Call) ->
    supersede(Call, []).

-doc """
`supersede/1` for only the response messages that `Filters` select by the tags
they were sent with (see `send/3`), such as the messages of the older groups of
pictures, or the frames that no other frame depends on. A message is abandoned
if any filter selects it, and the others are written as if nothing happened:

- `{before_group, Group}` selects the messages whose group is below `Group`
  (an unsigned 64-bit integer): superseding with it right before the first
  message of a new group, such as a keyframe, abandons what is left of the
  older groups without touching the messages of the new group that are still
  being written. Unlike the other filters, it lasts: the sender also drops
  every message of a group below `Group` that it takes for a message stream
  afterwards, so the messages of older groups that were not handed to it yet
  when the call superseded, such as those a datagram that failed was to carry,
  do not go out after it either, and neither do those sent later. The send
  of a dropped message succeeds, as one that went out. A call that supersedes
  by group should therefore tag every message: an untagged one is group 0,
  which any `before_group` above 0 drops.
- `{from_layer, Layer}` (0 to 255) selects the messages whose layer is `Layer`
  or higher, in every group: it sheds the messages that fewer others depend on
  and keeps the lower layers, such as the base layer of a video, decodable.
  `{from_layer, 0}` selects every message.

An empty list of filters selects every message, as `supersede/1` does. Raises
`badarg` for a filter that is none of these. Like `supersede/1`, it affects
only the messages `send/2,3` already put on message streams, except that
`before_group` also drops the messages of the older groups sent afterwards, as
above; messages that went in datagrams, or on the call's stream, ignore their
tags and are never dropped.
""".
-spec supersede(call(), [trevrpc_message_options:filter()]) -> ok.
supersede(Call, Filters) ->
    Selected = trevrpc_message_options:filters(Filters),
    trevrpc_message_stream_sender:supersede(Selected, (state(Call))#call_state.message_sender).

-doc """
Reads the next request message of a client-streaming or
bidirectional call, decoded with the route's codec if it has one.
`eof` means the client sent every request. A message the codec cannot
decode returns an `invalid_argument` status, and one the server's
validator rejects returns the status the validator gave (see `m:trevrpc_validator`); either way, the call can go on reading. With a
`stream_idle_timeout`, a message that does not come within it ends the
request side with an `unavailable` status.
""".
-spec recv(call()) -> {ok, term()} | eof | {error, trevrpc_status:status()}.
recv(#call{kind = Kind} = Call) when Kind =:= client_streaming; Kind =:= bidirectional_streaming ->
    State = state(Call),
    case State#call_state.request_end of
        undefined ->
            %% The request side owns the wait: the response side does not
            %% count it (see trevrpc_server_conn:idle/3).
            busy(State),
            {Result, Next} = read_within(State, Call#call.deadline),
            waiting(State),
            put_state(Call, ended(Result, Next)),
            case Result of
                {ok, {message, Message}} -> decode(Call, Message, <<"failed to decode message">>);
                eof -> eof;
                {error, Reason} -> {error, read_status(Reason, State)}
            end;
        End ->
            End
    end;
recv(_Call) ->
    erlang:error(badarg).

%% Decodes a request message with the route's codec, and checks
%% it with the route's validation if it has one; `Failure` is the status
%% message of one the codec cannot decode.
-doc false.
-spec decode(call(), binary(), binary()) -> {ok, term()} | {error, trevrpc_status:status()}.
decode(#call{codec = Codec, validate = Validate, method = Method}, Message, Failure) ->
    case trevrpc_codec:decode(Codec, Message) of
        {ok, Decoded} ->
            case trevrpc_validator:validate(Validate, Method, Decoded, Message) of
                ok -> {ok, Decoded};
                {error, Status} -> {error, Status}
            end;
        error ->
            {error, trevrpc_status:new(invalid_argument, Failure)}
    end.

%% Reads within the stream idle timeout, if it comes before the deadline:
%% a read that runs out of it is `idle`.
read_within(#call_state{idle_timeout = infinity} = State, Deadline) ->
    read(State, Deadline);
read_within(#call_state{idle_timeout = Timeout} = State, Deadline) ->
    %% Numbers sort before atoms, so an infinite deadline is later.
    case erlang:monotonic_time(millisecond) + Timeout of
        Idle when Idle < Deadline ->
            case read(State, Idle) of
                {{error, timeout}, Next} -> {{error, idle}, Next};
                Read -> Read
            end;
        _ ->
            read(State, Deadline)
    end.

ended({ok, _}, State) ->
    State;
ended(eof, State) ->
    State#call_state{request_end = eof};
ended({error, Reason}, State) ->
    State#call_state{request_end = {error, read_status(Reason, State)}}.

-doc """
Sends a response message of a server-streaming or bidirectional
call, after the headers if they are waiting. With a codec, `Response` is
encoded with it first, and one it cannot encode returns an `internal`
status without sending anything; without one, it is the message's bytes.
Over native QUIC, a message may be queued without waiting for the
connection, up to 4 KiB and 50 ms at a time, so that a client that stopped
reading, or a connection that ended, is reported by the next send that
waits, at the latest by the one that ends the call.
""".
-spec send(call(), term()) -> ok | {error, trevrpc_status:status()}.
send(Call, Response) ->
    send(Call, Response, #{}).

-doc """
`send/2` for a response message sent with `Options`, a map of its tags:

- `group` (an unsigned 64-bit integer, 0 if absent) says which independently
  usable run of messages the message belongs to, such as a group of pictures,
  which begins with a keyframe that nothing before it is needed to decode.
  Groups are meant to increase.
- `layer` (0 to 255, 0 if absent) says how much the other messages depend on
  the message: 0 for the base, which the others need, and higher for messages
  fewer others need.
- `urgency` (0, most urgent, to 7; larger integers count as 7, as they do in a
  call's priority) gives the message's stream an urgency of its own instead of
  the call's, such as a keyframe or an audio frame that should go ahead of the
  video frames queued before it. The stream keeps the call's `incremental`
  flag (a call without a priority ranks as incremental), and keeps the urgency
  when the call's priority changes, by `set_priority/2` or the client's
  updates: only the messages without one follow the call. Absent, the message
  takes the call's priority. It matters only to a message that goes on a
  message stream, over a transport that schedules streams by priority
  (native QUIC, HTTP/3 and QMux).

`supersede/2` abandons the unfinished messages by the group and the layer.
The options stay with the sender and are never sent, and matter only to a
message that goes on a message stream, as `supersede/1` describes. Raises
`badarg` for options that are not such a map, unknown keys included, or whose
`urgency` is not a non-negative integer, before anything is sent.
""".
-spec send(call(), term(), trevrpc_message_options:options()) ->
    ok | {error, trevrpc_status:status()}.
send(#call{kind = Kind, codec = Codec} = Call, Response, Options) when
    Kind =:= server_streaming; Kind =:= bidirectional_streaming
->
    Tag = trevrpc_message_options:normalize(Options),
    case trevrpc_codec:encode(Codec, Response) of
        {ok, Message} -> send_message(Call, Message, Tag);
        error -> {error, trevrpc_status:new(internal, <<"failed to encode response">>)}
    end;
send(_Call, _Message, _Options) ->
    erlang:error(badarg).

send_message(Call, Message, Tag) ->
    #call_state{max_frame_size = Max} = State = state(Call),
    case iolist_size(Message) of
        Size when Size > Max ->
            {error,
                trevrpc_status:new(
                    resource_exhausted,
                    iolist_to_binary(
                        io_lib:format("frame length ~b exceeds maximum ~b", [Size, Max])
                    )
                )};
        _ ->
            busy(State),
            {Frame, Encoded} = encode_message(State, Message),
            Sent =
                case Encoded of
                    #call_state{datagram_sender = undefined, message_sender = undefined} ->
                        write(Call, Encoded#call_state{messages_sent = true}, Frame);
                    _ ->
                        send_apart(Call, Encoded, Frame, Tag)
                end,
            waiting(State),
            Sent
    end.

%% A response of a route whose responses travel apart from the call's
%% stream, on a call with a flow: in a datagram if the route is unreliable,
%% on a message stream if it is droppable or the message does not go in a
%% datagram, always after the HEADERS (empty if the handler sent none), so
%% that the client knows the call was accepted. On the stream when the call
%% has no message streams.
send_apart(Call, #call_state{headers_sent = false} = State, Frame, Tag) ->
    Headers = trevrpc_frame:encode(headers, trevrpc_wire:encode_headers(#{metadata => #{}})),
    case write(Call, State#call_state{headers_sent = true}, Headers) of
        ok -> send_apart(Call, state(Call), Frame, Tag);
        Error -> Error
    end;
send_apart(Call, #call_state{datagram_sender = undefined} = State, Frame, Tag) ->
    stream_message(Call, State#call_state{messages_sent = true}, Frame, Tag);
send_apart(Call, #call_state{datagram_sender = Sender} = State, Frame, Tag) ->
    case trevrpc_datagram_sender:send(Frame, Tag, Call#call.deadline, Sender) of
        {sent, Next} ->
            put_state(Call, State#call_state{datagram_sender = Next, messages_sent = true});
        {stream, Next} ->
            Sent = State#call_state{datagram_sender = Next, messages_sent = true},
            case trevrpc_message_stream_sender:enabled(State#call_state.message_sender) of
                true -> stream_message(Call, Sent, Frame, Tag);
                false -> write(Call, Sent, Frame)
            end
    end.

%% A response on a message stream of its own, which waits for a free slot
%% within the call's deadline.
stream_message(Call, #call_state{message_sender = Sender} = State, Frame, Tag) ->
    case trevrpc_message_stream_sender:send(Frame, Tag, Call#call.deadline, Sender) of
        ok ->
            put_state(Call, State);
        {error, timeout} ->
            put_state(Call, State),
            {error, write_status(timeout)};
        {error, closed} ->
            put_state(Call, State),
            {error, write_status(closed)}
    end.

-doc """
Sends the response headers at once, before any response message.
They can be sent once, and only before the first response message.
""".
-spec send_headers(call(), trevrpc_metadata:metadata()) -> ok | {error, trevrpc_status:status()}.
send_headers(Call, Metadata) ->
    State = state(Call),
    if
        State#call_state.headers_sent; State#call_state.messages_sent ->
            {error, trevrpc_status:new(internal, <<"response headers already sent">>)};
        true ->
            case trevrpc_metadata:validate(Metadata) of
                ok ->
                    Frame = trevrpc_frame:encode(
                        headers, trevrpc_wire:encode_headers(#{metadata => Metadata})
                    ),
                    write(Call, State#call_state{headers_sent = true}, Frame);
                {error, Message} ->
                    {error, trevrpc_status:new(internal, Message)}
            end
    end.

-doc "Sets the trailing metadata the call's terminal status carries.".
-spec set_trailers(call(), trevrpc_metadata:metadata()) -> ok.
set_trailers(Call, Metadata) ->
    put_state(Call, (state(Call))#call_state{trailers = Metadata}).

-doc "The trailing metadata set so far.".
-spec trailers(call()) -> trevrpc_metadata:metadata().
trailers(Call) ->
    (state(Call))#call_state.trailers.

-doc """
How many of the request messages read so far arrived compressed
with a dictionary (`dictionary`), without one (`plain`), with the request
stream's context (`stream`: ZSTD_STREAM_MESSAGE, FIELD_MESSAGE and
ZSTD_FIELD_MESSAGE frames), and field-compressed (`field`: FIELD_MESSAGE and
ZSTD_FIELD_MESSAGE frames).
""".
-spec compressed_received(call()) ->
    #{
        dictionary := non_neg_integer(),
        plain := non_neg_integer(),
        stream := non_neg_integer(),
        field := non_neg_integer()
    }.
compressed_received(Call) ->
    #call_state{
        dictionary_received = Dictionary,
        plain_received = Plain,
        stream_received = Stream,
        field_received = Field
    } = state(Call),
    #{dictionary => Dictionary, plain => Plain, stream => Stream, field => Field}.

-doc """
How many of the request messages read so far arrived as datagrams:
none on transports without datagrams and on calls without a flow.
""".
-spec datagrams_received(call()) -> non_neg_integer().
datagrams_received(Call) ->
    (state(Call))#call_state.datagrams_received.

-doc """
How many of the request messages read so far arrived on message
streams: none on transports without them and on calls that did not
negotiate them.
""".
-spec message_streams_received(call()) -> non_neg_integer().
message_streams_received(Call) ->
    (state(Call))#call_state.message_streams_received.

%% Any ANSWER still waiting goes first.
write(Call, #call_state{stream = Stream, answer = Answer} = State, Frame) ->
    case trevrpc_stream:send(Stream, [Answer | Frame], false, Call#call.deadline) of
        {ok, Next} ->
            put_state(Call, State#call_state{stream = Next, answer = []});
        {error, Reason, Next} ->
            put_state(Call, State#call_state{stream = Next, answer = []}),
            {error, write_status(Reason)}
    end.

write_status(timeout) -> trevrpc_status:new(deadline_exceeded, <<"deadline exceeded">>);
write_status(closed) -> trevrpc_status:new(unavailable, <<"connection closed">>);
write_status(_Reason) -> trevrpc_status:new(cancelled, <<"client stopped reading">>).

%%% Shared with trevrpc_server_call

%% The frame of a response message: a FIELD_MESSAGE or ZSTD_FIELD_MESSAGE once
%% the client enabled field compression for the responses and the field
%% encoder takes the message, else a ZSTD_STREAM_MESSAGE once the response
%% stream's context runs, else a ZSTD_MESSAGE when the call negotiated a
%% dictionary for its responses and it makes the message shorter, else a
%% MESSAGE.
-doc false.
-spec encode_message(#call_state{}, iodata()) -> {iodata(), #call_state{}}.
encode_message(#call_state{response_sender = undefined} = State, Message) ->
    {per_message(State, Message), State};
encode_message(#call_state{response_sender = Sender, compression = Compression} = State, Message) ->
    %% The context starts from the responses' dictionary, if they have one.
    Seed =
        case State#call_state.response_dict of
            none -> 0;
            Id -> Id
        end,
    case trevrpc_zstd_stream:next(Sender, Message, Compression, Seed, State#call_state.reserve) of
        {message, Next} ->
            {per_message(State, Message), State#call_state{response_sender = Next}};
        {Kind, Payload, Next} ->
            {
                trevrpc_frame:encode(trevrpc_zstd_stream:frame_type(Kind), Payload),
                State#call_state{response_sender = Next}
            }
    end.

per_message(#call_state{response_dict = none}, Message) ->
    trevrpc_frame:encode(message, Message);
per_message(#call_state{response_dict = Id, compression = Compression}, Message) ->
    case trevrpc_zstd:compress(Compression, Id, Message) of
        {ok, Payload} -> trevrpc_frame:encode(zstd_message, Payload);
        none -> trevrpc_frame:encode(message, Message)
    end.

%% Sends the call's ANSWER now, if one is waiting.
-doc false.
-spec send_answer(call()) -> ok | {error, trevrpc_status:status()}.
send_answer(Call) ->
    case state(Call) of
        #call_state{answer = []} -> ok;
        State -> write(Call, State, [])
    end.

%% The call no longer waits on its handler for a response message,
%% which its stream idle timeout does not count (see
%% trevrpc_server_conn:idle/3).
-doc false.
-spec busy(#call_state{}) -> ok.
busy(#call_state{activity = undefined}) ->
    ok;
busy(#call_state{activity = Activity}) ->
    atomics:put(Activity, 1, ?BUSY).

%% The call waits on its handler for a response message from now
%% on, which its stream idle timeout counts.
-doc false.
-spec waiting(#call_state{}) -> ok.
waiting(#call_state{activity = undefined}) ->
    ok;
waiting(#call_state{activity = Activity}) ->
    atomics:put(Activity, 1, erlang:monotonic_time(millisecond)).

-doc false.
-spec state(call()) -> #call_state{}.
state(#call{ref = Ref, owner = Owner}) when Owner =:= self() ->
    get({trevrpc_call, Ref});
state(#call{}) ->
    erlang:error(not_owner).

-doc false.
-spec put_state(call(), #call_state{}) -> ok.
put_state(#call{ref = Ref}, State) ->
    put({trevrpc_call, Ref}, State),
    ok.

%% Reads the next request message, counting messages against the
%% limit and decompressing ZSTD_MESSAGE frames. A DATAGRAM_COUNT and a
%% STREAM_COUNT are taken and checked here: each appears once, the
%% STREAM_COUNT after any DATAGRAM_COUNT, and only the end of the stream
%% follows them. The runtime keeps their values but acts on neither. A
%% PRIORITY_UPDATE before them is applied as it is read, from the process
%% reading (see update_priority/2), and never returned. Other frames than
%% MESSAGE and ZSTD_MESSAGE are errors on a request stream past its REQUEST.
%%
%% Messages that arrived as datagrams are read in between, counting
%% towards the same limits. At the end of the stream, the datagrams its
%% DATAGRAM_COUNT announced that have not arrived yet get 10 ms more.
%%
%% So are the messages that arrived on message streams, whose frames count
%% towards the same limits as those on the stream, and failures end the call.
%% At the end of the stream, the call keeps reading until it has read as
%% many message streams as its STREAM_COUNT announced, without a time limit
%% of its own, and stops the streams that are still being read or arrive
%% after.
-doc false.
-spec read(#call_state{}, trevrpc_stream:deadline()) ->
    {{ok, {message, binary()}} | eof | {error, term()}, #call_state{}}.
read(#call_state{datagram_messages = [{Message, Id} | Rest]} = State, _Deadline) ->
    datagram_message(Message, Id, State#call_state{datagram_messages = Rest});
read(#call_state{stream = Stream, received = Received, max_messages = Max} = State, Deadline) ->
    case trevrpc_stream:next_frame(Stream, Deadline) of
        {datagram, Messages, Next} ->
            #call_state{compression = Compression, max_frame_size = MaxFrame} = State,
            Read =
                case trevrpc_datagram:messages(Messages, Compression, all, MaxFrame) of
                    {ok, Decoded} -> State#call_state{stream = Next, datagram_messages = Decoded};
                    drop -> State#call_state{stream = Next}
                end,
            read(Read, Deadline);
        {stream_message, Message, Next} ->
            stream_message(Message, State#call_state{stream = Next});
        {eof, Next} when State#call_state.reads_streams ->
            %% The streams its STREAM_COUNT announced, which can arrive after
            %% the stream's end.
            Count =
                case State#call_state.stream_count of
                    undefined -> 0;
                    Announced -> Announced
                end,
            case trevrpc_stream:next_stream_message(Count, Next, Deadline) of
                {ok, Message, Following} ->
                    stream_message(Message, State#call_state{stream = Following});
                {done, Following} ->
                    read(State#call_state{stream = Following, reads_streams = false}, Deadline);
                {error, Reason, Following} ->
                    {{error, Reason}, State#call_state{stream = Following}}
            end;
        {eof, Next} when
            State#call_state.datagram_flow =/= undefined, not State#call_state.datagrams_ended
        ->
            Count =
                case State#call_state.datagram_count of
                    undefined -> 0;
                    Announced -> Announced
                end,
            Ended = trevrpc_stream:end_datagrams(
                State#call_state.datagram_flow, Count, trevrpc_datagram:count_wait(Deadline), Next
            ),
            read(State#call_state{stream = Ended, datagrams_ended = true}, Deadline);
        {ok, {Type, _}, Next} when State#call_state.stream_count =/= undefined ->
            {{error, {after_stream_count, Type}}, State#call_state{stream = Next}};
        {ok, {stream_count, Payload}, Next} ->
            case trevrpc_frame:decode_stream_count(Payload) of
                {ok, Count} ->
                    read(State#call_state{stream = Next, stream_count = Count}, Deadline);
                error ->
                    {{error, {invalid, <<"malformed STREAM_COUNT">>}}, State#call_state{
                        stream = Next
                    }}
            end;
        {ok, {Type, _}, Next} when State#call_state.datagram_count =/= undefined ->
            {{error, {after_datagram_count, Type}}, State#call_state{stream = Next}};
        {ok, {datagram_count, Payload}, Next} ->
            case trevrpc_frame:decode_datagram_count(Payload) of
                {ok, Count} ->
                    read(State#call_state{stream = Next, datagram_count = Count}, Deadline);
                error ->
                    {{error, {invalid, <<"malformed DATAGRAM_COUNT">>}}, State#call_state{
                        stream = Next
                    }}
            end;
        {ok, {priority_update, Payload}, Next} ->
            Read = State#call_state{stream = Next},
            case trevrpc_frame:decode_priority_update(Payload) of
                {ok, Priority} ->
                    update_priority(Priority, Read),
                    read(Read, Deadline);
                error ->
                    {{error, {invalid, <<"malformed PRIORITY_UPDATE">>}}, Read}
            end;
        {ok, {Type, _}, Next} when
            Type =:= message orelse Type =:= zstd_message orelse
                ((Type =:= zstd_stream_message orelse Type =:= field_message orelse
                    Type =:= zstd_field_message) andalso
                    State#call_state.stream_decoder =/= undefined),
            Received >= Max
        ->
            {{error, {too_many_messages, Max}}, State#call_state{stream = Next}};
        {ok, {message, _} = Frame, Next} ->
            {{ok, Frame}, State#call_state{stream = Next, received = Received + 1}};
        {ok, {zstd_message, Payload}, Next} ->
            inflate(Payload, State#call_state{stream = Next});
        {ok, {Type, Payload}, Next} when
            Type =:= zstd_stream_message; Type =:= field_message; Type =:= zstd_field_message
        ->
            case State#call_state.stream_decoder of
                undefined ->
                    {{error, {unexpected, Type}}, State#call_state{stream = Next}};
                Decoder ->
                    case trevrpc_zstd_stream:takes(Type, Decoder) of
                        true -> inflate_stream(Type, Payload, State#call_state{stream = Next});
                        false -> {{error, {unexpected, Type}}, State#call_state{stream = Next}}
                    end
            end;
        {ok, {Type, _}, Next} ->
            {{error, {unexpected, Type}}, State#call_state{stream = Next}};
        {eof, Next} ->
            {eof, State#call_state{stream = Next}};
        {error, Reason, Next} ->
            {{error, Reason}, State#call_state{stream = Next}}
    end.

%% A request message that arrived on a message stream: a MESSAGE frame was
%% charged to the call's byte limit already, and a ZSTD_MESSAGE is as soon
%% as it is decompressed.
stream_message(_Message, #call_state{received = Received, max_messages = Max} = State) when
    Received >= Max
->
    {{error, {too_many_messages, Max}}, State};
stream_message({message, Payload}, #call_state{} = State) ->
    {{ok, {message, Payload}}, State#call_state{
        received = State#call_state.received + 1,
        message_streams_received = State#call_state.message_streams_received + 1
    }};
stream_message({zstd_message, Payload}, #call_state{} = State) ->
    case inflate(Payload, State) of
        {{ok, _} = Read, Inflated} ->
            {Read, Inflated#call_state{
                message_streams_received = Inflated#call_state.message_streams_received + 1
            }};
        Failed ->
            Failed
    end.

%% A request message that arrived in a datagram.
datagram_message(_Message, _Id, #call_state{received = Received, max_messages = Max} = State) when
    Received >= Max
->
    {{error, {too_many_messages, Max}}, State};
datagram_message(Message, Id, #call_state{stream = Stream} = State) ->
    case trevrpc_stream:charge_message(byte_size(Message), Stream) of
        {ok, Charged} ->
            Read = State#call_state{
                stream = Charged,
                received = State#call_state.received + 1,
                datagrams_received = State#call_state.datagrams_received + 1
            },
            case Id of
                raw -> {{ok, {message, Message}}, Read};
                _ -> {{ok, {message, Message}}, count_compressed(Id, Read)}
            end;
        {error, Reason, Failed} ->
            {{error, Reason}, State#call_state{stream = Failed}}
    end.

%% A server accepts every dictionary it holds, and compression without one.
%% The decompressed size counts towards the cumulative limit, as a
%% MESSAGE's payload would.
inflate(Payload, #call_state{compression = Compression, max_frame_size = Max} = State) ->
    case trevrpc_zstd:inflate(Compression, all, Payload, Max) of
        {ok, Message, Id} ->
            case trevrpc_stream:charge_message(byte_size(Message), State#call_state.stream) of
                {ok, Charged} ->
                    Read = State#call_state{
                        stream = Charged, received = State#call_state.received + 1
                    },
                    {{ok, {message, Message}}, count_compressed(Id, Read)};
                {error, Reason, Failed} ->
                    {{error, Reason}, State#call_state{stream = Failed}}
            end;
        {error, {too_large, Size}} ->
            {{error, {frame_too_large, Size}}, State};
        {error, {invalid, Message}} ->
            {{error, {invalid, Message}}, State}
    end.

%% A ZSTD_STREAM_MESSAGE, FIELD_MESSAGE or ZSTD_FIELD_MESSAGE of a request
%% stream whose call decodes them.
inflate_stream(Type, Payload, #call_state{stream_decoder = Decoder, max_frame_size = Max} = State) ->
    case trevrpc_zstd_stream:decode(Type, Decoder, Payload, Max) of
        {ok, Message, Next} ->
            case trevrpc_stream:charge_message(byte_size(Message), State#call_state.stream) of
                {ok, Charged} ->
                    {
                        {ok, {message, Message}},
                        field_received(Type, State#call_state{
                            stream = Charged,
                            stream_decoder = Next,
                            received = State#call_state.received + 1,
                            stream_received = State#call_state.stream_received + 1
                        })
                    };
                {error, Reason, Failed} ->
                    {{error, Reason}, State#call_state{stream = Failed}}
            end;
        {error, {too_large, Size}} ->
            {{error, {frame_too_large, Size}}, State};
        {error, {invalid, Message}} ->
            {{error, {invalid, Message}}, State}
    end.

%% Counts a request that arrived field-compressed.
field_received(zstd_stream_message, State) ->
    State;
field_received(_Field, #call_state{field_received = Received} = State) ->
    State#call_state{field_received = Received + 1}.

count_compressed(0, #call_state{plain_received = Plain} = State) ->
    State#call_state{plain_received = Plain + 1};
count_compressed(_Id, #call_state{dictionary_received = Dictionary} = State) ->
    State#call_state{dictionary_received = Dictionary + 1}.

%% The status a failed read of the request stream ends the call
%% with.
-doc false.
-spec read_status(term(), #call_state{}) -> trevrpc_status:status().
read_status({frame_too_large, Length}, #call_state{max_frame_size = Max}) ->
    exhausted(io_lib:format("frame length ~b exceeds maximum ~b", [Length, Max]));
read_status({body_too_large, Max}, _State) ->
    exhausted(io_lib:format("request stream exceeded maximum body size of ~b bytes", [Max]));
read_status({too_many_messages, Max}, _State) ->
    exhausted(io_lib:format("request stream exceeded maximum of ~b messages", [Max]));
read_status({invalid, Message}, _State) ->
    trevrpc_status:new(invalid_argument, Message);
read_status(invalid_message_stream, _State) ->
    trevrpc_status:new(invalid_argument, <<"malformed request message stream">>);
read_status({after_datagram_count, Type}, _State) ->
    trevrpc_status:new(
        invalid_argument,
        iolist_to_binary(
            io_lib:format("request stream carried ~s after DATAGRAM_COUNT", [
                trevrpc_frame:name(Type)
            ])
        )
    );
read_status({after_stream_count, Type}, _State) ->
    trevrpc_status:new(
        invalid_argument,
        iolist_to_binary(
            io_lib:format("request stream carried ~s after STREAM_COUNT", [
                trevrpc_frame:name(Type)
            ])
        )
    );
read_status({unexpected, zstd_stream_message}, _State) ->
    trevrpc_status:new(
        invalid_argument,
        <<"request stream carried ZSTD_STREAM_MESSAGE without stream compression">>
    );
read_status({unexpected, field_message}, _State) ->
    trevrpc_status:new(
        invalid_argument,
        <<"request stream carried FIELD_MESSAGE without field compression">>
    );
read_status({unexpected, zstd_field_message}, _State) ->
    trevrpc_status:new(
        invalid_argument,
        <<"request stream carried ZSTD_FIELD_MESSAGE without stream compression and field compression">>
    );
read_status({unexpected, Type}, _State) ->
    trevrpc_status:new(
        invalid_argument,
        iolist_to_binary(
            io_lib:format("request stream carried ~s after REQUEST", [trevrpc_frame:name(Type)])
        )
    );
read_status(truncated, _State) ->
    trevrpc_status:new(invalid_argument, <<"request stream ended inside a frame">>);
read_status({reset, _Code}, _State) ->
    trevrpc_status:new(cancelled, <<"request stream reset by the client">>);
read_status(closed, _State) ->
    trevrpc_status:new(unavailable, <<"connection closed">>);
read_status(timeout, _State) ->
    trevrpc_status:new(deadline_exceeded, <<"deadline exceeded">>);
read_status(idle, _State) ->
    trevrpc_status:new(unavailable, <<"request stream idle timeout">>).

exhausted(Message) ->
    trevrpc_status:new(resource_exhausted, iolist_to_binary(Message)).
