-module(trevrpc_client).
-moduledoc """
Calls on a `m:trevrpc_channel`.

```erlang
{ok, Reply, #{headers := Headers, trailers := Trailers}} =
    trevrpc_client:unary(Channel, <<"/pkg.Svc/Unary">>, Request, #{timeout => 5000}),

{ok, Call} = trevrpc_client:bidi(Channel, <<"/pkg.Svc/Bidi">>, #{}),
ok = trevrpc_client:send(Call, Request),
{ok, Response} = trevrpc_client:recv(Call),
ok = trevrpc_client:close_send(Call),
{eof, Trailers} = trevrpc_client:recv(Call).
```

Messages are binaries, unless the call has a `codec` (see
`m:trevrpc_codec`): then requests are terms it encodes and responses
terms it decoded. Code that protoc-gen-trevrpc-erlang generates passes
one. A response the codec cannot decode ends the call with an `internal`
status.

A channel with a `validator` checks the requests of calls that name their
`request_type`, as generated code's do, before they are sent (see
`m:trevrpc_validator`): a unary or server-streaming call whose
request breaks its rules fails with the validator's status, normally
`invalid_argument` with a `buf.validate.Violations` detail, without
reaching the server, and `send/2` returns `{invalid, Status}` for
a streamed one, which is not sent, while the call goes on.

A call is read and written by the process that started it, which owns
its stream; if that process exits first, the channel cancels the call. A
call is finished once `recv/1` returns `{eof, Trailers}` or
`{error, Status}`, or after `cancel/1`. `recv/2` waits for a
response only so long, so that the process can also send on a schedule.

Options: `timeout` (milliseconds) or `deadline` (in
`erlang:monotonic_time(millisecond)` units), sent to the server and
enforced locally, and `metadata`, the request metadata. `request_type`
and `response_type` are the protobuf full names of the method's
messages, which pick their compression dictionaries, and `compression`
says how its messages may be compressed without one (see
`t:trevrpc_zstd:directions/0`), as the method's schema options do.

With `compression => stream`, a call offers stream compression for the
directions it streams. Its requests are compressed optimistically, before
the server answers, while the connection's server accepts that: the call
keeps a copy of up to 1 MiB of its requests until the answer arrives, and
if the server refuses the call before its handler runs, replays it
without stream compression on a new stream, transparently. A send that
would keep more waits for the answer.

Such a call also offers field compression, unless the channel's
`field_compression` option is `false`: the server may then encode its
responses field by field against the earlier ones, and the call does the
same for the requests it sends after the server's answer, which are never
optimistic. A message that is not canonical protobuf goes another way.

`delivery` (see `t:trevrpc_datagram:directions/0`), which generated
code passes from the method's schema options, gives a streaming call a
flow when a direction it streams is `droppable` or `unreliable` and the
connection is native QUIC and its server takes datagrams or
unidirectional streams. Its requests then travel as datagrams if
`requests` is `unreliable`, and each on a message stream of its own if it
is `droppable`, or `unreliable` and the message does not fit a datagram,
once the server's ANSWER accepted message streams: until then they go on
the call's stream, as they do on a connection that has none. The server's
response datagrams and message streams are accepted whichever directions
are set. Such messages can be lost or reordered, never duplicated; those
of message streams are lost only if `supersede/1,2` abandoned them, all
of them or those a tag selects (see `send/3`).
Such a call is never optimistic. Neither a call nor a server
stream-compresses a `droppable` or `unreliable` direction: it offers and
answers stream compression only for the others, and its messages are
compressed one by one instead.

`priority` (see `m:trevrpc_priority`), which generated code passes
from the method's schema option, ranks the call against the other calls
on its connection: the call's stream takes it as it opens, and the
REQUEST carries it to the server, which schedules the response stream by
it. A call without one ranks as urgency 3, incremental. `set_priority/2`
changes the priority of a streaming call while it runs. Client-streaming
and bidirectional calls take such changes as they are, while a
server-streaming call takes them only with `priority_updates => true`.
The option makes the call hold back the end of its request stream until
its response ends, so that it can send the changes to the server: that
keeps the request stream open, and costs the server a process that reads
it while the handler runs. Servers of TrevRPC 1.14 and earlier wait for
the end of the request stream before they run the call, so a call to one
must not set it. Without the option, a server-streaming call ends its
request stream with its message.

A call's response stream has no limits of its own by default, so that
long and quiet streams work: `max_response_messages` and
`max_response_stream_body_size` end a call whose responses go past that
many messages or (decompressed) bytes with `resource_exhausted`, and
`stream_idle_timeout` (milliseconds) one that waits that long for its
next response frame with `unavailable`, as the Rust client's call
options do. A call that ends for them cancels its stream.

`message_timing => true` makes a server-streaming or bidirectional call
record when each response message arrived, which `recv_timed/1,2` returns
with the message as a map (`t:trevrpc_arrival:timing/0`):

- `first_byte_at`: when the read that brought the first byte of the
  message's frame arrived.
- `last_byte_at`: when the read that brought its last byte arrived.
- `wire_size`: the size of the message's frame as it arrived, header
  included, and compressed if the message was. The prefix of a message stream
  and the flow ID of a datagram are not part of it.
- `later_bytes`: how many of the `wire_size` bytes arrived after the read that
  brought the first byte.

The times are integers in `erlang:monotonic_time(microsecond)` units, taken by
the channel process as it routes the bytes the connection read, one hop after
the QUIC or QMux process that read them off the socket; only their differences,
and differences to other `erlang:monotonic_time(microsecond)` readings in the
same VM, mean anything. A message that arrived as a datagram arrived at once, so
its two times are equal. A message on the call's stream is parsed when the
caller receives it, but stamped as its bytes arrive. The channel stamps them
whether or not the caller has asked for the message yet, so a caller that falls
behind gets true arrival times; those of a message that came in one read are
equal. To estimate how fast the network delivers, divide `later_bytes` by
`last_byte_at - first_byte_at`: the bytes of the first read may have waited in a
buffer, so they say nothing about how long they took to arrive. A message that
arrived in one read has no later bytes, and gives no estimate. Messages on
message streams (`droppable` responses, and `unreliable` ones that do not fit a
datagram) are timed the same way, by the bytes of their own stream.

A call without the option, and a unary or client-streaming call, records
nothing and stamps nothing: `recv_timed/1,2` returns `none` for every message.
""".

-export([
    unary/4,
    server_stream/4,
    client_stream/3,
    bidi/3,
    send/2,
    send/3,
    close_send/1,
    close_and_recv/1,
    recv/1,
    recv/2,
    recv_timed/1,
    recv_timed/2,
    headers/1,
    supersede/1,
    supersede/2,
    set_priority/2,
    cancel/1
]).

%% For tests.
-export([stream/1]).

-export_type([call/0, options/0]).

-type options() :: #{
    timeout => non_neg_integer(),
    deadline => integer(),
    metadata => trevrpc_metadata:metadata(),
    request_type => binary(),
    response_type => binary(),
    compression => trevrpc_zstd:directions(),
    codec => trevrpc_codec:codec(),
    delivery => trevrpc_datagram:directions(),
    priority => trevrpc_priority:spec(),
    priority_updates => boolean(),
    max_response_messages => non_neg_integer() | infinity,
    max_response_stream_body_size => non_neg_integer() | infinity,
    stream_idle_timeout => non_neg_integer() | infinity,
    message_timing => boolean(),
    %% Whether the call may go as 0-RTT early data, on a channel with
    %% `early_data => true` (see trevrpc_channel): generated code passes the
    %% method's `early_data` schema option. Only unary and server-streaming
    %% calls without datagram messages, message streams or priority updates
    %% go early.
    early_data => boolean()
}.

-record(client_call, {
    %% Names the call's state; the stream it uses may change on a replay.
    ref :: reference(),
    channel :: pid(),
    kind :: trevrpc_wire:kind(),
    deadline :: trevrpc_stream:deadline(),
    owner :: pid(),
    codec :: trevrpc_codec:codec() | undefined,
    %% What checks the requests the call sends, if anything: the channel's
    %% validator's check of the call's request type.
    check :: fun((term(), binary()) -> ok | {error, trevrpc_status:status()}) | undefined
}).

-opaque call() :: #client_call{}.

%% What changes as a call runs, in the calling process's dictionary under
%% {trevrpc_client, Ref}.
-record(cstate, {
    stream :: trevrpc_stream:stream(),
    generation :: pos_integer(),
    max_frame_size :: pos_integer(),
    %% The REQUEST's fields and how the call's directions may be
    %% compressed, for a replay.
    request :: map(),
    modes :: {trevrpc_zstd:mode(), trevrpc_zstd:mode()},
    send_closed = false :: boolean(),
    %% A server-streaming call that sends priority updates (its
    %% `priority_updates` option) holds back its request FIN after its
    %% request message (`send_closed` is true then),
    %% until its response ends. The PRIORITY_UPDATE that waits for room in
    %% the send queue, if any: only the latest change.
    fin_held = false :: boolean(),
    update :: iodata() | undefined,
    %% A known frame was read, so an ANSWER may no longer come.
    answered = false :: boolean(),
    %% The response headers, once known: a HEADERS frame, or empty once a
    %% message or the status came first.
    headers :: trevrpc_metadata:metadata() | undefined,
    %% Messages read ahead, while looking for headers or a status. A call that
    %% reads when its messages arrived keeps each with its arrival.
    pending = [] :: [entry()],
    terminal :: terminal() | undefined,
    %% Compression: the channel's configuration, the dictionaries response
    %% messages may use, the dictionary of request messages (see
    %% trevrpc_zstd:prepare/5), and the generation whose shared set the
    %% call's ANSWER teaches the channel, when the call queried.
    compression :: trevrpc_zstd:config(),
    accept = [] :: [non_neg_integer()],
    requests = none :: non_neg_integer() | {pending, non_neg_integer()} | none,
    learn :: pos_integer() | undefined,
    %% Stream compression: what the REQUEST offered, whether it offered field
    %% compression, the response stream's receiver, and the request stream's
    %% sender.
    offer = none :: trevrpc_wire:stream_compression(),
    fields = false :: boolean(),
    stream_decoder :: trevrpc_zstd_stream:decoder() | undefined,
    request_sender :: trevrpc_zstd_stream:sender() | undefined,
    %% An optimistic call waiting for the server's decision keeps copies of
    %% the requests it sent (newest first), and memory for them from the
    %% channel's budget.
    deciding = false :: boolean(),
    kept = [] :: [iodata()],
    kept_bytes = 0 :: non_neg_integer(),
    copy_reserved = 0 :: non_neg_integer(),
    %% The datagrams the server announced with DATAGRAM_COUNT, once read.
    datagram_count :: non_neg_integer() | undefined,
    %% The message streams the server announced with STREAM_COUNT, once read.
    stream_count :: non_neg_integer() | undefined,
    %% The channel's connection metadata set when the call started, which
    %% it carries for its whole life, replays included, and whether its
    %% REQUEST offered it, so that its ANSWER may confirm it.
    connection_set :: {pos_integer(), trevrpc_metadata:metadata()} | undefined,
    metadata_offered = false :: boolean(),
    %% Datagram messages: the call's flow while it reads response
    %% datagrams, the sender of its request datagrams, and the response
    %% datagram messages that arrived before the headers, which wait for
    %% them.
    flow :: pos_integer() | undefined,
    datagram_sender :: trevrpc_datagram_sender:sender() | undefined,
    %% Message streams: the sender of the request message streams, which
    %% sends once the server's ANSWER accepted them, whether the call reads
    %% the response message streams of its flow and has not ended them, and
    %% the end the call reached while it waits for the streams its
    %% STREAM_COUNT announced.
    message_sender :: trevrpc_message_stream_sender:sender() | undefined,
    reads_streams = false :: boolean(),
    ending :: terminal() | undefined,
    early = [] :: [entry()],
    early_bytes = 0 :: non_neg_integer(),
    %% While recv/2 waits: when it stops waiting, in
    %% erlang:monotonic_time(millisecond) units, if that is before the
    %% call's deadline.
    wait = infinity :: trevrpc_stream:deadline(),
    %% The response stream's limits, and the messages and bytes it carried
    %% so far, counted only with a limit.
    max_messages = infinity :: non_neg_integer() | infinity,
    max_body = infinity :: non_neg_integer() | infinity,
    messages = 0 :: non_neg_integer(),
    body = 0 :: non_neg_integer(),
    %% The stream idle timeout, and, while the call waits for a response
    %% frame, when it runs out: from the first read that waited since the
    %% last frame, so that the waits of recv/2 add up.
    idle_timeout = infinity :: non_neg_integer() | infinity,
    idle = infinity :: trevrpc_stream:deadline(),
    %% Whether the call reads when its response messages arrived, and the
    %% arrival of the message frame being handled.
    timed = false :: boolean(),
    arrival :: trevrpc_arrival:arrival() | undefined,
    %% What a call sent as 0-RTT early data wrote, its REQUEST and message,
    %% which it sends again on a new stream should the server reject the
    %% early data, which discards the stream before the server sees it.
    zero_rtt :: iodata() | undefined
}).

-type terminal() :: {eof, trevrpc_metadata:metadata()} | {error, trevrpc_status:status()}.

%% A response message that waits for recv, with its arrival if the call reads
%% when its messages arrived.
-type entry() :: binary() | {binary(), trevrpc_arrival:arrival()}.

-define(CANCELLED, 1).
%% The most request bytes an optimistic call keeps until the server
%% decides, and how much budget it reserves for them at a time.
-define(MAX_KEPT, 1048576).
-define(COPY_CHUNK, 65536).
%% The most response datagram messages, and bytes, that wait for the
%% headers.
-define(EARLY_MESSAGES, 128).
-define(EARLY_BYTES, 65536).

-doc "A unary call. `trailers` is the trailing metadata of the OK status.".
-spec unary(pid(), binary(), term(), options()) ->
    {ok, term(), #{
        headers := trevrpc_metadata:metadata(), trailers := trevrpc_metadata:metadata()
    }}
    | {error, trevrpc_status:status()}.
unary(Channel, Method, Request, Opts) ->
    case start(Channel, Method, unary, Opts, {message, Request}) of
        {ok, Call} -> single_response(Call);
        Error -> Error
    end.

-doc """
Starts a server-streaming call; read its responses with
`recv/1`.
""".
-spec server_stream(pid(), binary(), term(), options()) ->
    {ok, call()} | {error, trevrpc_status:status()}.
server_stream(Channel, Method, Request, Opts) ->
    start(Channel, Method, server_streaming, Opts, {message, Request}).

-doc """
Starts a client-streaming call: send its requests with
`send/2`, then get the response with `close_and_recv/1`.
""".
-spec client_stream(pid(), binary(), options()) -> {ok, call()} | {error, trevrpc_status:status()}.
client_stream(Channel, Method, Opts) ->
    start(Channel, Method, client_streaming, Opts, none).

-doc "Starts a bidirectional call.".
-spec bidi(pid(), binary(), options()) -> {ok, call()} | {error, trevrpc_status:status()}.
bidi(Channel, Method, Opts) ->
    start(Channel, Method, bidirectional_streaming, Opts, none).

start(Channel, Method, Kind, Opts, Request) ->
    Deadline = deadline(Opts),
    Metadata = maps:get(metadata, Opts, #{}),
    Codec = maps:get(codec, Opts, undefined),
    maybe
        ok ?= check_deadline(Deadline),
        ok ?= check_metadata(Metadata),
        ok ?= check_codec(Codec),
        %% Encoded and checked before the stream opens, which a request the
        %% codec cannot encode or the channel's validator rejects never
        %% does.
        {ok, Check} ?= request_check(Channel, Method, Opts),
        {ok, First} ?= first(Codec, Check, Request),
        ok ?= check_delivery(maps:get(delivery, Opts, #{})),
        {ok, Priority} ?= check_priority(maps:get(priority, Opts, undefined)),
        Unreliable = trevrpc_datagram:effective(maps:get(delivery, Opts, #{}), Kind),
        Unordered = trevrpc_datagram:unordered(maps:get(delivery, Opts, #{}), Kind),
        %% Only calls that stream responses have a timed receive.
        Timed =
            maps:get(message_timing, Opts, false) =:= true andalso
                trevrpc_wire:streams_responses(Kind),
        Datagrams = datagrams(Unordered, Kind),
        %% A call may go as early data when its request is complete when it
        %% is sent, and nothing of it but its stream needs the handshake.
        Early =
            maps:get(early_data, Opts, false) =:= true andalso
                (Kind =:= unary orelse Kind =:= server_streaming) andalso
                Datagrams =:= undefined andalso
                maps:get(priority_updates, Opts, false) =/= true,
        {ok, Info} ?=
            open_stream(Channel, Deadline, Datagrams, Kind =/= unary, Priority, Timed, Early),
        #{ref := Ref, max_frame_size := Max} = Info,
        #{compression := Compression, shared := Shared, generation := Generation} = Info,
        ConnectionSet = maps:get(connection_metadata, Info),
        {ConnectionMetadata, Offered} = connection_metadata(ConnectionSet, Info),
        Call = #client_call{
            ref = Ref,
            channel = Channel,
            kind = Kind,
            deadline = Deadline,
            owner = self(),
            codec = Codec,
            check = Check
        },
        {Requests, Responses} =
            Modes = trevrpc_datagram:compression(
                trevrpc_zstd:directions(maps:get(compression, Opts, none)),
                trevrpc_datagram:unordered(maps:get(delivery, Opts, #{}), Kind)
            ),
        {Flow, Stream, Sender, MessageSender} = flow(
            Info,
            Kind,
            {Unreliable, Unordered},
            #{deadline => Deadline, priority => Priority},
            new_stream(Info, Channel, Timed)
        ),
        #{query := Query, accept := Accept, requests := RequestDict} = trevrpc_zstd:prepare(
            Compression,
            Shared,
            maps:get(request_type, Opts, undefined),
            maps:get(response_type, Opts, undefined),
            {Requests =/= none, Responses =/= none}
        ),
        Fields = #{
            method => Method,
            metadata => Metadata,
            kind => Kind,
            accept_dictionaries => Accept,
            dictionary_query => Query,
            connection_metadata => ConnectionMetadata,
            priority => Priority,
            datagram_flow =>
                case Flow of
                    undefined -> 0;
                    _ -> Flow
                end,
            %% It reads the server's message streams on its flow, and takes
            %% the server's answer that they may carry its requests.
            message_streams => Flow =/= undefined
        },
        %% A call with a flow is never optimistic: a replay would need
        %% another.
        Offering =
            case Flow of
                undefined -> Info;
                _ -> Info#{optimistic := false}
            end,
        State = offer(Call, Offering, #cstate{
            stream = Stream,
            flow =
                case trevrpc_wire:streams_responses(Kind) of
                    true -> Flow;
                    false -> undefined
                end,
            datagram_sender = Sender,
            message_sender = MessageSender,
            reads_streams = Flow =/= undefined andalso trevrpc_wire:streams_responses(Kind),
            generation = Generation,
            connection_set = ConnectionSet,
            metadata_offered = Offered,
            max_frame_size = Max,
            max_messages = maps:get(max_response_messages, Opts, infinity),
            max_body = maps:get(max_response_stream_body_size, Opts, infinity),
            idle_timeout = maps:get(stream_idle_timeout, Opts, infinity),
            timed = Timed,
            request = Fields,
            modes = Modes,
            compression = Compression,
            accept = Accept,
            requests = RequestDict,
            learn =
                case Query of
                    [] -> undefined;
                    _ -> Generation
                end
        }),
        %% A single request goes with its REQUEST, in one write.
        {Frames, Fin, Encoded} =
            case First of
                none ->
                    {request_frame(State, Deadline), false, State};
                {message, Message} ->
                    {Frame, Next} = encode_request(Call, State, Message),
                    {[request_frame(State, Deadline), Frame], true, Next}
            end,
        %% A server-streaming call that asked for it holds its FIN back, so
        %% that it can send priority updates while it runs.
        Hold =
            Kind =:= server_streaming andalso
                maps:get(priority_updates, Opts, false) =:= true andalso
                trevrpc_transport:priority_updates(trevrpc_stream:transport(Stream)),
        ZeroRtt =
            case Info of
                #{early := true} -> Frames;
                #{} -> undefined
            end,
        put_state(Call, Encoded#cstate{send_closed = Fin, fin_held = Hold, zero_rtt = ZeroRtt}),
        case write(Call, Frames, Fin andalso not Hold) of
            ok ->
                {ok, Call};
            {error, Status} ->
                done(Call, state(Call)),
                {error, Status}
        end
    end.

%% The REQUEST's connection metadata for a call that carries set `Set`, on
%% the stream `Info` describes: a reference to it if the stream's connection
%% confirmed it and it is still the channel's current set, since the server
%% keeps only the newest few, otherwise an offer of it, which the call's
%% ANSWER may confirm.
connection_metadata(undefined, _Info) ->
    {undefined, false};
connection_metadata({Id, _}, #{connection_metadata := {Id, _}, metadata_confirmed := true}) ->
    {#{id => Id, metadata => #{}}, false};
connection_metadata({Id, Metadata}, _Info) ->
    {#{id => Id, metadata => Metadata}, true}.

%% Opens a stream for the call, as trevrpc_channel:open_stream/4 does, and
%% gives it the call's priority before anything is written to it. A call
%% without one leaves the stream at the transport's default, which ranks
%% as urgency 3, incremental, and costs no message to the connection.
open_stream(Channel, Deadline, Datagrams, Streaming, Priority, Timed) ->
    open_stream(Channel, Deadline, Datagrams, Streaming, Priority, Timed, false).

%% A stream opened as 0-RTT early data takes its priority too: erlang_quic
%% accepts it, and a reset or STOP_SENDING, before the handshake completes.
open_stream(Channel, Deadline, Datagrams, Streaming, undefined, Timed, Early) ->
    trevrpc_channel:open_stream(Channel, Deadline, Datagrams, Streaming, Timed, Early);
open_stream(Channel, Deadline, Datagrams, Streaming, Priority, Timed, Early) ->
    case trevrpc_channel:open_stream(Channel, Deadline, Datagrams, Streaming, Timed, Early) of
        {ok, #{transport := Transport, id := Id}} = Opened ->
            ok = trevrpc_transport:set_priority(Transport, Id, Priority),
            Opened;
        Error ->
            Error
    end.

check_priority(undefined) ->
    {ok, undefined};
check_priority(Spec) ->
    case trevrpc_priority:new(Spec) of
        {ok, Priority} -> {ok, Priority};
        error -> {error, trevrpc_status:new(invalid_argument, <<"invalid priority option">>)}
    end.

new_stream(#{transport := Transport, id := Id, ref := Ref, max_frame_size := Max}, Channel, Timed) ->
    trevrpc_stream:new(Transport, Id, Ref, Channel, trevrpc_frame:reader(Max, #{timed => Timed})).

%% Whether a call asks for a flow: when it marks a direction it streams
%% `droppable` or `unreliable`, saying whether it reads a stream of responses
%% on it.
datagrams({false, false}, _Kind) -> undefined;
datagrams(_Unordered, Kind) -> trevrpc_wire:streams_responses(Kind).

%% The call's flow, the stream reading its response datagrams and message
%% streams if it streams responses (those wait for the headers), the sender
%% of its request datagrams if they travel so, and the sender of its request
%% message streams if its requests may: those that go on message streams
%% wait for the ANSWER that accepts them.
flow(#{flow := undefined}, _Kind, _Directions, _Call, Stream) ->
    {undefined, Stream, undefined, undefined};
flow(
    #{flow := {Flow, Credit}, max_frame_size := MaxFrame},
    Kind,
    {{Requests, _}, {Unordered, _}},
    Call,
    Stream
) ->
    Reading =
        case trevrpc_wire:streams_responses(Kind) of
            true ->
                Datagrams = trevrpc_stream:datagrams(Credit, Stream),
                trevrpc_stream:hold_message_streams(
                    true, trevrpc_stream:message_streams(Credit, MaxFrame, Datagrams)
                );
            false ->
                Stream
        end,
    MessageSender =
        case Unordered andalso element(1, trevrpc_stream:transport(Stream)) =:= quic of
            true ->
                trevrpc_message_stream_sender:new(
                    Stream, Flow, Call#{credit => Credit, enabled => false}
                );
            false ->
                undefined
        end,
    Sender =
        case Requests of
            true -> trevrpc_datagram_sender:new(Stream, Flow, MessageSender);
            false -> undefined
        end,
    {Flow, Reading, Sender, MessageSender}.

check_delivery(Delivery) ->
    case trevrpc_datagram:check_delivery(Delivery) of
        ok -> ok;
        error -> {error, trevrpc_status:new(invalid_argument, <<"invalid delivery option">>)}
    end.

request_frame(#cstate{request = Fields, offer = Offer, fields = Offered}, Deadline) ->
    trevrpc_frame:encode(
        request,
        trevrpc_wire:encode_request(Fields#{
            timeout_nanos => timeout_nanos(Deadline),
            stream_compression => Offer,
            field_compression => Offered
        })
    ).

%% Offers stream compression for the directions the call streams and its
%% options allow, within the channel's budget, and field compression along
%% with it unless the channel turned it off. An offer says the client decodes
%% stream-compressed responses, so a call whose responses stream offers only
%% if it can reserve their receiver's memory; field-compressed responses need
%% memory too, and without it the call offers no field compression, in either
%% direction. A call whose requests may be stream-compressed is optimistic
%% while the connection's server accepts that and the budget has room for its
%% compressing context. The memory of a sender is reserved as its state grows.
offer(
    #client_call{kind = Kind, channel = Channel},
    Info,
    #cstate{modes = {Requests, Responses}} = State
) ->
    #{
        stream_budget := Budget,
        field_compression := FieldsAllowed,
        optimistic := Optimistic,
        id := Id,
        ref := Ref
    } = Info,
    StreamRequests =
        Requests =:= stream andalso trevrpc_wire:streams_requests(Kind) andalso
            Budget =/= undefined,
    StreamResponses =
        Responses =:= stream andalso trevrpc_wire:streams_responses(Kind) andalso
            Budget =/= undefined,
    %% The offer says the client decodes field-compressed responses, so a call
    %% whose responses stream offers it only with a receiver that takes them.
    Fields0 =
        FieldsAllowed andalso Budget =/= undefined andalso
            (StreamResponses orelse not trevrpc_wire:streams_responses(Kind)),
    {Decoder, Fields1} =
        case StreamResponses of
            true ->
                Decoding = trevrpc_zstd_stream:decoder(
                    State#cstate.compression, State#cstate.accept
                ),
                Cost = trevrpc_zstd_stream:decoder_cost(),
                case
                    Fields0 andalso
                        trevrpc_channel:reserve(
                            Channel, Id, Ref, Cost + trevrpc_fields:decoder_memory()
                        )
                of
                    true ->
                        {trevrpc_zstd_stream:with_fields(Decoding), true};
                    false ->
                        case trevrpc_channel:reserve(Channel, Id, Ref, Cost) of
                            true -> {Decoding, false};
                            false -> {refused, false}
                        end
                end;
            false ->
                {undefined, Fields0}
        end,
    %% Without a receiver, field compression is only for the requests, which
    %% need room for the first step of their sender.
    Fields =
        Fields1 andalso
            (Decoder =/= undefined orelse
                (StreamRequests andalso
                    trevrpc_zstd_stream:has_room(Budget, trevrpc_zstd_stream:field_step()))),
    case Decoder =/= refused andalso (StreamRequests orelse StreamResponses) of
        false ->
            State;
        true ->
            Offer =
                case
                    StreamRequests andalso Optimistic andalso
                        trevrpc_zstd_stream:has_room(Budget, trevrpc_zstd_stream:encoder_cost())
                of
                    true -> optimistic;
                    false -> enabled
                end,
            Sender = trevrpc_zstd_stream:sender(Offer =:= optimistic),
            State#cstate{
                offer = Offer,
                fields = Fields,
                stream_decoder = Decoder,
                request_sender =
                    case {StreamRequests, Fields} of
                        {true, true} ->
                            trevrpc_zstd_stream:with_fields(
                                Sender, State#cstate.max_frame_size, false
                            );
                        {true, false} ->
                            Sender;
                        {false, _} ->
                            undefined
                    end,
                deciding = Offer =:= optimistic
            }
    end.

deadline(#{deadline := Deadline}) -> Deadline;
deadline(#{timeout := Timeout}) -> erlang:monotonic_time(millisecond) + Timeout;
deadline(#{}) -> infinity.

check_deadline(infinity) ->
    ok;
check_deadline(Deadline) ->
    case Deadline > erlang:monotonic_time(millisecond) of
        true -> ok;
        false -> {error, deadline_status()}
    end.

check_metadata(Metadata) ->
    case trevrpc_metadata:validate(Metadata) of
        ok -> ok;
        {error, Message} -> {error, trevrpc_status:new(invalid_argument, Message)}
    end.

%% The channel's check of the call's requests; a type the validator cannot
%% check fails the call, whatever its kind, before its stream opens.
request_check(Channel, Method, Opts) ->
    case
        trevrpc_validator:request_check(Channel, Method, maps:get(request_type, Opts, undefined))
    of
        {error, Status} -> {error, Status};
        Check -> {ok, Check}
    end.

first(_Codec, _Check, none) ->
    {ok, none};
first(Codec, Check, {message, Request}) ->
    case trevrpc_codec:encode(Codec, Request) of
        {ok, Message} ->
            case checked(Check, Request, Message) of
                {ok, Checked} -> {ok, {message, Checked}};
                {error, Status} -> {error, Status}
            end;
        error ->
            {error, encode_status()}
    end.

%% A request the call's check passes, as its encoding; a check sees the
%% encoding as a binary.
checked(undefined, _Request, Message) ->
    {ok, Message};
checked(Check, Request, Message) ->
    Encoded = iolist_to_binary(Message),
    case Check(Request, Encoded) of
        ok -> {ok, Encoded};
        {error, Status} -> {error, Status}
    end.

encode_status() ->
    trevrpc_status:new(internal, <<"failed to encode request">>).

check_codec(Codec) ->
    case trevrpc_codec:check(Codec) of
        ok -> ok;
        error -> {error, trevrpc_status:new(invalid_argument, <<"invalid codec">>)}
    end.

timeout_nanos(infinity) ->
    0;
timeout_nanos(Deadline) ->
    max(1, Deadline - erlang:monotonic_time(millisecond)) * 1000000.

-doc """
Sends a request message of a client-streaming or bidirectional
call, encoded with the call's codec if it has one. `{error, Status}`
means the call ended, with `Status` (which is OK when the server
finished it successfully); its responses can still be read. A request
the codec cannot encode abandons the call with an `internal` status.
`{invalid, Status}` means the channel's validator rejected the request
(see `m:trevrpc_validator`): it was not sent, and the call goes on. Over
native QUIC, a request may be queued without waiting for the connection,
up to 4 KiB and 50 ms at a time, so that a server that stopped reading, or
a connection that ended, is reported by the next send that waits, at the
latest by `close_send/1`.
""".
-spec send(call(), term()) ->
    ok | {invalid, trevrpc_status:status()} | {error, trevrpc_status:status()}.
send(Call, Request) ->
    send(Call, Request, #{}).

-doc """
`send/2` for a request message sent with `Options`, a map of its tags:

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
  when the call's priority changes, by `set_priority/2`: only the messages
  without one follow the call. Absent, the message takes the call's priority.
  It matters only to a message that goes on a message stream, over a transport
  that schedules streams by priority (native QUIC, HTTP/3 and QMux).

`supersede/2` abandons the unfinished messages by the group and the layer. The
options stay with the sender and are never sent, and matter only to a message
that goes on a message stream, as `supersede/1` describes; a message that
travels in a datagram or on the call's stream ignores them. Raises `badarg`
for options that are not such a map, unknown keys included, or whose `urgency`
is not a non-negative integer, before anything is sent.
""".
-spec send(call(), term(), trevrpc_message_options:options()) ->
    ok | {invalid, trevrpc_status:status()} | {error, trevrpc_status:status()}.
send(#client_call{kind = Kind, codec = Codec, check = Check} = Call, Request, Options) when
    Kind =:= client_streaming; Kind =:= bidirectional_streaming
->
    Tag = trevrpc_message_options:normalize(Options),
    case state(Call) of
        #cstate{send_closed = true} ->
            erlang:error(send_closed);
        #cstate{terminal = undefined} = State ->
            case trevrpc_codec:encode(Codec, Request) of
                {ok, Message} ->
                    case checked(Check, Request, Message) of
                        {ok, Checked} -> send_message(Call, State, Checked, Tag);
                        {error, Status} -> {invalid, Status}
                    end;
                error ->
                    {error, abort(Call, State, encode_status())}
            end;
        #cstate{terminal = Terminal} ->
            {error, terminal_status(Terminal)}
    end;
send(_Call, _Message, _Options) ->
    erlang:error(badarg).

send_message(Call, State, Message, Tag) ->
    case before_send(Call, State, iolist_size(Message)) of
        {ok, #cstate{datagram_sender = undefined, message_sender = Streams} = Ready} ->
            {Frame, Encoded} = encode_request(Call, Ready, Message),
            case trevrpc_message_stream_sender:enabled(Streams) of
                true ->
                    %% On a message stream of its own, once the server's
                    %% ANSWER accepted them.
                    stream_request(Call, Encoded, Frame, Tag);
                false ->
                    put_state(Call, keep(Encoded, Message)),
                    write(Call, Frame, false)
            end;
        {ok, #cstate{datagram_sender = Sender, message_sender = Streams} = Ready} ->
            %% In a datagram, or when it does not fit one, or its send
            %% failed, on a message stream, and else on the stream.
            {Frame, Encoded} = encode_request(Call, Ready, Message),
            Deadline = Call#client_call.deadline,
            case trevrpc_datagram_sender:send(Frame, Tag, Deadline, Sender) of
                {sent, Next} ->
                    put_state(Call, Encoded#cstate{datagram_sender = Next});
                {stream, Next} ->
                    case trevrpc_message_stream_sender:enabled(Streams) of
                        true ->
                            stream_request(
                                Call, Encoded#cstate{datagram_sender = Next}, Frame, Tag
                            );
                        false ->
                            put_state(Call, Encoded#cstate{datagram_sender = Next}),
                            write(Call, Frame, false)
                    end
            end;
        {error, Status} ->
            {error, Status}
    end.

%% A request message on a message stream of its own, which waits for a free
%% slot within the call's deadline.
stream_request(Call, #cstate{message_sender = Sender} = State, Frame, Tag) ->
    put_state(Call, State),
    case trevrpc_message_stream_sender:send(Frame, Tag, Call#client_call.deadline, Sender) of
        ok ->
            ok;
        {error, timeout} ->
            {error, abort(Call, State, deadline_status())};
        {error, closed} ->
            %% The call's end, or the connection's, says why.
            ended_upload(Call, State)
    end.

%% Takes what the server decided, if it has arrived, and makes room to keep
%% a copy of a request of `Size` bytes while an optimistic call waits; with
%% no room, waits for the decision.
before_send(Call, State, Size) ->
    case check_answer(Call, State) of
        {Result, #cstate{deciding = true} = Checked} when Result =:= ok; Result =:= replayed ->
            case copy_room(Call, Checked, Size) of
                {ok, Roomy} ->
                    put_state(Call, Roomy),
                    {ok, Roomy};
                full ->
                    case await_decision(Call, Checked, false) of
                        {error, Status} -> {error, Status};
                        {_, Decided} -> before_send(Call, Decided, Size)
                    end
            end;
        {Result, Checked} when Result =:= ok; Result =:= replayed ->
            {ok, Checked};
        {error, Status} ->
            {error, Status}
    end.

copy_room(#client_call{channel = Channel}, State, Size) ->
    #cstate{kept_bytes = Kept, copy_reserved = Reserved, stream = Stream} = State,
    if
        Kept + Size > ?MAX_KEPT ->
            full;
        Kept + Size =< Reserved ->
            {ok, State};
        true ->
            More = max(?COPY_CHUNK, Kept + Size - Reserved),
            case
                trevrpc_channel:reserve(
                    Channel, trevrpc_stream:id(Stream), trevrpc_stream:ref(Stream), More
                )
            of
                true -> {ok, State#cstate{copy_reserved = Reserved + More}};
                false -> full
            end
    end.

keep(#cstate{deciding = true, kept = Kept, kept_bytes = Bytes} = State, Message) ->
    State#cstate{kept = [Message | Kept], kept_bytes = Bytes + iolist_size(Message)};
keep(State, _Message) ->
    State.

%% The frame of a request message: a FIELD_MESSAGE or ZSTD_FIELD_MESSAGE once
%% the server's ANSWER enabled field compression and the field encoder takes
%% the message, else a ZSTD_STREAM_MESSAGE once the request stream's context
%% runs, else a ZSTD_MESSAGE when the call's request dictionary is shared and
%% makes the message shorter, else a MESSAGE.
encode_request(_Call, #cstate{request_sender = undefined} = State, Message) ->
    {per_message(State, Message), State};
encode_request(#client_call{channel = Channel}, #cstate{request_sender = Sender} = State, Message) ->
    #cstate{compression = Compression, stream = Stream} = State,
    %% The context starts from the requests' dictionary once it is shared.
    Seed =
        case State#cstate.requests of
            Dictionary when is_integer(Dictionary) -> Dictionary;
            _ -> 0
        end,
    Id = trevrpc_stream:id(Stream),
    Ref = trevrpc_stream:ref(Stream),
    Account = fun
        (reserve, Cost) ->
            trevrpc_channel:reserve(Channel, Id, Ref, Cost);
        (release, Cost) ->
            ok = trevrpc_channel:release(Channel, Id, Ref, Cost),
            true
    end,
    case trevrpc_zstd_stream:next(Sender, Message, Compression, Seed, Account) of
        {message, Next} ->
            {per_message(State, Message), State#cstate{request_sender = Next}};
        {Kind, Payload, Next} ->
            {
                trevrpc_frame:encode(trevrpc_zstd_stream:frame_type(Kind), Payload),
                State#cstate{request_sender = Next}
            }
    end.

per_message(#cstate{requests = Id, compression = Compression}, Message) when is_integer(Id) ->
    case trevrpc_zstd:compress(Compression, Id, Message) of
        {ok, Payload} -> trevrpc_frame:encode(zstd_message, Payload);
        none -> trevrpc_frame:encode(message, Message)
    end;
per_message(_State, Message) ->
    trevrpc_frame:encode(message, Message).

%% A call waiting for its ANSWER (to confirm its request dictionary, to
%% enable its stream-compressed requests, or to accept its optimistic
%% requests) takes what the server sent first as soon as it has arrived, so
%% its requests start compressing mid-call. Returns the state the next
%% request is encoded with (`replayed` after a refusal), or the status of a
%% call that ended, as reading it would.
check_answer(Call, #cstate{stream = Stream} = State) ->
    case waits_for_answer(State) of
        true ->
            case trevrpc_stream:peek(Stream) of
                {none, Peeked} ->
                    Polled = State#cstate{stream = Peeked},
                    put_state(Call, Polled),
                    {ok, Polled};
                {Frame, Peeked} ->
                    first_frame(Call, Frame, State#cstate{stream = Peeked}, false)
            end;
        false ->
            {ok, State}
    end.

waits_for_answer(#cstate{answered = true}) -> false;
waits_for_answer(#cstate{requests = {pending, _}}) -> true;
waits_for_answer(#cstate{deciding = true}) -> true;
waits_for_answer(#cstate{message_sender = Streams}) when Streams =/= undefined -> true;
waits_for_answer(#cstate{request_sender = Sender}) -> Sender =/= undefined.

%% Waits for the server's decision on an optimistic call, as a send that
%% has no room to keep its request must.
await_decision(#client_call{deadline = Deadline} = Call, #cstate{stream = Stream} = State, Fin) ->
    case trevrpc_stream:peek(Stream, Deadline) of
        {timeout, Peeked} ->
            {error, abort(Call, State#cstate{stream = Peeked}, deadline_status())};
        {none, Peeked} ->
            %% The stream ended or failed before deciding; reading it says
            %% how.
            Ended = settle(Call, State#cstate{stream = Peeked}),
            put_state(Call, Ended),
            {ok, Ended};
        {Frame, Peeked} ->
            first_frame(Call, Frame, State#cstate{stream = Peeked}, Fin)
    end.

%% Acts on the first response frame of a call waiting for its ANSWER,
%% leaving any frame but the ANSWER and a refusal for the reader.
first_frame(Call, {answer, _}, #cstate{stream = Stream} = State, _Fin) ->
    {ok, {answer, Payload}, Next} = trevrpc_stream:next_frame(Stream, infinity),
    case answer(Call, Payload, State#cstate{stream = Next}) of
        {ok, Answered} ->
            put_state(Call, Answered),
            {ok, Answered};
        {error, Message} ->
            {terminal, {error, Status}, _} = protocol_error(
                Call, State#cstate{stream = Next}, Message
            ),
            {error, Status}
    end;
first_frame(Call, {status, Payload}, #cstate{deciding = true, stream = Stream} = State, Fin) ->
    case refused(Payload) of
        true ->
            {ok, _, Next} = trevrpc_stream:next_frame(Stream, infinity),
            replay(Call, State#cstate{stream = Next}, Fin);
        false ->
            Settled = settle(Call, answered(State)),
            put_state(Call, Settled),
            {ok, Settled}
    end;
first_frame(Call, {Type, _}, #cstate{deciding = true} = State, _Fin) ->
    {terminal, {error, Status}, _} = optimistic_error(Call, State, Type),
    {error, Status};
first_frame(Call, _Frame, State, _Fin) ->
    %% Another frame came first, so no ANSWER will.
    Unconfirmed = answered(State),
    put_state(Call, Unconfirmed),
    {ok, Unconfirmed}.

refused(Payload) ->
    case trevrpc_wire:decode_status(Payload) of
        {ok, #{refused_stream_compression := true}} -> true;
        _ -> false
    end.

optimistic_error(Call, State, Type) ->
    protocol_error(
        Call,
        State,
        iolist_to_binary(
            io_lib:format("optimistic call answered with ~s before ANSWER", [
                trevrpc_frame:name(Type)
            ])
        )
    ).

%% The server decided: the copies are not needed any more.
settle(#client_call{channel = Channel}, #cstate{copy_reserved = Reserved, stream = Stream} = State) ->
    _ =
        case Reserved of
            0 ->
                ok;
            _ ->
                trevrpc_channel:release(
                    Channel, trevrpc_stream:id(Stream), trevrpc_stream:ref(Stream), Reserved
                )
        end,
    State#cstate{deciding = false, kept = [], kept_bytes = 0, copy_reserved = 0}.

%% The server refused the optimistic call before its handler ran: the
%% connection's calls stop being optimistic until one is answered, and the
%% call starts again on a new stream with the same REQUEST, offering stream
%% compression without being optimistic, with the requests it kept and,
%% with `Fin` or once the caller closed the upload, its end. A call is
%% replayed at most once, since the replay is not optimistic.
replay(#client_call{channel = Channel, deadline = Deadline, kind = Kind} = Call, State, Fin) ->
    #cstate{stream = Old, kept = Kept, generation = Generation, timed = Timed} = State,
    trevrpc_channel:optimism(Channel, Generation, false),
    _ = trevrpc_stream:abort(Old, ?CANCELLED),
    %% The channel gives back what the old stream held.
    trevrpc_channel:stream_done(Channel, trevrpc_stream:id(Old), trevrpc_stream:ref(Old)),
    trevrpc_stream:flush_events(trevrpc_stream:ref(Old)),
    Closing = (Fin orelse State#cstate.send_closed) andalso not State#cstate.fin_held,
    %% The latest priority, which set_priority/2 keeps in the REQUEST's
    %% fields, so that the replay carries it and no update waits.
    Priority = maps:get(priority, State#cstate.request),
    case open_stream(Channel, Deadline, undefined, Kind =/= unary, Priority, Timed) of
        {ok, Info} ->
            %% The replay carries the call's own set, which it offers again
            %% unless the new stream's connection confirmed it.
            {ConnectionMetadata, MetadataOffered} = connection_metadata(
                State#cstate.connection_set, Info
            ),
            Base = State#cstate{
                stream = new_stream(Info, Channel, Timed),
                generation = maps:get(generation, Info),
                request = (State#cstate.request)#{connection_metadata => ConnectionMetadata},
                metadata_offered = MetadataOffered,
                answered = false,
                update = undefined,
                offer = none,
                fields = false,
                stream_decoder = undefined,
                request_sender = undefined,
                deciding = false,
                kept = [],
                kept_bytes = 0,
                copy_reserved = 0
            },
            Offered = offer_again(Call, Info, Base),
            {Frames, Encoded} = lists:mapfoldl(
                fun(Message, Acc) -> encode_request(Call, Acc, Message) end,
                Offered,
                lists:reverse(Kept)
            ),
            Ready = Encoded#cstate{send_closed = Closing},
            #cstate{stream = Stream} = Ready,
            case
                trevrpc_stream:send(
                    Stream, [request_frame(Offered, Deadline) | Frames], Closing, Deadline
                )
            of
                {ok, Next} ->
                    Replayed = Ready#cstate{stream = Next},
                    put_state(Call, Replayed),
                    {replayed, Replayed};
                {error, timeout, Next} ->
                    {error, abort(Call, Ready#cstate{stream = Next}, deadline_status())};
                {error, _Reason, Next} ->
                    {error,
                        terminal_status(
                            read_terminal(Call, Ready#cstate{stream = Next, send_closed = true})
                        )}
            end;
        {error, Status} ->
            %% Nothing holds the old stream any more.
            put_state(Call, State#cstate{terminal = {error, Status}, send_closed = true}),
            {error, Status}
    end.

%% A replay offers what the call offered, but never optimistically.
offer_again(Call, Info, State) ->
    offer(Call, Info#{optimistic := false}, State).

-doc """
Ends the requests of a client-streaming or bidirectional call. A
call that sent request datagrams announces how many first.
""".
-spec close_send(call()) -> ok | {error, trevrpc_status:status()}.
close_send(Call) ->
    case state(Call) of
        #cstate{send_closed = true} ->
            ok;
        #cstate{terminal = undefined, datagram_sender = Sender, message_sender = Streams} ->
            %% A call that sent request datagrams announces them, and one
            %% that ended message streams, after, once they all ended.
            Deadline = Call#client_call.deadline,
            %% The datagram sender goes first: it hands the frames of a datagram
            %% that failed to the message stream sender.
            DatagramCount = trevrpc_datagram_sender:finish(Deadline, Sender),
            StreamCount = trevrpc_message_stream_sender:finish(Deadline, Streams),
            write(Call, [DatagramCount | StreamCount], true);
        #cstate{terminal = Terminal} ->
            {error, terminal_status(Terminal)}
    end.

-doc """
Ends the requests of a client-streaming call and returns its
response.
""".
-spec close_and_recv(call()) -> {ok, term()} | {error, trevrpc_status:status()}.
close_and_recv(Call) ->
    _ = close_send(Call),
    case single_response(Call) of
        {ok, Message, _Metadata} -> {ok, Message};
        Error -> Error
    end.

%% Writes `Data` on the call's stream, after the PRIORITY_UPDATE that waited
%% for room in the send queue, if any.
write(Call, Data, Fin) ->
    #cstate{stream = Stream, update = Update} = State0 = state(Call),
    State = State0#cstate{update = undefined},
    Written =
        case Update of
            undefined -> Data;
            _ -> [Update | Data]
        end,
    case trevrpc_stream:send(Stream, Written, Fin, Call#client_call.deadline) of
        {ok, Next} ->
            put_state(Call, State#cstate{
                stream = Next, send_closed = Fin orelse State#cstate.send_closed
            });
        {error, timeout, Next} ->
            {error, abort(Call, State#cstate{stream = Next}, deadline_status())};
        {error, _Reason, Next} when State#cstate.deciding ->
            %% A server refusing an optimistic call may stop its upload.
            %% The request being sent is among the kept ones, so a replay
            %% sends it.
            case await_decision(Call, State#cstate{stream = Next}, Fin) of
                {replayed, _} -> ok;
                {error, Status} -> {error, Status};
                {ok, Decided} -> ended_upload(Call, Decided)
            end;
        {error, _Reason, Next} ->
            ended_upload(Call, State#cstate{stream = Next})
    end.

%% The server ended the call or the connection is gone: the status, if any,
%% says why.
ended_upload(Call, State) ->
    {error, terminal_status(read_terminal(Call, State#cstate{send_closed = true}))}.

-doc """
Reads the next response message, decoded with the call's codec if
it has one. `{eof, Trailers}` ends a call with an OK status and its
trailing metadata; `{error, Status}` ends it with any other.
""".
-spec recv(call()) -> {ok, term()} | terminal().
recv(Call) ->
    case next_message(Call) of
        timeout -> erlang:error(unreachable);
        {ok, Message, _Arrival} -> {ok, Message};
        {ok, _Message} = Result -> Result;
        {eof, _Trailers} = Result -> Result;
        {error, _Status} = Result -> Result
    end.

-doc """
Reads the next response message as `recv/1` does, with when it arrived:
`{ok, Message, Timing}`, where `Timing` is a `t:trevrpc_arrival:timing/0` for a
call started with the `message_timing` option, and `none` for any other. The
other results are those of `recv/1`.
""".
-spec recv_timed(call()) -> {ok, term(), trevrpc_arrival:timing() | none} | terminal().
recv_timed(Call) ->
    case next_message(Call) of
        timeout -> erlang:error(unreachable);
        {ok, Message, Arrival} -> {ok, Message, trevrpc_arrival:timing(Arrival)};
        {ok, Message} -> {ok, Message, none};
        {eof, _Trailers} = Result -> Result;
        {error, _Status} = Result -> Result
    end.

%% The message a timed call took without its arrival.
plain({ok, Message, _Arrival}) -> {ok, Message};
plain({ok, _Message} = Result) -> Result;
plain({eof, _Trailers} = Result) -> Result;
plain({error, _Status} = Result) -> Result;
plain(timeout) -> timeout.

%% A message with the public form of its arrival, or none.
timed({ok, Message, Arrival}) -> {ok, Message, trevrpc_arrival:timing(Arrival)};
timed({ok, Message}) -> {ok, Message, none};
timed({eof, _Trailers} = Result) -> Result;
timed({error, _Status} = Result) -> Result;
timed(timeout) -> timeout.

%% The next response message, with its arrival if the call reads when its
%% messages arrived, or `timeout` once recv/2 stops waiting.
-spec next_message(call()) ->
    {ok, term()} | {ok, term(), trevrpc_arrival:arrival()} | terminal() | timeout.
next_message(Call) ->
    case state(Call) of
        #cstate{pending = [Message | Rest]} = State ->
            put_state(Call, State#cstate{pending = Rest}),
            received(Call, Message);
        #cstate{terminal = undefined} = State ->
            case read_event(Call, State) of
                {message, Message, Next} ->
                    put_state(Call, Next),
                    received(Call, Message);
                {headers, Next} ->
                    put_state(Call, Next),
                    next_message(Call);
                {queued, Next} ->
                    put_state(Call, Next),
                    next_message(Call);
                {terminal, Terminal, #cstate{pending = []} = Next} ->
                    done(Call, Next),
                    Terminal;
                {terminal, _Terminal, Next} ->
                    %% Datagram messages that arrived before the end go
                    %% first.
                    put_state(Call, Next),
                    next_message(Call);
                {waited, Next} ->
                    put_state(Call, Next),
                    timeout
            end;
        #cstate{terminal = Terminal} = State ->
            done(Call, State),
            Terminal
    end.

-doc """
Reads the next response message as `recv/1` does, waiting
for it at most `Timeout` milliseconds: `timeout` means none arrived in
time, and the call goes on. The call's deadline still ends it.
""".
-spec recv(call(), timeout()) -> {ok, term()} | terminal() | timeout.
recv(Call, infinity) ->
    recv(Call);
recv(Call, Timeout) when is_integer(Timeout), Timeout >= 0 ->
    plain(next_message_within(Call, Timeout)).

-doc """
Reads the next response message as `recv_timed/1` does, waiting for it at
most `Timeout` milliseconds, as `recv/2` does.
""".
-spec recv_timed(call(), timeout()) ->
    {ok, term(), trevrpc_arrival:timing() | none} | terminal() | timeout.
recv_timed(Call, infinity) ->
    recv_timed(Call);
recv_timed(Call, Timeout) when is_integer(Timeout), Timeout >= 0 ->
    timed(next_message_within(Call, Timeout)).

next_message_within(#client_call{ref = Ref} = Call, Timeout) ->
    State = state(Call),
    put_state(Call, State#cstate{wait = erlang:monotonic_time(millisecond) + Timeout}),
    Result = next_message(Call),
    case get({trevrpc_client, Ref}) of
        undefined -> ok;
        Next -> put_state(Call, Next#cstate{wait = infinity})
    end,
    Result.

%% A response message, decoded with the call's codec, keeping its arrival. One
%% the codec cannot decode abandons the call, as a response that breaks the
%% protocol does.
received(Call, {Message, Arrival}) ->
    case decoded(Call, Message) of
        {ok, Decoded} -> {ok, Decoded, Arrival};
        Failed -> Failed
    end;
received(Call, Message) ->
    decoded(Call, Message).

decoded(#client_call{codec = Codec} = Call, Message) ->
    case trevrpc_codec:decode(Codec, Message) of
        {ok, Decoded} ->
            {ok, Decoded};
        error ->
            Status = abort(
                Call, state(Call), trevrpc_status:new(internal, <<"failed to decode response">>)
            ),
            done(Call, state(Call)),
            {error, Status}
    end.

%% A message with its arrival, if the call reads them.
entry(Message, #cstate{arrival = undefined}) -> Message;
entry(Message, #cstate{arrival = Arrival}) -> {Message, Arrival}.

entry_size({Message, _Arrival}) -> byte_size(Message);
entry_size(Message) -> byte_size(Message).

-doc """
The response headers, reading as far as needed: up to the HEADERS
frame, or the first message or the status, after which they are empty.
""".
-spec headers(call()) -> {ok, trevrpc_metadata:metadata()} | {error, trevrpc_status:status()}.
headers(Call) ->
    case state(Call) of
        #cstate{headers = undefined, terminal = undefined} = State ->
            case read_event(Call, State) of
                {message, Message, Next} ->
                    put_state(Call, Next#cstate{pending = Next#cstate.pending ++ [Message]}),
                    {ok, Next#cstate.headers};
                {headers, Next} ->
                    put_state(Call, Next),
                    {ok, Next#cstate.headers};
                {queued, Next} ->
                    put_state(Call, Next),
                    headers(Call);
                {terminal, Terminal, Next} ->
                    put_state(Call, Next#cstate{terminal = Terminal}),
                    headers(Call)
            end;
        #cstate{headers = undefined, terminal = {error, Status}} ->
            {error, Status};
        #cstate{headers = undefined} ->
            {ok, #{}};
        #cstate{headers = Headers} ->
            {ok, Headers}
    end.

-doc """
Abandons the request messages that are still being written on
message streams, which a newer request makes worthless, such as a fresh
snapshot of state or the next video frame: each message stream of the
request direction that has not been written to its end yet is reset (QUIC
`RESET_STREAM`, code 1), so the server drops its message, and does not
count towards the STREAM_COUNT that ends the requests. That is the
requests `send/2` handed over while the connection had no room for
another stream, or no stream credit, or while the server had not
acknowledged the streams before them, which are more than two congestion
windows; a stream the connection took, its FIN included, is not reset, even
before the server acknowledged it, so its message still arrives. It affects only the requests already put on message
streams, never those sent afterwards (but see `{before_group, Group}` in
`supersede/2`), and does nothing where the call has
no message streams: when its `delivery` does not make the requests
`droppable` or `unreliable`, before the server's ANSWER accepted them, on
connections other than native QUIC, and on servers without them. Raises
`badarg` on a call that does not stream requests. `supersede/2` abandons
only the requests that tags select.
""".
-spec supersede(call()) -> ok.
supersede(Call) ->
    supersede(Call, []).

-doc """
`supersede/1` for only the request messages that `Filters` select by the tags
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
  when the call superseded, such as those a datagram that failed was to carry or that the application
  holds in a buffer of its own,
  do not go out after it either, and neither do those sent later. The send
  of a dropped message succeeds, as one that went out. Requests that went in
  a datagram, or on the call's stream, are never dropped. A call that supersedes
  by group should therefore tag every message: an untagged one is group 0,
  which any `before_group` above 0 drops.
- `{from_layer, Layer}` (0 to 255) selects the messages whose layer is `Layer`
  or higher, in every group: it sheds the messages that fewer others depend on
  and keeps the lower layers, such as the base layer of a video, decodable.
  `{from_layer, 0}` selects every message.

An empty list of filters selects every message, as `supersede/1` does. Raises
`badarg` for a filter that is none of these, and on a call that does not stream
requests. Like `supersede/1`, it affects only the requests already put on
message streams, except that `before_group` also drops the requests of the
older groups that the call takes afterwards, as above.
""".
-spec supersede(call(), [trevrpc_message_options:filter()]) -> ok.
supersede(#client_call{kind = Kind} = Call, Filters) when
    Kind =:= client_streaming; Kind =:= bidirectional_streaming
->
    Selected = trevrpc_message_options:filters(Filters),
    trevrpc_message_stream_sender:supersede(Selected, (state(Call))#cstate.message_sender);
supersede(_Call, _Filters) ->
    erlang:error(badarg).

-doc """
Changes the priority of the running call (see `m:trevrpc_priority`),
which its `priority` option set when it started: `Spec` is read as that
option is, and raises `badarg` when it is not a
`t:trevrpc_priority:spec/0`. The call's stream and the request message
streams it opens from now on take the new priority, as those it is
still writing do, and a PRIORITY_UPDATE frame on the stream carries it
to the server, in order with the requests, which schedules the response
stream by it from when it reads it. The latest change wins.

A server-streaming call started with `priority_updates => true` can be
changed until its response ends: it holds back the end of its request
stream for that, and sends it once it read the STATUS. One started
without it ended its request stream with its message, so this does
nothing for it. A client-streaming or bidirectional call can be changed
until `close_send/1`, with no option. Afterwards, and once the call
ended, it does nothing. It never waits for the connection: an update the
send queue has no room for waits, replaced by any later one, for the
call's next write, or its next read. Updates are advisory: a server may
ignore them. On connections where the server's HTTP stack schedules the
response stream, which no channel uses, nothing is sent: a
server-streaming call ends its requests with its message there, with the
option too, and a client-streaming or bidirectional call changes only
its own streams.
""".
-spec set_priority(call(), trevrpc_priority:spec()) -> ok.
set_priority(Call, Spec) ->
    case trevrpc_priority:new(Spec) of
        {ok, Priority} ->
            %% A finished call has no state left, and a call of another
            %% process raises, as its other functions do.
            case state_or_finished(Call) of
                finished -> ok;
                State -> reprioritize(Call, State, Priority)
            end;
        error ->
            erlang:error(badarg)
    end.

state_or_finished(#client_call{ref = Ref, owner = Owner}) when Owner =:= self() ->
    case get({trevrpc_client, Ref}) of
        undefined -> finished;
        State -> State
    end;
state_or_finished(#client_call{}) ->
    erlang:error(not_owner).

%% The call takes the new priority while it may still send updates: until
%% its response ended, or it ended its requests, as a server-streaming call
%% without its `priority_updates` option did with its message.
reprioritize(_Call, #cstate{terminal = Terminal}, _Priority) when Terminal =/= undefined ->
    ok;
reprioritize(_Call, #cstate{ending = Ending}, _Priority) when Ending =/= undefined ->
    ok;
reprioritize(_Call, #cstate{send_closed = true, fin_held = false}, _Priority) ->
    ok;
reprioritize(Call, #cstate{stream = Stream, message_sender = Sender} = State, Priority) ->
    Transport = trevrpc_stream:transport(Stream),
    ok = trevrpc_transport:set_priority(Transport, trevrpc_stream:id(Stream), Priority),
    ok = trevrpc_message_stream_sender:set_priority(Priority, Sender),
    %% The REQUEST's fields keep it for a replay.
    Changed = State#cstate{request = (State#cstate.request)#{priority => Priority}},
    case trevrpc_transport:priority_updates(Transport) of
        true ->
            Update = trevrpc_frame:encode_priority_update(Priority),
            put_state(Call, send_update(Changed#cstate{update = Update}));
        false ->
            put_state(Call, Changed)
    end.

%% Writes the PRIORITY_UPDATE that waits, if the send queue has room for
%% it, without waiting: otherwise it waits on, for the call's next write or
%% read. One the stream does not take any more is dropped; the call's end
%% says why, once read.
send_update(#cstate{update = undefined} = State) ->
    State;
send_update(#cstate{update = Update, stream = Stream} = State) ->
    case trevrpc_stream:stopped(Stream) of
        true ->
            State#cstate{update = undefined};
        false ->
            Transport = trevrpc_stream:transport(Stream),
            case
                trevrpc_transport:send_data(Transport, trevrpc_stream:id(Stream), Update, false, 0)
            of
                {error, send_queue_full} -> State;
                _ -> State#cstate{update = undefined}
            end
    end.

-doc """
Cancels the call: resets the request side and stops reading the
response.
""".
-spec cancel(call()) -> ok.
cancel(Call) ->
    case get({trevrpc_client, Call#client_call.ref}) of
        undefined ->
            ok;
        State ->
            _ = abort(Call, State, trevrpc_status:new(cancelled, <<"call cancelled">>)),
            done(Call, state(Call))
    end.

%% The stream the call reads now, which tests use to tell the
%% call's events apart.
-doc false.
-spec stream(call()) -> trevrpc_stream:stream().
stream(Call) ->
    (state(Call))#cstate.stream.

%%% Reading the response

%% A unary or client-streaming response: exactly one message, then OK.
single_response(Call) ->
    case recv(Call) of
        {ok, Message} ->
            {ok, Headers} = headers(Call),
            case recv(Call) of
                {eof, Trailers} ->
                    {ok, Message, #{headers => Headers, trailers => Trailers}};
                {ok, _Extra} ->
                    Status = trevrpc_status:new(
                        internal, <<"response carried more than one message">>
                    ),
                    _ = abort(Call, state(Call), Status),
                    done(Call, state(Call)),
                    {error, Status};
                {error, Status} ->
                    {error, Status}
            end;
        {eof, _Trailers} ->
            {error, trevrpc_status:new(internal, <<"response carried no message">>)};
        {error, Status} ->
            {error, Status}
    end.

%% Reads response frames up to the next message, the headers, or the call's
%% end, checking the grammar: [ANSWER] [HEADERS] MESSAGE* [DATAGRAM_COUNT]
%% [STREAM_COUNT] STATUS. Datagram messages read on the way are queued (`queued`), once
%% the headers are known. While recv/2 waits, running out of time before
%% the call's deadline returns `waited` and leaves the call as it was.
read_event(Call, #cstate{ending = {_, _} = Terminal} = State) ->
    read_ending(Call, Terminal, State);
read_event(Call, #cstate{wait = Wait} = State0) ->
    #cstate{idle = Idle, stream = Stream} = State = idle(release_streams(send_update(State0))),
    Deadline = Call#client_call.deadline,
    %% Numbers sort before atoms, so min/2 and < treat infinity as later
    %% than any deadline.
    case trevrpc_stream:next_frame(Stream, min(Deadline, min(Wait, Idle))) of
        {error, timeout, Next} when Idle =< Wait, Idle < Deadline ->
            Status = trevrpc_status:new(unavailable, <<"response stream idle timeout">>),
            Idled = State#cstate{stream = Next},
            ended(abort(Call, Idled, Status), Idled);
        {error, timeout, Next} when Wait < Deadline ->
            {waited, State#cstate{stream = Next}};
        {ok, {Type, Payload, Arrival}, Next} ->
            %% A message frame of a call that reads when messages arrived.
            with_early(
                frame(
                    Call,
                    {Type, Payload},
                    State#cstate{stream = Next, idle = infinity, arrival = Arrival}
                )
            );
        {ok, Frame, Next} ->
            with_early(frame(Call, Frame, State#cstate{stream = Next, idle = infinity}));
        {datagram, Messages, Next} ->
            datagram(Call, Messages, State#cstate{stream = Next, idle = infinity});
        {stream_message, Message, Next} ->
            stream_message(Call, Message, State#cstate{stream = Next, idle = infinity});
        {eof, Next} ->
            protocol_error(
                Call, State#cstate{stream = Next}, <<"response stream ended before final status">>
            );
        {error, Reason, Next} ->
            read_failed(Call, Reason, State#cstate{stream = Next})
    end.

%% The response's message streams are read once its headers are known: until
%% then their bytes wait unread, in flow control.
release_streams(
    #cstate{reads_streams = true, headers = Headers, stream = Stream} = State
) when Headers =/= undefined ->
    State#cstate{stream = trevrpc_stream:hold_message_streams(false, Stream)};
release_streams(State) ->
    State.

%% A response message that arrived on a message stream, whose frame was
%% checked against the frame size limit already: queued for recv, counting
%% towards the response stream's limits.
stream_message(Call, {Type, Payload, Arrival}, State) ->
    stream_message(Call, {Type, Payload}, State#cstate{arrival = Arrival});
stream_message(Call, Message, State) ->
    case stream_payload(Message, State) of
        {ok, Payload} ->
            case charge([Payload], State) of
                {ok, Charged} ->
                    Entry = entry(Payload, Charged),
                    {queued, Charged#cstate{pending = Charged#cstate.pending ++ [Entry]}};
                {error, Status, Accepted} ->
                    exceeded(Call, Status, Accepted, State)
            end;
        {error, {invalid, Reason}} ->
            protocol_error(Call, State, Reason);
        {error, Failure} ->
            read_failed(Call, Failure, State)
    end.

stream_payload({message, Payload}, _State) ->
    {ok, Payload};
stream_payload({zstd_message, Payload}, State) ->
    #cstate{compression = Compression, accept = Accept, max_frame_size = Max} = State,
    case trevrpc_zstd:inflate(Compression, Accept, Payload, Max) of
        {ok, Message, _Id} -> {ok, Message};
        {error, {too_large, Size}} -> {error, {frame_too_large, Size}};
        {error, {invalid, _} = Invalid} -> {error, Invalid}
    end.

%% The call read its STATUS, and ends once it has read as many message
%% streams as its STREAM_COUNT announced, without a time limit of its own:
%% the messages of the streams come first, as recv takes them, and the
%% streams that are still being read, and those that arrive after, are
%% stopped.
read_ending(Call, Terminal, #cstate{wait = Wait} = State0) ->
    #cstate{idle = Idle, stream = Stream} = State = idle(State0),
    Deadline = Call#client_call.deadline,
    Count =
        case State#cstate.stream_count of
            undefined -> 0;
            Announced -> Announced
        end,
    case trevrpc_stream:next_stream_message(Count, Stream, min(Deadline, min(Wait, Idle))) of
        {ok, Message, Next} ->
            stream_message(Call, Message, State#cstate{stream = Next, idle = infinity});
        {done, Next} ->
            Ended = State#cstate{stream = Next, ending = undefined},
            cancel_upload(Ended),
            {terminal, Terminal, Ended#cstate{terminal = Terminal}};
        {error, timeout, Next} when Idle =< Wait, Idle < Deadline ->
            Status = trevrpc_status:new(unavailable, <<"response stream idle timeout">>),
            Idled = State#cstate{stream = Next},
            ended(abort(Call, Idled, Status), Idled);
        {error, timeout, Next} when Wait < Deadline ->
            {waited, State#cstate{stream = Next}};
        {error, Reason, Next} ->
            read_failed(Call, Reason, State#cstate{ending = undefined, stream = Next})
    end.

%% When the stream idle timeout runs out for a read: unchanged while the
%% call waits since an earlier read, else the timeout from now.
idle(#cstate{idle_timeout = infinity} = State) ->
    State;
idle(#cstate{idle = infinity, idle_timeout = Timeout} = State) ->
    State#cstate{idle = erlang:monotonic_time(millisecond) + Timeout};
idle(State) ->
    State.

%% The messages of a response datagram: queued for recv once the headers
%% are known, and until then kept, as long as there is room. They count
%% towards the response stream's limits whether or not there is.
datagram(Call, Messages, State) ->
    Decoded = datagram_messages(Messages, State),
    case charge(Decoded, State) of
        {error, Status, Accepted} ->
            exceeded(Call, Status, Accepted, State);
        {ok, Charged} when Decoded =:= [] ->
            read_event(Call, Charged);
        {ok, Charged} when State#cstate.headers =:= undefined ->
            read_event(Call, keep_early(Decoded, Charged));
        {ok, Charged} ->
            {queued, Charged#cstate{pending = Charged#cstate.pending ++ Decoded}}
    end.

%% Counts response messages towards the response stream's limits, as the
%% Rust client does: the message past the most, or the byte past the most,
%% fails, with the messages before it that fit.
charge(_Messages, #cstate{max_messages = infinity, max_body = infinity} = State) ->
    {ok, State};
charge(Messages, State) ->
    charge(Messages, State, []).

charge([], State, _Accepted) ->
    {ok, State};
charge([_ | _], #cstate{messages = Count, max_messages = Max}, Accepted) when Count >= Max ->
    Message = io_lib:format("response stream exceeded maximum of ~b messages", [Max]),
    {error, exhausted(Message), lists:reverse(Accepted)};
charge([Message | Rest], #cstate{messages = Count, body = Body, max_body = Max} = State, Accepted) ->
    case Body + entry_size(Message) of
        Total when Total > Max ->
            Exceeded = io_lib:format("response stream exceeded maximum body size of ~b bytes", [
                Max
            ]),
            {error, exhausted(Exceeded), lists:reverse(Accepted)};
        Total ->
            charge(Rest, State#cstate{messages = Count + 1, body = Total}, [Message | Accepted])
    end.

%% Ends the call whose datagram messages went past a limit, once recv
%% returned those that fit and the ones that came before them.
exceeded(Call, Status, Accepted, State) ->
    Queued = flush_early(State#cstate{headers = headers_or_empty(State)}),
    ended(abort(Call, Queued, Status), Queued#cstate{pending = Queued#cstate.pending ++ Accepted}).

exhausted(Message) ->
    trevrpc_status:new(resource_exhausted, iolist_to_binary(Message)).

%% A response message read from the stream, once it counted towards the
%% limits.
message(Call, Message, State) ->
    case charge([Message], State) of
        {ok, Charged} ->
            {message, entry(Message, Charged),
                answered(Charged#cstate{headers = headers_or_empty(Charged)})};
        {error, Status, []} ->
            ended(abort(Call, State, Status), State)
    end.

datagram_messages(Messages, State) ->
    #cstate{compression = Compression, accept = Accept, max_frame_size = Max} = State,
    case trevrpc_datagram:messages(Messages, Compression, Accept, Max) of
        {ok, Decoded} -> [datagram_entry(Message) || Message <- Decoded];
        drop -> []
    end.

datagram_entry({Message, _Id}) -> Message;
datagram_entry({Message, _Id, Arrival}) -> {Message, Arrival}.

keep_early(Messages, #cstate{early = Early, early_bytes = Bytes} = State) ->
    Size = lists:sum([entry_size(Message) || Message <- Messages]),
    case length(Early) + length(Messages) =< ?EARLY_MESSAGES andalso Bytes + Size =< ?EARLY_BYTES of
        true -> State#cstate{early = Early ++ Messages, early_bytes = Bytes + Size};
        false -> State
    end.

%% Once the headers are known, the datagram messages that waited for them
%% are queued.
with_early({message, Message, State}) -> {message, Message, flush_early(State)};
with_early({headers, State}) -> {headers, flush_early(State)};
with_early({queued, State}) -> {queued, flush_early(State)};
with_early({terminal, Terminal, State}) -> {terminal, Terminal, flush_early(State)};
with_early({waited, State}) -> {waited, State}.

flush_early(#cstate{early = []} = State) ->
    State;
flush_early(#cstate{headers = undefined} = State) ->
    State;
flush_early(#cstate{early = Early, pending = Pending} = State) ->
    State#cstate{pending = Pending ++ Early, early = [], early_bytes = 0}.

frame(Call, {Type, _Payload}, #cstate{stream_count = Count} = State) when
    Count =/= undefined, Type =/= status
->
    protocol_error(
        Call,
        State,
        iolist_to_binary(
            io_lib:format("unexpected ~s after STREAM_COUNT on the response stream", [
                trevrpc_frame:name(Type)
            ])
        )
    );
frame(Call, {Type, _Payload}, #cstate{datagram_count = Count} = State) when
    Count =/= undefined, Type =/= status, Type =/= stream_count
->
    protocol_error(
        Call,
        State,
        iolist_to_binary(
            io_lib:format("unexpected ~s after DATAGRAM_COUNT on the response stream", [
                trevrpc_frame:name(Type)
            ])
        )
    );
frame(Call, {answer, Payload}, #cstate{answered = false} = State) ->
    case answer(Call, Payload, State) of
        {ok, Answered} -> read_event(Call, Answered);
        {error, Message} -> protocol_error(Call, State, Message)
    end;
frame(Call, {status, Payload}, #cstate{deciding = true} = State) ->
    case refused(Payload) of
        true ->
            case replay(Call, State, false) of
                {replayed, Replayed} -> read_event(Call, Replayed);
                {error, Status} -> ended(Status, state(Call))
            end;
        false ->
            frame(Call, {status, Payload}, settle(Call, State))
    end;
frame(Call, {Type, _Payload}, #cstate{deciding = true} = State) ->
    optimistic_error(Call, State, Type);
frame(Call, {headers, Payload}, #cstate{headers = undefined} = State) ->
    case trevrpc_wire:decode_headers(Payload) of
        {ok, #{metadata := Metadata}} ->
            case trevrpc_metadata:validate(Metadata) of
                ok -> {headers, answered(State#cstate{headers = Metadata})};
                {error, Message} -> protocol_error(Call, State, Message)
            end;
        error ->
            protocol_error(Call, State, <<"malformed HEADERS">>)
    end;
frame(Call, {datagram_count, Payload}, State) ->
    case trevrpc_frame:decode_datagram_count(Payload) of
        {ok, Count} ->
            Counted = answered(State#cstate{
                headers = headers_or_empty(State), datagram_count = Count
            }),
            read_event(Call, Counted);
        error ->
            protocol_error(Call, State, <<"malformed DATAGRAM_COUNT">>)
    end;
frame(Call, {stream_count, Payload}, State) ->
    case trevrpc_frame:decode_stream_count(Payload) of
        {ok, Count} ->
            Counted = answered(State#cstate{
                headers = headers_or_empty(State), stream_count = Count
            }),
            read_event(Call, Counted);
        error ->
            protocol_error(Call, State, <<"malformed STREAM_COUNT">>)
    end;
frame(Call, {message, Message}, State) ->
    message(Call, Message, State);
frame(Call, {zstd_message, Payload}, State) ->
    #cstate{compression = Compression, accept = Accept, max_frame_size = Max} = State,
    case trevrpc_zstd:inflate(Compression, Accept, Payload, Max) of
        {ok, Message, _Id} ->
            message(Call, Message, State);
        {error, {too_large, Size}} ->
            read_failed(Call, {frame_too_large, Size}, State);
        {error, {invalid, Message}} ->
            protocol_error(Call, State, Message)
    end;
frame(Call, {Type, Payload}, #cstate{stream_decoder = Decoder} = State) when
    Decoder =/= undefined,
    (Type =:= zstd_stream_message orelse Type =:= field_message orelse Type =:= zstd_field_message)
->
    case trevrpc_zstd_stream:takes(Type, Decoder) of
        true ->
            case trevrpc_zstd_stream:decode(Type, Decoder, Payload, State#cstate.max_frame_size) of
                {ok, Message, Next} ->
                    message(Call, Message, State#cstate{stream_decoder = Next});
                {error, {too_large, Size}} ->
                    read_failed(Call, {frame_too_large, Size}, State);
                {error, {invalid, Message}} ->
                    protocol_error(Call, State, Message)
            end;
        false ->
            unexpected_frame(Call, Type, State)
    end;
frame(Call, {status, Payload}, State) ->
    case trevrpc_wire:decode_status(Payload) of
        {ok, #{code := Code, metadata := Trailers} = Status} ->
            case trevrpc_metadata:validate(Trailers) of
                ok ->
                    Answered = answered(State#cstate{headers = headers_or_empty(State)}),
                    case end_datagrams(Call, Answered) of
                        {ok, Ended} ->
                            Terminal =
                                case Code of
                                    ok -> {eof, Trailers};
                                    _ -> {error, maps:filter(fun present/2, Status)}
                                end,
                            end_responses(Call, Terminal, Ended);
                        {error, Exhausted, Accepted, Ended} ->
                            exceeded(Call, Exhausted, Accepted, Ended)
                    end;
                {error, Message} ->
                    protocol_error(Call, State, Message)
            end;
        error ->
            protocol_error(Call, State, <<"malformed STATUS">>)
    end;
frame(Call, {Type, _Payload}, State) ->
    unexpected_frame(Call, Type, State).

unexpected_frame(Call, Type, State) ->
    protocol_error(
        Call,
        State,
        iolist_to_binary(
            io_lib:format("unexpected ~s on the response stream", [
                trevrpc_frame:name(Type)
            ])
        )
    ).

%% The responses ended with `Terminal`: a call that reads message streams
%% waits for the ones its STREAM_COUNT announced first.
end_responses(Call, Terminal, #cstate{reads_streams = true} = State) ->
    read_event(Call, (end_held(State))#cstate{ending = Terminal});
end_responses(_Call, Terminal, State) ->
    Ended = end_held(State),
    cancel_upload(Ended),
    {terminal, Terminal, Ended#cstate{terminal = Terminal}}.

%% A server-streaming call that held back its request FIN sends it once its
%% STATUS arrived. A write that fails is no call error, as the server stops
%% the request side after its STATUS: a stream the server stopped already
%% is reset instead, and a FIN the send queue has no room for is queued
%% past its limit, as the stream would not end otherwise.
end_held(#cstate{fin_held = false} = State) ->
    State;
end_held(#cstate{stream = Stream} = State) ->
    Transport = trevrpc_stream:transport(Stream),
    Id = trevrpc_stream:id(Stream),
    _ =
        case trevrpc_stream:stopped(Stream) of
            true ->
                trevrpc_transport:reset_stream(Transport, Id, ?CANCELLED);
            false ->
                case trevrpc_transport:send_data(Transport, Id, [], true, 0) of
                    {error, send_queue_full} ->
                        trevrpc_transport:send_data_async(Transport, Id, [], true);
                    Sent ->
                        Sent
                end
        end,
    State#cstate{fin_held = false, update = undefined}.

%% Takes the call's ANSWER: the dictionaries its query confirmed are the
%% connection's shared set, and the request stream compresses with its
%% dictionary only if they include it. `stream_compression` enables the
%% request stream's context, accepts an optimistic call's requests, and
%% makes the connection's calls optimistic again; an optimistic call
%% answered without it broke the protocol. `field_compression` enables the
%% request stream's field compression.
answer(Call, Payload, State) ->
    case trevrpc_wire:decode_answer(Payload) of
        {ok, #{stream_compression := false}} when State#cstate.deciding ->
            {error, <<"optimistic call answered without stream compression">>};
        {ok, #{
            dictionaries := Dictionaries,
            stream_compression := Stream,
            field_compression := Fields,
            connection_metadata := Confirmed,
            message_streams := Accepted
        }} ->
            confirm_metadata(Call, Confirmed, State),
            accept_streams(Accepted, State),
            Learned = learn(Call, Dictionaries, State),
            Enabled = enable_stream(Call, Stream, Learned#cstate{answered = true}),
            {ok, enable_fields(Fields, Enabled)};
        error ->
            {error, <<"malformed ANSWER">>}
    end.

%% The server accepts the call's request message streams: they carry its
%% request messages from now on.
accept_streams(true, #cstate{message_sender = Sender}) when Sender =/= undefined ->
    trevrpc_message_stream_sender:enable(Sender);
accept_streams(_Accepted, _State) ->
    ok.

%% The server stored the connection metadata set the call offered: the
%% connection's later calls refer to it.
confirm_metadata(
    #client_call{channel = Channel},
    Id,
    #cstate{metadata_offered = true, connection_set = {Id, _}, stream = Stream}
) ->
    Conn = trevrpc_transport:pid(trevrpc_stream:transport(Stream)),
    trevrpc_channel:confirm_metadata(Channel, Conn, Id);
confirm_metadata(_Call, _Confirmed, _State) ->
    ok.

learn(#client_call{channel = Channel}, Dictionaries, #cstate{learn = Learn} = State) when
    Learn =/= undefined
->
    Shared = trevrpc_zstd:shared(State#cstate.compression, Dictionaries),
    trevrpc_channel:learn(Channel, Learn, Shared),
    case State#cstate.requests of
        {pending, Id} ->
            case lists:member(Id, Shared) of
                true -> State#cstate{requests = Id};
                false -> State#cstate{requests = none}
            end;
        _ ->
            State
    end;
learn(_Call, _Dictionaries, State) ->
    State.

enable_stream(_Call, false, State) ->
    State;
enable_stream(Call, true, #cstate{deciding = true} = State) ->
    settle(Call, State);
enable_stream(#client_call{channel = Channel}, true, #cstate{request_sender = Sender} = State) when
    Sender =/= undefined
->
    trevrpc_channel:optimism(Channel, State#cstate.generation, true),
    State#cstate{request_sender = trevrpc_zstd_stream:enable(Sender)};
enable_stream(_Call, true, State) ->
    State.

enable_fields(true, #cstate{request_sender = Sender} = State) when Sender =/= undefined ->
    State#cstate{request_sender = trevrpc_zstd_stream:enable_fields(Sender)};
enable_fields(_Fields, State) ->
    State.

%% No ANSWER can come once another known frame arrived, so a request
%% dictionary still waiting for one is not confirmed.
answered(#cstate{requests = {pending, _}} = State) ->
    State#cstate{answered = true, requests = none};
answered(State) ->
    State#cstate{answered = true}.

%% Fields of a decoded status worth keeping: the code, and what is set.
present(code, _) -> true;
present(refused_stream_compression, _) -> false;
present(_, <<>>) -> false;
present(_, false) -> false;
present(_, []) -> false;
present(_, Map) when map_size(Map) =:= 0 -> false;
present(_, _) -> true.

headers_or_empty(#cstate{headers = undefined}) -> #{};
headers_or_empty(#cstate{headers = Headers}) -> Headers.

%% The response datagrams end with the STATUS, once those its
%% DATAGRAM_COUNT announced arrived or 10 ms passed; the messages that
%% arrived are queued before the end, once they count towards the response
%% stream's limits, or the error of the one past them, with those that fit.
end_datagrams(_Call, #cstate{flow = undefined} = State) ->
    {ok, State};
end_datagrams(Call, #cstate{flow = Flow, stream = Stream} = State) ->
    Count =
        case State#cstate.datagram_count of
            undefined -> 0;
            Announced -> Announced
        end,
    Until = trevrpc_datagram:count_wait(Call#client_call.deadline),
    {Datagrams, Taken} = trevrpc_stream:take_datagrams(
        trevrpc_stream:end_datagrams(Flow, Count, Until, Stream)
    ),
    Messages = lists:append([datagram_messages(Messages, State) || Messages <- Datagrams]),
    Ended = State#cstate{stream = Taken, flow = undefined},
    case charge(Messages, Ended) of
        {ok, Charged} ->
            #cstate{pending = Pending} = Flushed = flush_early(Charged),
            {ok, Flushed#cstate{pending = Pending ++ Messages}};
        {error, Status, Accepted} ->
            {error, Status, Accepted, Ended}
    end.

%% A status that arrives while the client is still uploading ends the
%% upload.
cancel_upload(#cstate{send_closed = true}) ->
    ok;
cancel_upload(#cstate{stream = Stream}) ->
    _ = trevrpc_transport:reset_stream(
        trevrpc_stream:transport(Stream), trevrpc_stream:id(Stream), ?CANCELLED
    ),
    ok.

read_failed(Call, timeout, State) ->
    ended(abort(Call, State, deadline_status()), State);
read_failed(Call, {frame_too_large, Length}, #cstate{max_frame_size = Max} = State) ->
    Message = iolist_to_binary(io_lib:format("frame length ~b exceeds maximum ~b", [Length, Max])),
    ended(abort(Call, State, trevrpc_status:new(resource_exhausted, Message)), State);
read_failed(Call, truncated, State) ->
    protocol_error(Call, State, <<"response stream ended inside a frame">>);
read_failed(Call, invalid_message_stream, State) ->
    protocol_error(Call, State, <<"malformed response message stream">>);
read_failed(Call, {reset, early_data_rejected}, #cstate{zero_rtt = Frames} = State) when
    Frames =/= undefined
->
    resend_early(Call, State);
read_failed(_Call, {reset, _Code}, State) ->
    ended(trevrpc_status:new(unavailable, <<"stream reset by the server">>), State);
read_failed(_Call, closed, State) ->
    ended(trevrpc_status:new(unavailable, <<"connection closed">>), State);
read_failed(Call, Other, State) ->
    protocol_error(Call, State, iolist_to_binary(io_lib:format("~p", [Other]))).

%% The server rejected the 0-RTT early data that carried the call, and
%% erlang_quic discarded its stream before the server saw it: the call sends
%% what it wrote again, once, on a new stream, which opens once the
%% connection's handshake completed, and reads that stream's response.
resend_early(#client_call{channel = Channel, deadline = Deadline, kind = Kind} = Call, State) ->
    #cstate{stream = Old, zero_rtt = Frames, timed = Timed, request = Fields} = State,
    trevrpc_stream:flush_events(trevrpc_stream:ref(Old)),
    Priority = maps:get(priority, Fields),
    case open_stream(Channel, Deadline, undefined, Kind =/= unary, Priority, Timed) of
        {ok, Info} ->
            Stream = new_stream(Info, Channel, Timed),
            Resending = State#cstate{
                stream = Stream, zero_rtt = undefined, generation = maps:get(generation, Info)
            },
            case trevrpc_stream:send(Stream, Frames, true, Deadline) of
                {ok, Next} ->
                    Resent = Resending#cstate{stream = Next},
                    put_state(Call, Resent),
                    read_event(Call, Resent);
                {error, timeout, Next} ->
                    TimedOut = Resending#cstate{stream = Next},
                    ended(abort(Call, TimedOut, deadline_status()), TimedOut);
                {error, _Reason, Next} ->
                    %% Reading the new stream says how it failed.
                    read_event(Call, Resending#cstate{stream = Next})
            end;
        {error, Status} ->
            ended(Status, State#cstate{zero_rtt = undefined})
    end.

%% A response that breaks the protocol is an `internal` error, and the call
%% is abandoned.
protocol_error(Call, State, Message) ->
    ended(abort(Call, State, trevrpc_status:new(internal, Message)), State).

ended(Status, State) ->
    Terminal = {error, Status},
    {terminal, Terminal, State#cstate{terminal = Terminal}}.

%% Reads until the call ends, keeping the messages for recv, and stores how
%% it ended.
read_terminal(Call, State) ->
    case read_event(Call, State) of
        {message, Message, Next} ->
            read_terminal(Call, Next#cstate{pending = Next#cstate.pending ++ [Message]});
        {headers, Next} ->
            read_terminal(Call, Next);
        {queued, Next} ->
            read_terminal(Call, Next);
        {terminal, Terminal, Next} ->
            put_state(Call, Next#cstate{terminal = Terminal}),
            Terminal
    end.

terminal_status({eof, Trailers}) -> #{code => ok, metadata => Trailers};
terminal_status({error, Status}) -> Status.

%% Abandons the stream, storing `Status` as the call's end; returns it.
abort(Call, #cstate{stream = Stream, message_sender = Sender} = State, Status) ->
    _ = trevrpc_stream:abort(Stream, ?CANCELLED),
    ok = trevrpc_message_stream_sender:stop(Sender),
    put_state(Call, State#cstate{
        terminal = {error, Status}, send_closed = true, fin_held = false, update = undefined
    }),
    Status.

%% The call is finished: the channel forgets its stream, and what the
%% stream held.
done(
    #client_call{ref = Ref, channel = Channel},
    #cstate{stream = Stream, message_sender = Sender} = State
) ->
    %% A FIN still held back when the call ends without its STATUS, as when
    %% the server reset its stream or the connection closed, is a reset.
    _ =
        case State of
            #cstate{fin_held = true} ->
                trevrpc_transport:reset_stream(
                    trevrpc_stream:transport(Stream), trevrpc_stream:id(Stream), ?CANCELLED
                );
            #cstate{} ->
                ok
        end,
    trevrpc_channel:stream_done(Channel, trevrpc_stream:id(Stream), trevrpc_stream:ref(Stream)),
    %% The message streams still being read or written, and their events
    %% among the calling process's messages, are over with the call.
    ok = trevrpc_message_stream_sender:stop(Sender),
    _ = trevrpc_stream:stop_message_streams(Stream),
    trevrpc_stream:flush_events(trevrpc_stream:ref(Stream)),
    erase({trevrpc_client, Ref}),
    ok.

deadline_status() ->
    trevrpc_status:new(deadline_exceeded, <<"deadline exceeded">>).

state(#client_call{ref = Ref, owner = Owner}) when Owner =:= self() ->
    case get({trevrpc_client, Ref}) of
        undefined -> erlang:error(call_finished);
        State -> State
    end;
state(#client_call{}) ->
    erlang:error(not_owner).

put_state(#client_call{ref = Ref}, State) ->
    put({trevrpc_client, Ref}, State),
    ok.
