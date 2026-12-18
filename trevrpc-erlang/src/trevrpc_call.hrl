%% The state a server call keeps in its process, shared by
%% trevrpc_server_call, which runs the call, and trevrpc_call, the handler
%% API.

%% A call's response activity while it does not wait on its handler (see
%% trevrpc_server_conn:idle/3): the least signed 64-bit integer, which no
%% monotonic time in milliseconds reaches.
-define(BUSY, -16#8000000000000000).

%% What a handler holds: the call's immutable facts.
-record(call, {
    ref :: reference(),
    method :: binary(),
    kind :: trevrpc_wire:kind(),
    metadata :: trevrpc_metadata:metadata(),
    deadline :: trevrpc_stream:deadline(),
    %% The call process: the only one that can read and write the call.
    owner :: pid(),
    %% The route's codec: requests are decoded and responses encoded with
    %% it, or are binaries without one.
    codec :: trevrpc_codec:codec() | undefined,
    %% What checks the route's decoded requests, if anything; see
    %% trevrpc_validator.
    validate :: trevrpc_validator:validate() | undefined,
    %% What the server's authorizer and interceptors passed on to the
    %% handler; see trevrpc_server:authorizer().
    context = #{} :: map(),
    %% The client's address, if the transport knows it.
    peer :: {inet:ip_address(), inet:port_number()} | undefined,
    %% What the call travelled over.
    transport :: trevrpc:transport(),
    %% Whether the call runs from 0-RTT early data.
    early_data :: boolean(),
    %% Where the stats of the call's connection come from.
    stats :: trevrpc_connection_stats:source(),
    %% The latest priority the client gave the call, if any: the REQUEST's
    %% until a PRIORITY_UPDATE arrives, in atomics, since the process that
    %% reads a server-streaming call's request stream while its handler runs
    %% updates it too (see trevrpc_call:priority_cell/1).
    priority :: atomics:atomics_ref()
}).

%% What changes as the call runs, kept in the call process's dictionary
%% under {trevrpc_call, Ref}.
-record(call_state, {
    stream :: trevrpc_stream:stream(),
    max_frame_size :: pos_integer(),
    max_messages :: pos_integer() | infinity,
    %% The stream idle timeout: how long recv/1 waits for the next request
    %% message, and, through the connection, how long the handler may go
    %% without sending a response message, whose activity `activity` holds
    %% (see trevrpc_server_conn:idle/3), on a call that streams them.
    idle_timeout = infinity :: pos_integer() | infinity,
    activity :: atomics:atomics_ref() | undefined,
    received = 0 :: non_neg_integer(),
    headers_sent = false :: boolean(),
    messages_sent = false :: boolean(),
    trailers = #{} :: trevrpc_metadata:metadata(),
    %% The server's compression, the dictionary response messages are
    %% compressed with, and the ANSWER that goes out before the first
    %% response frame, while it waits.
    compression :: trevrpc_zstd:config(),
    response_dict = none :: non_neg_integer() | none,
    answer = [] :: iodata(),
    %% Request messages that arrived compressed with a dictionary, without
    %% one, with the request stream's context (field-compressed ones
    %% included), and field-compressed.
    dictionary_received = 0 :: non_neg_integer(),
    plain_received = 0 :: non_neg_integer(),
    stream_received = 0 :: non_neg_integer(),
    field_received = 0 :: non_neg_integer(),
    %% Stream compression and field compression: the request stream's
    %% receiver when the call decodes stream-compressed or field-compressed
    %% requests, and the response stream's sender when the client decodes
    %% either, which reserves memory with `reserve`.
    stream_decoder :: trevrpc_zstd_stream:decoder() | undefined,
    response_sender :: trevrpc_zstd_stream:sender() | undefined,
    reserve :: trevrpc_zstd_stream:account() | undefined,
    %% The request side ended: eof, or the status that ended it.
    request_end :: undefined | eof | {error, trevrpc_status:status()},
    %% The bytes of a call's single request message, once read.
    request_bytes = 0 :: non_neg_integer(),
    %% The datagrams the client announced with DATAGRAM_COUNT, once read.
    datagram_count :: non_neg_integer() | undefined,
    %% The message streams the client announced with STREAM_COUNT, once read.
    stream_count :: non_neg_integer() | undefined,
    %% Datagram messages: the call's flow while it reads request datagrams,
    %% whether the request side's datagrams ended, the messages of the
    %% datagram being read (each with the dictionary it used, or `raw`), how
    %% many request messages arrived as datagrams, and the sender of
    %% response datagrams when the route lets responses travel in them.
    datagram_flow :: pos_integer() | undefined,
    datagrams_ended = false :: boolean(),
    datagram_messages = [] :: [{binary(), non_neg_integer() | raw}],
    datagrams_received = 0 :: non_neg_integer(),
    datagram_sender :: trevrpc_datagram_sender:sender() | undefined,
    %% Message streams: whether the call reads the request message streams
    %% of its flow and has not ended them, how many request messages arrived
    %% on them, and the sender of the response message streams when the
    %% route and the client let responses travel on them.
    reads_streams = false :: boolean(),
    message_streams_received = 0 :: non_neg_integer(),
    message_sender :: trevrpc_message_stream_sender:sender() | undefined,
    %% The call's client priority, as in #call.priority, which a
    %% PRIORITY_UPDATE read from the request stream replaces.
    priority :: atomics:atomics_ref(),
    %% The process that reads the rest of a server-streaming call's request
    %% stream while its handler runs (see trevrpc_request_reader), once the
    %% call dispatched without the stream's end.
    request_reader :: pid() | undefined
}).
