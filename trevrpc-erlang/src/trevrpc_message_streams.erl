%% The unidirectional streams a connection's peer opens, as the
%% process that receives the connection's events sees them (`trevrpc_server_conn`
%% on a server, `trevrpc_channel` on a client): the message streams of its
%% calls' flows.
%%
%% A message stream starts with its type and its call's flow ID (see `m:trevrpc_message_stream`), and which call it belongs to is known from the
%% flow alone. So this module reads only those first bytes of each stream,
%% and routes the stream, header included, to the process reading the call
%% as `{trevrpc_uni, Ref, {data, Id, Bytes, Fin}}` messages (with the time they
%% were routed, in `erlang:monotonic_time(microsecond)` units, as a fifth element
%% when the call reads when they arrived) and, if the peer
%% resets it, `{trevrpc_uni, Ref, {reset, Id}}`. The reader (`m:trevrpc_message_stream_reader`) parses the frames, checks them against the
%% call's limits and returns the credit of the bytes it read with
%% `trevrpc_transport:consume/3`, which is what holds a peer back while the
%% call does not read: the stream's bytes count against the connection's
%% flow control window from the moment it is routed.
%%
%% A stream that belongs to no call that reads message streams is stopped
%% (`STOP_SENDING`, code 1) and ignored: one of an unknown type, one that
%% ends before its flow ID, one on flow 0 or on a flow that is unknown, ended,
%% or has no message streams to read. The bytes that still arrive are
%% consumed and dropped. A server never holds a stream for a flow it has not
%% seen: the peer opens request message streams only after the call's ANSWER.
%%
%% The router also keeps the writers that wait for the peer's stream credit
%% (the senders of `m:trevrpc_message_stream_sender`). erlang_quic tells
%% the connection's owner `{streams_available, uni}` once per refusal
%% episode, not once per refused open, so two writers refused in one episode
%% share one event, which can come before either asks to be told. Each flow
%% therefore has an epoch in its credit (see `trevrpc_datagram_flows:uni_epoch/1`) that every such event raises: a writer
%% reads it before it opens a stream, and asks with it after a refusal, and is
%% answered at once if an event came since. Every event wakes every writer
%% that waits.
-module(trevrpc_message_streams).
-moduledoc false.

-export([new/0, handles/2, data/6, reset/3]).
-export([await_credit/5, cancel_credit/2, streams_available/2, credit_waiters/1]).
-export([discard/5]).

-export_type([router/0]).

-define(TYPE, 0).
-define(CANCELLED, 1).

%% What is known of a peer stream: the bytes of its header so far (at most
%% 16, with the type and the flow ID each a varint of up to 8 bytes), the
%% flow it was routed on, or that it is ignored.
-type state() :: {header, binary()} | {flow, pos_integer()} | ignored.

-record(router, {
    streams = #{} :: #{non_neg_integer() => state()},
    %% The writers waiting for stream credit, and the reference their
    %% stream's events carry.
    waiters = [] :: [{pid(), reference()}]
}).

-opaque router() :: #router{}.

-doc "A router that has seen no stream.".
-spec new() -> router().
new() ->
    #router{}.

-doc """
Whether stream `Id` of a connection is one the router routes: a
unidirectional stream of native QUIC or WebTransport. The IDs of other
transports' streams, HTTP/2's among them, mean nothing by that bit.
""".
-spec handles(non_neg_integer(), trevrpc_transport:t() | undefined) -> boolean().
handles(_Id, undefined) ->
    false;
handles(Id, Transport) ->
    Id band 2 =/= 0 andalso trevrpc_transport:uni_streams(Transport).

-doc """
The peer sent `Bin` on its unidirectional stream `Id`, finishing it
with `Fin`. `Flows` are the connection's flows.
""".
-spec data(
    trevrpc_transport:t(),
    non_neg_integer(),
    binary(),
    boolean(),
    trevrpc_datagram_flows:flows(),
    router()
) -> router().
data(Transport, Id, Bin, Fin, Flows, #router{streams = Streams} = Router) ->
    Router#router{streams = stream_data(Transport, Id, Bin, Fin, Flows, Streams)}.

stream_data(Transport, Id, Bin, Fin, Flows, Streams) ->
    case Streams of
        #{Id := {header, Buffered}} ->
            header(Transport, Id, <<Buffered/binary, Bin/binary>>, Fin, Flows, Streams);
        #{Id := {flow, Flow}} ->
            forward(Transport, Id, Flow, Bin, Fin, Flows, Streams);
        #{Id := ignored} ->
            drop(Transport, Id, Bin, Fin, Streams);
        #{} ->
            header(Transport, Id, Bin, Fin, Flows, Streams)
    end.

-doc """
The peer reset stream `Id`: the call of its flow, if it was routed,
hears that the stream is gone.
""".
-spec reset(non_neg_integer(), trevrpc_datagram_flows:flows(), router()) -> router().
reset(Id, Flows, #router{streams = Streams} = Router) ->
    _ =
        case Streams of
            #{Id := {flow, Flow}} ->
                case trevrpc_datagram_flows:message_streams(Flow, Flows) of
                    {ok, Pid, Ref, _Timed} -> Pid ! {trevrpc_uni, Ref, {reset, Id}};
                    error -> ok
                end;
            #{} ->
                ok
        end,
    Router#router{streams = maps:remove(Id, Streams)}.

%% The type, then the flow ID, once both arrived.
header(Transport, Id, Bin, Fin, Flows, Streams) ->
    case qmux_varint:decode(Bin) of
        more ->
            wait(Transport, Id, Bin, Fin, Streams);
        {?TYPE, Rest} ->
            case qmux_varint:decode(Rest) of
                more ->
                    wait(Transport, Id, Bin, Fin, Streams);
                {0, _} ->
                    ignore(Transport, Id, Bin, Fin, Streams);
                {Flow, _} ->
                    routed(Transport, Id, Flow, Bin, Fin, Flows, Streams)
            end;
        {_Unknown, _} ->
            ignore(Transport, Id, Bin, Fin, Streams)
    end.

%% A header that is not whole yet stays here; a stream that ends before it
%% is whole belongs to no call.
wait(Transport, Id, Bin, true, Streams) ->
    ignore(Transport, Id, Bin, true, Streams);
wait(_Transport, Id, Bin, false, Streams) ->
    Streams#{Id => {header, Bin}}.

routed(Transport, Id, Flow, Bin, Fin, Flows, Streams) ->
    case trevrpc_datagram_flows:message_streams(Flow, Flows) of
        {ok, _Pid, _Ref, _Timed} ->
            %% From now on its unread bytes count against the connection's
            %% window too, as the call that reads it returns them.
            ok = trevrpc_transport:manual_flow_control(Transport, Id),
            forward(Transport, Id, Flow, Bin, Fin, Flows, Streams);
        error ->
            ignore(Transport, Id, Bin, Fin, Streams)
    end.

%% Hands the stream's bytes to the call of its flow, which may have ended
%% since the stream started.
forward(Transport, Id, Flow, Bin, Fin, Flows, Streams) ->
    case trevrpc_datagram_flows:message_streams(Flow, Flows) of
        {ok, Pid, Ref, Timed} ->
            Pid ! {trevrpc_uni, Ref, uni_data(Id, Bin, Fin, Timed)},
            case Fin of
                true -> maps:remove(Id, Streams);
                false -> Streams#{Id => {flow, Flow}}
            end;
        error ->
            ignore(Transport, Id, Bin, Fin, Streams)
    end.

%% The event of a stream's bytes, with the time they were routed if the call
%% reads when they arrived.
uni_data(Id, Bin, Fin, false) -> {data, Id, Bin, Fin};
uni_data(Id, Bin, Fin, true) -> {data, Id, Bin, Fin, erlang:monotonic_time(microsecond)}.

%% A stream of no call: dropped and stopped.
ignore(Transport, Id, Bin, Fin, Streams) ->
    track(Id, discard(Transport, Id, Bin, Fin, false), Streams).

%% More bytes of a stream that is ignored.
drop(Transport, Id, Bin, Fin, Streams) ->
    track(Id, discard(Transport, Id, Bin, Fin, true), Streams).

track(Id, true, Streams) -> Streams#{Id => ignored};
track(Id, false, Streams) -> maps:remove(Id, Streams).

-doc """
Drops `Bin`, the bytes of stream `Id` that nothing reads, returning
their credit, and stops the stream unless it ended or `Stopped` says it was
stopped already. The result says whether the stream is stopped and goes
on: `false` once it ended.
""".
-spec discard(trevrpc_transport:t(), non_neg_integer(), binary(), boolean(), boolean()) ->
    boolean().
discard(Transport, Id, Bin, Fin, Stopped) ->
    _ = trevrpc_transport:consume(Transport, Id, byte_size(Bin)),
    case {Fin, Stopped} of
        {true, _} ->
            false;
        {false, true} ->
            true;
        {false, false} ->
            _ = trevrpc_transport:stop_sending(Transport, Id, ?CANCELLED),
            true
    end.

%%% Stream credit

-doc """
The writer `Pid` waits for stream credit on the call whose stream
routes events with `Ref` and whose credit is `Credit`, after a refusal
that came when the flow's epoch was `Epoch`: it hears
`{trevrpc_stream, Ref, uni_credit}` once the peer granted credit, at once
if it did since.
""".
-spec await_credit(pid(), reference(), trevrpc_datagram_flows:credit(), integer(), router()) ->
    router().
await_credit(Pid, Ref, Credit, Epoch, #router{waiters = Waiters} = Router) ->
    case trevrpc_datagram_flows:uni_epoch(Credit) > Epoch of
        true ->
            Pid ! {trevrpc_stream, Ref, uni_credit},
            Router;
        false ->
            Router#router{waiters = [{Pid, Ref} | Waiters]}
    end.

-doc "The writer `Pid` stopped waiting.".
-spec cancel_credit(pid(), router()) -> router().
cancel_credit(Pid, #router{waiters = Waiters} = Router) ->
    Router#router{waiters = [Waiter || {Waiting, _} = Waiter <- Waiters, Waiting =/= Pid]}.

-doc """
The connection told its owner the peer granted stream credit: the
epoch of every flow rises, and the writers that wait hear of it.
""".
-spec streams_available(trevrpc_datagram_flows:flows(), router()) -> router().
streams_available(Flows, #router{waiters = Waiters} = Router) ->
    ok = trevrpc_datagram_flows:raise_uni_epoch(Flows),
    _ = [Pid ! {trevrpc_stream, Ref, uni_credit} || {Pid, Ref} <- Waiters],
    Router#router{waiters = []}.

-doc "The writers that wait.".
-spec credit_waiters(router()) -> [{pid(), reference()}].
credit_waiters(#router{waiters = Waiters}) ->
    Waiters.
