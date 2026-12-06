%% What the message stream tests share: the signal that a sender waits for the
%% peer's stream credit, a reader of the streams a raw peer sends, which
%% returns their credit, and a stand-in for the erlang_quic connection of the
%% receiving side, which tells the test what the router and the reader do to
%% the streams, and a raw QUIC server for a channel to call, which sends what
%% the Erlang server never does.
-module(trevrpc_test_message_streams).

-export([trace_credit_requests/0, await_credit_request/0, stop_credit_requests/1]).
-export([read_streams/3, with_peer/3, request_and_rest/2]).
-export([conn/0, consumed/1, stopped/1, nothing_else/0]).

%% Tells the calling process, as the senders of message streams the processes
%% it starts, and the processes they start, ask for stream credit that the
%% peer has not granted, that they do (see
%% trevrpc_message_stream_sender:ask_credit/2).
-spec trace_credit_requests() -> {module(), atom(), arity()}.
trace_credit_requests() ->
    Ask = {trevrpc_message_stream_sender, ask_credit, 2},
    {module, _} = code:ensure_loaded(trevrpc_message_stream_sender),
    1 = erlang:trace_pattern(Ask, true, [local]),
    _ = erlang:trace(new_processes, true, [call, {tracer, self()}]),
    Ask.

-spec await_credit_request() -> ok.
await_credit_request() ->
    receive
        {trace, _Sender, call, {trevrpc_message_stream_sender, ask_credit, _}} -> ok
    after 10000 ->
        erlang:error(no_credit_request)
    end.

-spec stop_credit_requests({module(), atom(), arity()}) -> ok.
stop_credit_requests(Ask) ->
    _ = erlang:trace(new_processes, false, [call]),
    _ = erlang:trace_pattern(Ask, false, [local]),
    ok.

%% Reads the message streams that come on connection `Conn`, returning each
%% one's credit as it comes, until `Count` ended: what each carried, decoded
%% with frames of up to `MaxFrameSize` bytes.
-spec read_streams(pid(), non_neg_integer(), pos_integer()) -> [term()].
read_streams(Conn, Count, MaxFrameSize) ->
    read_streams(Conn, Count, MaxFrameSize, #{}, []).

read_streams(_Conn, Count, _MaxFrameSize, _Open, Done) when length(Done) =:= Count ->
    Done;
read_streams(Conn, Count, MaxFrameSize, Open, Done) ->
    receive
        {quic, Conn, {stream_data, Uni, Bin, Fin}} when Uni band 2 =/= 0 ->
            _ = quic:consume(Conn, Uni, byte_size(Bin)),
            Whole = <<(maps:get(Uni, Open, <<>>))/binary, Bin/binary>>,
            case Fin of
                true ->
                    Message = trevrpc_message_stream:decode(Whole, MaxFrameSize),
                    read_streams(Conn, Count, MaxFrameSize, maps:remove(Uni, Open), [
                        Message | Done
                    ]);
                false ->
                    read_streams(Conn, Count, MaxFrameSize, Open#{Uni => Whole}, Done)
            end
    after 10000 ->
        erlang:error({streams_stuck, Done})
    end.

%% Runs `Fun(Channel, ServerConnection)` against a raw QUIC server, whose
%% connection's events come to the calling process, with frames of up to
%% `MaxFrame` bytes. `ServerOptions` are for the server's QUIC listener; its
%% streams earn credit as the test consumes them.
-spec with_peer(pos_integer(), map(), fun((pid(), pid()) -> Result)) -> Result when
    Result :: term().
with_peer(MaxFrame, ServerOptions, Fun) ->
    {ok, _} = application:ensure_all_started(quic),
    logger:set_primary_config(level, none),
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    Self = self(),
    Name = list_to_atom(
        "trevrpc_message_stream_peer_" ++ integer_to_list(erlang:unique_integer([positive]))
    ),
    Opts = trevrpc_quic:transport_opts(MaxFrame, 64, 30000),
    {ok, _} = quic:start_server(
        Name,
        0,
        maps:merge(Opts, ServerOptions#{
            cert => Cert,
            key => Key,
            connection_handler => fun(Conn) ->
                %% The peer's streams earn credit as the test consumes them.
                ok = trevrpc_transport:hold_streams({quic, Conn}),
                Self ! {server_conn, Conn},
                {ok, Self}
            end
        })
    ),
    {ok, Port} = quic:get_server_port(Name),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        transport => quic,
        server_name => "localhost",
        cacerts => CaCerts,
        max_frame_size => MaxFrame
    }),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        Conn =
            receive
                {server_conn, ServerConn} -> ServerConn
            after 10000 -> erlang:error(no_server_connection)
            end,
        Fun(Channel, Conn)
    after
        trevrpc_channel:close(Channel),
        _ = quic:stop_server(Name),
        logger:set_primary_config(level, notice)
    end.

%% The call's REQUEST on the server's side, the stream it came on, and the
%% frames that came with the REQUEST.
-spec request_and_rest(pid(), pos_integer()) -> {non_neg_integer(), map(), [term()]}.
request_and_rest(Conn, MaxFrame) ->
    receive
        {quic, Conn, {stream_opened, _}} ->
            request_and_rest(Conn, MaxFrame);
        {quic, Conn, {stream_data, Id, Bin, _Fin}} ->
            {ok, [{request, Payload} | Rest], _} = trevrpc_frame:feed(
                Bin, trevrpc_frame:reader(MaxFrame)
            ),
            {ok, Request} = trevrpc_wire:decode_request(Payload),
            {Id, Request, Rest}
    after 10000 ->
        erlang:error(no_request)
    end.

%% A stand-in for a connection that answers the calls the receiving side
%% makes, telling the calling process of each: `{consume, Id, Bytes}`,
%% `{stop_sending, Id, Code}` and `{flow_control, Id}` (a stream in manual
%% flow control).
-spec conn() -> pid().
conn() ->
    flush_mailbox(),
    Test = self(),
    spawn_link(fun() -> conn_loop(Test) end).

%% Drops what an earlier test of the process left.
flush_mailbox() ->
    receive
        _ -> flush_mailbox()
    after 0 -> ok
    end.

conn_loop(Test) ->
    receive
        {'$gen_call', From, {consume, Id, Bytes}} ->
            Test ! {consume, Id, Bytes},
            gen:reply(From, ok);
        {'$gen_call', From, {stop_sending, Id, Code}} ->
            Test ! {stop_sending, Id, Code},
            gen:reply(From, ok);
        {'$gen_cast', {set_stream_flow_control, Id, {manual, 0}}} ->
            Test ! {flow_control, Id}
    end,
    conn_loop(Test).

%% The bytes of stream `Id` that were returned as credit so far.
-spec consumed(non_neg_integer()) -> non_neg_integer().
consumed(Id) ->
    receive
        {consume, Id, Bytes} -> Bytes + consumed(Id)
    after 0 -> 0
    end.

%% The code stream `Id` was stopped with, if it was.
-spec stopped(non_neg_integer()) -> non_neg_integer() | not_stopped.
stopped(Id) ->
    receive
        {stop_sending, Id, Code} -> Code
    after 0 -> not_stopped
    end.

%% Fails if the connection was asked to stop a stream, or to return credit
%% for it, and the test did not take that.
-spec nothing_else() -> ok.
nothing_else() ->
    receive
        {stop_sending, Id, Code} -> erlang:error({unexpected_stop, Id, Code});
        {consume, Id, Bytes} -> erlang:error({unexpected_consume, Id, Bytes})
    after 0 ->
        ok
    end.
