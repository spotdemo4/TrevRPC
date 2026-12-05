%% What the message stream tests share: the signal that a sender waits for the
%% peer's stream credit, a reader of the streams a raw peer sends, which
%% returns their credit, and a stand-in for the erlang_quic connection of the
%% receiving side, which tells the test what the router and the reader do to
%% the streams.
-module(trevrpc_test_message_streams).

-export([trace_credit_requests/0, await_credit_request/0, stop_credit_requests/1]).
-export([read_streams/3]).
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

%% Reads the message streams that come on connection `Conn', returning each
%% one's credit as it comes, until `Count' ended: what each carried, decoded
%% with frames of up to `MaxFrameSize' bytes.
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

%% A stand-in for a connection that answers the calls the receiving side
%% makes, telling the calling process of each: `{consume, Id, Bytes}',
%% `{stop_sending, Id, Code}' and `{flow_control, Id}' (a stream in manual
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

%% The bytes of stream `Id' that were returned as credit so far.
-spec consumed(non_neg_integer()) -> non_neg_integer().
consumed(Id) ->
    receive
        {consume, Id, Bytes} -> Bytes + consumed(Id)
    after 0 -> 0
    end.

%% The code stream `Id' was stopped with, if it was.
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
