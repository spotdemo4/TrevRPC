-module(trevrpc_send_queue_tests).

%% A call's response is not held up by another call that keeps the QUIC
%% connection's send queue full (#1209).
%%
%% erlang_quic refuses a write that would take a connection's send queue
%% past its ceiling, and the writer waits until the queue has fallen to
%% half. A bulk call whose client does not read it fills the queue until
%% the server is refused, and nothing then drains it. trevrpc_quic 3.4.3
%% keeps the queue's last MiB for streams with little waiting, so a 64 KiB
%% response on another call still goes out; before, it waited for a drain
%% that never came.

-include_lib("eunit/include/eunit.hrl").

-define(BULK, <<"/test.SendQueue/Bulk">>).
-define(ECHO, <<"/test.SendQueue/Echo">>).
-define(CHUNK, 16384).
-define(WAIT, 60000).

send_queue_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {"a response goes out while another call keeps the send queue full",
                {timeout, 120, fun() -> admitted_beside_full_queue(Env) end}}
        ]
    end}.

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        cert => Cert,
        key => Key,
        tcp => false,
        routes => #{
            ?BULK => #{kind => server_streaming, handler => fun bulk/2},
            ?ECHO => #{kind => unary, handler => fun echo/2}
        }
    }),
    {ok, Port} = trevrpc_server:port(Server),
    %% One connection, so that both calls share its send queue.
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        transport => quic,
        server_name => "localhost",
        cacerts => CaCerts,
        max_quic_connections => 1
    }),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    #{server => Server, channel => Channel}.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

%% Sends 16 KiB messages until the call ends.
bulk(_Request, Call) ->
    bulk_loop(Call, binary:copy(<<"b">>, ?CHUNK)).

bulk_loop(Call, Chunk) ->
    case trevrpc_call:send(Call, Chunk) of
        ok -> bulk_loop(Call, Chunk);
        _ -> ok
    end.

echo(Request, _Call) ->
    {ok, Request}.

%% The client never reads the bulk call, so the server's messages wait in
%% the connection's send queue, past the stream's flow-control window, until
%% the connection refuses one: a call trace of trevrpc_stream's wait for
%% send_ready tells when. The echo's 64 KiB response must then still go out.
admitted_beside_full_queue(#{channel := Channel}) ->
    Refused = {trevrpc_stream, wait_send_ready, 5},
    {module, _} = code:ensure_loaded(trevrpc_stream),
    1 = erlang:trace_pattern(Refused, true, [local]),
    _ = erlang:trace(new_processes, true, [call, {tracer, self()}]),
    try
        {ok, Bulk} = trevrpc_client:server_stream(Channel, ?BULK, <<>>, #{}),
        receive
            {trace, _, call, {trevrpc_stream, wait_send_ready, _}} -> ok
        after ?WAIT -> erlang:error(send_queue_never_full)
        end,
        Message = binary:copy(<<"e">>, 65536),
        ?assertMatch(
            {ok, Message, _}, trevrpc_client:unary(Channel, ?ECHO, Message, #{timeout => 10000})
        ),
        _ = trevrpc_client:cancel(Bulk)
    after
        _ = erlang:trace(new_processes, false, [call]),
        _ = erlang:trace_pattern(Refused, false, [local]),
        flush_traces()
    end.

flush_traces() ->
    receive
        {trace, _, call, _} -> flush_traces()
    after 0 -> ok
    end.
