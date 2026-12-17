-module(trevrpc_bench_baseline_chatterbox_tests).
-moduledoc """
The regression test of chatterbox-rollback.patch: a send that overdraws the
connection's send window rolls the stream back to its body queued once.
""".

-include_lib("eunit/include/eunit.hrl").

%% Concurrent senders overdraw the connection's send window, and a send that
%% finds it overdrawn rolls its stream back; with the window already
%% negative, one send in this process does the same.
rollback_queues_the_body_once_test() ->
    Streams = chatterbox_h2_stream_set:new(client, {gen_tcp, undefined}, undefined, [], false),
    {_Pid, Id, _} = chatterbox_h2_stream_set:new_stream(next, self(), undefined, [], Streams),
    chatterbox_h2_stream_set:set_socket_send_window_size(-1, Streams),
    ok = chatterbox_h2_connection:send_body(Streams, Id, <<"body">>, [{send_end_stream, false}]),
    ?assertEqual(
        <<"body">>,
        chatterbox_h2_stream_set:queued_data(chatterbox_h2_stream_set:get(Id, Streams))
    ),
    ?assertEqual(-1, chatterbox_h2_stream_set:socket_send_window_size(Streams)).
