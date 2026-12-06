-module(trevrpc_connection_stats_tests).

-include_lib("eunit/include/eunit.hrl").

%% A `struct tcp_info` of `Len` bytes whose fields read hold the values
%% below, in native byte order.
tcp_info(Len) ->
    Fields = #{
        16 => {32, 1448},
        68 => {32, 250},
        72 => {32, 125},
        80 => {32, 10},
        100 => {32, 3},
        136 => {32, 42},
        148 => {32, 90},
        200 => {64, 65536},
        208 => {64, 4344}
    },
    Info = lists:foldl(
        fun(Offset, Acc) ->
            {Bits, Value} = maps:get(Offset, Fields),
            Size = Bits div 8,
            <<Before:Offset/binary, _:Size/binary, After/binary>> = Acc,
            <<Before/binary, Value:Bits/native-unsigned, After/binary>>
        end,
        <<0:(232 * 8)>>,
        lists:sort(maps:keys(Fields))
    ),
    binary:part(Info, 0, Len).

parse_test_() ->
    [
        {"every field of a kernel that has them", fun() ->
            ?assertEqual(
                #{
                    transport => qmux,
                    smoothed_rtt => 250,
                    rtt_variation => 125,
                    min_rtt => 90,
                    congestion_window => 14480,
                    bytes_sent => 65536,
                    packets_sent => 42,
                    bytes_lost => 4344,
                    packets_lost => 3
                },
                trevrpc_connection_stats:parse_tcp_info(tcp_info(216), #{transport => qmux})
            )
        end},
        {"what an older kernel's shorter struct has", fun() ->
            %% Linux 4.2 to 4.5: segments out, but no minimum RTT or bytes.
            ?assertEqual(
                #{
                    transport => http2,
                    smoothed_rtt => 250,
                    rtt_variation => 125,
                    congestion_window => 14480,
                    packets_sent => 42,
                    packets_lost => 3
                },
                trevrpc_connection_stats:parse_tcp_info(tcp_info(144), #{transport => http2})
            )
        end},
        {"nothing from nothing", fun() ->
            ?assertEqual(
                #{transport => qmux},
                trevrpc_connection_stats:parse_tcp_info(<<>>, #{transport => qmux})
            )
        end}
    ].

read_test_() ->
    [
        {"a call without a connection reports its transport", fun() ->
            ?assertEqual(#{transport => http2}, trevrpc_connection_stats:read(undefined, http2))
        end},
        {"a QUIC connection that is gone reports nothing", fun() ->
            {Gone, Monitor} = spawn_monitor(fun() -> ok end),
            receive
                {'DOWN', Monitor, process, Gone, _} -> ok
            end,
            ?assertEqual(#{transport => quic}, trevrpc_connection_stats:read({quic, Gone}, quic))
        end},
        {"a TCP socket's stats grow with what it sends, until it closes", fun tcp/0}
    ].

tcp() ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listen),
    {ok, Client} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}]),
    {ok, Server} = gen_tcp:accept(Listen),
    Send = fun(Bytes) ->
        ok = gen_tcp:send(Server, Bytes),
        {ok, _} = gen_tcp:recv(Client, byte_size(Bytes), 5000)
    end,
    Send(<<"hello">>),
    %% Read by another process than the socket's owner, as a call is.
    Read = fun() ->
        Self = self(),
        spawn(fun() -> Self ! {stats, trevrpc_connection_stats:read({tcp, Server}, qmux)} end),
        receive
            {stats, Stats} -> Stats
        end
    end,
    First = trevrpc_test_stats:check(Read(), qmux),
    case os:type() of
        {unix, linux} ->
            ?assert(maps:get(bytes_sent, First) >= 5),
            Send(binary:copy(<<0>>, 1000)),
            Second = Read(),
            ?assert(maps:get(bytes_sent, Second) >= maps:get(bytes_sent, First) + 1000),
            ?assert(maps:get(packets_sent, Second) > maps:get(packets_sent, First));
        _ ->
            ok
    end,
    ok = gen_tcp:close(Server),
    ?assertEqual(#{transport => qmux}, Read()),
    ok = gen_tcp:close(Client),
    ok = gen_tcp:close(Listen).
