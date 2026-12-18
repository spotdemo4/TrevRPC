%% The connection stats a server call reads, for the tests of each
%% transport: a route that answers with them, and what they should hold.
-module(trevrpc_test_stats).

-include_lib("eunit/include/eunit.hrl").

-export([route/0, decode/1, check/2]).

%% A unary route that answers with the stats its call reads, encoded.
route() ->
    #{
        kind => unary,
        handler => fun(_Request, Call) ->
            {ok, term_to_binary(trevrpc_call:connection_stats(Call))}
        end
    }.

%% The stats a response of the route carries.
decode(Response) ->
    binary_to_term(Response).

%% Checks that `Stats`, read by a call over `Transport` on a loopback
%% connection, has exactly the fields the transport reports, and returns it.
check(Stats, Transport) ->
    ?assertEqual(Transport, maps:get(transport, Stats)),
    ?assertEqual(lists:sort([transport | known(Transport)]), lists:sort(maps:keys(Stats))),
    %% The server sent its handshake, through a window.
    _ = [
        ?assertMatch({Key, N} when N > 0, {Key, maps:get(Key, Stats)})
     || Key <- [congestion_window, packets_sent, bytes_sent],
        is_map_key(Key, Stats)
    ],
    Stats.

%% erlang_quic has every field; TCP_INFO has no latest RTT, and only Linux
%% has it.
known(Transport) when Transport =:= quic; Transport =:= http3; Transport =:= webtransport ->
    [
        smoothed_rtt,
        min_rtt,
        latest_rtt,
        rtt_variation,
        congestion_window,
        bytes_sent,
        packets_sent,
        bytes_lost,
        packets_lost
    ];
known(_TcpFallback) ->
    case os:type() of
        {unix, linux} ->
            [
                smoothed_rtt,
                min_rtt,
                rtt_variation,
                congestion_window,
                bytes_sent,
                packets_sent,
                bytes_lost,
                packets_lost
            ];
        _ ->
            []
    end.
