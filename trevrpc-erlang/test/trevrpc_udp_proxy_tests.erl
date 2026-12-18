%% The datagram filter of `trusted_udp_proxies` on its own.
-module(trevrpc_udp_proxy_tests).

-include_lib("eunit/include/eunit.hrl").

-export([log/2]).

-define(PROXY, {{10, 0, 0, 7}, 4433}).
-define(CLIENT, {{192, 0, 2, 1}, 51234}).

%% A version 2 header, `Family` 16#12 being UDP over IPv4 and 16#22 UDP over
%% IPv6.
header(Command, Family, Block) ->
    <<"\r\n\r\n\0\r\nQUIT\n", 2:4, Command:4, Family, (byte_size(Block)):16, Block/binary>>.

v4(Client, Port) ->
    {A, B, C, D} = Client,
    header(1, 16#12, <<A, B, C, D, 10, 0, 0, 1, Port:16, 443:16>>).

setup() ->
    Clients = trevrpc_udp_proxy:new(),
    {ok, Trusted} = trevrpc_proxy_protocol:prefixes([<<"10.0.0.0/8">>]),
    {Clients, trevrpc_udp_proxy:filter(Clients, Trusted)}.

%% The header goes, the datagram that follows it stays, and the address
%% the datagram came from now stands for the client.
strips_the_header_test() ->
    {Clients, Filter} = setup(),
    Datagram = <<"initial packet">>,
    ?assertEqual(
        {ok, Datagram}, Filter(?PROXY, <<(v4({192, 0, 2, 1}, 51234))/binary, Datagram/binary>>)
    ),
    ?assertEqual(?CLIENT, trevrpc_udp_proxy:client(Clients, ?PROXY)),
    %% Another address of the proxy has no client of its own yet.
    Other = {{10, 0, 0, 7}, 4434},
    ?assertEqual(Other, trevrpc_udp_proxy:client(Clients, Other)).

names_an_ipv6_client_test() ->
    {Clients, Filter} = setup(),
    Block = <<16#2001:16, 16#db8:16, 0:80, 7:16, 0:128, 50000:16, 443:16>>,
    ?assertEqual({ok, <<"quic">>}, Filter(?PROXY, <<(header(1, 16#22, Block))/binary, "quic">>)),
    ?assertEqual(
        {{16#2001, 16#db8, 0, 0, 0, 0, 0, 7}, 50000}, trevrpc_udp_proxy:client(Clients, ?PROXY)
    ).

%% Each datagram names its client again, so a proxy address that moves to
%% another client, or to none, is followed.
follows_the_latest_header_test() ->
    {Clients, Filter} = setup(),
    {ok, <<"a">>} = Filter(?PROXY, <<(v4({192, 0, 2, 1}, 1000))/binary, "a">>),
    ?assertEqual({{192, 0, 2, 1}, 1000}, trevrpc_udp_proxy:client(Clients, ?PROXY)),
    {ok, <<"b">>} = Filter(?PROXY, <<(v4({192, 0, 2, 2}, 2000))/binary, "b">>),
    ?assertEqual({{192, 0, 2, 2}, 2000}, trevrpc_udp_proxy:client(Clients, ?PROXY)),
    {ok, <<"c">>} = Filter(?PROXY, <<(header(0, 0, <<>>))/binary, "c">>),
    ?assertEqual(?PROXY, trevrpc_udp_proxy:client(Clients, ?PROXY)).

%% A LOCAL header, and one for another address family, leave the proxy's
%% own address.
local_headers_leave_the_proxy_test() ->
    {Clients, Filter} = setup(),
    ?assertEqual({ok, <<"quic">>}, Filter(?PROXY, <<(header(0, 0, <<>>))/binary, "quic">>)),
    ?assertEqual(?PROXY, trevrpc_udp_proxy:client(Clients, ?PROXY)),
    Unix = header(1, 16#31, binary:copy(<<0>>, 216)),
    ?assertEqual({ok, <<"quic">>}, Filter(?PROXY, <<Unix/binary, "quic">>)),
    ?assertEqual(?PROXY, trevrpc_udp_proxy:client(Clients, ?PROXY)),
    %% The TCP address family, on a datagram.
    Stream = header(1, 16#11, <<192, 0, 2, 1, 10, 0, 0, 1, 51234:16, 443:16>>),
    ?assertEqual({ok, <<"quic">>}, Filter(?PROXY, <<Stream/binary, "quic">>)),
    ?assertEqual(?PROXY, trevrpc_udp_proxy:client(Clients, ?PROXY)).

%% A datagram with nothing after its header, as health checks send, is
%% dropped, and nothing is kept for it, not even for an address the table
%% has no room for.
header_only_is_dropped_test() ->
    {Clients, Filter} = setup(),
    ?assertEqual(drop, Filter(?PROXY, v4({192, 0, 2, 1}, 51234))),
    ?assertEqual([], ets:tab2list(Clients)),
    ?assertEqual(?PROXY, trevrpc_udp_proxy:client(Clients, ?PROXY)),
    %% It does not replace the client of an address that has one.
    {ok, <<"a">>} = Filter(?PROXY, <<(v4({192, 0, 2, 2}, 2000))/binary, "a">>),
    ?assertEqual(drop, Filter(?PROXY, v4({192, 0, 2, 1}, 51234))),
    ?assertEqual({{192, 0, 2, 2}, 2000}, trevrpc_udp_proxy:client(Clients, ?PROXY)).

%% The table goes with the server's process, which erlang_quic's listeners
%% may outlive for a moment: their datagrams from trusted sources are dropped
%% and the others pass, with nothing raised.
gone_table_drops_test() ->
    {Clients, Filter} = setup(),
    true = ets:delete(Clients),
    ?assertEqual(drop, Filter(?PROXY, <<(v4({192, 0, 2, 1}, 51234))/binary, "quic">>)),
    ?assertEqual({ok, <<"quic">>}, Filter({{192, 0, 2, 99}, 5000}, <<"quic">>)),
    ?assertEqual(?PROXY, trevrpc_udp_proxy:client(Clients, ?PROXY)).

%% Datagrams from anywhere else are never read for a header: they pass
%% as they are, and a header in one claims nothing.
untrusted_sources_pass_unread_test() ->
    {Clients, Filter} = setup(),
    Outside = {{192, 0, 2, 99}, 5000},
    Datagram = <<(v4({198, 51, 100, 1}, 9))/binary, "quic">>,
    ?assertEqual({ok, Datagram}, Filter(Outside, Datagram)),
    ?assertEqual({ok, <<"quic">>}, Filter(Outside, <<"quic">>)),
    ?assertEqual(Outside, trevrpc_udp_proxy:client(Clients, Outside)).

%% A trusted source's datagram has to begin with a valid header.
invalid_headers_are_dropped_test_() ->
    Valid = v4({192, 0, 2, 1}, 51234),
    Version1 = <<"PROXY TCP4 192.0.2.1 10.0.0.1 51234 443\r\n">>,
    Short = <<Valid:6/binary>>,
    Cases = [
        {"no header", <<"quic packet">>},
        {"an empty datagram", <<>>},
        {"a version 1 header", <<Version1/binary, "quic">>},
        {"a truncated header", Short},
        {"a version 3 header", <<"\r\n\r\n\0\r\nQUIT\n", 3:4, 1:4, 16#12, 0:16, "quic">>},
        {"an address block too short", <<(header(1, 16#12, <<192, 0, 2, 1>>))/binary, "quic">>}
    ],
    [
        {Name, fun() ->
            {Clients, Filter} = setup(),
            ?assertEqual(drop, Filter(?PROXY, Datagram)),
            ?assertEqual(?PROXY, trevrpc_udp_proxy:client(Clients, ?PROXY))
        end}
     || {Name, Datagram} <- Cases
    ].

%% An address in use stays, and one that went quiet is forgotten.
sweep_forgets_quiet_addresses_test() ->
    {Clients, Filter} = setup(),
    Quiet = {{10, 0, 0, 8}, 4433},
    {ok, <<"a">>} = Filter(?PROXY, <<(v4({192, 0, 2, 1}, 1000))/binary, "a">>),
    {ok, <<"b">>} = Filter(Quiet, <<(v4({192, 0, 2, 2}, 2000))/binary, "b">>),
    Old = erlang:monotonic_time(second) - 61,
    true = ets:insert(Clients, {Quiet, {{192, 0, 2, 2}, 2000}, Old}),
    ok = trevrpc_udp_proxy:sweep(Clients),
    ?assertEqual({{192, 0, 2, 1}, 1000}, trevrpc_udp_proxy:client(Clients, ?PROXY)),
    ?assertEqual(Quiet, trevrpc_udp_proxy:client(Clients, Quiet)),
    ?assertEqual(1, ets:info(Clients, size)).

%% A datagram from a further address is dropped once the table is full,
%% while the addresses in it go on being served.
addresses_are_bounded_test() ->
    {Clients, Filter} = setup(),
    {ok, <<"a">>} = Filter(?PROXY, <<(v4({192, 0, 2, 1}, 1000))/binary, "a">>),
    Now = erlang:monotonic_time(second),
    true = ets:insert(Clients, [
        {{{10, A, B, C}, 1}, ?CLIENT, Now}
     || A <- lists:seq(1, 4), B <- lists:seq(0, 255), C <- lists:seq(0, 255)
    ]),
    ?assert(ets:info(Clients, size) >= 262144),
    Datagram = <<(v4({192, 0, 2, 3}, 3000))/binary, "c">>,
    ?assertEqual(drop, Filter({{10, 0, 0, 200}, 7}, Datagram)),
    ?assertEqual({{10, 0, 0, 200}, 7}, trevrpc_udp_proxy:client(Clients, {{10, 0, 0, 200}, 7})),
    ?assertEqual({ok, <<"c">>}, Filter(?PROXY, Datagram)),
    ?assertEqual({{192, 0, 2, 3}, 3000}, trevrpc_udp_proxy:client(Clients, ?PROXY)).

%% Dropped datagrams are logged as `proxy_header_failed`, a warning, at
%% most once every 10 seconds however many there are.
reports_drops_once_test() ->
    {_Clients, Filter} = setup(),
    Self = self(),
    Primary = logger:get_primary_config(),
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        config => Self,
        level => all,
        filters => [{trevrpc, {fun logger_filters:domain/2, {log, sub, [trevrpc]}}}],
        filter_default => stop
    }),
    ok = logger:set_primary_config(level, all),
    try
        _ = [drop = Filter(?PROXY, <<"not a header">>) || _ <- lists:seq(1, 20)],
        receive
            {report, #{phase := proxy_header_failed} = Report, Level} ->
                ?assertEqual(warning, Level),
                ?assertMatch(#{reason := invalid_header, dropped := 1}, Report),
                ?assertEqual(<<"10.0.0.7:4433">>, maps:get(peer, Report))
        after 5000 -> error(no_report)
        end,
        %% The filter ran in this process, so every report it made has been
        %% delivered to the handler, and to this mailbox, by now.
        receive
            {report, _, _} -> error(reported_again)
        after 0 -> ok
        end
    after
        ok = logger:remove_handler(?MODULE),
        ok = logger:set_primary_config(Primary)
    end.

log(#{level := Level, msg := {report, Report}}, #{config := Pid}) ->
    Pid ! {report, Report, Level};
log(_Event, _Config) ->
    ok.
