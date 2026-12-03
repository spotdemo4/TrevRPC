%% PROXY protocol headers (trevrpc_proxy_protocol): parsing both versions,
%% trusted networks, and reading a header off a socket without the bytes
%% that follow it. The cases mirror the Go runtime's proxy_protocol_test.go.
-module(trevrpc_proxy_protocol_tests).

-include_lib("eunit/include/eunit.hrl").

-define(SIGNATURE, "\r\n\r\n\0\r\nQUIT\n").

%%% Version 1

v1_test_() ->
    [
        ?_assertEqual(
            {ok, {{192, 0, 2, 1}, 51234}},
            trevrpc_proxy_protocol:parse_v1(<<"PROXY TCP4 192.0.2.1 198.51.100.2 51234 443\r\n">>)
        ),
        ?_assertEqual(
            {ok, {{16#2001, 16#db8, 0, 0, 0, 0, 0, 1}, 1}},
            trevrpc_proxy_protocol:parse_v1(<<"PROXY TCP6 2001:db8::1 2001:db8::2 1 65535\r\n">>)
        ),
        %% IPv4-mapped IPv6 addresses are reported as IPv4.
        ?_assertEqual(
            {ok, {{192, 0, 2, 1}, 0}},
            trevrpc_proxy_protocol:parse_v1(<<"PROXY TCP6 ::ffff:192.0.2.1 ::1 0 443\r\n">>)
        ),
        ?_assertEqual({ok, local}, trevrpc_proxy_protocol:parse_v1(<<"PROXY UNKNOWN\r\n">>)),
        ?_assertEqual(
            {ok, local},
            trevrpc_proxy_protocol:parse_v1(<<"PROXY UNKNOWN ffff:: ffff:: 1 2\r\n">>)
        ),
        ?_assertEqual(
            {ok, {{16#ffff, 16#ffff, 16#ffff, 16#ffff, 16#ffff, 16#ffff, 16#ffff, 16#ffff}, 65535}},
            trevrpc_proxy_protocol:parse_v1(
                <<"PROXY TCP6 ", (max_ipv6())/binary, " ", (max_ipv6())/binary, " 65535 65535\r\n">>
            )
        ),
        %% The longest header, 107 bytes.
        ?_assertEqual({ok, local}, trevrpc_proxy_protocol:parse_v1(longest_v1()))
    ] ++
        [
            {Name, ?_assertEqual(error, trevrpc_proxy_protocol:parse_v1(Line))}
         || {Name, Line} <- [
                {"no CRLF", <<"PROXY TCP4 192.0.2.1 198.51.100.2 51234 443\n">>},
                {"too long", <<"PROXY UNKNOWN ", (binary:copy(<<"x">>, 92))/binary, "\r\n">>},
                {"one byte too long", <<" ", (longest_v1())/binary>>},
                {"missing field", <<"PROXY TCP4 192.0.2.1 198.51.100.2 51234\r\n">>},
                {"extra field", <<"PROXY TCP4 192.0.2.1 198.51.100.2 51234 443 1\r\n">>},
                {"double space", <<"PROXY TCP4  192.0.2.1 198.51.100.2 51234 443\r\n">>},
                {"another protocol", <<"PROXY UDP4 192.0.2.1 198.51.100.2 51234 443\r\n">>},
                {"IPv6 for TCP4", <<"PROXY TCP4 2001:db8::1 2001:db8::2 1 2\r\n">>},
                {"IPv4 for TCP6", <<"PROXY TCP6 192.0.2.1 198.51.100.2 1 2\r\n">>},
                {"mixed families", <<"PROXY TCP6 2001:db8::1 192.0.2.1 1 2\r\n">>},
                {"a zone", <<"PROXY TCP6 fe80::1%eth0 fe80::2 1 2\r\n">>},
                {"leading zero port", <<"PROXY TCP4 192.0.2.1 198.51.100.2 051234 443\r\n">>},
                {"signed port", <<"PROXY TCP4 192.0.2.1 198.51.100.2 +1 443\r\n">>},
                {"port too large", <<"PROXY TCP4 192.0.2.1 198.51.100.2 65536 443\r\n">>},
                {"short address", <<"PROXY TCP4 192.0.2 198.51.100.2 1 443\r\n">>}
            ]
        ].

max_ipv6() ->
    <<"ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff">>.

longest_v1() ->
    <<"PROXY UNKNOWN ", (max_ipv6())/binary, " ", (max_ipv6())/binary, " 65535 65535\r\n">>.

%%% Version 2

v2(Command, Family, Block) ->
    <<?SIGNATURE, 2:4, Command:4, Family, (byte_size(Block)):16, Block/binary>>.

v2_test_() ->
    V4 = <<192, 0, 2, 1, 198, 51, 100, 2, 51234:16, 443:16>>,
    V6 = <<16#2001:16, 16#db8:16, 0:80, 1:16, 0:128, 443:16, 443:16>>,
    Tlv = <<16#04, 2:16, "ab">>,
    [
        ?_assertEqual(
            {ok, {{192, 0, 2, 1}, 51234}, <<"rest">>},
            trevrpc_proxy_protocol:parse_v2(<<(v2(1, 16#11, V4))/binary, "rest">>, stream)
        ),
        ?_assertEqual(
            {ok, {{16#2001, 16#db8, 0, 0, 0, 0, 0, 1}, 443}, <<>>},
            trevrpc_proxy_protocol:parse_v2(v2(1, 16#21, V6), stream)
        ),
        %% Extensions after the addresses are skipped.
        ?_assertEqual(
            {ok, {{192, 0, 2, 1}, 51234}, <<>>},
            trevrpc_proxy_protocol:parse_v2(v2(1, 16#11, <<V4/binary, Tlv/binary>>), stream)
        ),
        %% UDP's family over UDP.
        ?_assertEqual(
            {ok, {{192, 0, 2, 1}, 51234}, <<>>},
            trevrpc_proxy_protocol:parse_v2(v2(1, 16#12, V4), dgram)
        ),
        %% LOCAL, an unspecified or Unix family, or the other transport's,
        %% name no client.
        ?_assertEqual({ok, local, <<>>}, trevrpc_proxy_protocol:parse_v2(v2(0, 16#11, V4), stream)),
        ?_assertEqual({ok, local, <<>>}, trevrpc_proxy_protocol:parse_v2(v2(0, 0, <<>>), stream)),
        ?_assertEqual({ok, local, <<>>}, trevrpc_proxy_protocol:parse_v2(v2(1, 0, <<>>), stream)),
        ?_assertEqual(
            {ok, local, <<>>}, trevrpc_proxy_protocol:parse_v2(v2(1, 16#31, <<0:1728>>), stream)
        ),
        ?_assertEqual({ok, local, <<>>}, trevrpc_proxy_protocol:parse_v2(v2(1, 16#12, V4), stream))
    ] ++
        [
            {Name, ?_assertEqual(error, trevrpc_proxy_protocol:parse_v2(Header, stream))}
         || {Name, Header} <- [
                {"short IPv4 block", v2(1, 16#11, binary:part(V4, 0, 11))},
                {"short IPv6 block", v2(1, 16#21, V4)},
                {"version 1 in a binary header", <<?SIGNATURE, 16#11, 16#11, 12:16, V4/binary>>},
                {"unknown command", v2(2, 16#11, V4)},
                {"truncated", binary:part(v2(1, 16#11, V4), 0, 20)},
                {"wrong signature", <<"\r\n\r\n\0\r\nQUIX\n", 16#21, 16#11, 12:16, V4/binary>>}
            ]
        ].

%%% Trusted networks

prefixes_test_() ->
    {ok, Trusted} = trevrpc_proxy_protocol:prefixes([
        <<"10.0.0.0/8">>,
        "192.0.2.1/32",
        {{16#2001, 16#db8, 0, 0, 0, 0, 0, 0}, 32},
        %% An IPv4 network written as an IPv4-mapped IPv6 one, unmasked.
        <<"::ffff:198.51.100.7/120">>
    ]),
    [
        ?_assert(trevrpc_proxy_protocol:trusted(Trusted, {10, 1, 2, 3})),
        ?_assert(trevrpc_proxy_protocol:trusted(Trusted, {192, 0, 2, 1})),
        ?_assertNot(trevrpc_proxy_protocol:trusted(Trusted, {192, 0, 2, 2})),
        ?_assert(trevrpc_proxy_protocol:trusted(Trusted, {16#2001, 16#db8, 1, 0, 0, 0, 0, 1})),
        ?_assertNot(trevrpc_proxy_protocol:trusted(Trusted, {16#2001, 16#db9, 0, 0, 0, 0, 0, 1})),
        ?_assert(trevrpc_proxy_protocol:trusted(Trusted, {198, 51, 100, 200})),
        ?_assertNot(trevrpc_proxy_protocol:trusted(Trusted, {198, 51, 101, 1})),
        %% A dual-stack socket reports IPv4 peers as IPv4-mapped IPv6.
        ?_assert(trevrpc_proxy_protocol:trusted(Trusted, {0, 0, 0, 0, 0, 16#ffff, 16#0a00, 1})),
        ?_assertNot(trevrpc_proxy_protocol:trusted(Trusted, {11, 0, 0, 1})),
        ?_assertNot(trevrpc_proxy_protocol:trusted([], {10, 0, 0, 1})),
        ?_assertMatch({ok, _}, trevrpc_proxy_protocol:prefixes(["0.0.0.0/0", "::/0"])),
        ?_assertEqual({ok, []}, trevrpc_proxy_protocol:prefixes([]))
    ] ++
        [
            {
                lists:flatten(io_lib:format("~p", [Prefixes])),
                ?_assertEqual(error, trevrpc_proxy_protocol:prefixes(Prefixes))
            }
         || Prefixes <- [
                <<"10.0.0.0/8">>,
                "10.0.0.0/8",
                [<<"10.0.0.0">>],
                [<<"10.0.0.0/33">>],
                [<<"10.0.0.0/-1">>],
                [<<"10.0.0.0/+8">>],
                [<<"10.0.0.0/8x">>],
                [<<"::/129">>],
                [<<"fe80::%eth0/64">>],
                [<<"example.com/8">>],
                [{{10, 0, 0, 0}, 33}],
                [{{10, 0, 0}, 8}],
                [{{10, 0, 0, 256}, 8}],
                [{{0, 0, 0, 0, 0, 0, 0, 0}, 129}],
                [{"10.0.0.0", 8}],
                [10]
            ]
        ].

%%% Reading off a socket

read_test_() ->
    V4 = <<192, 0, 2, 1, 198, 51, 100, 2, 51234:16, 443:16>>,
    Client = {{192, 0, 2, 1}, 51234},
    [
        {"a version 1 header and what follows it in one segment",
            ?_assertEqual(
                {{ok, Client}, <<"TLS">>},
                read([<<"PROXY TCP4 192.0.2.1 198.51.100.2 51234 443\r\nTLS">>])
            )},
        {"a version 1 header sent in pieces",
            ?_assertEqual(
                {{ok, Client}, <<"TLS">>},
                read([
                    <<"PROX">>, <<"Y TCP4 192.0.2.1 198.51">>, <<".100.2 51234 443\r">>, <<"\nTLS">>
                ])
            )},
        {"the longest version 1 header",
            ?_assertEqual({{ok, local}, <<"TLS">>}, read([<<(longest_v1())/binary, "TLS">>]))},
        {"a version 2 header and what follows it",
            ?_assertEqual(
                {{ok, Client}, <<"TLS">>}, read([<<(v2(1, 16#11, V4))/binary, "TLS">>])
            )},
        {"a version 2 header sent in pieces",
            ?_assertEqual(
                {{ok, Client}, <<"TLS">>},
                read([
                    binary:part(v2(1, 16#11, V4), 0, 10),
                    binary:part(v2(1, 16#11, V4), 10, 8),
                    <<(binary:part(v2(1, 16#11, V4), 18, 10))/binary, "TLS">>
                ])
            )},
        {"a version 2 LOCAL header without addresses",
            ?_assertEqual({{ok, local}, <<"TLS">>}, read([<<(v2(0, 0, <<>>))/binary, "TLS">>]))},
        {"a version 1 line too long",
            ?_assertMatch(
                {{error, invalid_header}, _},
                read([<<"PROXY UNKNOWN ", (binary:copy(<<"x">>, 200))/binary, "\r\nTLS">>])
            )},
        {"a version 1 line that ends early",
            ?_assertMatch({{error, invalid_header}, _}, read([<<"PROXY X\r\nTLS handshake">>]))},
        {"no header",
            ?_assertMatch(
                {{error, invalid_header}, _}, read([<<22, 3, 1, 0, 200, 1, 0, 0, 196, 3, 3, 0, 0>>])
            )},
        {"a header that never ends",
            ?_assertMatch({{error, timeout}, _}, read([<<"PROXY TCP4 192.0.2.1">>]))},
        {"a closed connection", ?_assertMatch({{error, closed}, _}, read([<<"PROXY">>], close))},
        {"a connection closed after the first 12 bytes of a version 1 header",
            ?_assertMatch({{error, closed}, _}, read([<<"PROXY TCP4 1">>], close))},
        %% A socket whose options cannot change, as when its peer is gone,
        %% fails the header rather than the process reading it.
        {"a version 1 header on a socket that cannot read lines",
            ?_assertMatch(
                {{error, einval}, _},
                read([<<"PROXY TCP4 192.0.2.1 198.51.100.2 51234 443\r\nTLS">>], keep, line)
            )},
        {"a version 1 header on a socket that cannot go back to raw data",
            ?_assertMatch(
                {{error, einval}, _},
                read([<<"PROXY TCP4 192.0.2.1 198.51.100.2 51234 443\r\nTLS">>], keep, raw)
            )}
    ].

%% Reads a header with a timeout of 200 milliseconds in a process of its
%% own while each of `Segments' is sent with a send of its own, then keeps
%% the connection open or closes it, and returns the result and what the
%% socket then holds. TCP may still deliver segments together: read/2 reads
%% exact lengths and a line, so it does not depend on how the bytes arrive.
%% With `Failing' `line' or `raw', changing the socket to that packet type
%% fails.
read(Segments) ->
    read(Segments, keep).

read(Segments, Then) ->
    read(Segments, Then, none).

read(Segments, Then, Failing) ->
    Opts = [binary, {active, false}, {ip, {127, 0, 0, 1}}],
    {ok, Listen} = gen_tcp:listen(0, Opts),
    {ok, Port} = inet:port(Listen),
    {ok, Client} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {nodelay, true}]),
    {ok, Server} = gen_tcp:accept(Listen),
    SetOpts = fun(Socket, [{packet, Type} | _] = SocketOpts) ->
        case Type of
            Failing -> {error, einval};
            _ -> inet:setopts(Socket, SocketOpts)
        end
    end,
    Test = self(),
    {Reader, Monitor} = spawn_monitor(fun() ->
        Result = trevrpc_proxy_protocol:read(Server, 200, SetOpts),
        Rest =
            case gen_tcp:recv(Server, 0, 100) of
                {ok, Data} -> Data;
                {error, _} -> <<>>
            end,
        Test ! {self(), {Result, Rest}}
    end),
    try
        _ = [ok = gen_tcp:send(Client, Segment) || Segment <- Segments],
        _ =
            case Then of
                close -> gen_tcp:close(Client);
                keep -> ok
            end,
        receive
            {Reader, Read} -> Read;
            {'DOWN', Monitor, process, Reader, Reason} -> error({reader_crashed, Reason})
        after 5000 -> error(no_result)
        end
    after
        gen_tcp:close(Client),
        gen_tcp:close(Server),
        gen_tcp:close(Listen)
    end.
