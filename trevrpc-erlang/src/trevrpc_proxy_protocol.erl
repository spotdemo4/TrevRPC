%% The PROXY protocol
%% (https://www.haproxy.org/download/3.0/doc/proxy-protocol.txt), with which
%% a load balancer that passes TLS through tells the server the address of
%% the client it forwards: a header, version 1 (text) or 2 (binary), in
%% front of the connection's first byte. The TCP listener reads one from
%% each connection from a trusted proxy, before the TLS handshake; a
%% connection from anywhere else is never read for one.
-module(trevrpc_proxy_protocol).
-moduledoc false.

-export([prefixes/1, trusted/2, read/2, parse_v1/1, parse_v2/2]).

-export_type([prefix/0, prefixes/0, source/0]).

-ifdef(TEST).
-export([read/3]).
-endif.

%% A network as the server's options take it: an address and the length of
%% its prefix in bits, or the same in CIDR notation, as `"10.0.0.0/8"`.
-type prefix() :: {inet:ip_address(), 0..128} | unicode:chardata().

%% Trusted networks, checked and masked.
-opaque prefixes() :: [{4 | 6, non_neg_integer(), 0..128}].

%% The client a header names, or `local` for one that names none: a
%% version 2 `LOCAL` header, as health checks send, a version 1 `UNKNOWN`
%% one, or one for an address family other than IPv4 or IPv6 over the
%% transport. The connection's own address stands then.
-type source() :: {inet:ip_address(), inet:port_number()} | local.

%% The longest version 1 header, its CRLF included.
-define(V1_MAX_LENGTH, 107).
-define(V2_SIGNATURE, "\r\n\r\n\0\r\nQUIT\n").
%% The version 2 signature's length, which no valid header of either
%% version is shorter than: the shortest version 1 header,
%% `PROXY UNKNOWN\r\n`, has 15 bytes.
-define(START_LENGTH, 12).

-doc """
Checks and masks trusted networks. IPv4 networks written as
IPv4-mapped IPv6 ones count as IPv4, so that they match the IPv4
addresses that clients are reported with.
""".
-spec prefixes(term()) -> {ok, prefixes()} | error.
prefixes(Prefixes) when is_list(Prefixes) ->
    Checked = [prefix(Prefix) || Prefix <- Prefixes],
    case lists:member(error, Checked) of
        true -> error;
        false -> {ok, Checked}
    end;
prefixes(_) ->
    error.

prefix({Ip, Bits}) when is_integer(Bits) ->
    case {inet:is_ip_address(Ip), unmap(Ip)} of
        {true, {_, _, _, _} = V4} when Bits >= 0, Bits =< 32, tuple_size(Ip) =:= 4 ->
            network(4, integer(V4), Bits, 32);
        {true, {_, _, _, _} = V4} when Bits >= 96, Bits =< 128, tuple_size(Ip) =:= 8 ->
            network(4, integer(V4), Bits - 96, 32);
        {true, _} when tuple_size(Ip) =:= 8, Bits >= 0, Bits =< 128 ->
            network(6, integer(Ip), Bits, 128);
        _ ->
            error
    end;
prefix(Text) when is_binary(Text); is_list(Text) ->
    try unicode:characters_to_list(Text) of
        Chars when is_list(Chars) ->
            case string:split(Chars, "/") of
                [Address, [Digit | _] = Bits] when Digit >= $0, Digit =< $9 ->
                    case {strict_address(Address), string:to_integer(Bits)} of
                        {{ok, Ip}, {Length, []}} when Length < 1000 -> prefix({Ip, Length});
                        _ -> error
                    end;
                _ ->
                    error
            end;
        _ ->
            error
    catch
        error:_ -> error
    end;
prefix(_) ->
    error.

network(Family, Address, Bits, Size) ->
    {Family, Address bsr (Size - Bits), Bits}.

-doc "Whether `Ip`, a TCP peer's address, belongs to a trusted network.".
-spec trusted(prefixes(), inet:ip_address()) -> boolean().
trusted([], _Ip) ->
    false;
trusted(Prefixes, Ip) ->
    {Family, Address, Size} =
        case unmap(Ip) of
            {_, _, _, _} = V4 -> {4, integer(V4), 32};
            V6 -> {6, integer(V6), 128}
        end,
    lists:any(
        fun({F, Network, Bits}) -> F =:= Family andalso Address bsr (Size - Bits) =:= Network end,
        Prefixes
    ).

-doc """
Reads the PROXY header, version 1 or 2, that must begin `Socket`, a
passive `gen_tcp` socket in binary mode with no packet type, within
`Timeout` milliseconds. Not a byte past the header is read, so the
connection's own data, such as a TLS handshake, follows on the socket.
""".
-spec read(gen_tcp:socket(), timeout()) -> {ok, source()} | {error, term()}.
read(Socket, Timeout) ->
    read(Socket, Timeout, fun inet:setopts/2).

%% `SetOpts` changes the socket's options: inet:setopts/2, but for the tests
%% of its failures.
read(Socket, Timeout, SetOpts) ->
    Deadline = deadline(Timeout),
    case gen_tcp:recv(Socket, ?START_LENGTH, Timeout) of
        {ok, <<"PROXY ", _/binary>> = Start} -> read_v1(Socket, Start, Deadline, SetOpts);
        {ok, <<?V2_SIGNATURE>> = Start} -> read_v2(Socket, Start, Deadline);
        {ok, _} -> {error, invalid_header};
        {error, _} = Error -> Error
    end.

%% A text line: the rest of it, up to its LF and within the longest
%% header, is a packet of the `line` type. The socket goes back to no
%% packet type for the connection's own data, or the connection fails: a
%% peer that is gone can fail either change.
read_v1(Socket, Start, Deadline, SetOpts) ->
    case binary:match(Start, <<"\n">>) of
        nomatch ->
            maybe
                ok ?=
                    SetOpts(Socket, [
                        {packet, line}, {packet_size, ?V1_MAX_LENGTH - ?START_LENGTH}
                    ]),
                Line = gen_tcp:recv(Socket, 0, left(Deadline)),
                Raw = SetOpts(Socket, [{packet, raw}, {packet_size, 0}]),
                {ok, Rest} ?= Line,
                ok ?= Raw,
                parsed(parse_v1(<<Start/binary, Rest/binary>>))
            else
                {error, emsgsize} -> {error, invalid_header};
                {error, _} = Error -> Error
            end;
        _ ->
            {error, invalid_header}
    end.

read_v2(Socket, Start, Deadline) ->
    maybe
        {ok, <<_:2/binary, Length:16>> = Fixed} ?= gen_tcp:recv(Socket, 4, left(Deadline)),
        {ok, Rest} ?=
            case Length of
                0 -> {ok, <<>>};
                _ -> gen_tcp:recv(Socket, Length, left(Deadline))
            end,
        {ok, Source, <<>>} ?= parse_v2(<<Start/binary, Fixed/binary, Rest/binary>>, stream),
        {ok, Source}
    else
        error -> {error, invalid_header};
        {error, _} = Error -> Error
    end.

parsed({ok, Source}) -> {ok, Source};
parsed(error) -> {error, invalid_header}.

-doc """
Parses a version 1 header, the text line
`PROXY TCP4|TCP6 <source> <destination> <source port> <destination port>`
or `PROXY UNKNOWN ...`, with its CRLF.
""".
-spec parse_v1(binary()) -> {ok, source()} | error.
parse_v1(Line) when byte_size(Line) =< ?V1_MAX_LENGTH ->
    Size = byte_size(Line) - 2,
    case Line of
        <<Text:Size/binary, "\r\n">> ->
            case binary:split(Text, <<" ">>, [global]) of
                [<<"PROXY">>, <<"UNKNOWN">> | _] ->
                    {ok, local};
                [<<"PROXY">>, Protocol, Source, Destination, SourcePort, DestinationPort] when
                    Protocol =:= <<"TCP4">>; Protocol =:= <<"TCP6">>
                ->
                    Tuple = address_size(Protocol),
                    case
                        {
                            v1_address(Source),
                            v1_address(Destination),
                            v1_port(SourcePort),
                            v1_port(DestinationPort)
                        }
                    of
                        {{ok, Ip}, {ok, Other}, {ok, Port}, {ok, _}} when
                            tuple_size(Ip) =:= Tuple, tuple_size(Other) =:= Tuple
                        ->
                            {ok, {unmap(Ip), Port}};
                        _ ->
                            error
                    end;
                _ ->
                    error
            end;
        _ ->
            error
    end;
parse_v1(_) ->
    error.

address_size(<<"TCP4">>) -> 4;
address_size(<<"TCP6">>) -> 8.

v1_address(Text) ->
    strict_address(binary_to_list(Text)).

%% An address without a zone, which inet:parse_strict_address/1 would
%% drop.
strict_address(Text) ->
    case lists:member($%, Text) orelse inet:parse_strict_address(Text) of
        {ok, Ip} -> {ok, Ip};
        _ -> error
    end.

%% A port number: decimal, without a sign or leading zeros.
v1_port(<<"0">>) ->
    {ok, 0};
v1_port(<<First, _/binary>> = Text) when First >= $1, First =< $9, byte_size(Text) =< 5 ->
    case lists:all(fun(C) -> C >= $0 andalso C =< $9 end, binary_to_list(Text)) of
        true ->
            case binary_to_integer(Text) of
                Port when Port =< 65535 -> {ok, Port};
                _ -> error
            end;
        false ->
            error
    end;
v1_port(_) ->
    error.

-doc """
Parses the version 2 header that begins `Data`, for the
`Transport` it came over (TCP's `stream` or UDP's `dgram`), and returns
the bytes after it. Type-length-value extensions are skipped.
""".
-spec parse_v2(binary(), stream | dgram) -> {ok, source(), binary()} | error.
parse_v2(<<?V2_SIGNATURE, 2:4, Command:4, Family, Length:16, Rest/binary>>, Transport) when
    Command =< 1, byte_size(Rest) >= Length
->
    <<Block:Length/binary, After/binary>> = Rest,
    T =
        case Transport of
            stream -> 1;
            dgram -> 2
        end,
    V4 = 16#10 bor T,
    V6 = 16#20 bor T,
    case {Command, Family, Block} of
        {1, V4, <<A, B, C, D, _:4/binary, Port:16, _:16, _/binary>>} ->
            {ok, {{A, B, C, D}, Port}, After};
        {1, V6, <<Ip:16/binary, _:16/binary, Port:16, _:16, _/binary>>} ->
            {ok, {unmap(list_to_tuple([W || <<W:16>> <= Ip])), Port}, After};
        {1, V4, _} ->
            error;
        {1, V6, _} ->
            error;
        _ ->
            {ok, local, After}
    end;
parse_v2(_, _) ->
    error.

%% IPv4-mapped IPv6 addresses as IPv4 ones.
unmap({0, 0, 0, 0, 0, 16#ffff, High, Low}) ->
    {High bsr 8, High band 16#ff, Low bsr 8, Low band 16#ff};
unmap(Ip) ->
    Ip.

integer({A, B, C, D}) ->
    <<Address:32>> = <<A, B, C, D>>,
    Address;
integer(Ip) ->
    <<Address:128>> = <<<<W:16>> || W <- tuple_to_list(Ip)>>,
    Address.

deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

left(infinity) -> infinity;
left(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).
