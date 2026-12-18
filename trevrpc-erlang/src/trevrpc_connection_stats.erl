-module(trevrpc_connection_stats).
-moduledoc """
The stats of a connection, as this end sees them: its round-trip time,
congestion window, and what this end sent and lost.
`trevrpc_call:connection_stats/1` reads them for the connection a server
call runs on, and `trevrpc_channel:connection_stats/1` for a channel's
current connection. Every runtime reports the same fields (see the
wiki's Connection Stats section).

Native QUIC, HTTP/3 and WebTransport connections read their QUIC
connection's stats from erlang_quic, which has every field: the RTTs (in
whole milliseconds), the congestion window, and the packets and bytes sent
and lost. The TCP fallbacks (QMux over TLS, HTTP/2 and QMux over
WebSocket) read the kernel's `TCP_INFO` on Linux, which has every field
but the latest RTT; elsewhere, and once their socket has closed, they
report only the transport.

A TCP read is one getsockopt, but a QUIC read is two synchronous calls to
the connection's process, the one that handles its packets, so handlers
and clients should sample QUIC stats on a timer rather than per message
(see `trevrpc_call:connection_stats/1`).
""".

-export([read/2, parse_tcp_info/2]).

-export_type([source/0, stats/0]).

%% Where a connection's stats come from: the QUIC connection that native
%% QUIC, HTTP/3 and WebTransport calls share, or the TCP socket under a TCP
%% fallback's TLS.
-type source() :: {quic, pid()} | {tcp, inet:socket()} | undefined.

%% A snapshot of the stats. RTTs are in microseconds. A field the
%% transport does not know is missing.
-type stats() :: #{
    %% The transport of the connection, as `trevrpc_call:transport/1` or
    %% `trevrpc_channel:transport/1`.
    transport := trevrpc:transport(),
    %% The smoothed round-trip time (RFC 9002, Section 5.3; on TCP, the
    %% kernel's srtt).
    smoothed_rtt => non_neg_integer(),
    %% The smallest round-trip time seen on the connection's path.
    min_rtt => non_neg_integer(),
    %% The most recent round-trip time sample.
    latest_rtt => non_neg_integer(),
    %% The variation of the round-trip time samples (rttvar).
    rtt_variation => non_neg_integer(),
    %% This end's congestion window toward the peer, in bytes: how much it
    %% may have in flight.
    congestion_window => non_neg_integer(),
    %% The bytes this end sent on the connection, retransmissions
    %% included: TCP payload bytes.
    bytes_sent => non_neg_integer(),
    %% The QUIC packets or TCP segments this end sent, lost ones
    %% included.
    packets_sent => non_neg_integer(),
    %% The bytes sent that were declared lost: on TCP, the bytes
    %% retransmitted, spurious retransmissions included.
    bytes_lost => non_neg_integer(),
    %% The packets sent that were declared lost: on TCP, the segments
    %% retransmitted, spurious retransmissions included.
    packets_lost => non_neg_integer()
}.

%% IPPROTO_TCP and TCP_INFO on Linux, and the length of `struct tcp_info`
%% up to `tcpi_bytes_retrans`, the last field read (Linux 4.19). An older
%% kernel returns less, and the fields past what it returned are unknown.
-define(IPPROTO_TCP, 6).
-define(TCP_INFO, 11).
-define(TCP_INFO_LEN, 216).

-doc "Reads the stats of the connection `Source` over `Transport`.".
-spec read(source(), trevrpc:transport()) -> stats().
read({quic, Conn}, Transport) ->
    quic_stats(Conn, #{transport => Transport});
read({tcp, Socket}, Transport) ->
    tcp_stats(Socket, #{transport => Transport});
read(undefined, Transport) ->
    #{transport => Transport}.

quic_stats(Conn, Stats0) ->
    %% Both are calls to the connection's process, which fail once it is
    %% gone. The path stats come only once the handshake completed, which
    %% took an RTT sample; erlang_quic keeps RTTs in whole milliseconds, so
    %% one under a millisecond, as on loopback, reads 0.
    Stats1 =
        case safe(fun() -> quic:get_path_stats(Conn) end) of
            {ok, #{
                srtt := Srtt, latest_rtt := Latest, rtt_var := Var, min_rtt := Min, cwnd := Cwnd
            }} ->
                Stats0#{
                    smoothed_rtt => Srtt,
                    min_rtt => Min,
                    latest_rtt => Latest,
                    rtt_variation => Var,
                    congestion_window => Cwnd
                };
            _ ->
                Stats0
        end,
    case safe(fun() -> quic:get_stats(Conn) end) of
        {ok, Counts} when is_map(Counts) ->
            maps:merge(
                Stats1, maps:with([bytes_sent, packets_sent, bytes_lost, packets_lost], Counts)
            );
        _ ->
            Stats1
    end.

%% erlang_quic answers `{error, closed}` for a connection that ended, but
%% lets other exits of its process through, such as a crash during the
%% call, which must not take the handler down.
safe(Call) ->
    try
        Call()
    catch
        exit:_ -> {error, closed}
    end.

tcp_stats(Socket, Stats) ->
    case os:type() of
        {unix, linux} ->
            %% One getsockopt, which any process may make on the port; it
            %% fails once the socket is closed.
            case inet:getopts(Socket, [{raw, ?IPPROTO_TCP, ?TCP_INFO, ?TCP_INFO_LEN}]) of
                {ok, [{raw, ?IPPROTO_TCP, ?TCP_INFO, Info}]} -> parse_tcp_info(Info, Stats);
                _ -> Stats
            end;
        _ ->
            Stats
    end.

%% Adds the fields of the Linux `struct tcp_info` `Info`, as much of it as
%% the kernel returned, to `Stats`. Exported for tests.
-doc false.
-spec parse_tcp_info(binary(), stats()) -> stats().
parse_tcp_info(Info, Stats) ->
    %% Offsets in `struct tcp_info` of `linux/tcp.h`.
    U32 = fun(Offset) -> field(Info, Offset, 32) end,
    U64 = fun(Offset) -> field(Info, Offset, 64) end,
    Cwnd =
        case {U32(80), U32(16)} of
            {{ok, Segments}, {ok, Mss}} -> {ok, Segments * Mss};
            _ -> error
        end,
    Fields = [
        {smoothed_rtt, U32(68)},
        {rtt_variation, U32(72)},
        {min_rtt, U32(148)},
        {congestion_window, Cwnd},
        {bytes_sent, U64(200)},
        {packets_sent, U32(136)},
        {bytes_lost, U64(208)},
        {packets_lost, U32(100)}
    ],
    maps:merge(Stats, #{Key => Value || {Key, {ok, Value}} <- Fields}).

%% The native-endian unsigned integer of `Bits` bits at byte `Offset` of
%% `Info`, if `Info` reaches that far.
field(Info, Offset, Bits) ->
    case Info of
        <<_:Offset/binary, Value:Bits/native-unsigned, _/binary>> -> {ok, Value};
        _ -> error
    end.
