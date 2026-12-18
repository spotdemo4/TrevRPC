%% A UDP relay to a QUIC server on 127.0.0.1, for the tests of address
%% validation and of PROXY protocol headers (see set_header/2), in Erlang
%% and in Gleam. It relays one client at a time, and
%% sends to the server from one socket of its own, its back socket, so that
%% the server sees one address for every connection, as it would a client
%% host's, until rebind/1 moves it to a new port. After a watch/1, it keeps
%% the type of the next Initial or Retry packet the server sends, which
%% seen/1 returns: packets of a connection that was closed may still come,
%% so it skips the others. It keeps the type before it passes the packet
%% on, so once a call through it has an answer, seen/1 knows.
-module(trevrpc_test_relay).

-export([start/1, port/1, watch/1, seen/1, rebind/1, set_header/2, stop/1]).

-export_type([relay/0, packet/0]).

-opaque relay() :: {pid(), inet:port_number()}.
-type packet() :: retry | initial | no_packet.

-define(LOOPBACK, {127, 0, 0, 1}).

%% Starts a relay to the server's UDP port `ServerPort`.
-spec start(inet:port_number()) -> relay().
start(ServerPort) ->
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, Front} = gen_udp:open(0, socket_opts()),
        {ok, Port} = inet:port(Front),
        Parent ! {self(), Port},
        relay(#{
            front => Front,
            back => back(),
            server_port => ServerPort,
            client => undefined,
            header => <<>>,
            watching => false,
            seen => no_packet
        })
    end),
    receive
        {Pid, Port} -> {Pid, Port}
    after 5000 -> error(relay_start)
    end.

%% The UDP port that clients reach the server through.
-spec port(relay()) -> inet:port_number().
port({_Pid, Port}) ->
    Port.

%% Keeps the type of the next Initial or Retry packet the server sends.
-spec watch(relay()) -> ok.
watch(Relay) ->
    request(Relay, watch).

%% The type of the Initial or Retry packet the server sent first since the
%% last watch/1, or `no_packet`.
-spec seen(relay()) -> packet().
seen(Relay) ->
    request(Relay, seen).

%% Sends to the server from a new back socket, on a new port, from the next
%% datagram on.
-spec rebind(relay()) -> ok.
rebind(Relay) ->
    request(Relay, rebind).

%% Puts `Header`, such as a PROXY protocol header, in front of every
%% datagram the relay sends to the server from the next one on, as a UDP
%% load balancer does. None at first.
-spec set_header(relay(), iodata()) -> ok.
set_header(Relay, Header) ->
    request(Relay, {header, Header}).

-spec stop(relay()) -> ok.
stop({Pid, _Port}) ->
    Pid ! stop,
    ok.

request({Pid, _Port}, Request) ->
    Ref = monitor(process, Pid),
    Pid ! {Request, self(), Ref},
    receive
        {Ref, Reply} ->
            demonitor(Ref, [flush]),
            Reply;
        {'DOWN', Ref, process, Pid, Reason} ->
            error({relay_down, Reason})
    end.

socket_opts() ->
    [binary, {ip, ?LOOPBACK}, {active, true}, {recbuf, 1 bsl 20}, {buffer, 65536}].

back() ->
    {ok, Back} = gen_udp:open(0, socket_opts()),
    Back.

relay(#{front := Front, back := Back, server_port := ServerPort} = State) ->
    receive
        {udp, Front, IP, Port, Data} ->
            _ = gen_udp:send(Back, ?LOOPBACK, ServerPort, [maps:get(header, State), Data]),
            relay(State#{client := {IP, Port}});
        {udp, Back, _IP, _Port, Data} ->
            Seen =
                case {State, packet_type(binary:first(Data))} of
                    {#{watching := true, seen := no_packet}, Type} when Type =/= other -> Type;
                    {#{seen := Type}, _} -> Type
                end,
            _ =
                case State of
                    #{client := {IP, Port}} -> gen_udp:send(Front, IP, Port, Data);
                    #{} -> ok
                end,
            relay(State#{seen := Seen});
        %% A datagram that the server sent to a back socket before
        %% rebind/1 closed it.
        {udp, _Old, _IP, _Port, _Data} ->
            relay(State);
        {watch, From, Ref} ->
            From ! {Ref, ok},
            relay(State#{watching := true, seen := no_packet});
        {seen, From, Ref} ->
            From ! {Ref, maps:get(seen, State)},
            relay(State);
        {{header, Header}, From, Ref} ->
            From ! {Ref, ok},
            relay(State#{header := Header});
        {rebind, From, Ref} ->
            ok = gen_udp:close(Back),
            From ! {Ref, ok},
            relay(State#{back := back()});
        stop ->
            ok
    end.

%% A QUIC version 1 packet's type by its first byte (RFC 9000 §17), for
%% the long header packets the relay keeps.
packet_type(First) when First band 16#F0 =:= 16#F0 -> retry;
packet_type(First) when First band 16#F0 =:= 16#C0 -> initial;
packet_type(_First) -> other.
