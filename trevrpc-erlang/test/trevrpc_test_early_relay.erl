%% A UDP relay to a QUIC server on 127.0.0.1, for the tests of 0-RTT early
%% data. It relays one client at a time. While it holds (hold/1), it keeps
%% back every datagram of the server, so the client's handshake cannot
%% complete and its connection stays in 0-RTT, and the client's datagrams
%% that carry Handshake or 1-RTT packets, which would complete the server's,
%% until release/1 sends them on in order. The client's Initial packets
%% always pass, and so do its 0-RTT packets, once the server has answered
%% their connection's Initial (below). retarget/2 sends what comes next to
%% another server, as a load balancer may.
%%
%% A client datagram that starts with a 0-RTT packet to the original DCID of
%% a connection waits until the server has answered the connection's
%% Initial. erlang_quic's listener drops a 0-RTT packet that it reads in the
%% same receive as the Initial that starts the connection (#1181,
%% benoitc/erlang_quic#669), as it often does on loopback: the data then
%% reaches the server only by loss recovery, after the handshake that the
%% relay holds back. The listener registers the connection's original DCID
%% before it receives again, so it routes what the relay sends once the
%% answer comes. If the server never answers, the connection's 0-RTT
%% datagrams wait until blackhole/1 drops them or the relay stops: a test
%% cannot expect 0-RTT data to arrive at a server that does not answer.
%% Remove the wait once a quic release fixes #1181.
-module(trevrpc_test_early_relay).

-export([start/1, port/1, hold/1, release/1, retarget/2, blackhole/1, stop/1]).
-export([advances_handshake/1]).

-export_type([relay/0]).

-opaque relay() :: {pid(), inet:port_number()}.

-define(LOOPBACK, {127, 0, 0, 1}).

%% The long header packet types of QUIC version 1 (RFC 9000 §17.2).
-define(INITIAL, 0).
-define(ZERO_RTT, 1).

%% Starts a relay to the server's UDP port `ServerPort`, which passes
%% everything until hold/1.
-spec start(inet:port_number()) -> relay().
start(ServerPort) ->
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, Front} = gen_udp:open(0, socket_opts()),
        {ok, Back} = gen_udp:open(0, socket_opts()),
        {ok, Port} = inet:port(Front),
        Parent ! {self(), Port},
        relay(#{
            front => Front,
            back => Back,
            server_port => ServerPort,
            client => undefined,
            held => none,
            held_back => [],
            blackhole => undefined,
            %% The original DCID of each connection the server has not
            %% answered yet, by the client's SCID, which the server's
            %% answer carries as its DCID.
            initials => #{},
            %% The original DCIDs of the connections the server answered.
            answered => #{},
            %% The 0-RTT datagrams waiting for the server's answer, newest
            %% first, by the original DCID of each connection in `initials`.
            early => #{}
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

%% Keeps back the client's datagrams that complete its handshake.
-spec hold(relay()) -> ok.
hold(Relay) ->
    request(Relay, hold).

%% Sends the datagrams kept back, in order, and passes everything again.
-spec release(relay()) -> ok.
release(Relay) ->
    request(Relay, release).

%% Drops what it holds, and every datagram of the current client and of the
%% server, until a datagram comes from another client address, which it
%% relays as usual: the current client's connection never completes its
%% handshake, and a new one connects.
-spec blackhole(relay()) -> ok.
blackhole(Relay) ->
    request(Relay, blackhole).

%% Sends the client's datagrams to the server on `ServerPort` from now on.
-spec retarget(relay(), inet:port_number()) -> ok.
retarget(Relay, ServerPort) ->
    request(Relay, {retarget, ServerPort}).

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

relay(#{front := Front, back := Back, held := Held, blackhole := Blackhole} = State) when
    Blackhole =/= undefined
->
    receive
        {udp, Front, IP, Port, _Data} when {IP, Port} =:= Blackhole ->
            relay(State);
        {udp, Front, _IP, _Port, _Data} = New ->
            self() ! New,
            relay(State#{blackhole := undefined});
        {udp, Back, _IP, _Port, _Data} ->
            relay(State);
        {Request, From, Ref} when is_reference(Ref) ->
            self() ! {Request, From, Ref},
            relay(State#{blackhole := undefined, held := Held});
        stop ->
            ok
    end;
relay(#{front := Front, back := Back, server_port := ServerPort, held := Held} = State) ->
    receive
        {udp, Front, IP, Port, Data} ->
            State1 = State#{client := {IP, Port}},
            #{initials := Initials, answered := Answered, early := Early} = State1,
            case long_header(Data) of
                {?ZERO_RTT, Dcid, _Scid} when is_map_key(Dcid, Early) ->
                    relay(State1#{early := Early#{Dcid := [Data | map_get(Dcid, Early)]}});
                Header ->
                    State2 =
                        case Header of
                            {?INITIAL, Dcid, Scid} when
                                not is_map_key(Dcid, Answered), not is_map_key(Dcid, Early)
                            ->
                                State1#{
                                    initials := Initials#{Scid => Dcid}, early := Early#{Dcid => []}
                                };
                            _ ->
                                State1
                        end,
                    case {Held, advances_handshake(Data)} of
                        {Datagrams, true} when Held =/= none ->
                            relay(State2#{held := [Data | Datagrams]});
                        _ ->
                            _ = gen_udp:send(Back, ?LOOPBACK, ServerPort, Data),
                            relay(State2)
                    end
            end;
        {udp, Back, _IP, _Port, Data} ->
            State1 = answered(Data, State),
            case Held of
                none ->
                    to_client(Data, State1),
                    relay(State1);
                _ ->
                    relay(State1#{held_back := [Data | maps:get(held_back, State1)]})
            end;
        {hold, From, Ref} ->
            From ! {Ref, ok},
            relay(State#{held := [], held_back := []});
        {release, From, Ref} ->
            _ =
                case Held of
                    none -> ok;
                    _ -> [gen_udp:send(Back, ?LOOPBACK, ServerPort, D) || D <- lists:reverse(Held)]
                end,
            _ = [to_client(D, State) || D <- lists:reverse(maps:get(held_back, State))],
            From ! {Ref, ok},
            relay(State#{held := none, held_back := []});
        {blackhole, From, Ref} ->
            From ! {Ref, ok},
            relay(State#{
                held := none,
                held_back := [],
                initials := #{},
                early := #{},
                blackhole := maps:get(client, State)
            });
        {{retarget, NewPort}, From, Ref} ->
            From ! {Ref, ok},
            relay(State#{server_port := NewPort});
        stop ->
            ok
    end.

%% When the server's datagram answers the Initial of a connection, sends the
%% connection's 0-RTT datagrams that waited for it, in order: the server's
%% listener knows the connection by then.
answered(Data, #{initials := Initials} = State) ->
    case long_header(Data) of
        {?INITIAL, ClientCid, _ServerCid} when is_map_key(ClientCid, Initials) ->
            #{
                back := Back,
                server_port := ServerPort,
                answered := Answered,
                early := Early
            } = State,
            {Dcid, Initials1} = maps:take(ClientCid, Initials),
            {Datagrams, Early1} = maps:take(Dcid, Early),
            _ = [gen_udp:send(Back, ?LOOPBACK, ServerPort, D) || D <- lists:reverse(Datagrams)],
            State#{initials := Initials1, answered := Answered#{Dcid => true}, early := Early1};
        _ ->
            State
    end.

to_client(Data, #{front := Front} = State) ->
    case State of
        #{client := {IP, Port}} -> gen_udp:send(Front, IP, Port, Data);
        #{} -> ok
    end.

%% Whether a client datagram carries a Handshake or 1-RTT packet: the
%% client's Finished, or what it sends once it has sent it. It reads the
%% long headers of QUIC version 1 (RFC 9000 §17.2) to find coalesced
%% packets; padding after the last one is zeros.
-spec advances_handshake(binary()) -> boolean().
advances_handshake(<<>>) ->
    false;
advances_handshake(<<First, _/binary>> = Datagram) ->
    case First of
        0 ->
            false;
        _ when First band 16#80 =:= 0 ->
            %% A short header: 1-RTT.
            true;
        _ ->
            case (First bsr 4) band 3 of
                2 ->
                    true;
                Type ->
                    case skip_long_header(Datagram, Type) of
                        {ok, Rest} -> advances_handshake(Rest);
                        error -> false
                    end
            end
    end.

skip_long_header(
    <<_First, _Version:32, DcidLen, _Dcid:DcidLen/binary, ScidLen, _Scid:ScidLen/binary,
        Rest/binary>>,
    Type
) ->
    maybe
        {ok, AfterToken} ?=
            case Type of
                0 ->
                    case varint(Rest) of
                        {ok, TokenLen, Tail} when byte_size(Tail) >= TokenLen ->
                            {ok, binary:part(Tail, TokenLen, byte_size(Tail) - TokenLen)};
                        _ ->
                            error
                    end;
                _ ->
                    {ok, Rest}
            end,
        {ok, Length, Payload} ?= varint(AfterToken),
        true ?= byte_size(Payload) >= Length,
        {ok, binary:part(Payload, Length, byte_size(Payload) - Length)}
    else
        _ -> error
    end;
skip_long_header(_Datagram, _Type) ->
    error.

%% The type, DCID and SCID of the QUIC version 1 long header packet that
%% starts a datagram, or `none` for a short header.
-spec long_header(binary()) -> {0..3, binary(), binary()} | none.
long_header(
    <<1:1, _Fixed:1, Type:2, _:4, 1:32, DcidLen, Dcid:DcidLen/binary, ScidLen, Scid:ScidLen/binary,
        _/binary>>
) ->
    {Type, Dcid, Scid};
long_header(_Datagram) ->
    none.

varint(<<0:2, V:6, Rest/binary>>) -> {ok, V, Rest};
varint(<<1:2, V:14, Rest/binary>>) -> {ok, V, Rest};
varint(<<2:2, V:30, Rest/binary>>) -> {ok, V, Rest};
varint(<<3:2, V:62, Rest/binary>>) -> {ok, V, Rest};
varint(_) -> error.
