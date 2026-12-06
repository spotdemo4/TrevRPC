%% The server's TCP listener: TLS connections, dispatched on the
%% negotiated ALPN. `qmux-02.trevrpc-1` carries TrevRPC over QMux. When the
%% server serves the HTTP mapping or an HTTP fallback, `h2` is HTTP/2. When
%% it serves browsers or an HTTP fallback, `http/1.1` (or no ALPN at all) is
%% HTTP/1.1, where a WebSocket upgrade carries QMux.
%%
%% With `acme => true`, `acme-tls/1` is offered last, for the TLS-ALPN-01
%% challenge of an ACME certificate authority (RFC 8737): a handshake whose
%% client offers it and none of the others asks the credentials, which then
%% must be a resolver, for the challenge certificate, and the connection is
%% closed once the handshake completed, as the certificate authority needs
%% nothing more. QUIC never offers it, as certificate authorities validate
%% that challenge over TCP only.
%%
%% A connection from a network in `trusted_proxies` must begin with a PROXY
%% protocol header, version 1 or 2, before its TLS handshake and within its
%% timeout (see `m:trevrpc_proxy_protocol`): the client the header names
%% is the connection's peer, unless the header names none, as health checks'
%% do, and a connection without a valid header is closed and logged as
%% `proxy_header_failed`. Connections from anywhere else are never read for
%% a header. So the listener accepts plain TCP connections and starts TLS
%% on each itself.
%%
%% Each connection's handshake runs in a process of its own, bounded by the
%% handshake timeout, so a slow client holds up no other. At most
%% `max_handshakes` run at once: past that, connections wait in the kernel's
%% backlog, so half-open handshakes cannot take every file descriptor. Once
%% its handshake completed, a connection counts against the server's
%% connections instead.
-module(trevrpc_tcp_listener).
-moduledoc false.

-export([start_link/3, port/1, stop/1]).

-export_type([accept/0, peer/0]).

-define(ACME_ALPN, <<"acme-tls/1">>).

%% What serves each protocol: `qmux` takes over the socket of each QMux
%% connection, as its controlling process, once its handshake completed,
%% `h2`, when present, that of each HTTP/2 connection, and `http1`, when
%% present, that of each HTTP/1.1 connection, each with the connection's
%% peer and the TCP socket under its TLS, for reading the connection's
%% stats (see trevrpc_connection_stats). They run in the handshake's
%% process.
-type accept() :: #{
    qmux := serve(),
    h2 => serve(),
    http1 => serve()
}.

-type serve() :: fun((ssl:sslsocket(), peer(), inet:socket()) -> ok | {error, term()}).

%% The client: the TCP peer, or the client its PROXY header named.
-type peer() :: {inet:ip_address(), inet:port_number()} | unknown.

-doc """
Starts listening on `port` at `ip` with the TLS `Credentials`, linked
to the caller, with at most `max_handshakes` handshakes of at most
`handshake_timeout` milliseconds at once, serving what `Accept` has.
A resolver is asked for the certificate of each handshake, once its
ClientHello arrived. Connections from `trusted_proxies` (none by
default) start with a PROXY header.
""".
-spec start_link(map(), trevrpc_quic:credentials(), accept()) -> {ok, pid()} | {error, term()}.
start_link(Opts, Credentials, Accept) ->
    Self = self(),
    Pid = proc_lib:spawn_link(fun() -> init(Self, Opts, Credentials, Accept) end),
    receive
        {Pid, Result} -> Result
    end.

-doc "The TCP port the listener is bound to.".
-spec port(pid()) -> {ok, inet:port_number()} | {error, term()}.
port(Listener) ->
    Ref = make_ref(),
    Listener ! {port, self(), Ref},
    receive
        {Ref, Result} -> Result
    after 5000 -> {error, timeout}
    end.

-doc """
Stops accepting connections, returning once the listening socket is
closed, so that a next listener can bind its port at once. Those already
accepted stay open.
""".
-spec stop(pid()) -> ok.
stop(Listener) ->
    Monitor = monitor(process, Listener),
    unlink(Listener),
    exit(Listener, shutdown),
    %% The listener closes its socket before it exits.
    receive
        {'DOWN', Monitor, process, Listener, _Reason} -> ok
    end.

init(Parent, Opts, Credentials, Accept) ->
    Served =
        [trevrpc:qmux_alpn()] ++
            [<<"h2">> || is_map_key(h2, Accept)] ++ [<<"http/1.1">> || is_map_key(http1, Accept)],
    Acme = maps:get(acme, Opts, false),
    %% A resolver presents the certificate of each handshake, which pauses
    %% after its ClientHello for it. Upgrading a gen_tcp socket,
    %% ssl:handshake/3 returns the paused socket, as it does not for a
    %% socket from ssl:transport_accept/1 in ssl 11.7.9 (#811).
    CertsKeys =
        case trevrpc_quic:static_credentials(Credentials) of
            #{cert := _} = Certificate -> [certs_keys(Certificate)];
            #{} -> [{handshake, hello}]
        end,
    Tls = [
        {versions, ['tlsv1.3', 'tlsv1.2']},
        {alpn_preferred_protocols, Served ++ [?ACME_ALPN || Acme]}
        | CertsKeys
    ],
    %% The TLS sockets take these options over from the TCP ones.
    Listen = [
        binary,
        {active, false},
        {reuseaddr, true},
        {nodelay, true},
        {backlog, 1024},
        {ip, maps:get(ip, Opts, {0, 0, 0, 0})}
        | trevrpc_socket:not_sent_lowat() ++
            trevrpc_socket:user_timeout(maps:get(user_timeout, Opts, infinity))
    ],
    case gen_tcp:listen(maps:get(port, Opts, 0), Listen) of
        {ok, Socket} ->
            process_flag(trap_exit, true),
            Limits = {maps:get(handshake_timeout, Opts), maps:get(max_handshakes, Opts)},
            Handshake = #{
                credentials => Credentials,
                tls => Tls,
                accept => Accept,
                served => Served,
                acme => Acme,
                trusted_proxies => maps:get(trusted_proxies, Opts, [])
            },
            Acceptor = proc_lib:spawn_link(fun() -> accept_loop(Socket, Handshake, Limits, 0) end),
            Parent ! {self(), {ok, self()}},
            loop(Socket, Acceptor);
        {error, _} = Error ->
            Parent ! {self(), Error}
    end.

loop(Socket, Acceptor) ->
    receive
        {port, From, Ref} ->
            From ! {Ref, port_of(Socket)},
            loop(Socket, Acceptor);
        {'EXIT', _From, shutdown} ->
            _ = gen_tcp:close(Socket),
            exit(shutdown);
        {'EXIT', Acceptor, Reason} ->
            _ = gen_tcp:close(Socket),
            exit(Reason);
        {'EXIT', _Parent, Reason} ->
            _ = gen_tcp:close(Socket),
            exit(Reason)
    end.

certs_keys(#{cert := Cert, key := Key} = Credentials) ->
    KeyType = element(1, Key),
    {certs_keys, [
        #{
            cert => [Cert | maps:get(cert_chain, Credentials, [])],
            key => {KeyType, public_key:der_encode(KeyType, Key)}
        }
    ]}.

port_of(Socket) ->
    inet:port(Socket).

%% InFlight counts the handshake processes alive, each monitored.
accept_loop(Listen, Handshake, {_Timeout, Max} = Limits, InFlight) when InFlight >= Max ->
    receive
        {'DOWN', _, process, _, _} -> accept_loop(Listen, Handshake, Limits, InFlight - 1)
    end;
accept_loop(Listen, Handshake, {Timeout, _Max} = Limits, InFlight) ->
    case gen_tcp:accept(Listen) of
        {ok, Socket} ->
            {Pid, _Monitor} = spawn_monitor(fun() -> handshake(Socket, Handshake, Timeout) end),
            _ =
                case gen_tcp:controlling_process(Socket, Pid) of
                    ok ->
                        Pid ! go;
                    {error, _} ->
                        exit(Pid, kill),
                        gen_tcp:close(Socket)
                end,
            accept_loop(Listen, Handshake, Limits, finished(InFlight + 1));
        {error, closed} ->
            ok;
        {error, _Reason} ->
            accept_loop(Listen, Handshake, Limits, finished(InFlight))
    end.

%% Counts off the handshakes that ended.
finished(InFlight) ->
    receive
        {'DOWN', _, process, _, _} -> finished(InFlight - 1)
    after 0 -> InFlight
    end.

handshake(Socket, Handshake, Timeout) ->
    receive
        go -> handshake_owned(Socket, Handshake, Timeout)
    after Timeout ->
        %% The acceptor never handed the socket over.
        ok
    end.

handshake_owned(Socket, Handshake, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    Peer =
        case inet:peername(Socket) of
            {ok, Address} -> Address;
            {error, _} -> unknown
        end,
    case client(Socket, Peer, Handshake, Timeout) of
        {ok, Client} ->
            serve(Socket, Client, Handshake, max(0, Deadline - erlang:monotonic_time(millisecond)));
        {error, Reason} ->
            trevrpc_log:log(warning, server, proxy_header_failed, #{
                peer => format(Peer), reason => Reason
            }),
            gen_tcp:close(Socket)
    end.

%% The client of a connection from a trusted proxy is the one its PROXY
%% header names.
client(Socket, {Ip, _Port} = Peer, #{trusted_proxies := Trusted}, Timeout) when is_tuple(Ip) ->
    case trevrpc_proxy_protocol:trusted(Trusted, Ip) of
        true ->
            case trevrpc_proxy_protocol:read(Socket, Timeout) of
                {ok, local} -> {ok, Peer};
                {ok, Client} -> {ok, Client};
                {error, _} = Error -> Error
            end;
        false ->
            {ok, Peer}
    end;
client(_Socket, Peer, _Handshake, _Timeout) ->
    {ok, Peer}.

serve(Socket, Peer, #{accept := Accept} = Handshake, Timeout) ->
    case tls_handshake(Socket, Handshake, Timeout) of
        {ok, Tls} ->
            Qmux = trevrpc:qmux_alpn(),
            Protocol =
                case ssl:negotiated_protocol(Tls) of
                    {ok, Qmux} -> qmux;
                    {ok, <<"h2">>} -> h2;
                    {ok, <<"http/1.1">>} -> http1;
                    {ok, ?ACME_ALPN} -> acme;
                    {error, protocol_not_negotiated} -> http1;
                    Other0 -> Other0
                end,
            case Accept of
                _ when Protocol =:= acme ->
                    %% The certificate authority validated the certificate in
                    %% the handshake.
                    ssl:close(Tls);
                #{Protocol := Serve} ->
                    case Serve(Tls, Peer, Socket) of
                        ok ->
                            ok;
                        {error, Reason} ->
                            trevrpc_log:log(warning, server, connection_refused, #{
                                protocol => name(Protocol), peer => format(Peer), reason => Reason
                            }),
                            ssl:close(Tls)
                    end;
                #{} ->
                    Other = ssl:negotiated_protocol(Tls),
                    trevrpc_log:log(debug, server, tls_handshake_failed, #{
                        peer => format(Peer), reason => {protocol_not_served, Other}
                    }),
                    ssl:close(Tls)
            end;
        {error, Reason} ->
            trevrpc_log:log(debug, server, tls_handshake_failed, #{
                peer => format(Peer), reason => Reason
            }),
            _ = gen_tcp:close(Socket),
            ok
    end.

%% A resolver gets what the ClientHello tells of the certificate the client
%% wants, and supplies it: the handshake pauses after the ClientHello for
%% that, all of it within `Timeout`.
tls_handshake(Socket, #{credentials := Resolver, tls := Tls} = Handshake, Timeout) when
    is_function(Resolver, 1)
->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    Left = fun() -> max(0, Deadline - erlang:monotonic_time(millisecond)) end,
    case ssl:handshake(Socket, Tls, Timeout) of
        {ok, Paused, Extensions} ->
            Hello = client_hello(Extensions, Handshake),
            case trevrpc_quic:resolve(Resolver, Hello, Left()) of
                {ok, Certificate} ->
                    ssl:handshake_continue(Paused, [certs_keys(Certificate)], Left());
                {error, Reason} ->
                    _ = ssl:handshake_cancel(Paused),
                    {error, {no_certificate, Reason}}
            end;
        {ok, _Connected} ->
            {error, not_paused};
        {error, _} = Error ->
            Error
    end;
tls_handshake(Socket, #{tls := Tls}, Timeout) ->
    ssl:handshake(Socket, Tls, Timeout).

%% A client that offers `acme-tls/1` and none of the protocols served
%% negotiates `acme-tls/1`, which comes last: that is the TLS-ALPN-01
%% challenge.
client_hello(Extensions, #{served := Served, acme := Acme}) ->
    ServerName =
        case maps:get(sni, Extensions, undefined) of
            [_ | _] = Name -> unicode:characters_to_binary(Name);
            _ -> undefined
        end,
    Offered =
        case maps:get(alpn, Extensions, undefined) of
            <<Encoded/binary>> -> protocols(Encoded);
            _ -> []
        end,
    #{
        server_name => ServerName,
        transport => tcp,
        acme_challenge =>
            Acme andalso lists:member(?ACME_ALPN, Offered) andalso Offered -- Served =:= Offered
    }.

%% The protocol names of an ALPN extension, each with its length before it.
protocols(<<Length, Protocol:Length/binary, Rest/binary>>) -> [Protocol | protocols(Rest)];
protocols(_) -> [].

name(qmux) -> "QMux";
name(h2) -> "HTTP/2";
name(http1) -> "HTTP/1.1".

format({Ip, Port}) -> io_lib:format("~s:~b", [inet:ntoa(Ip), Port]);
format(unknown) -> "an unknown peer".
