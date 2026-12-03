%% @private The server's TCP listener: TLS connections, dispatched on the
%% negotiated ALPN. `qmux-02.trevrpc-1' carries TrevRPC over QMux. When the
%% server serves the HTTP mapping or an HTTP fallback, `h2' is HTTP/2. When
%% it serves browsers or an HTTP fallback, `http/1.1' (or no ALPN at all) is
%% HTTP/1.1, where a WebSocket upgrade carries QMux.
%%
%% Each connection's handshake runs in a process of its own, bounded by the
%% handshake timeout, so a slow client holds up no other. At most
%% `max_handshakes' run at once: past that, connections wait in the kernel's
%% backlog, so half-open handshakes cannot take every file descriptor. Once
%% its handshake completed, a connection counts against the server's
%% connections instead.
-module(trevrpc_tcp_listener).

-export([start_link/3, port/1, stop/1]).

-export_type([accept/0]).

%% What serves each protocol: `qmux' takes over the socket of each QMux
%% connection, as its controlling process, once its handshake completed,
%% `h2', when present, that of each HTTP/2 connection, and `http1', when
%% present, that of each HTTP/1.1 connection. They run in the handshake's
%% process.
-type accept() :: #{
    qmux := fun((ssl:sslsocket()) -> ok | {error, term()}),
    h2 => fun((ssl:sslsocket()) -> ok | {error, term()}),
    http1 => fun((ssl:sslsocket()) -> ok | {error, term()})
}.

%% @doc Starts listening on `port' at `ip' with the TLS `Credentials', linked
%% to the caller, with at most `max_handshakes' handshakes of at most
%% `handshake_timeout' milliseconds at once, serving what `Accept' has.
%% Credentials that rotate are asked for the certificate of each handshake.
-spec start_link(map(), trevrpc_quic:credentials(), accept()) -> {ok, pid()} | {error, term()}.
start_link(Opts, Credentials, Accept) ->
    Self = self(),
    Pid = proc_lib:spawn_link(fun() -> init(Self, Opts, Credentials, Accept) end),
    receive
        {Pid, Result} -> Result
    end.

%% @doc The TCP port the listener is bound to.
-spec port(pid()) -> {ok, inet:port_number()} | {error, term()}.
port(Listener) ->
    Ref = make_ref(),
    Listener ! {port, self(), Ref},
    receive
        {Ref, Result} -> Result
    after 5000 -> {error, timeout}
    end.

%% @doc Stops accepting connections, returning once the listening socket is
%% closed, so that a next listener can bind its port at once. Those already
%% accepted stay open.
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
    Listen = [
        binary,
        {active, false},
        {reuseaddr, true},
        {nodelay, true},
        {backlog, 1024},
        {ip, maps:get(ip, Opts, {0, 0, 0, 0})},
        {versions, ['tlsv1.3', 'tlsv1.2']},
        {alpn_preferred_protocols, [
            trevrpc:qmux_alpn()
            | [<<"h2">> || is_map_key(h2, Accept)] ++ [<<"http/1.1">> || is_map_key(http1, Accept)]
        ]},
        certs_keys(trevrpc_quic:current_credentials(Credentials))
        | trevrpc_socket:user_timeout(maps:get(user_timeout, Opts, infinity))
    ],
    case ssl:listen(maps:get(port, Opts, 0), Listen) of
        {ok, Socket} ->
            process_flag(trap_exit, true),
            Limits = {maps:get(handshake_timeout, Opts), maps:get(max_handshakes, Opts)},
            Handshake = {Credentials, Accept},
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
            _ = ssl:close(Socket),
            exit(shutdown);
        {'EXIT', Acceptor, Reason} ->
            _ = ssl:close(Socket),
            exit(Reason);
        {'EXIT', _Parent, Reason} ->
            _ = ssl:close(Socket),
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
    case ssl:sockname(Socket) of
        {ok, {_Ip, Port}} -> {ok, Port};
        Error -> Error
    end.

%% InFlight counts the handshake processes alive, each monitored.
accept_loop(Listen, Handshake, {_Timeout, Max} = Limits, InFlight) when InFlight >= Max ->
    receive
        {'DOWN', _, process, _, _} -> accept_loop(Listen, Handshake, Limits, InFlight - 1)
    end;
accept_loop(Listen, Handshake, {Timeout, _Max} = Limits, InFlight) ->
    case ssl:transport_accept(Listen) of
        {ok, Socket} ->
            {Pid, _Monitor} = spawn_monitor(fun() -> handshake(Socket, Handshake, Timeout) end),
            _ =
                case ssl:controlling_process(Socket, Pid) of
                    ok ->
                        Pid ! go;
                    {error, _} ->
                        exit(Pid, kill),
                        ssl:close(Socket)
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

handshake_owned(Socket, {Credentials, Accept}, Timeout) ->
    Peer = peer(Socket),
    case tls_handshake(Socket, Credentials, Timeout) of
        {ok, Tls} ->
            Qmux = trevrpc:qmux_alpn(),
            Protocol =
                case ssl:negotiated_protocol(Tls) of
                    {ok, Qmux} -> qmux;
                    {ok, <<"h2">>} -> h2;
                    {ok, <<"http/1.1">>} -> http1;
                    {error, protocol_not_negotiated} -> http1;
                    Other0 -> Other0
                end,
            case Accept of
                #{Protocol := Serve} ->
                    case Serve(Tls) of
                        ok ->
                            ok;
                        {error, Reason} ->
                            trevrpc_log:log(warning, server, connection_refused, #{
                                protocol => name(Protocol), peer => Peer, reason => Reason
                            }),
                            ssl:close(Tls)
                    end;
                #{} ->
                    Other = ssl:negotiated_protocol(Tls),
                    trevrpc_log:log(debug, server, tls_handshake_failed, #{
                        peer => Peer, reason => {protocol_not_served, Other}
                    }),
                    ssl:close(Tls)
            end;
        {error, Reason} ->
            trevrpc_log:log(debug, server, tls_handshake_failed, #{peer => Peer, reason => Reason}),
            _ = ssl:close(Socket),
            ok
    end.

%% Credentials that rotate supply the certificate of each handshake, in
%% place of the one the socket listened with.
tls_handshake(Socket, Credentials, Timeout) when is_function(Credentials, 0) ->
    try certs_keys(Credentials()) of
        CertsKeys -> ssl:handshake(Socket, [CertsKeys], Timeout)
    catch
        exit:Reason -> {error, {no_certificate, Reason}}
    end;
tls_handshake(Socket, _Credentials, Timeout) ->
    ssl:handshake(Socket, Timeout).

name(qmux) -> "QMux";
name(h2) -> "HTTP/2";
name(http1) -> "HTTP/1.1".

peer(Socket) ->
    case ssl:peername(Socket) of
        {ok, {Ip, Port}} -> io_lib:format("~s:~b", [inet:ntoa(Ip), Port]);
        _ -> "an unknown peer"
    end.
