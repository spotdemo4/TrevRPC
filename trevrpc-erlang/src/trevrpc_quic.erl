-module(trevrpc_quic).
-moduledoc """
erlang_quic options from TrevRPC's: credentials and the receive
windows derived from the frame size limit.

A stream's receive window holds one whole frame, the max frame size plus
the 16 bytes of the largest frame header. The connection's window holds
one frame per concurrent stream, capped at 16 MiB, and never below one
frame, as the Go and Rust runtimes size theirs.

Connections and listeners run on OTP's `socket` module where it works
(Linux), which lets erlang_quic send batches of packets with GSO and
receive them with GRO. Its default, `gen_udp`, sends every packet on its
own, which caps what the one process of a connection can send.
""".

-export([
    credentials/1,
    resolve/3,
    static_credentials/1,
    pem_certificate/2,
    certificate/1,
    read_certificates/1,
    stream_window/1,
    connection_window/2,
    transport_opts/3,
    listeners/1,
    qmux_parameters/4
]).

-export_type([credentials/0, certificate/0]).

%% A certificate, its chain and its key, as erlang_quic takes them.
-type certificate() :: #{
    cert := public_key:der_encoded(), key := term(), cert_chain := [public_key:der_encoded()]
}.

%% The certificate every handshake presents, or what each handshake asks
%% for its own.
-type credentials() :: certificate() | trevrpc_server:certificate_resolver().

-define(MAX_CONNECTION_WINDOW, 16777216).
-define(MAX_FRAME_HEADER, 16).
%% The unidirectional streams a connection that may be HTTP/3, or carry
%% WebTransport, takes besides message streams.
-define(HTTP3_UNI_STREAMS, 8).
%% The largest DATAGRAM frame a connection takes, as quinn advertises.
-define(MAX_DATAGRAM_FRAME_SIZE, 65535).
%% The shortest recovery period erlang_quic's congestion controllers take, in
%% milliseconds; see transport_opts/3.
-define(MIN_RECOVERY_DURATION, 1).
%% erlang_quic's cap on the bytes a connection queues to send; see
%% min_bin_vheap_size/0.
-define(MAX_SEND_QUEUE_BYTES, 16777216).
%% QUIC listeners a server runs by default on OTP's `socket` module; see
%% listeners/1.
-define(DEFAULT_LISTENERS, 4).

-doc """
The certificate, chain and key for TLS, from `cert`, `cert_chain`
and `key` (DER certificates and a decoded key), or from `certfile` and
`keyfile` (PEM files; the certificate file may hold the chain after the
certificate); or what each handshake asks for its own, a `certificate`
resolver or a `development_certificate`. Those two exclude the others,
and each other.
""".
-spec credentials(map()) -> {ok, credentials()} | {error, term()}.
credentials(#{certificate := Resolver} = Opts) ->
    Others = maps:with(
        [cert, cert_chain, key, certfile, keyfile, development_certificate], Opts
    ),
    case is_function(Resolver, 1) andalso map_size(Others) =:= 0 of
        true -> {ok, Resolver};
        false -> {error, {invalid_option, certificate}}
    end;
credentials(#{development_certificate := Certificate} = Opts) ->
    Others = maps:with([cert, cert_chain, key, certfile, keyfile], Opts),
    Current = fun() -> trevrpc_dev_certificate:credentials(Certificate) end,
    Resolver = fun(_Hello) ->
        try Current() of
            Credentials -> {ok, Credentials}
        catch
            exit:_ -> {error, development_certificate_stopped}
        end
    end,
    %% One that is not running fails the start rather than every handshake.
    try (is_pid(Certificate) orelse is_atom(Certificate)) andalso Current() of
        #{} when map_size(Others) =:= 0 -> {ok, Resolver};
        _ -> {error, {invalid_option, development_certificate}}
    catch
        exit:_ -> {error, {invalid_option, development_certificate}}
    end;
credentials(#{cert := Cert, key := Key} = Opts) ->
    {ok, #{cert => Cert, key => Key, cert_chain => maps:get(cert_chain, Opts, [])}};
credentials(#{certfile := CertFile, keyfile := KeyFile}) ->
    maybe
        {ok, [Cert | Chain]} ?= read_certificates(CertFile),
        {ok, Key} ?= read_key(KeyFile),
        {ok, #{cert => Cert, key => Key, cert_chain => Chain}}
    end;
credentials(_Opts) ->
    {error, no_certificate}.

-doc """
The certificate a handshake presents. A resolver runs in a process
of its own, killed after `Timeout` milliseconds, so that one that
stalls holds a handshake no longer than the handshake timeout would. One
that runs out of time, crashes, exits, or returns anything else than a
certificate or an error is a bug, which is logged as an error; any of
them fails the handshake, and none takes the caller down.
""".
-spec resolve(credentials(), trevrpc_server:tls_hello(), timeout()) ->
    {ok, certificate()} | {error, term()}.
resolve(Resolver, Hello, Timeout) when is_function(Resolver, 1) ->
    Caller = self(),
    {Pid, Ref} = spawn_monitor(fun() -> supervise(Caller, Resolver, Hello) end),
    receive
        {Pid, Result} ->
            true = demonitor(Ref, [flush]),
            Result;
        {'DOWN', Ref, process, Pid, Reason} ->
            {error, {certificate_failed, Reason}}
    after Timeout ->
        %% The helper kills the resolver, which a kill of the helper would
        %% reach only as a link signal, which a resolver that traps exits
        %% survives.
        exit(Pid, shutdown),
        %% Nothing it sent can come after its 'DOWN'.
        receive
            {'DOWN', Ref, process, Pid, _} -> ok
        end,
        receive
            {Pid, _} -> ok
        after 0 -> ok
        end,
        trevrpc_log:log(error, server, certificate_timeout, #{timeout => Timeout}),
        {error, certificate_timeout}
    end;
resolve(Certificate, _Hello, _Timeout) ->
    {ok, Certificate}.

%% Runs the resolver in a linked process, which it kills, which no resolver
%% can trap, when the caller stops it on a timeout or goes down: the caller
%% is not linked, so that a resolver that exits, or is killed, cannot take
%% it down.
supervise(Caller, Resolver, Hello) ->
    process_flag(trap_exit, true),
    CallerRef = monitor(process, Caller),
    Self = self(),
    Worker = spawn_link(fun() -> Self ! {self(), run_resolver(Resolver, Hello)} end),
    receive
        {Worker, Result} ->
            Caller ! {Self, Result};
        {'EXIT', Worker, Reason} ->
            trevrpc_log:log(
                error, server, certificate_panic, trevrpc_log:exception(exit, Reason, [])
            ),
            Caller ! {Self, {error, certificate_panic}};
        {'DOWN', CallerRef, process, Caller, _} ->
            exit(Worker, kill);
        {'EXIT', Caller, _} ->
            exit(Worker, kill)
    end.

run_resolver(Resolver, Hello) ->
    try Resolver(Hello) of
        {ok, Term} = Result ->
            case certificate(Term) of
                {ok, Certificate} -> {ok, Certificate};
                error -> invalid_certificate(Result)
            end;
        {error, Reason} ->
            {error, Reason};
        Other ->
            invalid_certificate(Other)
    catch
        Class:Reason:Stack ->
            trevrpc_log:log(
                error, server, certificate_panic, trevrpc_log:exception(Class, Reason, Stack)
            ),
            {error, certificate_panic}
    end.

-doc """
`Term` as a certificate a handshake can present: a map with the DER
certificate `cert`, its decoded private key `key`, and the DER
certificates of its chain, `cert_chain`, if it has one.
""".
-spec certificate(term()) -> {ok, certificate()} | error.
certificate(#{cert := Cert, key := Key} = Term) when is_binary(Cert) ->
    Chain = maps:get(cert_chain, Term, []),
    case is_private_key(Key) andalso is_list(Chain) andalso lists:all(fun is_binary/1, Chain) of
        true -> {ok, #{cert => Cert, key => Key, cert_chain => Chain}};
        false -> error
    end;
certificate(_Term) ->
    error.

%% A decoded private key, such as an `#'ECPrivateKey'{}`: one that encodes,
%% as the TCP listener encodes it for ssl.
is_private_key(Key) when is_tuple(Key), tuple_size(Key) > 1, is_atom(element(1, Key)) ->
    try public_key:der_encode(element(1, Key), Key) of
        _ -> true
    catch
        error:_ -> false
    end;
is_private_key(_Key) ->
    false.

%% Logs a certificate that a resolver returned which cannot be presented,
%% a bug, and fails its handshake.
-spec invalid_certificate(term()) -> {error, invalid_certificate}.
invalid_certificate(Result) ->
    trevrpc_log:log(error, server, invalid_certificate, #{result => trevrpc_log:shape(Result)}),
    {error, invalid_certificate}.

-doc """
The certificate every handshake presents, or none when each one
asks for its own.
""".
-spec static_credentials(credentials()) -> certificate() | #{}.
static_credentials(Credentials) when is_function(Credentials, 1) -> #{};
static_credentials(Credentials) -> Credentials.

-doc "The certificates of a PEM file, in order.".
-spec read_certificates(file:filename_all()) ->
    {ok, [public_key:der_encoded(), ...]} | {error, term()}.
read_certificates(Path) ->
    maybe
        {ok, Entries} ?= read_pem(Path),
        {ok, _} ?= certificates(Entries, Path)
    end.

read_key(Path) ->
    maybe
        {ok, Entries} ?= read_pem(Path),
        {ok, _} ?= key(Entries, Path)
    end.

-doc """
A certificate from PEM: the certificate, with its chain after it,
and its key, as a resolver returns them. The key must be unencrypted,
and the certificate's.
""".
-spec pem_certificate(iodata(), iodata()) -> {ok, certificate()} | {error, term()}.
pem_certificate(CertPem, KeyPem) ->
    maybe
        {ok, [Cert | Chain]} ?= certificates(pem_decode(CertPem), pem),
        {ok, Key} ?= key(pem_decode(KeyPem), pem),
        ok ?= key_matches(Cert, Key),
        {ok, #{cert => Cert, key => Key, cert_chain => Chain}}
    end.

%% Whether `Key` is the private key of the certificate `Der`, for EC and RSA
%% keys, by their kind and public parts; other keys are taken as they are.
key_matches(Der, Key) ->
    try public_key:pkix_decode_cert(Der, otp) of
        {'OTPCertificate', Tbs, _, _} ->
            {'OTPSubjectPublicKeyInfo', _Algorithm, Public} = element(8, Tbs),
            Matches =
                case {Key, Public} of
                    {{'ECPrivateKey', _, _, _, Point, _}, {'ECPoint', Other}} ->
                        not is_binary(Point) orelse Point =:= Other;
                    {
                        {'RSAPrivateKey', _, Modulus, Exponent, _, _, _, _, _, _, _},
                        {'RSAPublicKey', OtherModulus, OtherExponent}
                    } ->
                        {Modulus, Exponent} =:= {OtherModulus, OtherExponent};
                    %% An EC or RSA key for a certificate of another kind.
                    {{'ECPrivateKey', _, _, _, _, _}, _} ->
                        false;
                    {{'RSAPrivateKey', _, _, _, _, _, _, _, _, _, _}, _} ->
                        false;
                    _ ->
                        true
                end,
            case Matches of
                true -> ok;
                false -> {error, key_mismatch}
            end
    catch
        error:_ -> {error, invalid_certificate}
    end.

pem_decode(Pem) ->
    try
        public_key:pem_decode(iolist_to_binary(Pem))
    catch
        error:_ -> []
    end.

certificates(Entries, Source) ->
    case [Der || {'Certificate', Der, not_encrypted} <- Entries] of
        [] -> {error, {no_certificate, Source}};
        Certs -> {ok, Certs}
    end.

key(Entries, Source) ->
    case [Entry || {Type, _, _} = Entry <- Entries, is_key(Type)] of
        [{_, _, not_encrypted} = Entry | _] ->
            try
                {ok, public_key:pem_entry_decode(Entry)}
            catch
                error:_ -> {error, {invalid_private_key, Source}}
            end;
        [_ | _] ->
            {error, {encrypted_private_key, Source}};
        [] ->
            {error, {no_private_key, Source}}
    end.

read_pem(Path) ->
    case file:read_file(Path) of
        {ok, Pem} -> {ok, public_key:pem_decode(Pem)};
        {error, Reason} -> {error, {Reason, Path}}
    end.

is_key('RSAPrivateKey') -> true;
is_key('ECPrivateKey') -> true;
is_key('PrivateKeyInfo') -> true;
is_key(_) -> false.

-doc "A stream's receive window: one whole frame.".
-spec stream_window(pos_integer()) -> pos_integer().
stream_window(MaxFrameSize) when is_integer(MaxFrameSize), MaxFrameSize > 0 ->
    MaxFrameSize + ?MAX_FRAME_HEADER.

-doc "A connection's receive window for `Streams` concurrent streams.".
-spec connection_window(pos_integer(), pos_integer()) -> pos_integer().
connection_window(MaxFrameSize, Streams) when is_integer(Streams), Streams > 0 ->
    Stream = stream_window(MaxFrameSize),
    max(Stream, min(?MAX_CONNECTION_WINDOW, Stream * Streams)).

-doc """
The transport options of a connection: its receive windows, idle
timeout (with keep-alives at half of it, so a healthy connection stays
open, and the only bound on how long a connection waits for its peer),
how many concurrent streams of each kind the peer may open
(bidirectional streams carry calls, unidirectional ones the message
streams of droppable directions), a congestion controller that leaves recovery after a round trip, its UDP
socket backend, and a binary heap minimum that fits its send queue.
""".
-spec transport_opts(pos_integer(), pos_integer(), pos_integer() | infinity) -> map().
transport_opts(MaxFrameSize, Streams, IdleTimeout) ->
    StreamWindow = stream_window(MaxFrameSize),
    ConnectionWindow = connection_window(MaxFrameSize, Streams),
    %% erlang_quic also closes a connection whose data in flight has gone
    %% unacknowledged for its disconnect timeout, 16 s by default, while
    %% quic-go and quinn wait for the idle timeout. Under burst loss a
    %% connection can go that long without a probe and its acknowledgement
    %% both getting through, as erlang_quic sends one probe at each probe
    %% timeout where they send two, and then recover: on a 20 ms path with
    %% about 3% loss in bursts, 10 in 80 runs of the benchmarks stalled until
    %% the deadline (#837). The disconnect timeout is the idle timeout, so
    %% such a connection gets as long to recover as with the other runtimes.
    %% erlang_quic takes only values of at least a second; a shorter idle
    %% timeout ends the connection first anyway.
    Idle =
        case IdleTimeout of
            infinity ->
                #{idle_timeout => 0, disconnect_timeout => infinity};
            _ ->
                #{
                    idle_timeout => IdleTimeout,
                    keep_alive_interval => max(1, IdleTimeout div 2),
                    disconnect_timeout => max(1000, IdleTimeout)
                }
        end,
    Idle#{
        alpn => [trevrpc:alpn()],
        max_streams_bidi => Streams,
        %% The message streams of droppable directions (see
        %% trevrpc_message_stream), those of a WebTransport session, and, on
        %% an HTTP/3 connection, its control and QPACK streams and the
        %% streams a client opens to grease the protocol: HTTP/3 needs three,
        %% and a connection that serves both has the sum, so there is always
        %% room for eight more than the calls have, however few those are.
        max_streams_uni => Streams + ?HTTP3_UNI_STREAMS,
        max_stream_data_bidi_local => StreamWindow,
        max_stream_data_bidi_remote => StreamWindow,
        %% One window for every unidirectional stream, as erlang_quic's
        %% transport parameters are the listener's, whatever ALPN a
        %% connection negotiates: a message stream's frame fits it, which a
        %% WebTransport session of draft-02 browsers, whose streams have no
        %% flow control of their own, depends on too. HTTP/3's control and
        %% QPACK streams share it, so a peer's may run a frame ahead of
        %% their reader where they had 16 KiB, bounded by the connection's
        %% window all the same.
        max_stream_data_uni => StreamWindow,
        max_data => ConnectionWindow,
        max_receive_window => ConnectionWindow,
        notify_streams_available => true,
        %% Datagram messages: a DATAGRAM frame of any size the path carries.
        max_datagram_frame_size => ?MAX_DATAGRAM_FRAME_SIZE,
        %% erlang_quic keeps the window from growing for 100 ms after a
        %% loss, where RFC 9002 leaves recovery once a packet sent after the
        %% loss is acknowledged. On a 20 ms path that is five round trips,
        %% and with loss every few round trips the window stays at about
        %% one burst of paced datagrams, refusing the rest. It takes only
        %% values above 0, so 1 ms is as close to RFC 9002 as it gets:
        %% recovery then ends a round trip after the loss
        %% (benoitc/erlang_quic#605).
        min_recovery_duration => ?MIN_RECOVERY_DURATION,
        socket_backend => socket_backend(),
        min_bin_vheap_size => min_bin_vheap_size()
    }.

%% `socket` where the platform has it, as erlang_quic detects it: Linux,
%% where it also has GSO and GRO.
socket_backend() ->
    maps:get(backend, quic_socket:detect_capabilities(), gen_udp).

-doc """
How many QUIC listeners a server runs on its port: `N` as asked,
or by default 4, at most one per scheduler, where connections run on
OTP's `socket` module, and 1 elsewhere. There, every server connection of
a listener hands its packets to the listener's one sender process, which
calls `sendmsg` for all of them, since concurrent calls on one socket
contend in the NIF. With a few busy connections that process is the
limit. erlang_quic's listener pool gives each listener a socket of its
own on the port (SO_REUSEPORT), and its own sender. The kernel picks the
socket by the client's address, so a connection stays with one listener,
and the pool's listeners share their connection IDs and session tickets,
so a client whose address changes keeps its connection. On `gen_udp` each
connection sends through the socket itself, so one listener is enough.
More than one has only been tried on Linux: erlang_quic opens a pool's
sockets with `reuseport` and `reuseport_lb`, which not every OS takes,
and where SO_REUSEPORT doesn't balance load, the connections may all land
on one listener.
""".
-spec listeners(pos_integer() | default) -> pos_integer().
listeners(default) ->
    case socket_backend() of
        socket -> min(?DEFAULT_LISTENERS, erlang:system_info(schedulers_online));
        _ -> 1
    end;
listeners(N) when is_integer(N), N > 0 ->
    N.

%% The minimum binary virtual heap of a connection's process, in words: its
%% whole send queue. A connection streaming to a fast reader keeps up to
%% 16 MiB of messages queued, all live. While that is more than the
%% process's binary heap minimum (about 370 KB by default), every other
%% garbage collection is a major one that frees none of it
%% (erlang/otp#11841): a streaming connection spent about a third of its
%% time collecting. The minimum only sets when a collection happens and
%% allocates nothing.
%%
%% The cost is memory: a connection may hold up to that much dead binary
%% data between collections, on top of its live send queue, so a busy
%% connection's bound goes from about 16 MiB to about 32 MiB. Data goes
%% dead only as the peer acknowledges it, so it builds up on connections
%% that send fast. A slow reader's connection holds a full queue, but
%% little of it goes dead. On the bench host, an Erlang server streaming
%% 4 KiB messages over 16 and 64 busy connections used 657 and 1069 MiB
%% (median RSS) without the minimum, and 837 and 1918 MiB with it: 11 to
%% 13 MiB more for each connection. A server with `max_connections` busy
%% streaming connections needs that much more memory.
min_bin_vheap_size() ->
    ?MAX_SEND_QUEUE_BYTES div erlang:system_info(wordsize).

-doc """
The QMux transport parameters of a session receiving on up to
`ReceiveStreams` streams at once, allowing the peer to open `PeerStreams`
streams, with the same windows as QUIC, an idle timeout (0 for none) and
records of up to 64 KiB.
""".
-spec qmux_parameters(
    pos_integer(), pos_integer(), non_neg_integer(), non_neg_integer() | infinity
) ->
    qmux_frame:parameters().
qmux_parameters(MaxFrameSize, ReceiveStreams, PeerStreams, IdleTimeout) ->
    StreamWindow = stream_window(MaxFrameSize),
    #{
        max_idle_timeout =>
            case IdleTimeout of
                infinity -> 0;
                _ -> IdleTimeout
            end,
        initial_max_data => connection_window(MaxFrameSize, ReceiveStreams),
        initial_max_stream_data_bidi_local => StreamWindow,
        initial_max_stream_data_bidi_remote => StreamWindow,
        initial_max_streams_bidi => PeerStreams,
        max_record_size => 65536
    }.
