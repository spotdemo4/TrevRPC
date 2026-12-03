%% @doc erlang_quic options from TrevRPC's: credentials and the receive
%% windows derived from the frame size limit.
%%
%% A stream's receive window holds one whole frame, the max frame size plus
%% the 16 bytes of the largest frame header. The connection's window holds
%% one frame per concurrent stream, capped at 16 MiB, and never below one
%% frame, as the Go and Rust runtimes size theirs.
%%
%% Connections and listeners run on OTP's `socket' module where it works
%% (Linux), which lets erlang_quic send batches of packets with GSO and
%% receive them with GRO. Its default, `gen_udp', sends every packet on its
%% own, which caps what the one process of a connection can send.
-module(trevrpc_quic).

-export([
    credentials/1,
    current_credentials/1,
    static_credentials/1,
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

%% The certificate every handshake presents, or what returns the one each
%% handshake presents, for one that rotates.
-type credentials() :: certificate() | fun(() -> certificate()).

-define(MAX_CONNECTION_WINDOW, 16777216).
-define(MAX_FRAME_HEADER, 16).
%% The largest DATAGRAM frame a connection takes, as quinn advertises.
-define(MAX_DATAGRAM_FRAME_SIZE, 65535).
%% The shortest recovery period erlang_quic's congestion controllers take, in
%% milliseconds; see transport_opts/3.
-define(MIN_RECOVERY_DURATION, 1).
%% erlang_quic's cap on the bytes a connection queues to send; see
%% min_bin_vheap_size/0.
-define(MAX_SEND_QUEUE_BYTES, 16777216).
%% QUIC listeners a server runs by default on OTP's `socket' module; see
%% listeners/1.
-define(DEFAULT_LISTENERS, 4).

%% @doc The certificate, chain and key for TLS, from `cert', `cert_chain'
%% and `key' (DER certificates and a decoded key), or from `certfile' and
%% `keyfile' (PEM files; the certificate file may hold the chain after the
%% certificate), or from a `development_certificate', which excludes the
%% others, as the hashes it publishes would not match another certificate.
-spec credentials(map()) -> {ok, credentials()} | {error, term()}.
credentials(#{development_certificate := Certificate} = Opts) ->
    Others = maps:with([cert, cert_chain, key, certfile, keyfile], Opts),
    Current = fun() -> trevrpc_dev_certificate:credentials(Certificate) end,
    %% One that is not running fails the start rather than every handshake.
    try (is_pid(Certificate) orelse is_atom(Certificate)) andalso Current() of
        #{} when map_size(Others) =:= 0 -> {ok, Current};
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

%% @doc The certificate a handshake presents now.
-spec current_credentials(credentials()) -> certificate().
current_credentials(Credentials) when is_function(Credentials, 0) -> Credentials();
current_credentials(Credentials) -> Credentials.

%% @doc The certificate every handshake presents, or none when each one
%% asks for its own.
-spec static_credentials(credentials()) -> certificate() | #{}.
static_credentials(Credentials) when is_function(Credentials, 0) -> #{};
static_credentials(Credentials) -> Credentials.

%% @doc The certificates of a PEM file, in order.
-spec read_certificates(file:filename_all()) ->
    {ok, [public_key:der_encoded(), ...]} | {error, term()}.
read_certificates(Path) ->
    case read_pem(Path) of
        {ok, Entries} ->
            case [Der || {'Certificate', Der, not_encrypted} <- Entries] of
                [] -> {error, {no_certificate, Path}};
                Certs -> {ok, Certs}
            end;
        Error ->
            Error
    end.

read_key(Path) ->
    case read_pem(Path) of
        {ok, Entries} ->
            case [Entry || {Type, _, not_encrypted} = Entry <- Entries, is_key(Type)] of
                [Entry | _] -> {ok, public_key:pem_entry_decode(Entry)};
                [] -> {error, {no_private_key, Path}}
            end;
        Error ->
            Error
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

%% @doc A stream's receive window: one whole frame.
-spec stream_window(pos_integer()) -> pos_integer().
stream_window(MaxFrameSize) when is_integer(MaxFrameSize), MaxFrameSize > 0 ->
    MaxFrameSize + ?MAX_FRAME_HEADER.

%% @doc A connection's receive window for `Streams' concurrent streams.
-spec connection_window(pos_integer(), pos_integer()) -> pos_integer().
connection_window(MaxFrameSize, Streams) when is_integer(Streams), Streams > 0 ->
    Stream = stream_window(MaxFrameSize),
    max(Stream, min(?MAX_CONNECTION_WINDOW, Stream * Streams)).

%% @doc The transport options of a connection: its receive windows, idle
%% timeout (with keep-alives at half of it, so a healthy connection stays
%% open), how many concurrent bidirectional streams the peer may open, a
%% congestion controller that leaves recovery after a round trip, its UDP
%% socket backend, and a binary heap minimum that fits its send queue.
-spec transport_opts(pos_integer(), pos_integer(), pos_integer() | infinity) -> map().
transport_opts(MaxFrameSize, Streams, IdleTimeout) ->
    StreamWindow = stream_window(MaxFrameSize),
    ConnectionWindow = connection_window(MaxFrameSize, Streams),
    Idle =
        case IdleTimeout of
            infinity -> #{idle_timeout => 0};
            _ -> #{idle_timeout => IdleTimeout, keep_alive_interval => max(1, IdleTimeout div 2)}
        end,
    Idle#{
        alpn => [trevrpc:alpn()],
        max_streams_bidi => Streams,
        max_streams_uni => 0,
        max_stream_data_bidi_local => StreamWindow,
        max_stream_data_bidi_remote => StreamWindow,
        max_stream_data_uni => 0,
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

%% `socket' where the platform has it, as erlang_quic detects it: Linux,
%% where it also has GSO and GRO.
socket_backend() ->
    maps:get(backend, quic_socket:detect_capabilities(), gen_udp).

%% @doc How many QUIC listeners a server runs on its port: `N' as asked,
%% or by default 4, at most one per scheduler, where connections run on
%% OTP's `socket' module, and 1 elsewhere. There, every server connection of
%% a listener hands its packets to the listener's one sender process, which
%% calls `sendmsg' for all of them, since concurrent calls on one socket
%% contend in the NIF. With a few busy connections that process is the
%% limit. erlang_quic's listener pool gives each listener a socket of its
%% own on the port (SO_REUSEPORT), and its own sender. The kernel picks the
%% socket by the client's address, so a connection stays with one listener,
%% and the pool's listeners share their connection IDs and session tickets,
%% so a client whose address changes keeps its connection. On `gen_udp' each
%% connection sends through the socket itself, so one listener is enough.
%% More than one has only been tried on Linux: erlang_quic opens a pool's
%% sockets with `reuseport' and `reuseport_lb', which not every OS takes,
%% and where SO_REUSEPORT doesn't balance load, the connections may all land
%% on one listener.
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
%% 13 MiB more for each connection. A server with `max_connections' busy
%% streaming connections needs that much more memory.
min_bin_vheap_size() ->
    ?MAX_SEND_QUEUE_BYTES div erlang:system_info(wordsize).

%% @doc The QMux transport parameters of a session receiving on up to
%% `ReceiveStreams' streams at once, allowing the peer to open `PeerStreams'
%% streams, with the same windows as QUIC, an idle timeout (0 for none) and
%% records of up to 64 KiB.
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
