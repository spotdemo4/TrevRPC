%% The Gleam binding's calls into the Erlang runtime: Gleam's
%% records, which are tuples tagged with their constructor, and Options
%% (`none` or `{some, X}`) to and from the runtime's maps.
-module(trevrpc_gleam_ffi).
-moduledoc false.

-export([connect/2, close/1, set_connection_metadata/2]).
-export([unary/4, server_stream/4, client_stream/3, bidi/3]).
-export([
    send/2, send_with/3, close_send/1, recv/1, recv_within/2, close_and_recv/1, headers/1, cancel/1
]).
-export([recv_timed/1, recv_timed_within/2]).
-export([supersede/1, supersede_matching/2, client_set_priority/2]).
-export([handler_supersede/1, handler_supersede_matching/2, handler_send_with/3]).
-export([route/3, start/1, port/1, tcp_port/1, stop/1, interceptor/1]).
-export([rate_limit_start/1, rate_limit_interceptor/1, rate_limit_stop/1]).
-export([dev_certificate_start/1, dev_certificate_handler/1, dev_certificate_stop/1]).
-export([certificate_from_pem/2, certificate_from_dynamic/1]).
-export([handler_transport/1, connection_stats/1, channel_transport/1]).
-export([channel_connection_stats/1]).
-export([handler_recv/1, handler_send/2, send_headers/2, set_trailers/2]).
-export([set_priority/2, request_priority/1]).
-export([http_header/2, http_peer/1, http_read_body/2]).
-export([http_reply/4, http_stream_reply/3, http_stream_body/3]).
-export([violations_status/1, violations_from_status/1, violation_to_string/1]).
-export([with_retry_delay/2, retry_delay/1, bearer_token/1, bearer_metadata/1]).
%% For the Gleam bindings of the packages built on the runtime, such as
%% trevrpc_protovalidate's.
-export([status/1]).

%% Gleam's values as this module sees them: a custom type's value is a tuple
%% tagged with its constructor's name in snake case, `Nil` is `nil`.
-type option(T) :: none | {some, T}.
-type status() ::
    {status, trevrpc_status:code(), binary(), trevrpc_metadata:metadata(), [
        {detail, binary(), binary()}
    ]}.
-type result(T) :: {ok, T} | {error, status()}.
-type codec() :: {codec, fun((term()) -> binary()), fun((binary()) -> {ok, term()} | {error, nil})}.
-type compression() :: no_compression | message_compression | stream_compression.
-type delivery() :: reliable | droppable | unreliable.
-type priority() :: {priority, integer(), boolean()}.
-type method() ::
    {method, binary(), codec(), codec(), binary(), binary(), compression(), compression(),
        delivery(), delivery(), option(priority()), boolean()}.
-type call_options() :: {
    options,
    option(non_neg_integer()),
    trevrpc_metadata:metadata(),
    option(non_neg_integer()),
    option(non_neg_integer()),
    option(non_neg_integer()),
    option(priority()),
    boolean(),
    boolean()
}.
-type channel_config() ::
    {config, binary(), inet:port_number(), option(inet:port_number()), auto | quic | tcp,
        option(binary()), option(binary()), boolean(), option(pos_integer()), option(pos_integer()),
        option(pos_integer()), option(pos_integer()), option(pos_integer()),
        trevrpc_metadata:metadata(), option(validator()), boolean()}.
%% A Gleam validator: the check of a request type's messages, if any, which
%% answers `Nil` or a Gleam status.
-type validator() :: fun((binary()) -> option(fun((term(), binary()) -> result(nil)))).
-type kind() :: unary | server_streaming | client_streaming | bidirectional_streaming.
-type server_config() ::
    {config, inet:port_number(), binary(), binary(), option(pid()), option(gleam_resolver()),
        boolean(), [{binary(), trevrpc_server:route()}], boolean(), option(inet:port_number()),
        [binary()], [binary()], boolean(), boolean(), [binary()],
        option(trevrpc_http_request:handler()), boolean(), boolean(), option(pos_integer()),
        boolean(), option(pos_integer()), option(pos_integer()), option(pos_integer()),
        option(non_neg_integer()), option(pos_integer()), option(validator()),
        option(gleam_authorizer()), [trevrpc_server:interceptor()], boolean()}.
%% What a Gleam authorizer and interceptors see of a call, and how it ended.
-type call_info() ::
    {call_info, binary(), binary(), binary(), trevrpc_metadata:metadata(), transport()}.
%% The constructors of trevrpc/transport.Transport.
-type transport() :: quic | qmux | http3 | http2 | web_transport | web_socket.
-type finished() :: {finished, binary(), binary(), binary(), status(), non_neg_integer()}.
-type gleam_authorizer() :: fun((call_info()) -> result(nil)).
-type gleam_resolver() ::
    fun(
        ({hello, option(binary()), quic | tcp, boolean()}) ->
            {ok, trevrpc_quic:certificate()} | {error, nil}
    ).
-type gleam_interceptor() ::
    fun((call_info()) -> {ok, option(fun((finished()) -> nil))} | {error, status()}).

%%% Channels

-spec connect(channel_config(), timeout()) -> result(pid()).
connect(
    {config, Host, Port, TcpPort, Transport, ServerName, CaFile, Verify, MaxFrame, ConnectTimeout,
        IdleTimeout, MinQuic, MaxQuic, ConnectionMetadata, Validator, EarlyData},
    Timeout
) ->
    Opts = options(
        #{
            host => Host,
            port => Port,
            transport => Transport,
            verify => Verify,
            connection_metadata => ConnectionMetadata,
            early_data => EarlyData
        },
        [
            {tcp_port, TcpPort},
            {server_name, map_option(ServerName, fun binary_to_list/1)},
            {cacertfile, CaFile},
            {max_frame_size, MaxFrame},
            {connect_timeout, ConnectTimeout},
            {idle_timeout, IdleTimeout},
            {min_quic_connections, MinQuic},
            {max_quic_connections, MaxQuic},
            {validator, map_option(Validator, fun validator/1)}
        ]
    ),
    result(trevrpc_channel:connect(Opts, Timeout)).

-spec set_connection_metadata(pid(), trevrpc_metadata:metadata()) -> result(nil).
set_connection_metadata(Channel, Metadata) ->
    done(trevrpc_channel:set_connection_metadata(Channel, Metadata)).

-spec channel_transport(pid()) -> option(transport()).
channel_transport(Channel) ->
    case trevrpc_channel:transport(Channel) of
        none -> none;
        Name -> {some, transport(Name)}
    end.

-spec close(pid()) -> nil.
close(Channel) ->
    ok = trevrpc_channel:close(Channel),
    nil.

%%% Client calls

-spec unary(pid(), method(), term(), call_options()) ->
    result({reply, term(), trevrpc_metadata:metadata(), trevrpc_metadata:metadata()}).
unary(Channel, {method, Path, _, _, _, _, _, _, _, _, _, _} = Method, Request, Options) ->
    case trevrpc_client:unary(Channel, Path, Request, call_options(Method, Options)) of
        {ok, Reply, #{headers := Headers, trailers := Trailers}} ->
            {ok, {reply, Reply, Headers, Trailers}};
        {error, Status} ->
            {error, status(Status)}
    end.

-spec server_stream(pid(), method(), term(), call_options()) -> result(trevrpc_client:call()).
server_stream(Channel, {method, Path, _, _, _, _, _, _, _, _, _, _} = Method, Request, Options) ->
    result(trevrpc_client:server_stream(Channel, Path, Request, call_options(Method, Options))).

-spec client_stream(pid(), method(), call_options()) -> result(trevrpc_client:call()).
client_stream(Channel, {method, Path, _, _, _, _, _, _, _, _, _, _} = Method, Options) ->
    result(trevrpc_client:client_stream(Channel, Path, call_options(Method, Options))).

-spec bidi(pid(), method(), call_options()) -> result(trevrpc_client:call()).
bidi(Channel, {method, Path, _, _, _, _, _, _, _, _, _, _} = Method, Options) ->
    result(trevrpc_client:bidi(Channel, Path, call_options(Method, Options))).

-spec send(trevrpc_client:call(), term()) ->
    {ok, nil} | {error, {ended, status()} | {invalid, status()}}.
send(Call, Request) ->
    sent(Call, Request, #{}).

%% trevrpc/message_options.MessageOptions, a record of Gleam's Ints, which
%% are not bounded as the runtime's group, layer and urgency are.
-type message_options() ::
    {message_options, integer(), integer(), option(integer())}.

-spec send_with(trevrpc_client:call(), term(), message_options()) ->
    {ok, nil} | {error, {ended, status()} | {invalid, status()}}.
send_with(Call, Request, Options) ->
    case options(Options) of
        {ok, Checked} -> sent(Call, Request, Checked);
        error -> {error, {invalid, invalid_options()}}
    end.

%% The runtime's options for Gleam's, or `error` if they are out of range.
options({message_options, Group, Layer, Urgency}) ->
    Options = maps:merge(
        #{group => Group, layer => Layer},
        case Urgency of
            none -> #{};
            {some, Own} -> #{urgency => Own}
        end
    ),
    try trevrpc_message_options:normalize(Options) of
        _Tag -> {ok, Options}
    catch
        error:badarg -> error
    end.

%% The filters of a supersede, trevrpc/message_options.SupersedeFilter, which
%% are the runtime's `{before_group, Group}` and `{from_layer, Layer}` as they
%% are, or `error` if one is out of range.
filters(Filters) ->
    try trevrpc_message_options:filters(Filters) of
        Checked -> {ok, Checked}
    catch
        error:badarg -> error
    end.

invalid_options() ->
    status(trevrpc_status:new(invalid_argument, <<"message options out of range">>)).

invalid_filters() ->
    status(trevrpc_status:new(invalid_argument, <<"supersede filter out of range">>)).

sent(Call, Request, Options) ->
    Sent = usable(fun() ->
        case trevrpc_client:send(Call, Request, Options) of
            ok -> {ok, nil};
            {invalid, Status} -> {error, {invalid, status(Status)}};
            {error, Status} -> {error, {ended, status(Status)}}
        end
    end),
    case Sent of
        %% usable/1's own: the call cannot be written.
        {error, {status, _, _, _, _} = Status} -> {error, {ended, Status}};
        Result -> Result
    end.

-spec close_send(trevrpc_client:call()) -> result(nil).
close_send(Call) -> usable(fun() -> done(trevrpc_client:close_send(Call)) end).

-spec recv(trevrpc_client:call()) ->
    result({message, term()} | {'end', trevrpc_metadata:metadata()}).
recv(Call) ->
    usable(fun() ->
        case trevrpc_client:recv(Call) of
            {ok, Response} -> {ok, {message, Response}};
            {eof, Trailers} -> {ok, {'end', Trailers}};
            {error, Status} -> {error, status(Status)}
        end
    end).

%% trevrpc/message_timing.MessageTiming.
-type message_timing() ::
    {message_timing, integer(), integer(), pos_integer(), non_neg_integer()}.
-type received() :: {message, term()} | {'end', trevrpc_metadata:metadata()}.

-spec recv_timed(trevrpc_client:call()) ->
    result({received(), option(message_timing())}).
recv_timed(Call) ->
    usable(fun() -> timed(trevrpc_client:recv_timed(Call)) end).

-spec recv_timed_within(trevrpc_client:call(), integer()) ->
    result(option({received(), option(message_timing())})).
recv_timed_within(Call, Milliseconds) ->
    usable(fun() ->
        case trevrpc_client:recv_timed(Call, max(0, Milliseconds)) of
            timeout ->
                {ok, none};
            Result ->
                case timed(Result) of
                    {ok, Received} -> {ok, {some, Received}};
                    {error, _} = Error -> Error
                end
        end
    end).

timed({ok, Response, none}) ->
    {ok, {{message, Response}, none}};
timed(
    {ok, Response, #{
        first_byte_at := First, last_byte_at := Last, wire_size := Size, later_bytes := Later
    }}
) ->
    {ok, {{message, Response}, {some, {message_timing, First, Last, Size, Later}}}};
timed({eof, Trailers}) ->
    {ok, {{'end', Trailers}, none}};
timed({error, Status}) ->
    {error, status(Status)}.

-spec recv_within(trevrpc_client:call(), integer()) ->
    result(option({message, term()} | {'end', trevrpc_metadata:metadata()})).
recv_within(Call, Milliseconds) ->
    usable(fun() ->
        case trevrpc_client:recv(Call, max(0, Milliseconds)) of
            timeout -> {ok, none};
            {ok, Response} -> {ok, {some, {message, Response}}};
            {eof, Trailers} -> {ok, {some, {'end', Trailers}}};
            {error, Status} -> {error, status(Status)}
        end
    end).

-spec close_and_recv(trevrpc_client:call()) -> result(term()).
close_and_recv(Call) -> usable(fun() -> result(trevrpc_client:close_and_recv(Call)) end).

-spec headers(trevrpc_client:call()) -> result(trevrpc_metadata:metadata()).
headers(Call) -> usable(fun() -> result(trevrpc_client:headers(Call)) end).

%% The runtime raises for a call that is finished (after its end, an error or
%% a cancel), whose state it forgot, or that another process started; Gleam's
%% types cannot rule either out, so both are errors.
usable(Fun) ->
    try
        Fun()
    catch
        error:call_finished ->
            {error, status(trevrpc_status:new(failed_precondition, <<"call is finished">>))};
        error:not_owner ->
            {error,
                status(
                    trevrpc_status:new(
                        failed_precondition, <<"call belongs to the process that started it">>
                    )
                )}
    end.

%% A call that does not stream requests has nothing to supersede, which
%% Gleam's types cannot rule out.
-spec supersede(trevrpc_client:call()) -> result(nil).
supersede(Call) ->
    usable(fun() ->
        try trevrpc_client:supersede(Call) of
            ok -> {ok, nil}
        catch
            error:badarg ->
                {error,
                    status(
                        trevrpc_status:new(
                            failed_precondition, <<"call does not stream requests">>
                        )
                    )}
        end
    end).

-spec cancel(trevrpc_client:call()) -> nil.
cancel(Call) ->
    ok = trevrpc_client:cancel(Call),
    nil.

-spec client_set_priority(trevrpc_client:call(), priority()) -> result(nil).
client_set_priority(Call, Priority) ->
    usable(fun() ->
        ok = trevrpc_client:set_priority(Call, priority(Priority)),
        {ok, nil}
    end).

%% A client call's options: the method's schema, with a codec that encodes
%% requests and decodes responses, and the caller's.
call_options(
    Method,
    {options, Timeout, Metadata, MaxMessages, MaxBody, Idle, Priority, MessageTiming, Updates}
) ->
    {method, _Path, Request, Response, _, _, _, _, _, _, _, _} = Method,
    options(
        (schema(Method))#{
            metadata => Metadata,
            codec => codec(Request, Response),
            message_timing => MessageTiming,
            priority_updates => Updates
        },
        [
            {timeout, Timeout},
            {max_response_messages, MaxMessages},
            {max_response_stream_body_size, MaxBody},
            {stream_idle_timeout, Idle},
            {priority, map_option(Priority, fun priority/1)}
        ]
    ).

%%% Servers

-spec route(kind(), method(), function()) -> {binary(), trevrpc_server:route()}.
route(Kind, {method, Path, Request, Response, _, _, _, _, _, _, _, _} = Method, Handler) ->
    Route = (schema(Method))#{
        kind => kind(Kind),
        handler => handler(kind(Kind), Handler),
        codec => codec(Response, Request)
    },
    {Path, Route}.

kind(unary) -> unary;
kind(server_streaming) -> server_streaming;
kind(client_streaming) -> client_streaming;
kind(bidirectional_streaming) -> bidirectional_streaming.

%% Handlers return Results; the runtime takes `{ok, Response}` or `ok`.
handler(unary, Handler) ->
    fun(Request, Call) -> single(Handler(Request, Call)) end;
handler(server_streaming, Handler) ->
    fun(Request, Call) -> streamed(Handler(Request, Call)) end;
handler(client_streaming, Handler) ->
    fun(Call) -> single(Handler(Call)) end;
handler(bidirectional_streaming, Handler) ->
    fun(Call) -> streamed(Handler(Call)) end.

single({ok, Response}) -> {ok, Response};
single({error, Status}) -> {error, to_status(Status)}.

streamed({ok, nil}) -> ok;
streamed({error, Status}) -> {error, to_status(Status)}.

-spec start(server_config()) -> {ok, pid()} | {error, binary()}.
start(
    {config, Port, CertFile, KeyFile, DevCertificate, Resolver, AcmeTlsAlpn, Routes, Tcp, TcpPort,
        TrustedProxies, TrustedUdpProxies, Http, WebTransport, Origins, Fallback, MisdirectedCheck,
        ValidateAll, ValidationRate, EarlyData, MaxFrame, MaxStreams, MaxRequests, Grace,
        StreamIdle, Validator, Authorizer, Interceptors, Telemetry}
) ->
    Invalid = [Origin || Origin <- Origins, trevrpc_admission:normalize_origin(Origin) =:= error],
    Files = CertFile =/= <<>> orelse KeyFile =/= <<>>,
    Credentials =
        case {DevCertificate, Resolver} of
            {none, none} ->
                {ok, #{certfile => CertFile, keyfile => KeyFile}};
            {{some, _}, {some, _}} ->
                {error,
                    <<"a development certificate and a certificate resolver exclude each other">>};
            _ when Files ->
                {error,
                    <<"cert_file and key_file must be empty with a development certificate or a certificate resolver">>};
            {{some, Certificate}, none} ->
                {ok, #{development_certificate => Certificate}};
            {none, {some, Resolve}} ->
                {ok, #{certificate => resolver(Resolve)}}
        end,
    case [Path || {Path, _} <- Routes] -- lists:usort([Path || {Path, _} <- Routes]) of
        _ when Invalid =/= [] ->
            {error, <<"not an origin: ", (hd(Invalid))/binary>>};
        _ when element(1, Credentials) =:= error ->
            Credentials;
        [] ->
            {ok, CredentialOpts} = Credentials,
            Opts = options(
                CredentialOpts#{
                    port => Port,
                    routes => maps:from_list(Routes),
                    tcp => Tcp,
                    trusted_tcp_proxies => TrustedProxies,
                    trusted_udp_proxies => TrustedUdpProxies,
                    http => Http,
                    webtransport => WebTransport,
                    webtransport_admission => trevrpc_admission:same_origin(Origins),
                    misdirected_request_check => MisdirectedCheck,
                    validate_all_addresses => ValidateAll,
                    early_data => EarlyData,
                    acme_tls_alpn => AcmeTlsAlpn,
                    interceptors => Interceptors,
                    telemetry => Telemetry
                },
                [
                    {tcp_port, TcpPort},
                    {address_validation_rate, ValidationRate},
                    {http_fallback, Fallback},
                    {max_frame_size, MaxFrame},
                    {max_streams_per_connection, MaxStreams},
                    {max_concurrent_requests, MaxRequests},
                    {graceful_shutdown_timeout, Grace},
                    {stream_idle_timeout, StreamIdle},
                    {validator, map_option(Validator, fun validator/1)},
                    {authorizer, map_option(Authorizer, fun authorizer/1)}
                ]
            ),
            %% Linked, so that the server stops with the process that started
            %% it; a failed start returns its error without taking it down.
            case trevrpc_server:start_link(Opts) of
                {ok, Server} -> {ok, Server};
                {error, Reason} -> {error, format(Reason)};
                ignore -> {error, <<"ignore">>}
            end;
        [Path | _] ->
            {error, <<"two routes for ", Path/binary>>}
    end.

%% A Gleam authorizer and interceptor as the server takes them. A Gleam
%% `Interceptor` is the server's own, so that ready-made ones, such as the
%% rate limit's, see the whole call.
-spec authorizer(gleam_authorizer()) -> trevrpc_server:authorizer().
authorizer(Authorizer) ->
    fun(Info) ->
        case Authorizer(call_info(Info)) of
            {ok, nil} -> ok;
            {error, Status} -> {error, to_status(Status)}
        end
    end.

-spec interceptor(gleam_interceptor()) -> trevrpc_server:interceptor().
interceptor(Interceptor) ->
    fun(Info) ->
        case Interceptor(call_info(Info)) of
            {ok, none} -> ok;
            {ok, {some, Finish}} -> {ok, fun(Finished) -> Finish(finished(Finished)) end};
            {error, Status} -> {error, to_status(Status)}
        end
    end.

call_info(#{
    method := Method,
    service := Service,
    method_name := Name,
    metadata := Metadata,
    transport := Transport
}) ->
    {call_info, Method, Service, Name, Metadata, transport(Transport)}.

%% The runtime's name of a transport as the Gleam constructor of
%% trevrpc/transport.Transport: the only two that differ are the ones whose
%% names are two words in Gleam.
-spec transport(trevrpc:transport()) -> transport().
transport(webtransport) -> web_transport;
transport(websocket) -> web_socket;
transport(Name) -> Name.

%%% Rate limits

-type rate_policy() :: {policy, integer(), integer()}.
-type rate_options() ::
    {options, [{binary(), rate_policy()}], option(rate_policy()),
        option(fun((call_info()) -> binary())), integer(), integer()}.

-spec rate_limit_start(rate_options()) -> {ok, pid()} | {error, binary()}.
rate_limit_start({options, Policies, Default, Key, Ipv6Prefix, MaxBuckets}) ->
    Methods = [Method || {Method, _} <- Policies],
    case Methods -- lists:usort(Methods) of
        [] ->
            Options = options(
                #{
                    policies => #{Method => rate_policy(Policy) || {Method, Policy} <- Policies},
                    ipv6_prefix => Ipv6Prefix,
                    max_buckets => MaxBuckets
                },
                [
                    {default, map_option(Default, fun rate_policy/1)},
                    {key, map_option(Key, fun(K) -> fun(Info) -> K(call_info(Info)) end end)}
                ]
            ),
            %% Linked, as a server is.
            case trevrpc_rate_limit:start_link(Options) of
                {ok, Limiter} -> {ok, Limiter};
                {error, Reason} -> {error, format(Reason)}
            end;
        [Method | _] ->
            {error, <<"two policies for ", Method/binary>>}
    end.

rate_policy({policy, Requests, Window}) ->
    #{requests => Requests, window => Window}.

%%% Certificates

%% A Gleam resolver as the server takes it: it gets a `Hello` and returns a
%% certificate the FFI made, or `Error(Nil)`.
resolver(Resolve) ->
    fun(#{server_name := ServerName, transport := Transport, acme_challenge := Challenge}) ->
        Name =
            case ServerName of
                undefined -> none;
                _ -> {some, ServerName}
            end,
        case Resolve({hello, Name, Transport, Challenge}) of
            {ok, Certificate} -> {ok, Certificate};
            {error, nil} -> {error, no_certificate}
        end
    end.

-spec certificate_from_dynamic(term()) -> {ok, trevrpc_quic:certificate()} | {error, binary()}.
certificate_from_dynamic(Term) ->
    case trevrpc_quic:certificate(Term) of
        {ok, Certificate} -> {ok, Certificate};
        error -> {error, <<"not a certificate with its key">>}
    end.

-spec certificate_from_pem(binary(), binary()) ->
    {ok, trevrpc_quic:certificate()} | {error, binary()}.
certificate_from_pem(CertPem, KeyPem) ->
    case trevrpc_quic:pem_certificate(CertPem, KeyPem) of
        {ok, Certificate} -> {ok, Certificate};
        {error, {no_certificate, pem}} -> {error, <<"no certificate in the PEM">>};
        {error, {no_private_key, pem}} -> {error, <<"no private key in the PEM">>};
        {error, {encrypted_private_key, pem}} -> {error, <<"the private key is encrypted">>};
        {error, {invalid_private_key, pem}} -> {error, <<"the private key cannot be decoded">>};
        {error, invalid_certificate} -> {error, <<"the certificate cannot be decoded">>};
        {error, key_mismatch} -> {error, <<"the private key is not the certificate's">>}
    end.

%%% Development certificates

-spec dev_certificate_start([binary()]) -> {ok, pid()} | {error, binary()}.
dev_certificate_start(Hosts) ->
    case trevrpc_dev_certificate:start_link(#{hosts => Hosts}) of
        {ok, Certificate} -> {ok, Certificate};
        {error, Reason} -> {error, format(Reason)};
        ignore -> {error, <<"ignore">>}
    end.

-spec dev_certificate_handler(pid()) -> fun((trevrpc_http_request:req()) -> nil).
dev_certificate_handler(Certificate) ->
    Handler = trevrpc_dev_certificate:handler(Certificate),
    fun(Req) ->
        _ = Handler(Req),
        nil
    end.

-spec dev_certificate_stop(pid()) -> nil.
dev_certificate_stop(Certificate) ->
    try trevrpc_dev_certificate:stop(Certificate) of
        ok -> nil
    catch
        exit:_ -> nil
    end.

-spec rate_limit_interceptor(pid()) -> trevrpc_server:interceptor().
rate_limit_interceptor(Limiter) ->
    trevrpc_rate_limit:interceptor(Limiter).

-spec rate_limit_stop(pid()) -> nil.
rate_limit_stop(Limiter) ->
    try trevrpc_rate_limit:stop(Limiter) of
        ok -> nil
    catch
        exit:_ -> nil
    end.

finished(#{method := Method, service := Service, method_name := Name} = Finished) ->
    #{status := Status, elapsed := Elapsed} = Finished,
    {finished, Method, Service, Name, status(Status), Elapsed}.

-spec port(pid()) -> {ok, inet:port_number()} | {error, nil}.
port(Server) ->
    listening(fun() -> trevrpc_server:port(Server) end).

-spec tcp_port(pid()) -> {ok, inet:port_number()} | {error, nil}.
tcp_port(Server) ->
    listening(fun() -> trevrpc_server:tcp_port(Server) end).

listening(Port) ->
    case unless_down(Port, {error, down}) of
        {ok, Number} -> {ok, Number};
        {error, _} -> {error, nil}
    end.

%% Stopping a server that is already down does nothing.
-spec stop(pid()) -> nil.
stop(Server) ->
    _ = unless_down(fun() -> trevrpc_server:stop(Server) end, ok),
    nil.

%% A call to a server that is down, or goes down while the call waits (as
%% during a stop), exits with the server's exit reason; that is `Down`. A
%% timeout leaves the server up, so it still exits.
unless_down(Call, Down) ->
    try
        Call()
    catch
        exit:{Reason, {gen_server, call, _}} when Reason =/= timeout -> Down
    end.

%%% Server calls

-spec handler_transport(trevrpc_call:call()) -> transport().
handler_transport(Call) -> transport(trevrpc_call:transport(Call)).

%% trevrpc/connection_stats.ConnectionStats.
-type connection_stats() ::
    {connection_stats, transport(), option(non_neg_integer()), option(non_neg_integer()),
        option(non_neg_integer()), option(non_neg_integer()), option(non_neg_integer()),
        option(non_neg_integer()), option(non_neg_integer()), option(non_neg_integer()),
        option(non_neg_integer())}.

-spec connection_stats(trevrpc_call:call()) -> connection_stats().
connection_stats(Call) ->
    gleam_connection_stats(trevrpc_call:connection_stats(Call)).

-spec channel_connection_stats(pid()) -> option(connection_stats()).
channel_connection_stats(Channel) ->
    case trevrpc_channel:connection_stats(Channel) of
        none -> none;
        Stats -> {some, gleam_connection_stats(Stats)}
    end.

-spec gleam_connection_stats(trevrpc_connection_stats:stats()) -> connection_stats().
gleam_connection_stats(#{transport := Transport} = Stats) ->
    Get = fun(Key) ->
        case Stats of
            #{Key := Value} -> {some, Value};
            #{} -> none
        end
    end,
    {connection_stats, transport(Transport), Get(smoothed_rtt), Get(min_rtt), Get(latest_rtt),
        Get(rtt_variation), Get(congestion_window), Get(bytes_sent), Get(packets_sent),
        Get(bytes_lost), Get(packets_lost)}.

-spec supersede_matching(trevrpc_client:call(), list()) -> result(nil).
supersede_matching(Call, Filters) ->
    case filters(Filters) of
        {ok, Checked} ->
            usable(fun() ->
                try trevrpc_client:supersede(Call, Checked) of
                    ok -> {ok, nil}
                catch
                    error:badarg ->
                        {error,
                            status(
                                trevrpc_status:new(
                                    failed_precondition, <<"call does not stream requests">>
                                )
                            )}
                end
            end);
        error ->
            {error, invalid_filters()}
    end.

-spec handler_recv(trevrpc_call:call()) -> result(option(term())).
handler_recv(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Request} -> {ok, {some, Request}};
        eof -> {ok, none};
        {error, Status} -> {error, status(Status)}
    end.

-spec handler_send(trevrpc_call:call(), term()) -> result(nil).
handler_send(Call, Response) -> done(trevrpc_call:send(Call, Response)).

-spec handler_send_with(trevrpc_call:call(), term(), message_options()) -> result(nil).
handler_send_with(Call, Response, Options) ->
    case options(Options) of
        {ok, Checked} -> done(trevrpc_call:send(Call, Response, Checked));
        error -> {error, invalid_options()}
    end.

-spec send_headers(trevrpc_call:call(), trevrpc_metadata:metadata()) -> result(nil).
send_headers(Call, Headers) -> done(trevrpc_call:send_headers(Call, Headers)).

-spec set_trailers(trevrpc_call:call(), trevrpc_metadata:metadata()) -> nil.
set_trailers(Call, Trailers) ->
    ok = trevrpc_call:set_trailers(Call, Trailers),
    nil.

-spec set_priority(trevrpc_call:call(), priority()) -> nil.
set_priority(Call, Priority) ->
    ok = trevrpc_call:set_priority(Call, priority(Priority)),
    nil.

-spec handler_supersede(trevrpc_call:call()) -> nil.
handler_supersede(Call) ->
    ok = trevrpc_call:supersede(Call),
    nil.

-spec handler_supersede_matching(trevrpc_call:call(), list()) -> result(nil).
handler_supersede_matching(Call, Filters) ->
    case filters(Filters) of
        {ok, Checked} ->
            ok = trevrpc_call:supersede(Call, Checked),
            {ok, nil};
        error ->
            {error, invalid_options()}
    end.

-spec request_priority(trevrpc_call:call()) -> option(priority()).
request_priority(Call) ->
    case trevrpc_call:request_priority(Call) of
        undefined ->
            none;
        #{urgency := Urgency, incremental := Incremental} ->
            {some, {priority, Urgency, Incremental}}
    end.

%%% HTTP fallback requests

-spec http_header(trevrpc_http_request:req(), binary()) -> {ok, binary()} | {error, nil}.
http_header(Req, Name) ->
    case trevrpc_http_request:header(Name, Req) of
        undefined -> {error, nil};
        Value -> {ok, Value}
    end.

-spec http_peer(trevrpc_http_request:req()) ->
    {ok, {peer, binary(), inet:port_number()}} | {error, nil}.
http_peer(Req) ->
    case trevrpc_http_request:peer(Req) of
        {Address, Port} -> {ok, {peer, list_to_binary(inet:ntoa(Address)), Port}};
        undefined -> {error, nil}
    end.

-spec http_read_body(trevrpc_http_request:req(), {read_options, integer(), integer()}) ->
    {ok, {more | last, binary(), trevrpc_http_request:req()}} | {error, nil}.
http_read_body(Req, {read_options, Length, Timeout}) ->
    case
        trevrpc_http_request:read_body(Req, #{length => max(1, Length), timeout => max(0, Timeout)})
    of
        {more, Data, Next} -> {ok, {more, Data, Next}};
        {ok, Data, Next} -> {ok, {last, Data, Next}};
        {error, _} -> {error, nil}
    end.

-spec http_reply(
    trevrpc_http_request:req(), 100..599, trevrpc_http_request:headers(), iodata()
) -> {ok, nil} | {error, nil}.
http_reply(Req, Status, Headers, Body) ->
    sent(trevrpc_http_request:reply(Req, Status, Headers, Body)).

-spec http_stream_reply(trevrpc_http_request:req(), 100..599, trevrpc_http_request:headers()) ->
    {ok, nil} | {error, nil}.
http_stream_reply(Req, Status, Headers) ->
    sent(trevrpc_http_request:stream_reply(Req, Status, Headers)).

-spec http_stream_body(trevrpc_http_request:req(), iodata(), boolean()) ->
    {ok, nil} | {error, nil}.
http_stream_body(Req, Data, Fin) ->
    IsFin =
        case Fin of
            true -> fin;
            false -> nofin
        end,
    sent(trevrpc_http_request:stream_body(Req, Data, IsFin)).

sent(ok) -> {ok, nil};
sent({error, _}) -> {error, nil}.

%%% Conversions

%% A method's schema options, as routes and calls take them.
schema(
    {method, _Path, _, _, RequestType, ResponseType, RequestMode, ResponseMode, RequestDelivery,
        ResponseDelivery, Priority, EarlyData}
) ->
    Options = maps:from_list(
        [{request_type, RequestType} || RequestType =/= <<>>] ++
            [{response_type, ResponseType} || ResponseType =/= <<>>] ++
            [{priority, priority(P)} || {some, P} <- [Priority]] ++
            [{early_data, true} || EarlyData]
    ),
    Options#{
        compression => #{requests => mode(RequestMode), responses => mode(ResponseMode)},
        delivery => #{requests => RequestDelivery, responses => ResponseDelivery}
    }.

%% A Gleam `Priority` as the runtime takes one: urgencies below 0 count as
%% 0, as the runtime counts those above 7 as 7.
priority({priority, Urgency, Incremental}) ->
    #{urgency => max(0, Urgency), incremental => Incremental}.

mode(no_compression) -> none;
mode(message_compression) -> message;
mode(stream_compression) -> stream.

%% A codec that encodes with `Out`'s encoder and decodes with `In`'s
%% decoder, raising for a message it cannot decode, as the runtime expects.
codec({codec, Encode, _}, {codec, _, Decode}) ->
    #{
        encode => Encode,
        decode => fun(Bin) ->
            case Decode(Bin) of
                {ok, Message} -> Message;
                {error, nil} -> erlang:error(badarg)
            end
        end
    }.

%% A Gleam validator as the runtime takes one: `none` for `None`, and a
%% check whose `Nil` is `ok` and whose Gleam status is the runtime's.
validator(Validator) ->
    fun(Type) ->
        case Validator(Type) of
            none ->
                none;
            {some, Check} ->
                {ok, fun(Request, Encoded) ->
                    case Check(Request, Encoded) of
                        {ok, nil} -> ok;
                        {error, Status} -> {error, to_status(Status)}
                    end
                end}
        end
    end.

%%% Statuses and bearer credentials

-spec with_retry_delay(status(), integer()) -> status().
with_retry_delay(Status, Milliseconds) ->
    status(trevrpc_status:with_retry_delay(to_status(Status), Milliseconds)).

-spec retry_delay(status()) -> {ok, non_neg_integer()} | {error, nil}.
retry_delay(Status) ->
    case trevrpc_status:retry_delay(to_status(Status)) of
        {ok, Delay} -> {ok, Delay};
        error -> {error, nil}
    end.

-spec bearer_token(trevrpc_metadata:metadata()) -> {ok, binary()} | {error, status()}.
bearer_token(Metadata) ->
    case trevrpc_bearer:token(Metadata) of
        {ok, Token} -> {ok, Token};
        {error, Status} -> {error, status(Status)}
    end.

-spec bearer_metadata(binary()) -> {ok, trevrpc_metadata:metadata()} | {error, status()}.
bearer_metadata(Token) ->
    case trevrpc_bearer:metadata(Token) of
        {ok, Metadata} -> {ok, Metadata};
        {error, Status} -> {error, status(Status)}
    end.

%%% Violations

%% A Gleam violation, with its unset fields at their zero values, as a
%% trevrpc_violations map, which leaves them out.
-type violation() ::
    {violation, [path_element()], [path_element()], binary(), binary(), boolean()}.
-type path_element() ::
    {field_path_element, integer(), binary(), option(field_type()), option(field_type()),
        option(field_type()), option(trevrpc_violations:subscript())}.
%% A FieldType: a constructor of field_types/0, or `{unknown_type, N}`.
-type field_type() :: atom() | {unknown_type, integer()}.

-spec violations_status([violation()]) -> status().
violations_status(Violations) ->
    status(trevrpc_violations:status([violation_map(Violation) || Violation <- Violations])).

-spec violations_from_status(status()) -> {ok, [violation()]} | {error, nil}.
violations_from_status(Status) ->
    case trevrpc_violations:from_status(to_status(Status)) of
        {ok, Violations} ->
            %% A Gleam String is UTF-8, which a peer's strings need not be.
            try
                {ok, [violation_record(Violation) || Violation <- Violations]}
            catch
                throw:not_utf8 -> {error, nil}
            end;
        error ->
            {error, nil}
    end.

-spec violation_to_string(violation()) -> binary().
violation_to_string(Violation) ->
    iolist_to_binary(trevrpc_violations:format(violation_map(Violation))).

violation_map({violation, Field, Rule, RuleId, Message, ForKey}) ->
    maps:from_list(
        [{field, path_map(Field)} || Field =/= []] ++
            [{rule, path_map(Rule)} || Rule =/= []] ++
            [{rule_id, RuleId} || RuleId =/= <<>>] ++
            [{message, Message} || Message =/= <<>>] ++
            [{for_key, true} || ForKey]
    ).

path_map(Elements) ->
    #{
        elements => [
            maps:from_list(
                [{field_number, Number} || Number =/= 0] ++
                    [{field_name, Name} || Name =/= <<>>] ++
                    [
                        {Key, type_map(Type)}
                     || {Key, {some, Type}} <- [
                            {field_type, FieldType}, {key_type, KeyType}, {value_type, ValueType}
                        ]
                    ] ++
                    [{subscript, Subscript} || {some, Subscript} <- [Sub]]
            )
         || {field_path_element, Number, Name, FieldType, KeyType, ValueType, Sub} <- Elements
        ]
    }.

violation_record(Violation) ->
    {violation, path_record(maps:get(field, Violation, #{})),
        path_record(maps:get(rule, Violation, #{})), utf8(maps:get(rule_id, Violation, <<>>)),
        utf8(maps:get(message, Violation, <<>>)), maps:get(for_key, Violation, false)}.

path_record(Path) ->
    [
        {field_path_element, maps:get(field_number, Element, 0),
            utf8(maps:get(field_name, Element, <<>>)), type_option(field_type, Element),
            type_option(key_type, Element), type_option(value_type, Element),
            case Element of
                #{subscript := {string_key, Key}} -> {some, {string_key, utf8(Key)}};
                #{subscript := Subscript} -> {some, Subscript};
                #{} -> none
            end}
     || Element <- maps:get(elements, Path, [])
    ].

utf8(Bin) ->
    case trevrpc_pb:valid_utf8(Bin) of
        true -> Bin;
        false -> throw(not_utf8)
    end.

type_option(Key, Element) ->
    case Element of
        #{Key := Number} when is_integer(Number) -> {some, {unknown_type, Number}};
        #{Key := Type} -> {some, element(2, lists:keyfind(Type, 1, field_types()))};
        #{} -> none
    end.

type_map({unknown_type, Number}) -> Number;
type_map(Type) -> element(1, lists:keyfind(Type, 2, field_types())).

%% trevrpc_violations' field types and Gleam's FieldType constructors.
field_types() ->
    [
        {'TYPE_DOUBLE', type_double},
        {'TYPE_FLOAT', type_float},
        {'TYPE_INT64', type_int64},
        {'TYPE_UINT64', type_uint64},
        {'TYPE_INT32', type_int32},
        {'TYPE_FIXED64', type_fixed64},
        {'TYPE_FIXED32', type_fixed32},
        {'TYPE_BOOL', type_bool},
        {'TYPE_STRING', type_string},
        {'TYPE_GROUP', type_group},
        {'TYPE_MESSAGE', type_message},
        {'TYPE_BYTES', type_bytes},
        {'TYPE_UINT32', type_uint32},
        {'TYPE_ENUM', type_enum},
        {'TYPE_SFIXED32', type_sfixed32},
        {'TYPE_SFIXED64', type_sfixed64},
        {'TYPE_SINT32', type_sint32},
        {'TYPE_SINT64', type_sint64}
    ].

format(Reason) ->
    unicode:characters_to_binary(io_lib:format("~0p", [Reason])).

%% Options set to `{some, Value}` added to `Map`.
options(Map, Options) ->
    maps:merge(Map, #{Key => Value || {Key, {some, Value}} <- Options}).

map_option(none, _Fun) -> none;
map_option({some, Value}, Fun) -> {some, Fun(Value)}.

result({ok, Value}) -> {ok, Value};
result({error, Status}) -> {error, status(Status)}.

done(ok) -> {ok, nil};
done({error, Status}) -> {error, status(Status)}.

%% A runtime status as a Gleam `Status`.
-spec status(trevrpc_status:status()) -> status().
status(Status) ->
    {status, maps:get(code, Status, ok), maps:get(message, Status, <<>>),
        maps:get(metadata, Status, #{}), [
            {detail, maps:get(type, Detail, <<>>), maps:get(value, Detail, <<>>)}
         || Detail <- maps:get(details, Status, [])
        ]}.

to_status({status, Code, Message, Metadata, Details}) ->
    #{
        code => Code,
        message => Message,
        metadata => Metadata,
        details => [#{type => Type, value => Value} || {detail, Type, Value} <- Details]
    }.
