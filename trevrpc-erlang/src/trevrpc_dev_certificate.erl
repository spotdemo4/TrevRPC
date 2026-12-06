-module(trevrpc_dev_certificate).
-moduledoc """
A self-signed ECDSA P-256 certificate for local development that
rotates itself, as the Go and Rust runtimes have, so that a server works
without any certificate setup and browsers can trust it through the
WebTransport `serverCertificateHashes` option, which accepts only
certificates valid for at most 14 days. Production servers use a
certificate from a certificate authority instead.

Each certificate is valid for 13 days and presented for 6, and the next
one is generated a period ahead. `hashes/1` and the JSON a server
publishes list both, so a page that fetched them before a rotation still
trusts the certificate presented after it; `pem/1` has both too,
for native clients to trust as roots.

A development certificate is a process that holds its certificates, so
it starts before the servers that present it:

```erlang
{ok, Certificate} = trevrpc_dev_certificate:start_link(),
{ok, Server} = trevrpc_server:start_link(#{
    port => 4433, development_certificate => Certificate, webtransport => true,
    routes => Routes
}),
ok = file:write_file("trevrpc-cert.pem", trevrpc_dev_certificate:pem(Certificate)).
```

A server with `development_certificate` presents the certificate over
QUIC and TCP, so it takes no `cert`, `certfile`, `key` or `keyfile`, and
it answers `GET` and `HEAD` requests for its HTTP path followed by
`/certificate-hashes` with the hashes as JSON, such as
`[{"algorithm":"sha-256","value":"<hex>"}]`, over every HTTP version it
speaks, for the JavaScript client's `fetchServerCertificateHashes`
option: a web app mounts and proxies nothing. `handler/1` answers
the same, for publishing the hashes elsewhere, such as from the HTTP
fallback of the server that serves the web app.
""".

-behaviour(gen_server).

-export([start_link/0, start_link/1, start/0, start/1, stop/1]).
-export([credentials/1, hashes/1, pem/1, handler/1]).
-export([init/1, handle_call/3, handle_cast/2]).

%% Called by trevrpc_server and trevrpc_server_conn.
-export([hashes_path/1, hashes_response/2]).

-export_type([certificate/0, options/0]).

%% The certificate records, whose fields public_key leaves untyped, which
%% warn_untyped_record would fail the build over.
% elp:ignore W0054 (no_nowarn_suppressions)
-compile(nowarn_untyped_record).
-include_lib("public_key/include/public_key.hrl").

%% The process, or the name it was registered under.
-type certificate() :: pid() | atom().

%% `hosts`: the DNS names and IP addresses the certificates cover, `localhost`,
%% `127.0.0.1` and `::1` by default. `name`: the name to register the process
%% under.
-type options() :: #{hosts => [unicode:chardata(), ...], name => atom()}.

-define(DAY, 86400).
%% How long each certificate is valid, in seconds. Browsers trust a
%% certificate by hash only when it is valid for at most 14 days.
-define(LIFETIME, (13 * ?DAY)).
%% How long each certificate is presented before the next replaces it,
%% which leaves it a week of validity for the connections that verified it.
-define(PERIOD, (6 * ?DAY)).
%% How long before it is first presented each certificate's validity
%% starts, for clients whose clocks are behind.
-define(BACKDATE, 3600).
-define(DEFAULT_HOSTS, ["localhost", "127.0.0.1", "::1"]).
-define(HASHES_SUFFIX, <<"/certificate-hashes">>).

-ifdef(TEST).
%% Tests set the clock, in seconds of system time.
-define(CLOCK(Opts), maps:get(clock, Opts, fun system_time/0)).
-define(TEST_OPTIONS, [clock]).
-else.
-define(CLOCK(Opts), fun system_time/0).
-define(TEST_OPTIONS, []).
-endif.

-record(generated, {
    %% The certificate and key as trevrpc_server and erlang_quic take them.
    credentials :: #{cert := binary(), key := #'ECPrivateKey'{}, cert_chain := []},
    hash :: <<_:256>>,
    pem :: binary(),
    %% When the next certificate replaces this one, in seconds.
    present_until :: integer()
}).

-record(state, {
    %% The names as the certificates cover them.
    names :: [{dNSName, string()} | {iPAddress, [byte()]}],
    clock :: fun(() -> integer()),
    %% The certificate being presented and the one that replaces it.
    current :: #generated{},
    next :: #generated{}
}).

-doc """
Starts a development certificate for `localhost`, `127.0.0.1` and
`::1`, linked to the calling process.
""".
-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    start_link(#{}).

-doc """
Starts a development certificate, linked to the calling process. An
error says which option is invalid.
""".
-spec start_link(options()) -> {ok, pid()} | ignore | {error, term()}.
start_link(Opts) ->
    start(start_link, Opts).

-doc """
Starts a development certificate for `localhost`, `127.0.0.1` and
`::1`, not linked to the calling process.
""".
-spec start() -> {ok, pid()} | ignore | {error, term()}.
start() ->
    start(#{}).

-doc """
Starts a development certificate, not linked to the calling
process.
""".
-spec start(options()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    start(start, Opts).

start(Start, Opts) when is_map(Opts) ->
    maybe
        [] ?= maps:keys(maps:without([hosts, name | ?TEST_OPTIONS], Opts)),
        {ok, Names} ?= names(maps:get(hosts, Opts, ?DEFAULT_HOSTS)),
        Init = {Names, ?CLOCK(Opts)},
        case Opts of
            #{name := Name} when is_atom(Name) ->
                gen_server:Start({local, Name}, ?MODULE, Init, []);
            #{name := _} ->
                {error, {invalid_option, name}};
            #{} ->
                gen_server:Start(?MODULE, Init, [])
        end
    else
        [Key | _] -> {error, {invalid_option, Key}};
        {error, _} = Error -> Error
    end;
start(_Start, _Opts) ->
    {error, {invalid_option, options}}.

-spec stop(certificate()) -> ok.
stop(Certificate) ->
    gen_server:stop(Certificate).

-doc """
The certificate being presented, rotated first when its period is
over, with its key, as `trevrpc_server` and erlang_quic take them.
""".
-spec credentials(certificate()) -> #{cert := binary(), key := term(), cert_chain := []}.
credentials(Certificate) ->
    gen_server:call(Certificate, credentials).

-doc """
The SHA-256 hashes of the current and the next certificate, for
`serverCertificateHashes`.
""".
-spec hashes(certificate()) -> [<<_:256>>, ...].
hashes(Certificate) ->
    gen_server:call(Certificate, hashes).

-doc """
The current and the next certificate PEM-encoded, for native clients
to trust as roots. A client that loads them keeps trusting the server
across one rotation.
""".
-spec pem(certificate()) -> binary().
pem(Certificate) ->
    gen_server:call(Certificate, pem).

-doc """
An HTTP fallback handler (see `m:trevrpc_http_request`) that
answers `GET` and `HEAD` requests with the hashes as JSON, as a server
with `development_certificate` answers them at its HTTP path followed by
`/certificate-hashes`. Its responses allow any origin to read them. Use
it only to publish the hashes elsewhere, such as on the server that
serves the web app, and point the client's `serverCertificateHashesUrl`
option at it.
""".
-spec handler(certificate()) -> trevrpc_http_request:handler().
handler(Certificate) ->
    fun(Req) ->
        {Status, Headers, Body} = hashes_response(Certificate, trevrpc_http_request:method(Req)),
        trevrpc_http_request:reply(Req, Status, Headers, Body)
    end.

%% The path of the hashes on a server whose HTTP path is
%% `HttpPath`.
-doc false.
-spec hashes_path(binary()) -> binary().
hashes_path(HttpPath) ->
    <<(string:trim(HttpPath, trailing, "/"))/binary, ?HASHES_SUFFIX/binary>>.

%% The answer to a request with `Method` for the hashes: the
%% hashes of `Certificate`, or a `404` without one, which tells the
%% JavaScript client that the browser trusts the server's certificate
%% already. Every answer allows any origin to read it, as a development web
%% server such as Vite serves the page from another origin than the TrevRPC
%% server. The hashes are no secret: any client that connects sees the
%% certificate.
-doc false.
-spec hashes_response(certificate() | undefined, binary()) ->
    {100..599, [{binary(), binary()}], binary()}.
hashes_response(undefined, _Method) ->
    {404, cors([{<<"content-type">>, <<"text/plain; charset=utf-8">>}]), <<"not found\n">>};
hashes_response(Certificate, Method) when Method =:= <<"GET">>; Method =:= <<"HEAD">> ->
    try hashes(Certificate) of
        Hashes ->
            Headers = cors([
                {<<"content-type">>, <<"application/json">>},
                {<<"cache-control">>, <<"no-store">>}
            ]),
            Body =
                case Method of
                    <<"HEAD">> -> <<>>;
                    <<"GET">> -> hashes_json(Hashes)
                end,
            {200, Headers, Body}
    catch
        exit:_ ->
            Headers = cors([{<<"content-type">>, <<"text/plain; charset=utf-8">>}]),
            {500, Headers, <<"development certificate unavailable\n">>}
    end;
hashes_response(_Certificate, _Method) ->
    Headers = cors([
        {<<"content-type">>, <<"text/plain; charset=utf-8">>}, {<<"allow">>, <<"GET, HEAD">>}
    ]),
    {405, Headers, <<"method not allowed\n">>}.

cors(Headers) ->
    [{<<"access-control-allow-origin">>, <<"*">>} | Headers].

%% Each hash as a WebTransport serverCertificateHashes entry with a hex
%% value.
hashes_json(Hashes) ->
    Entries = [
        <<"{\"algorithm\":\"sha-256\",\"value\":\"", (binary:encode_hex(Hash, lowercase))/binary,
            "\"}">>
     || Hash <- Hashes
    ],
    iolist_to_binary([$[, lists:join($,, Entries), $]]).

%%% gen_server

-spec init({[tuple()], fun(() -> integer())}) -> {ok, #state{}}.
init({Names, Clock}) ->
    {Current, Next} = generate_pair(Names, Clock()),
    {ok, #state{names = Names, clock = Clock, current = Current, next = Next}}.

-spec handle_call(credentials | hashes | pem, gen_server:from(), #state{}) ->
    {reply, term(), #state{}}.
handle_call(Request, _From, State0) ->
    #state{current = Current, next = Next} = State = rotate(State0),
    Reply =
        case Request of
            credentials -> Current#generated.credentials;
            hashes -> [Current#generated.hash, Next#generated.hash];
            pem -> <<(Current#generated.pem)/binary, (Next#generated.pem)/binary>>
        end,
    {reply, Reply, State}.

-spec handle_cast(term(), #state{}) -> {noreply, #state{}}.
handle_cast(_Request, State) ->
    {noreply, State}.

%% The certificates for the clock's time, rotated when the current one's
%% period is over.
rotate(#state{names = Names, clock = Clock, current = Current, next = Next} = State) ->
    Now = Clock(),
    if
        Now < Current#generated.present_until ->
            State;
        Now < Next#generated.present_until ->
            State#state{current = Next, next = generate(Names, Next#generated.present_until)};
        true ->
            %% Both periods are over, as after the machine slept: start
            %% afresh.
            {NewCurrent, NewNext} = generate_pair(Names, Now),
            State#state{current = NewCurrent, next = NewNext}
    end.

%%% Certificates

system_time() ->
    erlang:system_time(second).

%% Names that parse as IP addresses become IP address names, as in Go and
%% Rust; an empty list means the defaults.
names([]) ->
    names(?DEFAULT_HOSTS);
names(Hosts) when is_list(Hosts) ->
    try
        {ok, [name(unicode:characters_to_list(Host)) || Host <- Hosts]}
    catch
        error:_ -> {error, {invalid_option, hosts}}
    end;
names(_Hosts) ->
    {error, {invalid_option, hosts}}.

name([_ | _] = Host) ->
    case inet:parse_strict_address(Host) of
        {ok, {A, B, C, D}} ->
            {iPAddress, [A, B, C, D]};
        {ok, Address} ->
            {iPAddress, binary_to_list(<<<<Word:16>> || Word <- tuple_to_list(Address)>>)};
        {error, einval} ->
            {dNSName, Host}
    end.

%% A certificate presented from `Now` and the one after it.
generate_pair(Names, Now) ->
    Current = generate(Names, Now),
    {Current, generate(Names, Current#generated.present_until)}.

%% A certificate presented from `PresentFrom` for one period: self-signed,
%% for no subject but the names, which is what Go and Rust generate.
generate(Names, PresentFrom) ->
    Key = public_key:generate_key({namedCurve, ?secp256r1}),
    #'ECPrivateKey'{publicKey = PublicKey} = Key,
    NotBefore = PresentFrom - ?BACKDATE,
    Name = {rdnSequence, []},
    Tbs = #'OTPTBSCertificate'{
        version = v3,
        %% A positive serial number of at most 20 octets (RFC 5280 Section
        %% 4.1.2.2).
        serialNumber = binary:decode_unsigned(crypto:strong_rand_bytes(16)) + 1,
        signature = #'SignatureAlgorithm'{algorithm = ?'ecdsa-with-SHA256'},
        issuer = Name,
        validity = #'Validity'{
            notBefore = asn1_time(NotBefore), notAfter = asn1_time(NotBefore + ?LIFETIME)
        },
        subject = Name,
        subjectPublicKeyInfo = #'OTPSubjectPublicKeyInfo'{
            algorithm = #'PublicKeyAlgorithm'{
                algorithm = ?'id-ecPublicKey', parameters = {namedCurve, ?secp256r1}
            },
            subjectPublicKey = #'ECPoint'{point = PublicKey}
        },
        extensions = [
            %% Critical, as the subject is empty (RFC 5280 Section 4.2.1.6).
            #'Extension'{extnID = ?'id-ce-subjectAltName', critical = true, extnValue = Names},
            #'Extension'{
                extnID = ?'id-ce-keyUsage', critical = true, extnValue = [digitalSignature]
            },
            #'Extension'{
                extnID = ?'id-ce-extKeyUsage', critical = false, extnValue = [?'id-kp-serverAuth']
            }
        ]
    },
    Der = public_key:pkix_sign(Tbs, Key),
    #generated{
        credentials = #{cert => Der, key => Key, cert_chain => []},
        hash = crypto:hash(sha256, Der),
        pem = public_key:pem_encode([{'Certificate', Der, not_encrypted}]),
        present_until = PresentFrom + ?PERIOD
    }.

%% UTCTime through 2049, GeneralizedTime from 2050 (RFC 5280 Section
%% 4.1.2.5).
asn1_time(Seconds) ->
    {{Year, Month, Day}, {Hour, Minute, Second}} =
        calendar:system_time_to_universal_time(Seconds, second),
    Time = io_lib:format("~2..0b~2..0b~2..0b~2..0b~2..0bZ", [Month, Day, Hour, Minute, Second]),
    if
        Year >= 1950, Year < 2050 ->
            {utcTime, lists:flatten(io_lib:format("~2..0b", [Year rem 100]) ++ Time)};
        true ->
            {generalTime, lists:flatten(io_lib:format("~4..0b", [Year]) ++ Time)}
    end.
