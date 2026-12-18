%% The development certificate: its rotation, what it certifies, the hashes
%% a server publishes over HTTP/3, HTTP/2 and HTTP/1.1, and a server that
%% presents it over QUIC and TCP to clients that trust its PEM. The cases
%% mirror the Go and Rust development certificate tests.
-module(trevrpc_dev_certificate_tests).

-include_lib("eunit/include/eunit.hrl").
%% The certificate records, whose fields public_key leaves untyped, which
%% warn_untyped_record would fail the build over.
% elp:ignore W0054 (no_nowarn_suppressions)
-compile(nowarn_untyped_record).
-include_lib("public_key/include/public_key.hrl").

-import(trevrpc_test_http, [close/1, exchange/3, request/3, header/2]).

-define(UNARY, <<"/test.Echo/Unary">>).
-define(DAY, 86400).
-define(PERIOD, (6 * ?DAY)).
%% The test clock's start, in seconds of system time.
-define(START, (20000 * ?DAY)).
-define(HASHES, <<"/trevrpc/certificate-hashes">>).
%% call_test/2's waits for each channel to be ready and each call, in ms,
%% and its case's timeout, in s: the sum and 5 s for the rest.
-define(FIRST_READY, 25000).
-define(READY, 10000).
-define(CALL, 10000).
-define(CALL_TEST_TIMEOUT, ((?FIRST_READY + ?READY + 2 * ?CALL) div 1000 + 5)).

%%% Rotation

rotation_test_() ->
    certificate_cases([
        fun rotates_to_the_advertised_next_certificate/0,
        fun starts_afresh_after_both_periods/0,
        fun validity_period/0,
        fun validity_after_2049/0
    ]).

%% Each case starts a development certificate. The first one in a run loads
%% crypto and the public_key modules that build certificates, which takes
%% longer than eunit's default 5 s on a loaded machine, so each gets 30 s.
certificate_cases(Cases) ->
    [{timeout, 30, Case} || Case <- Cases].

%% A development certificate whose clock the test sets: it reads the
%% atomics ref `Clock`.
start_at(Opts) ->
    Clock = atomics:new(1, [{signed, true}]),
    ok = atomics:put(Clock, 1, ?START),
    {ok, Certificate} = trevrpc_dev_certificate:start_link(Opts#{
        clock => fun() -> atomics:get(Clock, 1) end
    }),
    {Certificate, Clock}.

presented_hash(Certificate) ->
    #{cert := Der} = trevrpc_dev_certificate:credentials(Certificate),
    crypto:hash(sha256, Der).

rotates_to_the_advertised_next_certificate() ->
    {Certificate, Clock} = start_at(#{}),
    [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
    ?assertNotEqual(Current, Next),
    ?assertEqual(Current, presented_hash(Certificate)),

    ok = atomics:put(Clock, 1, ?START + ?PERIOD - 1),
    ?assertEqual(Current, presented_hash(Certificate)),

    ok = atomics:put(Clock, 1, ?START + ?PERIOD),
    ?assertEqual(Next, presented_hash(Certificate)),
    [Second, Third] = trevrpc_dev_certificate:hashes(Certificate),
    ?assertEqual(Next, Second),
    ?assertNotEqual(Current, Third),
    ?assertNotEqual(Next, Third),
    ok = trevrpc_dev_certificate:stop(Certificate).

starts_afresh_after_both_periods() ->
    {Certificate, Clock} = start_at(#{}),
    [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
    ok = atomics:put(Clock, 1, ?START + 3 * ?PERIOD),
    Hash = presented_hash(Certificate),
    ?assertNotEqual(Current, Hash),
    ?assertNotEqual(Next, Hash),
    %% Presented from the clock's time for a period.
    ok = atomics:put(Clock, 1, ?START + 4 * ?PERIOD - 1),
    ?assertEqual(Hash, presented_hash(Certificate)),
    ok = atomics:put(Clock, 1, ?START + 4 * ?PERIOD),
    ?assertNotEqual(Hash, presented_hash(Certificate)),
    ok = trevrpc_dev_certificate:stop(Certificate).

%% Each certificate is valid from an hour before it is first presented, for
%% 13 days: within the 14 days browsers allow, and for a week after the
%% next one replaces it.
validity_period() ->
    {Certificate, Clock} = start_at(#{}),
    {NotBefore, NotAfter} = validity(Certificate),
    ?assertEqual(?START - 3600, NotBefore),
    ?assertEqual(13 * ?DAY, NotAfter - NotBefore),
    ?assert(NotAfter - NotBefore =< 14 * ?DAY),
    ?assert(?START + ?PERIOD < NotAfter),
    ok = atomics:put(Clock, 1, ?START + ?PERIOD),
    ?assertEqual(
        {?START + ?PERIOD - 3600, ?START + ?PERIOD - 3600 + 13 * ?DAY}, validity(Certificate)
    ),
    ok = trevrpc_dev_certificate:stop(Certificate).

%% Dates from 2050 are GeneralizedTime (RFC 5280 Section 4.1.2.5).
validity_after_2049() ->
    Start = calendar:datetime_to_gregorian_seconds({{2050, 1, 1}, {0, 0, 0}}) - 62167219200,
    {ok, Certificate} = trevrpc_dev_certificate:start_link(#{clock => fun() -> Start end}),
    #{cert := Der} = trevrpc_dev_certificate:credentials(Certificate),
    #'OTPTBSCertificate'{validity = #'Validity'{notBefore = NotBefore, notAfter = NotAfter}} = tbs(
        Der
    ),
    ?assertEqual({utcTime, "491231230000Z"}, NotBefore),
    ?assertEqual({generalTime, "20500113230000Z"}, NotAfter),
    ok = trevrpc_dev_certificate:stop(Certificate).

validity(Certificate) ->
    #{cert := Der} = trevrpc_dev_certificate:credentials(Certificate),
    #'OTPTBSCertificate'{validity = #'Validity'{notBefore = NotBefore, notAfter = NotAfter}} = tbs(
        Der
    ),
    {seconds(NotBefore), seconds(NotAfter)}.

seconds(Time) ->
    pubkey_cert:time_str_2_gregorian_sec(Time) - 62167219200.

%%% What it certifies

certifies_test_() ->
    certificate_cases([fun defaults/0, fun hosts/0, fun pem/0, fun registered_name/0]).

%% A self-signed ECDSA P-256 server certificate for the default names, with
%% no subject and no CA rights, as Go and Rust generate.
defaults() ->
    {ok, Certificate} = trevrpc_dev_certificate:start_link(),
    #{cert := Der, key := Key, cert_chain := []} = trevrpc_dev_certificate:credentials(Certificate),
    ?assertMatch(#'ECPrivateKey'{parameters = {namedCurve, ?secp256r1}}, Key),
    ?assert(public_key:pkix_is_self_signed(Der)),
    ?assertEqual(
        [{dNSName, "localhost"}, {iPAddress, <<127, 0, 0, 1>>}, {iPAddress, <<1:128>>}],
        extension(Der, ?'id-ce-subjectAltName')
    ),
    ?assertEqual([digitalSignature], extension(Der, ?'id-ce-keyUsage')),
    ?assertEqual([?'id-kp-serverAuth'], extension(Der, ?'id-ce-extKeyUsage')),
    ?assertEqual(undefined, extension(Der, ?'id-ce-basicConstraints')),
    ?assertMatch(#'OTPTBSCertificate'{subject = {rdnSequence, []}}, tbs(Der)),
    ?assert(public_key:pkix_verify_hostname(Der, [{dns_id, "localhost"}])),
    ?assert(public_key:pkix_verify_hostname(Der, [{ip, {127, 0, 0, 1}}])),
    ?assert(public_key:pkix_verify_hostname(Der, [{ip, {0, 0, 0, 0, 0, 0, 0, 1}}])),
    ?assertNot(public_key:pkix_verify_hostname(Der, [{dns_id, "example.com"}])),
    ok = trevrpc_dev_certificate:stop(Certificate).

%% Names that parse as IP addresses become IP address names, and the
%% defaults stand in for none.
hosts() ->
    {ok, Certificate} = trevrpc_dev_certificate:start_link(#{
        hosts => [<<"dev.example">>, "192.0.2.1", "2001:db8::2"]
    }),
    #{cert := Der} = trevrpc_dev_certificate:credentials(Certificate),
    ?assertEqual(
        [
            {dNSName, "dev.example"},
            {iPAddress, <<192, 0, 2, 1>>},
            {iPAddress, <<16#20010db8:32, 2:96>>}
        ],
        extension(Der, ?'id-ce-subjectAltName')
    ),
    ok = trevrpc_dev_certificate:stop(Certificate),
    {ok, Defaults} = trevrpc_dev_certificate:start_link(#{hosts => []}),
    #{cert := DefaultDer} = trevrpc_dev_certificate:credentials(Defaults),
    ?assertMatch([{dNSName, "localhost"} | _], extension(DefaultDer, ?'id-ce-subjectAltName')),
    ok = trevrpc_dev_certificate:stop(Defaults).

%% The PEM holds the current and the next certificate, whose hashes are the
%% published ones.
pem() ->
    {ok, Certificate} = trevrpc_dev_certificate:start_link(),
    Ders = [Der || {'Certificate', Der, not_encrypted} <- pem_decode(Certificate)],
    ?assertEqual(
        trevrpc_dev_certificate:hashes(Certificate), [crypto:hash(sha256, Der) || Der <- Ders]
    ),
    ok = trevrpc_dev_certificate:stop(Certificate).

registered_name() ->
    {ok, Pid} = trevrpc_dev_certificate:start_link(#{name => trevrpc_dev_certificate_test}),
    ?assertEqual(
        trevrpc_dev_certificate:hashes(Pid),
        trevrpc_dev_certificate:hashes(trevrpc_dev_certificate_test)
    ),
    ok = trevrpc_dev_certificate:stop(trevrpc_dev_certificate_test).

invalid_options_test() ->
    ?assertEqual(
        {error, {invalid_option, hosts}},
        trevrpc_dev_certificate:start_link(#{hosts => "localhost"})
    ),
    ?assertEqual(
        {error, {invalid_option, hosts}}, trevrpc_dev_certificate:start_link(#{hosts => [42]})
    ),
    ?assertEqual(
        {error, {invalid_option, hosts}}, trevrpc_dev_certificate:start_link(#{hosts => [""]})
    ),
    ?assertEqual(
        {error, {invalid_option, name}}, trevrpc_dev_certificate:start_link(#{name => "name"})
    ),
    ?assertEqual(
        {error, {invalid_option, port}}, trevrpc_dev_certificate:start_link(#{port => 1})
    ),
    ?assertEqual(
        {error, {invalid_option, options}}, trevrpc_dev_certificate:start_link([])
    ).

tbs(Der) ->
    #'OTPCertificate'{tbsCertificate = Tbs} = public_key:pkix_decode_cert(Der, otp),
    Tbs.

extension(Der, Id) ->
    #'OTPTBSCertificate'{extensions = Extensions} = tbs(Der),
    case lists:keyfind(Id, #'Extension'.extnID, Extensions) of
        #'Extension'{extnValue = Value} -> Value;
        false -> undefined
    end.

pem_decode(Certificate) ->
    public_key:pem_decode(trevrpc_dev_certificate:pem(Certificate)).

%%% Hashes

hashes_test_() ->
    certificate_cases([fun hashes_responses/0]).

hashes_responses() ->
    {ok, Certificate} = trevrpc_dev_certificate:start_link(),
    [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
    {200, Headers, Body} = trevrpc_dev_certificate:hashes_response(Certificate, <<"GET">>),
    ?assertEqual(<<"application/json">>, header(<<"content-type">>, Headers)),
    ?assertEqual(<<"no-store">>, header(<<"cache-control">>, Headers)),
    ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Headers)),
    ?assertEqual(hashes_json(Current, Next), Body),
    ?assertMatch(
        {200, [_ | _], <<>>}, trevrpc_dev_certificate:hashes_response(Certificate, <<"HEAD">>)
    ),
    {405, Refused, _} = trevrpc_dev_certificate:hashes_response(Certificate, <<"POST">>),
    ?assertEqual(<<"GET, HEAD">>, header(<<"allow">>, Refused)),
    ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Refused)),
    ok = trevrpc_dev_certificate:stop(Certificate),
    %% One that is gone cannot answer.
    ?assertMatch({500, _, _}, trevrpc_dev_certificate:hashes_response(Certificate, <<"GET">>)).

hashes_path_test() ->
    ?assertEqual(?HASHES, trevrpc_dev_certificate:hashes_path(<<"/trevrpc">>)),
    ?assertEqual(?HASHES, trevrpc_dev_certificate:hashes_path(<<"/trevrpc/">>)),
    ?assertEqual(<<"/certificate-hashes">>, trevrpc_dev_certificate:hashes_path(<<"/">>)).

hashes_json(Current, Next) ->
    iolist_to_binary([
        <<"[{\"algorithm\":\"sha-256\",\"value\":\"">>,
        binary:encode_hex(Current, lowercase),
        <<"\"},{\"algorithm\":\"sha-256\",\"value\":\"">>,
        binary:encode_hex(Next, lowercase),
        <<"\"}]">>
    ]).

%%% A server that presents it

%% The cases make handshakes, which take longer than eunit's default 5 s on
%% a loaded machine, so each gets the 30 s of the other end-to-end tests, and
%% the call cases the budget of call_test/2.
server_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, ?CALL_TEST_TIMEOUT, fun() -> call_test(Transport, Env) end}}
         || {Name, Transport} <- [
                {"calls over native QUIC trust the PEM", quic},
                {"calls over QMux over TLS trust the PEM", tcp}
            ]
        ] ++
            [
                {Name, {timeout, 30, Test}}
             || {Name, Test} <- server_tests(Env)
            ]
    end}.

server_tests(Env) ->
    [
        {"each handshake presents the certificate of its time", fun() -> rotation_test(Env) end}
    ] ++
        [
            {
                lists:flatten(io_lib:format("~s over ~s", [Name, Version])),
                fun() -> Test(Version, Env) end
            }
         || {Name, Test} <- [
                {"the hashes are published", fun published_test/2},
                {"the hashes path is claimed without a certificate", fun not_found_test/2},
                {"a fallback alone publishes the hashes", fun fallback_only_test/2},
                {"a fallback handler publishes the hashes", fun handler_test/2},
                {"a request for another name than the connection's gets 421",
                    fun misdirected_test/2}
            ],
            Version <- [h3, h2, h1]
        ] ++
        [
            {
                lists:flatten(
                    io_lib:format("a refusal ahead of the body is read over ~s", [Version])
                ),
                fun() -> refused_body_test(Version, Env) end
            }
         || Version <- [h3, h2]
        ] ++
        [
            {"it excludes other certificates", fun() -> exclusive_test(Env) end},
            {"it must be running", fun() -> not_running_test(Env) end},
            {"one that stopped fails handshakes, not the server", fun() -> stopped_test(Env) end}
        ].

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    {ok, _} = application:ensure_all_started(h1),
    logger:set_primary_config(level, none),
    %% Not linked to the process eunit's setup runs in.
    {ok, Certificate} = trevrpc_dev_certificate:start(),
    #{certificate => Certificate}.

cleanup(#{certificate := Certificate}) ->
    ok = trevrpc_dev_certificate:stop(Certificate),
    logger:set_primary_config(level, notice).

start_server(Opts) ->
    {ok, Server} = trevrpc_server:start(
        maps:merge(
            #{
                ip => {127, 0, 0, 1},
                routes => #{
                    ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
                },
                http_fallback => fun(Req) ->
                    trevrpc_http_request:reply(Req, 200, [], <<"fallback">>)
                end
            },
            Opts
        )
    ),
    Server.

%% The first channel over each transport loads the TLS, QUIC and QMux code
%% of both ends. On a loaded machine that took about 300 ms a module, and
%% the first channel over QMux over TLS was ready after 12 to 16 s, its first
%% attempt having timed out at the 10 s connect timeout. So the first channel
%% gets ?FIRST_READY to be ready, and the second, whose code is loaded and
%% which is ready in milliseconds, ?READY. The case's timeout,
%% ?CALL_TEST_TIMEOUT, covers both channels' waits and calls.
call_test(Transport, #{certificate := Certificate}) ->
    Server = start_server(#{development_certificate => Certificate, webtransport => true}),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    CaCerts = [Der || {'Certificate', Der, not_encrypted} <- pem_decode(Certificate)],
    Hosts = [
        {{127, 0, 0, 1}, #{}, ?FIRST_READY},
        {{127, 0, 0, 1}, #{server_name => "localhost"}, ?READY}
    ],
    try
        lists:foreach(
            fun({Host, Extra, Ready}) ->
                {ok, Channel} = trevrpc_channel:start(Extra#{
                    host => Host,
                    port => Port,
                    tcp_port => TcpPort,
                    transport => Transport,
                    cacerts => CaCerts
                }),
                try
                    ?assertEqual(ok, trevrpc_channel:wait_until_ready(Channel, Ready)),
                    ?assertMatch(
                        {ok, <<"hello">>, _},
                        trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => ?CALL})
                    )
                after
                    trevrpc_channel:close(Channel)
                end
            end,
            Hosts
        )
    after
        trevrpc_server:stop(Server)
    end.

rotation_test(_Env) ->
    {Certificate, Clock} = start_at(#{}),
    %% One that serves HTTP, whose SNI hook also keeps the server name, and
    %% one that serves native QUIC only.
    Http = start_server(#{development_certificate => Certificate}),
    {ok, Native} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        development_certificate => Certificate,
        tcp => false,
        routes => #{}
    }),
    {ok, HttpPort} = trevrpc_server:port(Http),
    {ok, TcpPort} = trevrpc_server:tcp_port(Http),
    {ok, NativePort} = trevrpc_server:port(Native),
    try
        [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
        ?assertEqual(Current, quic_hash(HttpPort)),
        ?assertEqual(Current, quic_hash(NativePort)),
        ?assertEqual(Current, tcp_hash(TcpPort)),
        ok = atomics:add(Clock, 1, ?PERIOD),
        ?assertEqual(Next, quic_hash(HttpPort)),
        ?assertEqual(Next, quic_hash(NativePort)),
        ?assertEqual(Next, tcp_hash(TcpPort))
    after
        trevrpc_server:stop(Http),
        trevrpc_server:stop(Native),
        trevrpc_dev_certificate:stop(Certificate)
    end.

%% The hash of the certificate a handshake over QUIC or TCP presents.
quic_hash(Port) ->
    {ok, Conn} = quic:connect(
        "127.0.0.1", Port, #{verify => false, alpn => [trevrpc:alpn()]}, self()
    ),
    receive
        {quic, Conn, {connected, _}} -> ok
    after 10000 -> error(not_connected)
    end,
    {ok, Der} = quic:peercert(Conn),
    quic:close(Conn),
    crypto:hash(sha256, Der).

tcp_hash(Port) ->
    {ok, Socket} = ssl:connect(
        {127, 0, 0, 1},
        Port,
        [{verify, verify_none}, {alpn_advertised_protocols, [trevrpc:qmux_alpn()]}],
        10000
    ),
    {ok, Der} = ssl:peercert(Socket),
    ssl:close(Socket),
    crypto:hash(sha256, Der).

%% The 405 to a body larger than the request stream's flow control window
%% ends the stream before the client has sent it all, and the client then
%% refuses the rest (#874); trevrpc_test_http:exchange/3 reads the refusal
%% all the same. The body is also larger than the 1 MB erlang_h2 buffers
%% past the window before it refuses a write that does not wait, and the
%% window, at the default frame size, is big enough for far more than the
%% 100 DATA frames a second of resets that closed the connection when
%% erlang_h2 answered each frame the client had in flight with a reset of
%% its own (#884): the follow-up request on the same connection must still
%% get its answer. Over HTTP/2 the server's frames reach the client 50 ms
%% late, so that the client has sent a window of the body by the time it
%% reads the 405, as it has over a real network. The delay stands in for
%% the network's latency; the test does not wait on it for anything.
refused_body_test(Version, #{certificate := Certificate}) ->
    Server = start_server(#{
        development_certificate => Certificate,
        http => true,
        http_path => <<"/api/rpc/">>
    }),
    try
        {Client, Proxy} = connect_late(Version, Server),
        try
            Body = binary:copy(<<"x">>, 16 bsl 20),
            {405, Refused, _} = exchange(
                Client, request(<<"POST">>, <<"/api/rpc/certificate-hashes">>, []), Body
            ),
            ?assertEqual(<<"GET, HEAD">>, header(<<"allow">>, Refused)),
            [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
            {200, _, Hashes} = exchange(
                Client, request(<<"GET">>, <<"/api/rpc/certificate-hashes">>, []), <<>>
            ),
            ?assertEqual(hashes_json(Current, Next), Hashes),
            close(Client)
        after
            is_pid(Proxy) andalso exit(Proxy, kill)
        end
    after
        trevrpc_server:stop(Server)
    end.

%% A client connected to the server over HTTP/2 through a proxy that delays
%% the server's bytes by 50 ms; HTTP/3 connects directly.
connect_late(h2, Server) ->
    {ok, Port} = trevrpc_server:tcp_port(Server),
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, ProxyPort} = inet:port(Listen),
    Proxy = spawn(fun() ->
        {ok, Front} = gen_tcp:accept(Listen),
        {ok, Back} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}]),
        Self = self(),
        _ = spawn_link(fun() -> pipe(Front, Back, 0, Self) end),
        _ = spawn_link(fun() -> pipe(Back, Front, 50, Self) end),
        receive
            stop -> ok
        end
    end),
    {trevrpc_test_http:connect(h2, ProxyPort), Proxy};
connect_late(Version, Server) ->
    {connect(Version, Server), undefined}.

%% Copies the bytes of `From` to `To`, each chunk `Delay` ms after it came,
%% in order.
pipe(From, To, Delay, Owner) ->
    case gen_tcp:recv(From, 0) of
        {ok, Data} ->
            Delay =:= 0 orelse timer:sleep(Delay),
            _ = gen_tcp:send(To, Data),
            pipe(From, To, Delay, Owner);
        {error, _} ->
            _ = gen_tcp:close(To),
            ok
    end.

published_test(Version, #{certificate := Certificate}) ->
    Server = start_server(#{
        development_certificate => Certificate, http => true, http_path => <<"/api/rpc/">>
    }),
    try
        Client = connect(Version, Server),
        [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
        {200, Headers, Body} = exchange(
            Client, request(<<"GET">>, <<"/api/rpc/certificate-hashes">>, []), <<>>
        ),
        ?assertEqual(hashes_json(Current, Next), Body),
        ?assertEqual(<<"application/json">>, header(<<"content-type">>, Headers)),
        ?assertEqual(<<"no-store">>, header(<<"cache-control">>, Headers)),
        ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Headers)),
        %% A query does not change the path.
        ?assertMatch(
            {200, _, Body},
            exchange(Client, request(<<"GET">>, <<"/api/rpc/certificate-hashes?t=1">>, []), <<>>)
        ),
        {405, Refused, _} = exchange(
            Client, request(<<"POST">>, <<"/api/rpc/certificate-hashes">>, []), <<"x">>
        ),
        ?assertEqual(<<"GET, HEAD">>, header(<<"allow">>, Refused)),
        %% Other paths stay the fallback's.
        ?assertMatch(
            {200, _, <<"fallback">>},
            exchange(Client, request(<<"GET">>, ?HASHES, []), <<>>)
        ),
        close(Client)
    after
        trevrpc_server:stop(Server)
    end.

not_found_test(Version, #{certificate := Certificate}) ->
    #{cert := Cert, key := Key} = trevrpc_dev_certificate:credentials(Certificate),
    Server = start_server(#{cert => Cert, key => Key, webtransport => true}),
    try
        Client = connect(Version, Server),
        {404, Headers, _} = exchange(Client, request(<<"GET">>, ?HASHES, []), <<>>),
        ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Headers)),
        close(Client)
    after
        trevrpc_server:stop(Server)
    end.

%% A server that serves HTTP only for its fallback still claims the hashes
%% path, under the default HTTP path.
fallback_only_test(Version, #{certificate := Certificate}) ->
    Server = start_server(#{development_certificate => Certificate}),
    try
        Client = connect(Version, Server),
        [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
        {200, _, Body} = exchange(Client, request(<<"GET">>, ?HASHES, []), <<>>),
        ?assertEqual(hashes_json(Current, Next), Body),
        ?assertMatch(
            {200, _, <<"fallback">>}, exchange(Client, request(<<"GET">>, <<"/trevrpc">>, []), <<>>)
        ),
        close(Client)
    after
        trevrpc_server:stop(Server)
    end.

handler_test(Version, #{certificate := Certificate}) ->
    #{cert := Cert, key := Key} = trevrpc_dev_certificate:credentials(Certificate),
    Hashes = trevrpc_dev_certificate:handler(Certificate),
    Server = start_server(#{
        cert => Cert,
        key => Key,
        http_fallback => fun(Req) ->
            case trevrpc_http_request:path(Req) of
                <<"/hashes">> -> Hashes(Req);
                _ -> trevrpc_http_request:reply(Req, 404, [], <<>>)
            end
        end
    }),
    try
        Client = connect(Version, Server),
        [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
        {200, Headers, Body} = exchange(Client, request(<<"GET">>, <<"/hashes">>, []), <<>>),
        ?assertEqual(hashes_json(Current, Next), Body),
        ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Headers)),
        close(Client)
    after
        trevrpc_server:stop(Server)
    end.

misdirected_test(Version, #{certificate := Certificate}) ->
    Server = start_server(#{development_certificate => Certificate}),
    try
        {ok, Port} = port(Version, Server),
        Client = trevrpc_test_http:connect(Version, Port, "localhost"),
        Headers = [
            {<<":method">>, <<"GET">>},
            {<<":scheme">>, <<"https">>},
            {<<":authority">>, <<"other.example">>},
            {<<":path">>, ?HASHES}
        ],
        ?assertMatch({421, _, _}, exchange(Client, Headers, <<>>)),
        close(Client)
    after
        trevrpc_server:stop(Server)
    end.

exclusive_test(#{certificate := Certificate}) ->
    #{cert := Cert, key := Key} = trevrpc_dev_certificate:credentials(Certificate),
    Routes = #{},
    lists:foreach(
        fun(Others) ->
            ?assertEqual(
                {error, {invalid_option, development_certificate}},
                trevrpc_server:start(Others#{
                    development_certificate => Certificate, routes => Routes
                })
            )
        end,
        [#{cert => Cert, key => Key}, #{certfile => "cert.pem", keyfile => "key.pem"}]
    ),
    ?assertEqual(
        {error, {invalid_option, development_certificate}},
        trevrpc_server:start(#{development_certificate => "certificate", routes => Routes})
    ).

not_running_test(_Env) ->
    {Certificate, _Clock} = start_at(#{}),
    ok = trevrpc_dev_certificate:stop(Certificate),
    ?assertEqual(
        {error, {invalid_option, development_certificate}},
        trevrpc_server:start(#{development_certificate => Certificate, routes => #{}})
    ).

stopped_test(_Env) ->
    {ok, Certificate} = trevrpc_dev_certificate:start(),
    Server = start_server(#{development_certificate => Certificate}),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    try
        ok = trevrpc_dev_certificate:stop(Certificate),
        ?assertMatch(
            {error, _},
            ssl:connect({127, 0, 0, 1}, TcpPort, [{verify, verify_none}], 10000)
        ),
        {ok, Conn} = quic:connect(
            "127.0.0.1", Port, #{verify => false, alpn => [trevrpc:alpn()]}, self()
        ),
        receive
            {quic, Conn, {connected, _}} -> error(connected);
            {quic, Conn, {closed, _}} -> ok
        after 10000 -> error(not_closed)
        end,
        ?assertMatch({ok, Port}, trevrpc_server:port(Server))
    after
        trevrpc_server:stop(Server)
    end.

connect(Version, Server) ->
    {ok, Port} = port(Version, Server),
    trevrpc_test_http:connect(Version, Port).

port(h3, Server) -> trevrpc_server:port(Server);
port(_Version, Server) -> trevrpc_server:tcp_port(Server).
