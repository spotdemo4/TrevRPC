%% The parts of autocert that need no certificate authority: options, the
%% certificate signing request, the challenge certificate, the renewal
%% time, the cache, and a manager's lookups and TLS handshakes, with a
%% certificate from its cache and a directory that never answers.
-module(autocert_tests).

-include_lib("eunit/include/eunit.hrl").
%% The certificate records, whose fields public_key leaves untyped, which
%% warn_untyped_record would fail the build over.
% elp:ignore W0054 (no_nowarn_suppressions)
-compile(nowarn_untyped_record).
-include_lib("public_key/include/public_key.hrl").
-include_lib("kernel/include/file.hrl").

-define(DAY, 86400).
%% A directory nothing listens at, so that managers order nothing.
-define(NOWHERE, <<"https://127.0.0.1:9/directory">>).

%%% Options

invalid_options_test() ->
    Base = #{domains => [<<"a.test">>], accept_tos => true, directory => ?NOWHERE},
    lists:foreach(
        fun({Option, Opts}) ->
            ?assertEqual({error, {invalid_option, Option}}, autocert:start(Opts))
        end,
        [
            {domains, maps:remove(domains, Base)},
            {domains, Base#{domains => []}},
            {domains, Base#{domains => [<<".">>]}},
            {domains, Base#{domains => [42]}},
            {accept_tos, maps:remove(accept_tos, Base)},
            {accept_tos, Base#{accept_tos => false}},
            {contact, Base#{contact => <<"mailto:ops@example.com">>}},
            {directory, Base#{directory => <<>>}},
            {directory, Base#{directory => 42}},
            {contact, Base#{contact => [42]}},
            {renew_before, Base#{renew_before => 0}},
            {ssl, Base#{ssl => verify_none}},
            {name, Base#{name => "name"}},
            {port, Base#{port => 443}}
        ]
    ),
    ?assertEqual({error, {invalid_option, options}}, autocert:start([])).

%%% Certificates

csr_test() ->
    Key = autocert_x509:generate_key(),
    Der = autocert_x509:csr(Key, [<<"a.test">>, <<"b.test">>]),
    #'CertificationRequest'{
        certificationRequestInfo = #'CertificationRequestInfo'{attributes = [Attribute]} = Info,
        signature = Signature
    } = public_key:der_decode('CertificationRequest', Der),
    #'Attribute'{type = {1, 2, 840, 113549, 1, 9, 14}, values = [{asn1_OPENTYPE, Extensions}]} =
        Attribute,
    [#'Extension'{extnID = ?'id-ce-subjectAltName', extnValue = San}] =
        public_key:der_decode('Extensions', Extensions),
    ?assertEqual(
        [{dNSName, "a.test"}, {dNSName, "b.test"}], public_key:der_decode('SubjectAltName', San)
    ),
    #'ECPrivateKey'{publicKey = Point} = Key,
    InfoDer = public_key:der_encode('CertificationRequestInfo', Info),
    ?assert(
        public_key:verify(InfoDer, sha256, Signature, {
            #'ECPoint'{point = Point}, {namedCurve, ?secp256r1}
        })
    ).

%% The certificate names the domain alone, and carries the SHA-256 of the
%% key authorization in a critical acmeIdentifier extension (RFC 8737).
challenge_certificate_test() ->
    #{cert := Der, key := Key, cert_chain := []} =
        autocert_x509:challenge_certificate(<<"a.test">>, <<"token.thumbprint">>),
    ?assertMatch(#'ECPrivateKey'{}, Key),
    ?assertEqual([<<"a.test">>], autocert_x509:names(Der)),
    #'OTPCertificate'{tbsCertificate = #'OTPTBSCertificate'{extensions = Extensions}} =
        public_key:pkix_decode_cert(Der, otp),
    Digest = crypto:hash(sha256, <<"token.thumbprint">>),
    ?assertMatch(
        #'Extension'{critical = true, extnValue = <<4, 32, Digest:32/binary>>},
        lists:keyfind({1, 3, 6, 1, 5, 5, 7, 1, 31}, #'Extension'.extnID, Extensions)
    ).

renewal_id_test() ->
    #{cert := Cert} = issued(<<"a.test">>, 90 * ?DAY),
    #'OTPCertificate'{tbsCertificate = #'OTPTBSCertificate'{serialNumber = Serial}} =
        public_key:pkix_decode_cert(Cert, otp),
    [KeyId, SerialPart] = binary:split(autocert_x509:renewal_id(Cert), <<".">>),
    ?assertEqual(<<"issuer-key-id">>, base64:decode(KeyId, #{mode => urlsafe, padding => false})),
    ?assertEqual(
        Serial,
        binary:decode_unsigned(base64:decode(SerialPart, #{mode => urlsafe, padding => false}))
    ).

%% Within the certificate authority's window, at once; before it, at a time
%% in it; without one, 30 days before expiry, or a third of the lifetime of
%% a short-lived certificate.
renew_at_test() ->
    Now = erlang:system_time(second),
    #{cert := Long} = issued(<<"a.test">>, 90 * ?DAY),
    #{cert := Short} = issued(<<"a.test">>, 6 * ?DAY),
    ?assertEqual(Now, autocert:renew_at(Long, {Now - 10, Now + 10}, 30 * ?DAY, Now)),
    lists:foreach(
        fun(_) ->
            At = autocert:renew_at(Long, {Now + 100, Now + 200}, 30 * ?DAY, Now),
            ?assert(At >= Now + 100 andalso At < Now + 200)
        end,
        lists:seq(1, 50)
    ),
    NotAfter = autocert_x509:not_after(Long),
    ?assertEqual(NotAfter - 30 * ?DAY, autocert:renew_at(Long, undefined, 30 * ?DAY, Now)),
    ShortLifetime = autocert_x509:not_after(Short) - autocert_x509:not_before(Short),
    ?assertEqual(
        autocert_x509:not_after(Short) - ShortLifetime div 3,
        autocert:renew_at(Short, undefined, 30 * ?DAY, Now)
    ).

%%% Cache

cache_test() ->
    Dir = temporary_dir(),
    Key = autocert_x509:generate_key(),
    ?assertEqual({error, enoent}, autocert_cache:account_key(Dir, ?NOWHERE)),
    ok = autocert_cache:store_account_key(Dir, ?NOWHERE, Key),
    ?assertEqual({ok, Key}, autocert_cache:account_key(Dir, ?NOWHERE)),
    %% Another directory has accounts of its own.
    ?assertEqual({error, enoent}, autocert_cache:account_key(Dir, <<"https://other.test/dir">>)),
    Certificate = issued(<<"a.test">>, 90 * ?DAY),
    ok = autocert_cache:store_certificate(Dir, ?NOWHERE, [<<"a.test">>], Certificate),
    ?assertEqual({ok, Certificate}, autocert_cache:certificate(Dir, ?NOWHERE, [<<"a.test">>])),
    ?assertMatch({error, _}, autocert_cache:certificate(Dir, ?NOWHERE, [<<"b.test">>])),
    %% Only the owner may read them, and nothing is left half written.
    lists:foreach(
        fun(File) ->
            {ok, #file_info{mode = Mode}} = file:read_file_info(filename:join(Dir, File)),
            ?assertEqual(8#600, Mode band 8#777)
        end,
        element(2, file:list_dir(Dir))
    ),
    ?assertEqual(2, length(element(2, file:list_dir(Dir)))),
    ok = file:del_dir_r(Dir).

%%% A manager with a cached certificate

manager_test_() ->
    {setup,
        fun() ->
            logger:set_primary_config(level, none),
            Dir = temporary_dir(),
            Certificate = issued(<<"a.test">>, 90 * ?DAY, [<<"a.test">>, <<"b.test">>]),
            ok = autocert_cache:store_certificate(
                Dir, ?NOWHERE, [<<"a.test">>, <<"b.test">>], Certificate
            ),
            {ok, Manager} = autocert:start(#{
                domains => ["B.test.", <<"a.test">>],
                accept_tos => true,
                directory => ?NOWHERE,
                cache_dir => Dir
            }),
            #{dir => Dir, manager => Manager, certificate => Certificate}
        end,
        fun(#{dir := Dir, manager := Manager}) ->
            autocert:stop(Manager),
            ok = file:del_dir_r(Dir),
            logger:set_primary_config(level, notice)
        end,
        fun(Env) ->
            [
                {"the cached certificate is served by name", fun() -> lookup_case(Env) end},
                {"the resolver answers handshakes", fun() -> resolver_case(Env) end},
                {"ssl_handshake serves an ssl listener", fun() ->
                    ssl_case(Env, maps:get(manager, Env), 10000)
                end},
                {"ssl_handshake takes a resolver and no timeout", fun() ->
                    ssl_case(Env, autocert:resolver(maps:get(manager, Env)), infinity)
                end},
                {"a cached certificate without its key is not served", fun mismatch_case/0},
                {"an order in flight stops with its manager", fun terminate_case/0},
                {"an order that crashes is tried again", fun crash_case/0},
                {"a cache it cannot write fails the start", fun() -> cache_dir_case(Env) end},
                {"a resolver outlives its manager", fun stopped_case/0}
            ]
        end}.

lookup_case(#{manager := Manager, certificate := Certificate}) ->
    ?assertEqual({ok, Certificate}, autocert:certificate(Manager, <<"a.test">>)),
    ?assertEqual({ok, Certificate}, autocert:certificate(Manager, "A.Test.")),
    ?assertEqual({ok, Certificate}, autocert:certificate(Manager, <<"b.test">>)),
    ?assertEqual({ok, Certificate}, autocert:certificate(Manager, undefined)),
    ?assertEqual({error, unknown_server_name}, autocert:certificate(Manager, <<"c.test">>)),
    ?assertEqual({error, no_challenge}, autocert:challenge_certificate(Manager, <<"a.test">>)).

resolver_case(#{manager := Manager, certificate := Certificate}) ->
    Resolve = autocert:resolver(Manager),
    ?assertEqual(
        {ok, Certificate}, Resolve(#{server_name => <<"a.test">>, acme_challenge => false})
    ),
    ?assertEqual(
        {ok, Certificate},
        Resolve(#{server_name => undefined, transport => quic, acme_challenge => false})
    ),
    ?assertEqual(
        {error, unknown_server_name},
        Resolve(#{server_name => <<"c.test">>, acme_challenge => false})
    ),
    ?assertEqual(
        {error, no_challenge}, Resolve(#{server_name => <<"a.test">>, acme_challenge => true})
    ).

ssl_case(#{certificate := #{cert := Cert}}, Serve, Timeout) ->
    {ok, _} = application:ensure_all_started(ssl),
    {ok, Listen} = ssl:listen(0, [
        binary,
        {active, false},
        {ip, {127, 0, 0, 1}},
        {handshake, hello},
        {alpn_preferred_protocols, [<<"h2">>, <<"acme-tls/1">>]}
    ]),
    {ok, {_, Port}} = ssl:sockname(Listen),
    Test = self(),
    Acceptor = spawn_link(fun() -> accept(Listen, Serve, Timeout, Test) end),
    try
        {ok, Client} = ssl:connect(
            {127, 0, 0, 1},
            Port,
            [
                {verify, verify_none},
                {server_name_indication, "a.test"},
                {alpn_advertised_protocols, [<<"h2">>]}
            ],
            10000
        ),
        ?assertEqual({ok, Cert}, ssl:peercert(Client)),
        ?assertMatch({ok, _}, served()),
        ssl:close(Client),
        %% No challenge is pending, so a certificate authority's handshake
        %% fails.
        ?assertMatch(
            {error, _},
            ssl:connect(
                {127, 0, 0, 1},
                Port,
                [
                    {verify, verify_none},
                    {server_name_indication, "a.test"},
                    {alpn_advertised_protocols, [<<"acme-tls/1">>]}
                ],
                10000
            )
        ),
        ?assertEqual({error, no_challenge}, served())
    after
        unlink(Acceptor),
        exit(Acceptor, kill),
        ssl:close(Listen)
    end.

accept(Listen, Serve, Timeout, Test) ->
    {ok, Socket} = ssl:transport_accept(Listen),
    Test ! {served, autocert:ssl_handshake(Serve, Socket, Timeout)},
    accept(Listen, Serve, Timeout, Test).

served() ->
    receive
        {served, Result} -> Result
    after 10000 -> error(not_served)
    end.

stopped_case() ->
    {ok, Manager} = autocert:start(#{
        domains => [<<"a.test">>], accept_tos => true, directory => ?NOWHERE
    }),
    Resolve = autocert:resolver(Manager),
    ok = autocert:stop(Manager),
    ?assertEqual(
        {error, no_certificate}, Resolve(#{server_name => <<"a.test">>, acme_challenge => false})
    ),
    ?assertEqual(
        {error, no_challenge}, Resolve(#{server_name => <<"a.test">>, acme_challenge => true})
    ),
    %% The calls answer with errors too.
    ?assertEqual({error, no_certificate}, autocert:certificate(Manager, <<"a.test">>)),
    ?assertEqual({error, no_challenge}, autocert:challenge_certificate(Manager, <<"a.test">>)),
    {ok, Listen} = ssl:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}, {handshake, hello}]),
    {ok, {_, Port}} = ssl:sockname(Listen),
    Test = self(),
    spawn_link(fun() ->
        {ok, Socket} = ssl:transport_accept(Listen),
        Test ! {served, autocert:ssl_handshake(Manager, Socket, 5000)}
    end),
    ?assertMatch({error, _}, ssl:connect({127, 0, 0, 1}, Port, [{verify, verify_none}], 5000)),
    ?assertEqual({error, no_certificate}, served()),
    ssl:close(Listen).

%% A crash between writing a certificate and its key could once leave them
%% apart; a cached certificate whose key is another's is not served.
mismatch_case() ->
    Dir = temporary_dir(),
    #{cert := Cert} = issued(<<"a.test">>, 90 * ?DAY),
    Other = autocert_x509:generate_key(),
    ok = autocert_cache:store_certificate(Dir, ?NOWHERE, [<<"a.test">>], #{
        cert => Cert, key => Other, cert_chain => []
    }),
    {ok, Manager} = autocert:start(#{
        domains => [<<"a.test">>], accept_tos => true, directory => ?NOWHERE, cache_dir => Dir
    }),
    ?assertEqual({error, no_certificate}, autocert:certificate(Manager, <<"a.test">>)),
    ok = autocert:stop(Manager),
    ok = file:del_dir_r(Dir).

%% A directory that accepts connections and never answers holds the order
%% in its TLS handshake; the order stops with the manager, however the
%% manager stops: autocert:stop/1, a parent that exits, or a kill.
terminate_case() ->
    {ok, Listen} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}, {active, false}]),
    {ok, Port} = inet:port(Listen),
    Holder = spawn_link(fun() -> hold(Listen, []) end),
    Opts = #{
        domains => [<<"a.test">>],
        accept_tos => true,
        directory => <<"https://127.0.0.1:", (integer_to_binary(Port))/binary, "/dir">>,
        ssl => [{verify, verify_none}]
    },
    Test = self(),
    Stops = [
        fun(Manager) -> ok = autocert:stop(Manager) end,
        fun(_Manager) -> stopped_by_parent end,
        fun(Manager) -> exit(Manager, kill) end
    ],
    lists:foreach(
        fun(Stop) ->
            %% A parent that starts the manager linked, then exits when told
            %% to, as a supervisor stops its children.
            Parent = spawn(fun() ->
                {ok, Manager} = autocert:start_link(Opts),
                Test ! {manager, Manager},
                receive
                    exit -> exit(shutdown)
                end
            end),
            Manager =
                receive
                    {manager, M} -> M
                end,
            [Worker] = worker(Manager),
            Monitor = monitor(process, Worker),
            case Stop(Manager) of
                stopped_by_parent -> Parent ! exit;
                _ -> exit(Parent, kill)
            end,
            receive
                {'DOWN', Monitor, process, Worker, _} -> ok
            after 5000 -> error(order_alive)
            end
        end,
        Stops
    ),
    unlink(Holder),
    exit(Holder, kill),
    gen_tcp:close(Listen).

%% An order killed in flight, as one that crashes ends, fails, and the
%% manager stays up to try again.
crash_case() ->
    {ok, Listen} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}, {active, false}]),
    {ok, Port} = inet:port(Listen),
    Holder = spawn_link(fun() -> hold(Listen, []) end),
    {ok, Manager} = autocert:start_link(#{
        domains => [<<"a.test">>],
        accept_tos => true,
        directory => <<"https://127.0.0.1:", (integer_to_binary(Port))/binary, "/dir">>,
        ssl => [{verify, verify_none}]
    }),
    [Worker] = worker(Manager),
    Monitor = monitor(process, Worker),
    exit(Worker, kill),
    receive
        {'DOWN', Monitor, process, Worker, _} -> ok
    end,
    %% The manager handles the failure, which it learns of on its own: it has
    %% no order in flight, and has counted the failure for its next try.
    ok = wait_until_idle(Manager, 5000),
    State = sys:get_state(Manager),
    ?assertEqual(1, element(tuple_size(State), State)),
    ?assert(is_process_alive(Manager)),
    ok = autocert:stop(Manager),
    unlink(Holder),
    exit(Holder, kill),
    gen_tcp:close(Listen).

wait_until_idle(Manager, Timeout) when Timeout > 0 ->
    case worker(Manager) of
        [] ->
            ok;
        [_] ->
            timer:sleep(10),
            wait_until_idle(Manager, Timeout - 10)
    end;
wait_until_idle(_Manager, _Timeout) ->
    error(order_in_flight).

%% The manager's order in flight, if any.
worker(Manager) ->
    [Pid || {Pid, Ref} <- tuple_to_list(sys:get_state(Manager)), is_pid(Pid), is_reference(Ref)].

hold(Listen, Sockets) ->
    case gen_tcp:accept(Listen) of
        {ok, Socket} -> hold(Listen, [Socket | Sockets]);
        {error, _} -> ok
    end.

cache_dir_case(_Env) ->
    Dir = temporary_dir(),
    File = filename:join(Dir, "file"),
    ok = file:write_file(File, <<>>),
    ?assertMatch(
        {error, {cache_dir, _}},
        autocert:start(#{
            domains => [<<"a.test">>], accept_tos => true, directory => ?NOWHERE, cache_dir => File
        })
    ),
    ok = file:del_dir_r(Dir).

%%% Helpers

%% A certificate for `Name`, valid for `Lifetime` seconds from now, as a
%% certificate authority would issue it, with an authority key identifier.
issued(Name, Lifetime) ->
    issued(Name, Lifetime, [Name]).

issued(_Name, Lifetime, Names) ->
    Key = autocert_x509:generate_key(),
    #'ECPrivateKey'{publicKey = Point} = Key,
    Now = erlang:system_time(second),
    Tbs = #'OTPTBSCertificate'{
        version = v3,
        serialNumber = 16#80000000000000000000000000000001,
        signature = #'SignatureAlgorithm'{algorithm = ?'ecdsa-with-SHA256'},
        issuer = {rdnSequence, []},
        validity = #'Validity'{notBefore = utc(Now - 60), notAfter = utc(Now - 60 + Lifetime)},
        subject = {rdnSequence, []},
        subjectPublicKeyInfo = #'OTPSubjectPublicKeyInfo'{
            algorithm = #'PublicKeyAlgorithm'{
                algorithm = ?'id-ecPublicKey', parameters = {namedCurve, ?secp256r1}
            },
            subjectPublicKey = #'ECPoint'{point = Point}
        },
        extensions = [
            #'Extension'{
                extnID = ?'id-ce-subjectAltName',
                critical = true,
                extnValue = [{dNSName, binary_to_list(N)} || N <- Names]
            },
            #'Extension'{
                extnID = ?'id-ce-authorityKeyIdentifier',
                critical = false,
                extnValue = #'AuthorityKeyIdentifier'{keyIdentifier = <<"issuer-key-id">>}
            }
        ]
    },
    #{cert => public_key:pkix_sign(Tbs, Key), key => Key, cert_chain => []}.

utc(Seconds) ->
    {{Y, Mo, D}, {H, Mi, S}} = calendar:system_time_to_universal_time(Seconds, second),
    {utcTime,
        lists:flatten(
            io_lib:format("~2..0b~2..0b~2..0b~2..0b~2..0b~2..0bZ", [Y rem 100, Mo, D, H, Mi, S])
        )}.

temporary_dir() ->
    Dir = filename:join(
        os:getenv("TMPDIR", "/tmp"),
        "autocert_test_" ++ binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(8)))
    ),
    ok = filelib:ensure_path(Dir),
    Dir.
