%% A manager gets a certificate from Pebble, an ACME test server, which
%% validates the TLS-ALPN-01 challenge on an ssl listener that
%% autocert:ssl_handshake/3 serves; a client that trusts Pebble's root then
%% verifies the certificate, and a manager that restarts with the same cache
%% serves it again without ordering another. The Go and Rust runtimes test
%% autocert and rustls-acme against Pebble the same way.
-module(autocert_pebble_tests).

-include_lib("eunit/include/eunit.hrl").

%% The names Pebble issues the certificate for. Its mock DNS server
%% resolves every name to 127.0.0.1.
-define(DOMAINS, [<<"trevrpc.test">>, <<"www.trevrpc.test">>]).

pebble_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        {timeout, 120, fun() -> issue(Env) end}
    end}.

setup() ->
    {ok, _} = application:ensure_all_started([ssl, inets]),
    logger:set_primary_config(level, none),
    Dir = temporary_dir(),
    %% The listener Pebble validates on is bound first, as Pebble needs its
    %% port; its acceptor serves the manager it is told of.
    {ok, Listen} = ssl:listen(0, [
        binary,
        {active, false},
        {ip, {127, 0, 0, 1}},
        {handshake, hello},
        {alpn_preferred_protocols, [<<"h2">>, <<"acme-tls/1">>]}
    ]),
    {ok, {_, Port}} = ssl:sockname(Listen),
    Acceptor = spawn(fun() ->
        receive
            {manager, Manager} -> accept(Listen, Manager)
        end
    end),
    Pebble = start_pebble(Dir, Port),
    #{dir => Dir, listen => Listen, port => Port, acceptor => Acceptor, pebble => Pebble}.

cleanup(#{dir := Dir, listen := Listen, acceptor := Acceptor, pebble := #{processes := Processes}}) ->
    exit(Acceptor, kill),
    ssl:close(Listen),
    lists:foreach(fun stop_process/1, Processes),
    _ = file:del_dir_r(Dir),
    logger:set_primary_config(level, notice).

accept(Listen, Manager) ->
    case ssl:transport_accept(Listen) of
        {ok, Socket} ->
            spawn(fun() ->
                case autocert:ssl_handshake(Manager, Socket, 10000) of
                    {ok, Tls} -> serve(Tls);
                    {error, _} -> ok
                end
            end),
            accept(Listen, Manager);
        {error, closed} ->
            ok
    end.

%% Echoes what a client sends.
serve(Tls) ->
    case ssl:recv(Tls, 0, 10000) of
        {ok, Data} ->
            ok = ssl:send(Tls, Data),
            serve(Tls);
        {error, _} ->
            ssl:close(Tls)
    end.

issue(#{dir := Dir, port := Port, acceptor := Acceptor, pebble := Pebble}) ->
    #{directory := Directory, ssl := Ssl, roots := Roots} = Pebble,
    CacheDir = filename:join(Dir, "cache"),
    Opts = #{
        domains => ?DOMAINS,
        contact => [<<"mailto:ops@trevrpc.test">>],
        directory => Directory,
        cache_dir => CacheDir,
        ssl => Ssl,
        accept_tos => true
    },
    {ok, Manager} = autocert:start(Opts),
    Acceptor ! {manager, Manager},
    ?assertEqual({error, no_certificate}, autocert:certificate(Manager, <<"trevrpc.test">>)),
    {ok, #{cert := Cert, cert_chain := [_ | _]}} = wait_for_certificate(Manager, 60000),
    ?assertEqual(lists:sort(?DOMAINS), lists:sort(autocert_x509:names(Cert))),
    %% A client that trusts Pebble's root verifies it, by either name.
    lists:foreach(
        fun(Name) ->
            {ok, Client} = ssl:connect(
                {127, 0, 0, 1},
                Port,
                [
                    binary,
                    {active, false},
                    {verify, verify_peer},
                    {cacerts, Roots},
                    {server_name_indication, binary_to_list(Name)},
                    {customize_hostname_check, [
                        {match_fun, public_key:pkix_verify_hostname_match_fun(https)}
                    ]},
                    {alpn_advertised_protocols, [<<"h2">>]}
                ],
                10000
            ),
            ok = ssl:send(Client, <<"ping">>),
            ?assertEqual({ok, <<"ping">>}, ssl:recv(Client, 0, 10000)),
            ssl:close(Client)
        end,
        ?DOMAINS
    ),
    %% The challenges are withdrawn once validated.
    ?assertEqual(
        {error, no_challenge}, autocert:challenge_certificate(Manager, <<"trevrpc.test">>)
    ),
    ok = autocert:stop(Manager),
    %% A restart serves the cached certificate at once, under the same
    %% account.
    {ok, Files} = file:list_dir(CacheDir),
    {ok, Restarted} = autocert:start(Opts),
    ?assertMatch({ok, #{cert := Cert}}, autocert:certificate(Restarted, <<"www.trevrpc.test">>)),
    ?assertEqual({ok, Files}, file:list_dir(CacheDir)),
    ok = autocert:stop(Restarted).

wait_for_certificate(Manager, Timeout) when Timeout > 0 ->
    case autocert:certificate(Manager, <<"trevrpc.test">>) of
        {ok, Certificate} ->
            {ok, Certificate};
        {error, no_certificate} ->
            timer:sleep(100),
            wait_for_certificate(Manager, Timeout - 100)
    end;
wait_for_certificate(_Manager, _Timeout) ->
    error(no_certificate).

%%% Pebble

%% Runs Pebble and its mock DNS server, Pebble validating TLS-ALPN-01
%% challenges on `ValidationPort` of 127.0.0.1, and returns its directory
%% URL, the ssl options that trust it, and the roots of what it issues.
start_pebble(Dir, ValidationPort) ->
    Dns = free_port(udp),
    Acme = free_port(tcp),
    Management = free_port(tcp),
    {CertFile, KeyFile, PebbleRoot} = pebble_certificate(Dir),
    DnsServer = "127.0.0.1:" ++ integer_to_list(Dns),
    Challtestsrv = start_process(
        "pebble-challtestsrv",
        [
            "-dnsserver",
            DnsServer,
            "-defaultIPv4",
            "127.0.0.1",
            %% Pebble validates the first address, which would be an IPv6 one.
            "-defaultIPv6",
            "",
            "-http01",
            "",
            "-https01",
            "",
            "-tlsalpn01",
            "",
            "-doh",
            "",
            "-management",
            "127.0.0.1:" ++ integer_to_list(free_port(tcp))
        ],
        []
    ),
    Config = iolist_to_binary(
        json:encode(#{
            <<"pebble">> => #{
                <<"listenAddress">> => address(Acme),
                <<"managementListenAddress">> => address(Management),
                <<"certificate">> => list_to_binary(CertFile),
                <<"privateKey">> => list_to_binary(KeyFile),
                <<"httpPort">> => free_port(tcp),
                <<"tlsPort">> => ValidationPort,
                <<"ocspResponderURL">> => <<>>,
                <<"externalAccountBindingRequired">> => false,
                <<"retryAfter">> => #{<<"authz">> => 1, <<"order">> => 1}
            }
        })
    ),
    ConfigFile = filename:join(Dir, "pebble.json"),
    ok = file:write_file(ConfigFile, Config),
    %% Validate at once, and never reject a nonce.
    Env = [{"PEBBLE_VA_NOSLEEP", "1"}, {"PEBBLE_WFE_NONCEREJECT", "0"}],
    Pebble = start_process("pebble", ["-config", ConfigFile, "-dnsserver", DnsServer], Env),
    Ssl = [
        {verify, verify_peer},
        {cacerts, [PebbleRoot]},
        {customize_hostname_check, [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}
    ],
    Directory = <<"https://", (address(Acme))/binary, "/dir">>,
    ok = wait_until(fun() -> get(Directory, Ssl) end, 10000),
    {ok, RootPem} = get(<<"https://", (address(Management))/binary, "/roots/0">>, Ssl),
    Roots = [Der || {'Certificate', Der, not_encrypted} <- public_key:pem_decode(RootPem)],
    #{directory => Directory, ssl => Ssl, roots => Roots, processes => [Pebble, Challtestsrv]}.

address(Port) ->
    <<"127.0.0.1:", (integer_to_binary(Port))/binary>>.

%% A certificate for Pebble's own HTTPS, from a CA of its own: ssl refuses
%% a self-signed server certificate, even one it trusts.
pebble_certificate(Dir) ->
    San =
        {'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}, {iPAddress, [127, 0, 0, 1]}]},
    Key = [{key, {namedCurve, secp256r1}}, {digest, sha256}],
    #{server_config := Server} = public_key:pkix_test_data(#{
        server_chain => #{root => Key, intermediates => [], peer => [{extensions, [San]} | Key]},
        client_chain => #{root => Key, intermediates => [], peer => Key}
    }),
    Cert = proplists:get_value(cert, Server),
    {KeyType, KeyDer} = proplists:get_value(key, Server),
    CertFile = filename:join(Dir, "pebble.crt"),
    KeyFile = filename:join(Dir, "pebble.key"),
    ok = file:write_file(CertFile, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])),
    ok = file:write_file(KeyFile, public_key:pem_encode([{KeyType, KeyDer, not_encrypted}])),
    {CertFile, KeyFile, lists:last(proplists:get_value(cacerts, Server))}.

get(Url, Ssl) ->
    case
        httpc:request(
            get,
            {binary_to_list(Url), [{"user-agent", "autocert tests"}]},
            [{ssl, Ssl}, {timeout, 5000}],
            [
                {body_format, binary}
            ]
        )
    of
        {ok, {{_, 200, _}, _, Body}} -> {ok, Body};
        Other -> {error, Other}
    end.

wait_until(Ready, Timeout) when Timeout > 0 ->
    case Ready() of
        {ok, _} ->
            ok;
        {error, _} ->
            timer:sleep(50),
            wait_until(Ready, Timeout - 50)
    end;
wait_until(Ready, _Timeout) ->
    error({pebble_not_ready, Ready()}).

start_process(Name, Args, Env) ->
    Executable =
        case os:find_executable(Name) of
            false -> error({not_found, Name});
            Path -> Path
        end,
    Port = open_port({spawn_executable, Executable}, [
        {args, Args}, {env, Env}, exit_status, stderr_to_stdout, binary
    ]),
    {os_pid, OsPid} = erlang:port_info(Port, os_pid),
    {Port, OsPid}.

stop_process({Port, OsPid}) ->
    _ = os:cmd("kill " ++ integer_to_list(OsPid)),
    try port_close(Port) of
        true -> ok
    catch
        error:badarg -> ok
    end.

%% A loopback port that was free a moment ago.
free_port(udp) ->
    {ok, Socket} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Socket),
    gen_udp:close(Socket),
    Port;
free_port(tcp) ->
    {ok, Socket} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Socket),
    gen_tcp:close(Socket),
    Port.

temporary_dir() ->
    Dir = filename:join(
        os:getenv("TMPDIR", "/tmp"),
        "autocert_pebble_" ++ binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(8)))
    ),
    ok = filelib:ensure_path(Dir),
    Dir.
