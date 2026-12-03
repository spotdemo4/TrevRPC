%% @doc Certificates from an ACME certificate authority, such as Let's
%% Encrypt, validated through the TLS-ALPN-01 challenge (RFC 8737) of the
%% TLS server that presents them, and renewed before they expire, as Go's
%% `autocert' and Rust's `rustls-acme' do.
%%
%% A manager is a process that orders one certificate for all its
%% `domains', keeps it, with the account key, in its `cache_dir', and
%% renews it in the window the certificate authority suggests through ACME
%% Renewal Information (RFC 9773), or `renew_before' its expiry where it
%% suggests none. A TLS server asks it for the certificate of each
%% handshake, and for the challenge certificate of the certificate
%% authority's TLS-ALPN-01 handshakes, which offer only the ALPN protocol
%% `acme-tls/1':
%%
%% ```
%% {ok, Manager} = autocert:start_link(#{
%%     domains => [<<"api.example.com">>],
%%     contact => [<<"mailto:ops@example.com">>],
%%     cache_dir => "/var/lib/myapp/acme",
%%     accept_tos => true
%% }),
%% %% A TrevRPC server, whose TCP listener answers the challenge:
%% {ok, Server} = trevrpc_server:start_link(#{
%%     port => 443,
%%     certificate => autocert:resolver(Manager),
%%     acme_tls_alpn => true,
%%     routes => Routes
%% }).
%% '''
%%
%% {@link resolver/1} returns a fun of the hellos that TrevRPC's
%% `certificate' option gets, which reads the manager's ETS table without a
%% call, and keeps answering, with errors, once the manager has stopped.
%% {@link ssl_handshake/3} serves a TLS listener of OTP's `ssl' itself with
%% one, and {@link certificate/2} and {@link challenge_certificate/2} serve
%% any other, each with a call to the manager.
%%
%% The certificate authority validates over TCP on port 443 of each name,
%% so the server must listen there, with nothing that terminates TLS in
%% front of it. Until the first certificate is issued, or loaded from the
%% cache, handshakes other than the challenge's fail. With several replicas
%% behind a name, the certificate authority may reach any of them, so one
%% must get the certificate and share it: managers do not share their
%% pending challenges.
-module(autocert).

-behaviour(gen_server).

-export([start_link/1, start/1, stop/1]).
-export([resolver/1, certificate/2, challenge_certificate/2, ssl_handshake/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

%% For the tests.
-export([renew_at/4]).

-export_type([manager/0, options/0, certificate/0, hello/0, resolver/0]).

-include_lib("kernel/include/logger.hrl").

%% The process, or the name it was registered under.
-type manager() :: pid() | atom().

%% `domains': the DNS names the certificate covers, which the certificate
%% authority validates. `accept_tos': must be `true', which agrees to the
%% certificate authority's terms of service. `contact': the account's
%% contact URIs, such as `<<"mailto:ops@example.com">>'. `directory': the
%% certificate authority's ACME directory URL, Let's Encrypt's by default.
%% `cache_dir': where the account key and the certificate are kept across
%% restarts; without one, a restart registers a new account and orders a new
%% certificate, which counts against the certificate authority's rate
%% limits. `ssl': the `ssl' options of the connections to the directory,
%% which verify it against the OS's trusted certificates by default.
%% `renew_before': the seconds before expiry a certificate is renewed when
%% the certificate authority suggests no renewal window, 30 days by default,
%% or a third of its lifetime if that is less. `name': the name to register
%% the process under.
-type options() :: #{
    domains := [unicode:chardata(), ...],
    accept_tos := true,
    contact => [unicode:chardata()],
    directory => unicode:chardata(),
    cache_dir => file:filename_all(),
    ssl => [ssl:tls_client_option()],
    renew_before => pos_integer(),
    name => atom()
}.

%% A certificate, its chain, leaf first, and its key, as TrevRPC's
%% `certificate' resolver and erlang_quic take them.
-type certificate() :: autocert_x509:certificate().

%% What a handshake tells of the certificate it wants: the server name (SNI)
%% the client sent, if any, and whether it is a TLS-ALPN-01 challenge.
-type hello() :: #{
    server_name := binary() | undefined, acme_challenge := boolean(), _ => _
}.

%% Returns the certificate of a handshake, or why there is none.
-type resolver() :: fun((hello()) -> {ok, certificate()} | {error, term()}).

-define(LETS_ENCRYPT, <<"https://acme-v02.api.letsencrypt.org/directory">>).
-define(ACME_ALPN, <<"acme-tls/1">>).
-define(DAY, 86400).
-define(RENEW_BEFORE, (30 * ?DAY)).
%% The longest a manager waits between two looks at its certificate, in
%% seconds, so that it follows a renewal window that moves, as the
%% certificate authority may move it.
-define(MAX_CHECK_INTERVAL, ?DAY).
%% The wait after a failed order, doubled after each until the longest.
-define(FIRST_RETRY, 10).
-define(MAX_RETRY, 3600).
-define(LOG_META, #{domain => [autocert]}).

-record(state, {
    domains :: [binary(), ...],
    contact :: [binary()],
    directory :: binary(),
    cache_dir :: file:filename_all() | undefined,
    %% `default' until an order needs the OS's trusted certificates.
    ssl :: [ssl:tls_client_option()] | default,
    renew_before :: pos_integer(),
    account_key :: autocert_x509:key(),
    %% {certificate, Certificate}, {{challenge, Name}, Certificate} and
    %% {domains, Names}: what the resolvers read.
    table :: ets:tid(),
    %% The process that orders or checks the certificate, while one runs.
    worker :: {pid(), reference()} | undefined,
    timer :: reference() | undefined,
    failures = 0 :: non_neg_integer()
}).

%%% API

%% @doc Starts a manager, linked to the calling process. It loads the
%% account key and the certificate from the cache, and orders a certificate
%% at once if it has none that covers its domains. An error says which
%% option is invalid.
-spec start_link(options()) -> {ok, pid()} | ignore | {error, term()}.
start_link(Opts) ->
    start(start_link, Opts).

%% @doc Starts a manager, not linked to the calling process.
-spec start(options()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    start(start, Opts).

start(Start, Opts) ->
    case options(Opts) of
        {ok, #{name := Name} = Checked} -> gen_server:Start({local, Name}, ?MODULE, Checked, []);
        {ok, Checked} -> gen_server:Start(?MODULE, Checked, []);
        {error, _} = Error -> Error
    end.

-spec stop(manager()) -> ok.
stop(Manager) ->
    gen_server:stop(Manager).

%% @doc A certificate resolver: a fun that returns the certificate of a
%% handshake, or the challenge certificate of a TLS-ALPN-01 one, from what
%% the handshake tells of it, which is what TrevRPC's `certificate' option
%% takes. It reads the manager's table, without a call, and answers with
%% errors once the manager has stopped.
-spec resolver(manager()) -> resolver().
resolver(Manager) ->
    Table = gen_server:call(Manager, table),
    fun
        (#{acme_challenge := true} = Hello) ->
            challenge(Table, maps:get(server_name, Hello, undefined));
        (Hello) ->
            lookup(Table, maps:get(server_name, Hello, undefined))
    end.

%% @doc The certificate for `ServerName', one of the manager's domains, or
%% for a client that sent none (`undefined'). `{error, no_certificate}'
%% until the first is issued; `{error, unknown_server_name}' for another
%% name, or one the manager, which this calls, does not serve as it has
%% stopped.
-spec certificate(manager(), binary() | string() | undefined) ->
    {ok, certificate()} | {error, no_certificate | unknown_server_name}.
certificate(Manager, ServerName) ->
    case table(Manager) of
        {ok, Table} -> lookup(Table, ServerName);
        error -> {error, no_certificate}
    end.

%% @doc The certificate that answers the TLS-ALPN-01 challenge for
%% `ServerName' while the certificate authority validates it, or `{error,
%% no_challenge}'.
-spec challenge_certificate(manager(), binary() | string() | undefined) ->
    {ok, certificate()} | {error, no_challenge}.
challenge_certificate(Manager, ServerName) ->
    case table(Manager) of
        {ok, Table} -> challenge(Table, ServerName);
        error -> {error, no_challenge}
    end.

table(Manager) ->
    try gen_server:call(Manager, table) of
        Table -> {ok, Table}
    catch
        exit:_ -> error
    end.

%% @doc Completes the TLS handshake of `Socket', from `ssl:transport_accept/1'
%% on a socket that listens with `{handshake, hello}', with the certificate
%% of a resolver, within `Timeout' milliseconds. Given a manager, it calls it
%% for a resolver; pass one from {@link resolver/1}, made once, to make no
%% call per handshake. To answer the TLS-ALPN-01
%% challenge, the listener offers `<<"acme-tls/1">>' last in its
%% `alpn_preferred_protocols': a handshake whose client offers it alone gets
%% the challenge certificate, and is closed once it completes, which
%% returns `{error, acme_challenge}'.
-spec ssl_handshake(manager() | resolver(), ssl:sslsocket(), timeout()) ->
    {ok, ssl:sslsocket()} | {error, acme_challenge | term()}.
ssl_handshake(Resolve, Socket, Timeout) when is_function(Resolve, 1) ->
    Deadline = deadline(Timeout),
    case ssl:handshake(Socket, Timeout) of
        {ok, Paused, Extensions} ->
            Hello = hello(Extensions),
            case Resolve(Hello) of
                {ok, #{cert := Cert, key := Key, cert_chain := Chain}} ->
                    KeyType = element(1, Key),
                    CertsKeys = [
                        #{
                            cert => [Cert | Chain],
                            key => {KeyType, public_key:der_encode(KeyType, Key)}
                        }
                    ],
                    Continued = ssl:handshake_continue(
                        Paused, [{certs_keys, CertsKeys}], left(Deadline)
                    ),
                    finish(Continued, Hello);
                {error, Reason} ->
                    _ = ssl:handshake_cancel(Paused),
                    {error, Reason}
            end;
        {ok, _Connected} ->
            {error, not_paused};
        {error, _} = Error ->
            Error
    end;
ssl_handshake(Manager, Socket, Timeout) ->
    try resolver(Manager) of
        Resolve -> ssl_handshake(Resolve, Socket, Timeout)
    catch
        exit:_ ->
            _ = ssl:close(Socket),
            {error, no_certificate}
    end.

deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

left(infinity) -> infinity;
left(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).

finish({ok, Socket}, #{acme_challenge := true}) ->
    _ = ssl:close(Socket),
    {error, acme_challenge};
finish(Result, _Hello) ->
    Result.

%% What a ClientHello tells: its server name, and whether it offers
%% `acme-tls/1' alone, as a certificate authority's does (RFC 8737 Section
%% 3).
hello(Extensions) ->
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
    #{server_name => ServerName, acme_challenge => Offered =:= [?ACME_ALPN]}.

protocols(<<Length, Protocol:Length/binary, Rest/binary>>) -> [Protocol | protocols(Rest)];
protocols(_) -> [].

%%% Lookups

lookup(Table, undefined) ->
    stored(Table, certificate, no_certificate);
lookup(Table, ServerName) ->
    case stored(Table, domains, no_certificate) of
        {ok, Domains} ->
            case lists:member(normalize(ServerName), Domains) of
                true -> stored(Table, certificate, no_certificate);
                false -> {error, unknown_server_name}
            end;
        {error, _} = Error ->
            Error
    end.

challenge(_Table, undefined) ->
    {error, no_challenge};
challenge(Table, ServerName) ->
    stored(Table, {challenge, normalize(ServerName)}, no_challenge).

%% A resolver may outlive its manager, whose table goes with it.
stored(Table, Key, Missing) ->
    try ets:lookup(Table, Key) of
        [{_, Value}] -> {ok, Value};
        [] -> {error, Missing}
    catch
        error:badarg -> {error, Missing}
    end.

%% A name as certificates hold it: in lower case, without a trailing dot.
normalize(Name) ->
    string:lowercase(string:trim(unicode:characters_to_binary(Name), trailing, ".")).

%%% Options

options(Opts) when is_map(Opts) ->
    Known = [domains, accept_tos, contact, directory, cache_dir, ssl, renew_before, name],
    maybe
        [] ?= maps:keys(maps:without(Known, Opts)),
        {ok, Domains} ?= names(maps:get(domains, Opts, [])),
        true ?= maps:get(accept_tos, Opts, false) =:= true orelse
            {error, {invalid_option, accept_tos}},
        {ok, Contact} ?= binaries(contact, maps:get(contact, Opts, [])),
        {ok, Directory} ?= binary(directory, maps:get(directory, Opts, ?LETS_ENCRYPT)),
        ok ?= check(cache_dir, Opts, fun(D) -> is_list(D) orelse is_binary(D) end),
        ok ?= check(ssl, Opts, fun is_list/1),
        ok ?= check(renew_before, Opts, fun(S) -> is_integer(S) andalso S > 0 end),
        ok ?= check(name, Opts, fun is_atom/1),
        {ok, Opts#{domains := Domains, contact => Contact, directory => Directory}}
    else
        [Key | _] -> {error, {invalid_option, Key}};
        {error, _} = Error -> Error
    end;
options(_Opts) ->
    {error, {invalid_option, options}}.

names([_ | _] = Names) ->
    try lists:usort([normalize(Name) || Name <- Names]) of
        Normalized ->
            case lists:member(<<>>, Normalized) of
                false -> {ok, Normalized};
                true -> {error, {invalid_option, domains}}
            end
    catch
        error:_ -> {error, {invalid_option, domains}}
    end;
names(_Names) ->
    {error, {invalid_option, domains}}.

binaries(Option, List) when is_list(List) ->
    try
        {ok, [unicode:characters_to_binary(Item) || Item <- List]}
    catch
        error:_ -> {error, {invalid_option, Option}}
    end;
binaries(Option, _List) ->
    {error, {invalid_option, Option}}.

binary(Option, Value) ->
    try unicode:characters_to_binary(Value) of
        <<_, _/binary>> = Binary -> {ok, Binary};
        _ -> {error, {invalid_option, Option}}
    catch
        error:_ -> {error, {invalid_option, Option}}
    end.

check(Option, Opts, Valid) ->
    case Opts of
        #{Option := Value} ->
            case Valid(Value) of
                true -> ok;
                false -> {error, {invalid_option, Option}}
            end;
        #{} ->
            ok
    end.

%%% gen_server

-spec init(map()) -> {ok, #state{}} | {stop, term()}.
init(#{domains := Domains, contact := Contact, directory := Directory} = Opts) ->
    %% The order is linked: an order that crashes is a failure the monitor
    %% reports, not the manager's end, and a parent that exits still stops
    %% the manager, through terminate/2.
    process_flag(trap_exit, true),
    _ = application:ensure_all_started([crypto, public_key, ssl, inets]),
    CacheDir = maps:get(cache_dir, Opts, undefined),
    Table = ets:new(?MODULE, [protected, {read_concurrency, true}]),
    true = ets:insert(Table, {domains, Domains}),
    case account_key(CacheDir, Directory) of
        {ok, AccountKey} ->
            State = #state{
                domains = Domains,
                contact = Contact,
                directory = Directory,
                cache_dir = CacheDir,
                ssl = maps:get(ssl, Opts, default),
                renew_before = maps:get(renew_before, Opts, ?RENEW_BEFORE),
                account_key = AccountKey,
                table = Table
            },
            ok = load_certificate(State),
            {ok, check(State)};
        {error, Reason} ->
            {stop, {cache_dir, Reason}}
    end.

%% Verifies the directory's certificate as an HTTPS client should, against
%% the OS's trusted certificates, which a host may lack: that fails the
%% order, which is tried again, rather than the start.
ssl_options(default) ->
    try public_key:cacerts_get() of
        CaCerts -> {ok, autocert_acme:ssl_options(CaCerts)}
    catch
        error:Reason -> {error, {os_cacerts, Reason}}
    end;
ssl_options(Ssl) ->
    {ok, Ssl}.

%% The cached account key, or a new one, cached.
account_key(undefined, _Directory) ->
    {ok, autocert_x509:generate_key()};
account_key(CacheDir, Directory) ->
    case autocert_cache:account_key(CacheDir, Directory) of
        {ok, Key} ->
            {ok, Key};
        {error, enoent} ->
            Key = autocert_x509:generate_key(),
            case autocert_cache:store_account_key(CacheDir, Directory, Key) of
                ok -> {ok, Key};
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end.

%% The cached certificate, if it covers the domains, has its key, and has not
%% expired.
load_certificate(#state{cache_dir = undefined}) ->
    ok;
load_certificate(#state{cache_dir = Dir, directory = Directory, domains = Domains} = State) ->
    case autocert_cache:certificate(Dir, Directory, Domains) of
        {ok, #{cert := Cert} = Certificate} ->
            case
                autocert_x509:covers(Cert, Domains) andalso
                    autocert_x509:matches(Cert, maps:get(key, Certificate)) andalso
                    autocert_x509:not_after(Cert) > erlang:system_time(second)
            of
                true -> store(State, Certificate);
                false -> ok
            end;
        {error, _} ->
            ok
    end.

store(#state{table = Table}, Certificate) ->
    true = ets:insert(Table, {certificate, Certificate}),
    ok.

-spec handle_call(term(), gen_server:from(), #state{}) -> {reply, term(), #state{}}.
handle_call(table, _From, #state{table = Table} = State) ->
    {reply, Table, State};
handle_call({publish, Name, Certificate}, _From, #state{table = Table} = State) ->
    true = ets:insert(Table, {{challenge, Name}, Certificate}),
    {reply, ok, State};
handle_call({withdraw, Name}, _From, #state{table = Table} = State) ->
    true = ets:delete(Table, {challenge, Name}),
    {reply, ok, State};
handle_call(_Request, _From, State) ->
    {reply, {error, unknown_call}, State}.

-spec handle_cast(term(), #state{}) -> {noreply, #state{}}.
handle_cast(_Request, State) ->
    {noreply, State}.

-spec handle_info(term(), #state{}) -> {noreply, #state{}}.
handle_info({check, Timer}, #state{timer = Timer} = State) ->
    {noreply, check(State#state{timer = undefined})};
handle_info({Pid, Result}, #state{worker = {Pid, Ref}} = State0) ->
    true = demonitor(Ref, [flush]),
    {noreply, finished(Result, State0#state{worker = undefined})};
handle_info({'DOWN', Ref, process, Pid, Reason}, #state{worker = {Pid, Ref}} = State) ->
    {noreply, failed({crashed, Reason}, State#state{worker = undefined})};
handle_info(_Info, State) ->
    {noreply, State}.

%% An order in flight stops with the manager, which the link alone does not
%% do when the manager exits normally.
-spec terminate(term(), #state{}) -> ok.
terminate(_Reason, #state{worker = {Pid, _Ref}}) ->
    exit(Pid, kill),
    ok;
terminate(_Reason, _State) ->
    ok.

%%% Orders and renewals

%% Looks at the certificate in a process of its own: it asks for the
%% renewal window, and orders a certificate if there is none or it is due.
check(#state{worker = undefined} = State) ->
    Manager = self(),
    Job = job(State),
    %% Linked as well, so that it dies with a manager that is killed, which
    %% runs no terminate/2.
    {Pid, Ref} = spawn_opt(fun() -> Manager ! {self(), run(Manager, Job)} end, [link, monitor]),
    State#state{worker = {Pid, Ref}};
check(State) ->
    State.

job(#state{table = Table} = State) ->
    Current =
        case ets:lookup(Table, certificate) of
            [{certificate, #{cert := Cert}}] -> Cert;
            [] -> undefined
        end,
    #{
        domains => State#state.domains,
        contact => State#state.contact,
        directory => State#state.directory,
        ssl => State#state.ssl,
        account_key => State#state.account_key,
        renew_before => State#state.renew_before,
        current => Current
    }.

run(Manager, #{directory := Directory, account_key := Key} = Job) ->
    maybe
        {ok, Ssl} ?= ssl_options(maps:get(ssl, Job)),
        {ok, Client0} ?= autocert_acme:connect(Directory, #{key => Key, ssl => Ssl}),
        {ok, Client} ?= autocert_acme:register(Client0, maps:get(contact, Job)),
        case due(Client, Job) of
            {wait, At} -> {wait, At};
            due -> order(Manager, Client, Job)
        end
    end.

due(_Client, #{current := undefined}) ->
    due;
due(Client, #{current := Cert, renew_before := RenewBefore}) ->
    Window =
        case autocert_acme:renewal_window(Client, Cert) of
            {ok, {Start, End}} -> {Start, End};
            {error, _} -> undefined
        end,
    Now = erlang:system_time(second),
    case renew_at(Cert, Window, RenewBefore, Now) of
        At when At =< Now -> due;
        At -> {wait, At}
    end.

%% @private When to renew `Cert': at a random time in the certificate
%% authority's window, or at once within it; without one, `RenewBefore'
%% seconds before it expires, or a third of its lifetime if that is less.
-spec renew_at(
    public_key:der_encoded(), {integer(), integer()} | undefined, pos_integer(), integer()
) ->
    integer().
renew_at(_Cert, {Start, _End}, _RenewBefore, Now) when Now >= Start ->
    Now;
renew_at(_Cert, {Start, End}, _RenewBefore, _Now) ->
    Start + rand:uniform(max(1, End - Start)) - 1;
renew_at(Cert, undefined, RenewBefore, _Now) ->
    NotAfter = autocert_x509:not_after(Cert),
    Lifetime = NotAfter - autocert_x509:not_before(Cert),
    NotAfter - min(RenewBefore, Lifetime div 3).

order(Manager, Client, #{domains := Domains}) ->
    Key = autocert_x509:generate_key(),
    Challenges = fun(Change) -> gen_server:call(Manager, Change) end,
    case autocert_acme:obtain(Client, Domains, Key, Challenges) of
        {ok, [Cert | Chain], _Client} -> {issued, #{cert => Cert, key => Key, cert_chain => Chain}};
        {error, _} = Error -> Error
    end.

finished({issued, #{cert := Cert} = Certificate}, State) ->
    ok = store(State, Certificate),
    ok = cache(State, Certificate),
    ?LOG_INFO(
        #{
            what => certificate_issued,
            domains => State#state.domains,
            not_after => autocert_x509:not_after(Cert)
        },
        ?LOG_META
    ),
    schedule(?MAX_CHECK_INTERVAL, State#state{failures = 0});
finished({wait, At}, State) ->
    Wait = max(1, min(?MAX_CHECK_INTERVAL, At - erlang:system_time(second))),
    schedule(Wait, State#state{failures = 0});
finished({error, Reason}, State) ->
    failed(Reason, State).

failed(Reason, #state{failures = Failures} = State) ->
    Retry = min(?MAX_RETRY, ?FIRST_RETRY bsl min(Failures, 16)),
    ?LOG_WARNING(
        #{
            what => certificate_failed,
            domains => State#state.domains,
            reason => Reason,
            retry => Retry
        },
        ?LOG_META
    ),
    schedule(Retry, State#state{failures = Failures + 1}).

cache(#state{cache_dir = undefined}, _Certificate) ->
    ok;
cache(#state{cache_dir = Dir, directory = Directory, domains = Domains}, Certificate) ->
    case autocert_cache:store_certificate(Dir, Directory, Domains, Certificate) of
        ok ->
            ok;
        {error, Reason} ->
            %% The certificate is served all the same, and ordered again
            %% after a restart.
            ?LOG_WARNING(#{what => cache_failed, reason => Reason}, ?LOG_META),
            ok
    end.

schedule(Seconds, State) ->
    Ref = make_ref(),
    _ = erlang:send_after(Seconds * 1000, self(), {check, Ref}),
    State#state{timer = Ref}.
