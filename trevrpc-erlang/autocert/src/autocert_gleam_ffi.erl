%% The Gleam binding's calls into autocert: Gleam's records, which
%% are tuples tagged with their constructor, and Options (`none` or `{some,
%% X}`) to and from the manager's maps.
-module(autocert_gleam_ffi).
-moduledoc false.

-export([start/1, certificate/3, stop/1]).

-type option(T) :: none | {some, T}.
-type config() ::
    {config, [binary()], [binary()], binary(), option(binary()), option(binary()), integer(),
        boolean()}.

%% A Gleam `Manager`: the process, and a resolver that reads its table
%% without a call.
-type manager() :: {pid(), autocert:resolver()}.

-spec start(config()) -> {ok, manager()} | {error, binary()}.
start({config, Domains, Contact, Directory, CacheDir, CaFile, RenewBefore, AcceptTos}) ->
    maybe
        {ok, Ssl} ?= ssl_options(CaFile),
        Opts0 = #{
            domains => Domains,
            contact => Contact,
            directory => Directory,
            renew_before => RenewBefore,
            accept_tos => AcceptTos
        },
        Opts1 =
            case CacheDir of
                {some, Dir} -> Opts0#{cache_dir => Dir};
                none -> Opts0
            end,
        Opts =
            case Ssl of
                undefined -> Opts1;
                _ -> Opts1#{ssl => Ssl}
            end,
        {ok, Manager} ?= autocert:start_link(Opts),
        {ok, {Manager, autocert:resolver(Manager)}}
    else
        {error, Reason} -> {error, format(Reason)};
        ignore -> {error, <<"ignore">>}
    end.

%% The directory verified against the certificates of a PEM file.
ssl_options(none) ->
    {ok, undefined};
ssl_options({some, File}) ->
    case file:read_file(File) of
        {ok, Pem} ->
            case [Der || {'Certificate', Der, not_encrypted} <- public_key:pem_decode(Pem)] of
                [] ->
                    {error, {no_certificate, File}};
                CaCerts ->
                    {ok, autocert_acme:ssl_options(CaCerts)}
            end;
        {error, Reason} ->
            {error, {Reason, File}}
    end.

-spec certificate(manager(), option(binary()), boolean()) -> {ok, map()} | {error, nil}.
certificate({_Manager, Resolve}, ServerName, AcmeChallenge) ->
    Name =
        case ServerName of
            {some, Value} -> Value;
            none -> undefined
        end,
    case Resolve(#{server_name => Name, acme_challenge => AcmeChallenge}) of
        {ok, Certificate} -> {ok, Certificate};
        {error, _} -> {error, nil}
    end.

-spec stop(manager()) -> nil.
stop({Manager, _Resolve}) ->
    try autocert:stop(Manager) of
        ok -> nil
    catch
        exit:_ -> nil
    end.

format(Reason) ->
    unicode:characters_to_binary(io_lib:format("~0p", [Reason])).
