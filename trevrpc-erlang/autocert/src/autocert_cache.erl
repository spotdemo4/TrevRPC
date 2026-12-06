%% The files a manager keeps in its cache directory, so that a
%% restart neither registers a new account nor orders a new certificate:
%% the account key of each directory, and the certificate, with its chain
%% and key, of each directory and set of names, in one file, so that the
%% key and the certificate are replaced together. Files are written whole,
%% to a temporary file that is renamed over the old one, and only the owner
%% may read them.
-module(autocert_cache).
-moduledoc false.

-export([account_key/2, store_account_key/3, certificate/3, store_certificate/4]).

-doc "The account key for `Directory`.".
-spec account_key(file:filename_all(), binary()) -> {ok, autocert_x509:key()} | {error, term()}.
account_key(Dir, Directory) ->
    maybe
        {ok, Pem} ?= file:read_file(account_file(Dir, Directory)),
        autocert_x509:decode_key(Pem)
    end.

-spec store_account_key(file:filename_all(), binary(), autocert_x509:key()) -> ok | {error, term()}.
store_account_key(Dir, Directory, Key) ->
    write(account_file(Dir, Directory), autocert_x509:encode_key(Key)).

-doc """
The certificate for `Names` from `Directory`, with its chain and
key.
""".
-spec certificate(file:filename_all(), binary(), [binary()]) ->
    {ok, autocert_x509:certificate()} | {error, term()}.
certificate(Dir, Directory, Names) ->
    maybe
        {ok, Pem} ?= file:read_file(certificate_file(Dir, Directory, Names)),
        {ok, Key} ?= autocert_x509:decode_key(Pem),
        {ok, [Cert | Chain]} ?= autocert_x509:decode_chain(Pem),
        {ok, #{cert => Cert, key => Key, cert_chain => Chain}}
    end.

-spec store_certificate(file:filename_all(), binary(), [binary()], autocert_x509:certificate()) ->
    ok | {error, term()}.
store_certificate(Dir, Directory, Names, #{cert := Cert, key := Key, cert_chain := Chain}) ->
    Pem = [autocert_x509:encode_key(Key), autocert_x509:encode_chain([Cert | Chain])],
    write(certificate_file(Dir, Directory, Names), iolist_to_binary(Pem)).

%% A file per directory, as each has accounts of its own.
account_file(Dir, Directory) ->
    filename:join(Dir, "account-" ++ hash([Directory]) ++ ".key").

%% A file per directory and set of names, which a certificate for other
%% names cannot be mistaken for.
certificate_file(Dir, Directory, Names) ->
    filename:join(Dir, "certificate-" ++ hash([Directory | lists:sort(Names)]) ++ ".pem").

hash(Parts) ->
    Digest = crypto:hash(sha256, lists:join(<<0>>, Parts)),
    string:lowercase(binary_to_list(binary:encode_hex(binary:part(Digest, 0, 8)))).

write(Path, Data) ->
    Temporary = Path ++ ".tmp-" ++ integer_to_list(erlang:unique_integer([positive])),
    maybe
        ok ?= filelib:ensure_path(filename:dirname(Path)),
        ok ?= file:write_file(Temporary, <<>>),
        %% Owner only, before the data goes in.
        ok ?= file:change_mode(Temporary, 8#600),
        ok ?= file:write_file(Temporary, Data),
        ok ?= file:rename(Temporary, Path)
    else
        {error, _} = Error ->
            _ = file:delete(Temporary),
            Error
    end.
