%% The ACME client (RFC 8555): the requests an order of a
%% certificate takes, signed with the account key (JWS ES256), over httpc,
%% and the certificate's ACME Renewal Information (RFC 9773).
%%
%% A client is a map that each request returns updated, with the replay
%% nonce of the last response. A request refused for a bad nonce is sent
%% again with the nonce of the refusal, as RFC 8555 Section 6.5 asks.
-module(autocert_acme).
-moduledoc false.

-export([connect/2, register/2, obtain/4, renewal_window/2, ssl_options/1]).

-export_type([client/0, challenges/0]).

%% The directory's URLs, the HTTP options of each request, the account key,
%% its URL once registered, and the next replay nonce.
-type client() :: #{
    directory := #{binary() => term()},
    http := [tuple()],
    key := autocert_x509:key(),
    kid := binary() | undefined,
    nonce := binary() | undefined
}.

%% Publishes the challenge certificate of a name (`{publish, Name, Cert}`),
%% and withdraws it (`{withdraw, Name}`) once its authorization is done.
-type challenges() :: fun(
    ({publish, binary(), autocert_x509:certificate()} | {withdraw, binary()}) -> ok
).

-define(USER_AGENT, "autocert (Erlang/OTP)").
-define(BAD_NONCE, <<"urn:ietf:params:acme:error:badNonce">>).
%% Attempts of a request refused for a bad nonce.
-define(NONCE_ATTEMPTS, 3).
%% How long an authorization or an order may take to settle, and the
%% longest wait between two looks at it, in milliseconds.
-define(SETTLE_TIMEOUT, 120000).
-define(MAX_POLL_INTERVAL, 10000).

-doc """
The `ssl` options that verify a directory as an HTTPS client should:
against `CaCerts`, and its host name.
""".
-spec ssl_options([public_key:der_encoded()]) -> [ssl:tls_client_option()].
ssl_options(CaCerts) ->
    [
        {verify, verify_peer},
        {cacerts, CaCerts},
        {customize_hostname_check, [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}
    ].

-doc "Fetches the directory at `Url`.".
-spec connect(binary(), map()) -> {ok, client()} | {error, term()}.
connect(Url, #{key := Key, ssl := Ssl}) ->
    Http = [{ssl, Ssl}, {timeout, 30000}, {connect_timeout, 10000}, {autoredirect, false}],
    maybe
        {ok, {200, _Headers, Body}} ?= request(get, Url, [], <<>>, Http),
        {ok, #{<<"newNonce">> := _, <<"newAccount">> := _, <<"newOrder">> := _} = Directory} ?=
            decode(Body),
        {ok, #{
            directory => Directory, http => Http, key => Key, kid => undefined, nonce => undefined
        }}
    else
        {ok, {Status, _, ErrorBody}} -> {error, {directory, Status, ErrorBody}};
        {ok, Other} -> {error, {directory, Other}};
        {error, _} = Error -> Error
    end.

-doc """
Registers the account of the client's key, agreeing to the
certificate authority's terms of service, or finds it if it exists.
""".
-spec register(client(), [binary()]) -> {ok, client()} | {error, term()}.
register(#{directory := #{<<"newAccount">> := Url}} = Client0, Contact) ->
    Payload = #{<<"termsOfServiceAgreed">> => true, <<"contact">> => Contact},
    case post(Client0, Url, Payload) of
        {ok, Status, Headers, _Body, Client} when Status =:= 200; Status =:= 201 ->
            case header("location", Headers) of
                undefined -> {error, no_account_url};
                Kid -> {ok, Client#{kid := Kid}}
            end;
        {ok, Status, _Headers, Body, _Client} ->
            {error, {account, Status, problem(Body)}};
        {error, _} = Error ->
            Error
    end.

-doc """
Orders a certificate for `Names` with the certificate key `Key`,
answering each authorization's TLS-ALPN-01 challenge with a certificate
`Challenges` publishes while the certificate authority validates it, and
returns the issued chain, leaf first.
""".
-spec obtain(client(), [binary(), ...], autocert_x509:key(), challenges()) ->
    {ok, [public_key:der_encoded(), ...], client()} | {error, term()}.
obtain(#{directory := #{<<"newOrder">> := NewOrder}} = Client0, Names, Key, Challenges) ->
    Identifiers = [#{<<"type">> => <<"dns">>, <<"value">> => Name} || Name <- Names],
    maybe
        {ok, 201, Headers, OrderBody, Client1} ?=
            post(Client0, NewOrder, #{<<"identifiers">> => Identifiers}),
        OrderUrl = header("location", Headers),
        {ok, #{<<"authorizations">> := Authorizations, <<"finalize">> := Finalize}} ?=
            decode(OrderBody),
        {ok, Client2} ?= authorize(Client1, Authorizations, Challenges),
        Csr = base64url(autocert_x509:csr(Key, Names)),
        {ok, FinalizeStatus, _, _, Client3} ?= post(Client2, Finalize, #{<<"csr">> => Csr}),
        ok ?= expect_ok(finalize, FinalizeStatus),
        {ok, #{<<"certificate">> := CertificateUrl}, Client4} ?=
            settle(Client3, OrderUrl, [<<"pending">>, <<"ready">>, <<"processing">>], deadline()),
        {ok, 200, _, Pem, Client5} ?= post_as_get(Client4, CertificateUrl),
        {ok, Chain} ?= autocert_x509:decode_chain(Pem),
        {ok, Chain, Client5}
    else
        {ok, Status, _Headers, Body, _Client} -> {error, {order, Status, problem(Body)}};
        {ok, #{<<"status">> := _} = Settled, _Client} -> {error, {order, Settled}};
        {ok, Other} -> {error, {order, Other}};
        {error, _} = Error -> Error
    end.

expect_ok(_Step, 200) -> ok;
expect_ok(Step, Status) -> {error, {Step, Status}}.

%% Each pending authorization's TLS-ALPN-01 challenge, one at a time.
authorize(Client, [], _Challenges) ->
    {ok, Client};
authorize(Client0, [Url | Rest], Challenges) ->
    maybe
        {ok, 200, _, Body, Client1} ?= post_as_get(Client0, Url),
        {ok, Authorization} ?= decode(Body),
        {ok, Client2} ?= answer(Client1, Url, Authorization, Challenges),
        authorize(Client2, Rest, Challenges)
    else
        {ok, Status, _, ErrorBody, _} -> {error, {authorization, Status, problem(ErrorBody)}};
        Other -> Other
    end.

answer(Client, _Url, #{<<"status">> := <<"valid">>}, _Challenges) ->
    {ok, Client};
answer(
    Client0,
    Url,
    #{<<"status">> := <<"pending">>, <<"identifier">> := #{<<"value">> := Name}} = Authorization,
    Challenges
) ->
    case
        [
            C
         || #{<<"type">> := <<"tls-alpn-01">>} = C <- maps:get(<<"challenges">>, Authorization, [])
        ]
    of
        [#{<<"url">> := ChallengeUrl, <<"token">> := Token} | _] ->
            KeyAuthorization = <<Token/binary, $., (thumbprint(maps:get(key, Client0)))/binary>>,
            ok = Challenges(
                {publish, Name, autocert_x509:challenge_certificate(Name, KeyAuthorization)}
            ),
            try
                maybe
                    {ok, Status, _, _, Client1} ?= post(Client0, ChallengeUrl, #{}),
                    ok ?= expect_ok(challenge, Status),
                    {ok, _, Client2} ?= settle(Client1, Url, [<<"pending">>], deadline()),
                    {ok, Client2}
                end
            after
                ok = Challenges({withdraw, Name})
            end;
        [] ->
            {error, {no_tls_alpn_challenge, Name}}
    end;
answer(_Client, _Url, Authorization, _Challenges) ->
    {error, {authorization, Authorization}}.

%% Looks at the resource at `Url` until its status leaves `Waiting`: `valid`
%% returns it, anything else is an error.
settle(Client0, Url, Waiting, Deadline) ->
    maybe
        {ok, 200, Headers, Body, Client1} ?= post_as_get(Client0, Url),
        {ok, #{<<"status">> := Status} = Resource} ?= decode(Body),
        case lists:member(Status, Waiting) of
            true ->
                Wait = retry_after(Headers),
                case erlang:monotonic_time(millisecond) + Wait < Deadline of
                    true ->
                        timer:sleep(Wait),
                        settle(Client1, Url, Waiting, Deadline);
                    false ->
                        {error, {timeout, Url}}
                end;
            false when Status =:= <<"valid">> ->
                {ok, Resource, Client1};
            false ->
                {error, {Status, maps:get(<<"error">>, Resource, Resource)}}
        end
    else
        {ok, ErrorStatus, _, ErrorBody, _} -> {error, {ErrorStatus, problem(ErrorBody)}};
        Other -> Other
    end.

deadline() ->
    erlang:monotonic_time(millisecond) + ?SETTLE_TIMEOUT.

%% The wait a Retry-After header asks for, in milliseconds, from one second
%% to ten.
retry_after(Headers) ->
    Seconds =
        case header("retry-after", Headers) of
            undefined ->
                1;
            Value ->
                try binary_to_integer(Value) of
                    N -> N
                catch
                    error:badarg -> 1
                end
        end,
    min(?MAX_POLL_INTERVAL, max(1000, Seconds * 1000)).

-doc """
The window in which the certificate authority suggests renewing the
certificate `Der`, in seconds of system time, if it offers ACME Renewal
Information.
""".
-spec renewal_window(client(), public_key:der_encoded()) ->
    {ok, {integer(), integer()}} | {error, term()}.
renewal_window(#{directory := #{<<"renewalInfo">> := Base}, http := Http}, Der) ->
    maybe
        <<Id/binary>> ?= autocert_x509:renewal_id(Der),
        Url = <<(string:trim(Base, trailing, "/"))/binary, $/, Id/binary>>,
        {ok, {200, _, Body}} ?= request(get, Url, [], <<>>, Http),
        {ok, #{<<"suggestedWindow">> := #{<<"start">> := Start, <<"end">> := End}}} ?= decode(Body),
        {ok, {rfc3339(Start), rfc3339(End)}}
    else
        undefined -> {error, no_renewal_id};
        {ok, Other} -> {error, {renewal_info, Other}};
        {error, _} = Error -> Error
    end;
renewal_window(_Client, _Der) ->
    {error, no_renewal_info}.

rfc3339(Time) ->
    calendar:rfc3339_to_system_time(binary_to_list(Time), [{unit, second}]).

%%% Requests

post_as_get(Client, Url) ->
    post(Client, Url, <<>>).

%% A signed POST of `Payload`, a map, or `<<>>` for POST-as-GET, with the
%% next nonce, sent again with the refusal's nonce if it is refused for a
%% bad one.
post(Client, Url, Payload) ->
    post(Client, Url, Payload, ?NONCE_ATTEMPTS).

post(Client0, Url, Payload, Attempts) ->
    maybe
        {ok, Nonce, Client1} ?= nonce(Client0),
        Body = sign(Client1, Url, Nonce, Payload),
        Headers = [{"content-type", "application/jose+json"}],
        {ok, {Status, ResponseHeaders, ResponseBody}} ?=
            request(post, Url, Headers, Body, maps:get(http, Client1)),
        Client2 = Client1#{nonce := header("replay-nonce", ResponseHeaders)},
        case Status of
            400 when Attempts > 1 ->
                case problem(ResponseBody) of
                    #{<<"type">> := ?BAD_NONCE} -> post(Client2, Url, Payload, Attempts - 1);
                    _ -> {ok, Status, ResponseHeaders, ResponseBody, Client2}
                end;
            _ ->
                {ok, Status, ResponseHeaders, ResponseBody, Client2}
        end
    end.

%% The nonce the last response gave, or a new one.
nonce(#{nonce := Nonce} = Client) when is_binary(Nonce) ->
    {ok, Nonce, Client#{nonce := undefined}};
nonce(#{directory := #{<<"newNonce">> := Url}, http := Http} = Client) ->
    case request(head, Url, [], <<>>, Http) of
        {ok, {Status, Headers, _}} when Status =:= 200; Status =:= 204 ->
            case header("replay-nonce", Headers) of
                undefined -> {error, no_nonce};
                Nonce -> {ok, Nonce, Client}
            end;
        {ok, {Status, _, _}} ->
            {error, {nonce, Status}};
        {error, _} = Error ->
            Error
    end.

request(Method, Url, Headers0, Body, Http) ->
    Headers = [{"user-agent", ?USER_AGENT} | Headers0],
    Request =
        case Method of
            post -> {binary_to_list(Url), Headers, "application/jose+json", Body};
            _ -> {binary_to_list(Url), Headers}
        end,
    case httpc:request(Method, Request, Http, [{body_format, binary}]) of
        {ok, {{_Version, Status, _Reason}, ResponseHeaders, ResponseBody}} ->
            {ok, {Status, [{K, list_to_binary(V)} || {K, V} <- ResponseHeaders], ResponseBody}};
        {error, Reason} ->
            {error, {http, Reason}}
    end.

header(Name, Headers) ->
    case lists:keyfind(Name, 1, Headers) of
        {_, Value} -> Value;
        false -> undefined
    end.

decode(Body) ->
    try json:decode(Body) of
        Map when is_map(Map) -> {ok, Map};
        Other -> {error, {not_an_object, Other}}
    catch
        error:Reason -> {error, {json, Reason}}
    end.

problem(Body) ->
    case decode(Body) of
        {ok, Problem} -> Problem;
        {error, _} -> Body
    end.

%%% JWS (RFC 7515), ES256 (RFC 7518 Section 3.4)

%% The flattened JSON serialization of a request: the account's key ID, or
%% before it has one, its public key.
sign(#{key := Key, kid := Kid}, Url, Nonce, Payload) ->
    Protected0 = #{<<"alg">> => <<"ES256">>, <<"nonce">> => Nonce, <<"url">> => Url},
    Protected =
        case Kid of
            undefined -> Protected0#{<<"jwk">> => jwk(Key)};
            _ -> Protected0#{<<"kid">> => Kid}
        end,
    EncodedProtected = base64url(iolist_to_binary(json:encode(Protected))),
    EncodedPayload =
        case Payload of
            <<>> -> <<>>;
            _ -> base64url(iolist_to_binary(json:encode(Payload)))
        end,
    Signature = es256(<<EncodedProtected/binary, $., EncodedPayload/binary>>, Key),
    iolist_to_binary(
        json:encode(#{
            <<"protected">> => EncodedProtected,
            <<"payload">> => EncodedPayload,
            <<"signature">> => base64url(Signature)
        })
    ).

%% An ECDSA P-256 signature as JWS has it: R and S, 32 bytes each, rather
%% than the DER of public_key.
es256(Message, Key) ->
    Der = public_key:sign(Message, sha256, Key),
    {'ECDSA-Sig-Value', R, S} = public_key:der_decode('ECDSA-Sig-Value', Der),
    <<R:256, S:256>>.

%% The public JWK of the account key (RFC 7517), with only the members its
%% thumbprint hashes.
jwk({'ECPrivateKey', _, _, _, <<4, X:32/binary, Y:32/binary>>, _}) ->
    #{
        <<"crv">> => <<"P-256">>,
        <<"kty">> => <<"EC">>,
        <<"x">> => base64url(X),
        <<"y">> => base64url(Y)
    }.

%% The JWK thumbprint (RFC 7638): the SHA-256 of its members, sorted, with
%% no whitespace, in the order RFC 7638 fixes, written out by hand.
thumbprint(Key) ->
    #{<<"crv">> := Crv, <<"kty">> := Kty, <<"x">> := X, <<"y">> := Y} = jwk(Key),
    Canonical =
        <<"{\"crv\":\"", Crv/binary, "\",\"kty\":\"", Kty/binary, "\",\"x\":\"", X/binary,
            "\",\"y\":\"", Y/binary, "\"}">>,
    base64url(crypto:hash(sha256, Canonical)).

base64url(Bytes) ->
    base64:encode(Bytes, #{mode => urlsafe, padding => false}).
