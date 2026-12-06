%% The certificates and keys of an ACME order: ECDSA P-256 keys,
%% the certificate signing request that finalizes an order, the TLS-ALPN-01
%% challenge certificate (RFC 8737), and what the manager reads of an issued
%% certificate: its names, its validity, and its ACME Renewal Information
%% identifier (RFC 9773).
-module(autocert_x509).
-moduledoc false.

-export([generate_key/0, csr/2, challenge_certificate/2]).
-export([decode_chain/1, encode_chain/1, encode_key/1, decode_key/1]).
-export([not_after/1, not_before/1, names/1, covers/2, matches/2, renewal_id/1]).

-export_type([key/0, certificate/0]).

%% The certificate records, whose fields public_key leaves untyped, which
%% warn_untyped_record would fail the build over.
% elp:ignore W0054 (no_nowarn_suppressions)
-compile(nowarn_untyped_record).
-include_lib("public_key/include/public_key.hrl").

-type key() :: #'ECPrivateKey'{}.

%% A certificate, its chain and its key, as a TLS server presents them.
-type certificate() :: #{
    cert := public_key:der_encoded(), key := key(), cert_chain := [public_key:der_encoded()]
}.

%% id-pe-acmeIdentifier (RFC 8737 Section 6.1).
-define(ACME_IDENTIFIER, {1, 3, 6, 1, 5, 5, 7, 1, 31}).
%% id-ExtensionReq, the CSR attribute that requests extensions (RFC 2985).
-define(EXTENSION_REQUEST, {1, 2, 840, 113549, 1, 9, 14}).
%% The challenge certificate's validity: the certificate authority checks it
%% within moments of the request.
-define(CHALLENGE_LIFETIME, (7 * 86400)).
%% Seconds between 0000-01-01 and the Unix epoch, which calendar counts in.
-define(UNIX_EPOCH, 62167219200).

-doc "A new ECDSA P-256 private key.".
-spec generate_key() -> key().
generate_key() ->
    #'ECPrivateKey'{} = public_key:generate_key({namedCurve, ?secp256r1}).

-doc """
The DER certificate signing request for `Names` with `Key`, which
names them in its subjectAltName extension request and nowhere else, as
ACME certificate authorities read only that (RFC 8555 Section 7.4).
""".
-spec csr(key(), [binary(), ...]) -> binary().
csr(Key, Names) ->
    San = #'Extension'{
        extnID = ?'id-ce-subjectAltName',
        critical = false,
        extnValue = public_key:der_encode('SubjectAltName', [
            {dNSName, binary_to_list(N)}
         || N <- Names
        ])
    },
    Extensions = public_key:der_encode('Extensions', [San]),
    Info = #'CertificationRequestInfo'{
        version = v1,
        subject = {rdnSequence, []},
        subjectPKInfo = subject_public_key_info(Key),
        attributes = [
            #'CertificationRequestInfo_attributes_SETOF'{
                type = ?EXTENSION_REQUEST, values = [{asn1_OPENTYPE, Extensions}]
            }
        ]
    },
    InfoDer = public_key:der_encode('CertificationRequestInfo', Info),
    Signature = public_key:sign(InfoDer, sha256, Key),
    public_key:der_encode('CertificationRequest', #'CertificationRequest'{
        certificationRequestInfo = Info,
        signatureAlgorithm = #'CertificationRequest_signatureAlgorithm'{
            algorithm = ?'ecdsa-with-SHA256'
        },
        signature = Signature
    }).

subject_public_key_info(#'ECPrivateKey'{publicKey = Point}) ->
    #'CertificationRequestInfo_subjectPKInfo'{
        algorithm = #'CertificationRequestInfo_subjectPKInfo_algorithm'{
            algorithm = ?'id-ecPublicKey',
            parameters =
                {asn1_OPENTYPE, public_key:der_encode('EcpkParameters', {namedCurve, ?secp256r1})}
        },
        subjectPublicKey = Point
    }.

-doc """
The self-signed certificate that answers the TLS-ALPN-01 challenge
for `Name`: it names `Name` alone, and carries the SHA-256 digest of the
challenge's key authorization in a critical acmeIdentifier extension (RFC
8737 Section 3).
""".
-spec challenge_certificate(binary(), binary()) -> certificate().
challenge_certificate(Name, KeyAuthorization) ->
    Key = generate_key(),
    #'ECPrivateKey'{publicKey = Point} = Key,
    Now = erlang:system_time(second),
    Digest = crypto:hash(sha256, KeyAuthorization),
    Tbs = #'OTPTBSCertificate'{
        version = v3,
        serialNumber = binary:decode_unsigned(crypto:strong_rand_bytes(16)) + 1,
        signature = #'SignatureAlgorithm'{algorithm = ?'ecdsa-with-SHA256'},
        issuer = {rdnSequence, []},
        validity = #'Validity'{
            notBefore = time(Now - 3600), notAfter = time(Now + ?CHALLENGE_LIFETIME)
        },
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
                extnValue = [{dNSName, binary_to_list(Name)}]
            },
            %% An OCTET STRING with the digest.
            #'Extension'{
                extnID = ?ACME_IDENTIFIER, critical = true, extnValue = <<4, 32, Digest/binary>>
            }
        ]
    },
    #{cert => public_key:pkix_sign(Tbs, Key), key => Key, cert_chain => []}.

%% UTCTime through 2049, GeneralizedTime from 2050 (RFC 5280 Section
%% 4.1.2.5).
time(Seconds) ->
    {{Year, Month, Day}, {Hour, Minute, Second}} =
        calendar:system_time_to_universal_time(Seconds, second),
    Rest = io_lib:format("~2..0b~2..0b~2..0b~2..0b~2..0bZ", [Month, Day, Hour, Minute, Second]),
    if
        Year < 2050 -> {utcTime, lists:flatten(io_lib:format("~2..0b", [Year rem 100]) ++ Rest)};
        true -> {generalTime, lists:flatten(io_lib:format("~4..0b", [Year]) ++ Rest)}
    end.

-doc "The DER certificates of a PEM chain, leaf first.".
-spec decode_chain(binary()) -> {ok, [public_key:der_encoded(), ...]} | {error, no_certificate}.
decode_chain(Pem) ->
    case [Der || {'Certificate', Der, not_encrypted} <- pem_decode(Pem)] of
        [] -> {error, no_certificate};
        Chain -> {ok, Chain}
    end.

-spec encode_chain([public_key:der_encoded()]) -> binary().
encode_chain(Chain) ->
    public_key:pem_encode([{'Certificate', Der, not_encrypted} || Der <- Chain]).

-spec encode_key(key()) -> binary().
encode_key(Key) ->
    public_key:pem_encode([public_key:pem_entry_encode('ECPrivateKey', Key)]).

-spec decode_key(binary()) -> {ok, key()} | {error, no_private_key}.
decode_key(Pem) ->
    case [Entry || {'ECPrivateKey', _, not_encrypted} = Entry <- pem_decode(Pem)] of
        [Entry | _] ->
            try public_key:pem_entry_decode(Entry) of
                #'ECPrivateKey'{} = Key -> {ok, Key};
                _ -> {error, no_private_key}
            catch
                error:_ -> {error, no_private_key}
            end;
        [] ->
            {error, no_private_key}
    end.

pem_decode(Pem) ->
    try
        public_key:pem_decode(Pem)
    catch
        error:_ -> []
    end.

-doc "When the certificate expires, in seconds of system time.".
-spec not_after(public_key:der_encoded()) -> integer().
not_after(Der) ->
    #'Validity'{notAfter = NotAfter} = validity(Der),
    seconds(NotAfter).

-doc "When the certificate became valid, in seconds of system time.".
-spec not_before(public_key:der_encoded()) -> integer().
not_before(Der) ->
    #'Validity'{notBefore = NotBefore} = validity(Der),
    seconds(NotBefore).

validity(Der) ->
    #'OTPTBSCertificate'{validity = Validity} = tbs(Der),
    Validity.

seconds(Time) ->
    pubkey_cert:time_str_2_gregorian_sec(Time) - ?UNIX_EPOCH.

-doc "The DNS names the certificate covers, in lower case.".
-spec names(public_key:der_encoded()) -> [binary()].
names(Der) ->
    #'OTPTBSCertificate'{extensions = Extensions} = tbs(Der),
    case lists:keyfind(?'id-ce-subjectAltName', #'Extension'.extnID, extensions(Extensions)) of
        #'Extension'{extnValue = Names} ->
            [string:lowercase(list_to_binary(Name)) || {dNSName, Name} <- Names];
        false ->
            []
    end.

extensions(asn1_NOVALUE) -> [];
extensions(Extensions) -> Extensions.

-doc "Whether the certificate covers every name of `Names`.".
-spec covers(public_key:der_encoded(), [binary()]) -> boolean().
covers(Der, Names) ->
    Names -- names(Der) =:= [].

-doc "Whether `Key` is the private key of the certificate `Der`.".
-spec matches(public_key:der_encoded(), key()) -> boolean().
matches(Der, #'ECPrivateKey'{publicKey = Point}) ->
    #'OTPTBSCertificate'{subjectPublicKeyInfo = Info} = tbs(Der),
    case Info of
        #'OTPSubjectPublicKeyInfo'{subjectPublicKey = #'ECPoint'{point = Point}} -> true;
        _ -> false
    end.

-doc """
The certificate's ACME Renewal Information identifier: its
authority key identifier and its serial number, each base64url-encoded,
joined by a dot (RFC 9773 Section 4.1), or `undefined` without an
authority key identifier.
""".
-spec renewal_id(public_key:der_encoded()) -> binary() | undefined.
renewal_id(Der) ->
    #'OTPTBSCertificate'{serialNumber = Serial, extensions = Extensions} = tbs(Der),
    case
        lists:keyfind(?'id-ce-authorityKeyIdentifier', #'Extension'.extnID, extensions(Extensions))
    of
        #'Extension'{extnValue = #'AuthorityKeyIdentifier'{keyIdentifier = KeyId}} when
            is_binary(KeyId)
        ->
            <<(base64url(KeyId))/binary, $., (base64url(serial_bytes(Serial)))/binary>>;
        _ ->
            undefined
    end.

%% The DER contents of a serial number's INTEGER: its two's complement
%% bytes, with a leading zero byte for one whose top bit is set.
serial_bytes(Serial) ->
    Bytes = binary:encode_unsigned(Serial),
    case Bytes of
        <<1:1, _/bitstring>> -> <<0, Bytes/binary>>;
        _ -> Bytes
    end.

base64url(Bytes) ->
    base64:encode(Bytes, #{mode => urlsafe, padding => false}).

tbs(Der) ->
    #'OTPCertificate'{tbsCertificate = Tbs} = public_key:pkix_decode_cert(Der, otp),
    Tbs.
