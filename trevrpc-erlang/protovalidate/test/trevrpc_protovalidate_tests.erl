%% trevrpc_protovalidate: the checks it binds to request types, and a server
%% and channel on loopback that check requests with it.
-module(trevrpc_protovalidate_tests).

-include_lib("eunit/include/eunit.hrl").

%% The logger handler that collects the reports of rules_not_evaluated.
-export([log/2]).

-define(VALIDATED, <<"test.v1.Validated">>).
-define(UNARY, <<"/test.v1.Validated/Unary">>).
-define(CLIENT_STREAM, <<"/test.v1.Validated/ClientStream">>).

set() -> trevrpc_protovalidate_test_ffi:descriptor_set(<<"rules.proto">>).

validator() ->
    {ok, Validator} = trevrpc_protovalidate:new([set()]),
    Validator.

check(Type) ->
    {ok, Check} = (validator())(Type),
    Check.

%% `message` (field 1) as a string field.
message(Text) -> <<10, (byte_size(Text)), Text/binary>>.

violations({error, Status}) ->
    ?assertEqual(invalid_argument, trevrpc_status:code(Status)),
    {ok, Violations} = trevrpc_violations:from_status(Status),
    Violations.

%%% Checks

%% Each case builds a validator, and with it runs protoc. The first in a run
%% also loads the code of protovalidate and CEL: on a machine as loaded as a
%% full flake check makes it, that case took 2.7 to 4 s, and twice as loaded,
%% up to 5.2 s, more than eunit's default 5 s. So each case gets 30 s, as the
%% cases with a server and a channel do.
checks_test_() ->
    cases([
        fun valid/0,
        fun field_rule/0,
        fun cel_rule/0,
        fun nested/0,
        fun small_check/0,
        fun plain/0,
        fun plain_rebind/0,
        fun unknown_type/0,
        fun malformed_message/0,
        fun broken/0,
        fun not_evaluated/0,
        fun concurrent_bind/0
    ]).

cases(Cases) -> [{timeout, 30, Case} || Case <- Cases].

valid() ->
    ?assertEqual(ok, (check(?VALIDATED))(ignored, message(<<"hello">>))).

field_rule() ->
    Result = (check(?VALIDATED))(ignored, message(<<>>)),
    ?assertMatch(
        [
            #{
                rule_id := <<"string.min_len">>,
                field := #{elements := [#{field_number := 1, field_name := <<"message">>}]},
                rule := #{
                    elements := [#{field_name := <<"string">>}, #{field_name := <<"min_len">>}]
                }
            }
        ],
        violations(Result)
    ),
    {error, Status} = Result,
    ?assertMatch(<<"validation error: message: ", _/binary>>, trevrpc_status:message(Status)).

cel_rule() ->
    ?assertMatch(
        [
            #{
                rule_id := <<"message.not_forbidden">>,
                message := <<"message must not be \"forbidden\"">>
            }
        ],
        violations((check(?VALIDATED))(ignored, message(<<"forbidden">>)))
    ).

%% A message held in another is checked with its own rules, at its path.
nested() ->
    Inner = message(<<>>),
    ?assertMatch(
        [
            #{
                rule_id := <<"string.min_len">>,
                field := #{
                    elements := [#{field_name := <<"inner">>}, #{field_name := <<"message">>}]
                }
            }
        ],
        violations((check(<<"test.v1.Holder">>))(ignored, <<10, (byte_size(Inner)), Inner/binary>>))
    ).

%% A check names its compiled rules, which persistent_term keeps: a server
%% gives each call's process its route's check, and a channel copies it out
%% of ETS for each call, which copy a few words, not the rules.
small_check() ->
    ?assert(erts_debug:flat_size(check(?VALIDATED)) < 100),
    ?assert(erts_debug:flat_size(check(<<"test.v1.Holder">>)) < 100).

%% A type without rules, directly or in a message it holds, is not checked,
%% so its routes and calls cost nothing; one whose rules are only in a
%% message it holds is.
plain() ->
    Validator = validator(),
    ?assertEqual(none, Validator(<<"test.v1.Plain">>)),
    ?assertEqual(none, Validator(<<"test.v1.PlainHolder">>)),
    ?assertMatch({ok, _}, Validator(<<"test.v1.Holder">>)).

%% A rule-less type stays unchecked when another validator of the same
%% descriptor set binds it, from the rules persistent_term keeps.
plain_rebind() ->
    ?assertEqual(none, (validator())(<<"test.v1.Plain">>)),
    ?assertEqual(none, (validator())(<<"test.v1.Plain">>)).

%% A type the descriptor sets do not have is not checked.
unknown_type() ->
    ?assertEqual(none, (validator())(<<"test.v1.Missing">>)).

%% A message that does not decode cannot be checked.
malformed_message() ->
    {error, Status} = (check(?VALIDATED))(ignored, <<10, 5, "a">>),
    ?assertEqual(internal, trevrpc_status:code(Status)),
    ?assertMatch(<<"request validation failed: ", _/binary>>, trevrpc_status:message(Status)).

%% Rules that cannot be compiled fail the bind, and with it the start of a
%% server that routes the type.
broken() ->
    Validator = validator(),
    ?assertError({protovalidate, <<"test.v1.Broken">>, _}, Validator(<<"test.v1.Broken">>)),
    Route = #{kind => unary, handler => fun(_, _) -> {ok, <<>>} end},
    ?assertMatch(
        {error, {validator, <<"test.v1.Broken">>, {error, {protovalidate, _, _}}}},
        trevrpc_validator:bind(Validator, #{
            <<"/test.v1.Broken/Unary">> => Route#{request_type => <<"test.v1.Broken">>},
            ?UNARY => Route#{request_type => ?VALIDATED}
        })
    ).

%% A rule that cannot be evaluated for the empty message binds, with a
%% warning, and fails only the messages it cannot evaluate.
not_evaluated() ->
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        config => #{pid => self()},
        filters => [{trevrpc, {fun logger_filters:domain/2, {log, sub, [trevrpc]}}}]
    }),
    try
        Check = check(<<"test.v1.Divides">>),
        receive
            {report, Report} ->
                ?assertMatch(
                    #{phase := rules_not_evaluated, request_type := <<"test.v1.Divides">>}, Report
                )
        after 5000 -> erlang:error(no_report)
        end,
        ?assertEqual(ok, Check(ignored, <<8, 4>>)),
        {error, Status} = Check(ignored, <<>>),
        ?assertEqual(internal, trevrpc_status:code(Status))
    after
        ok = logger:remove_handler(?MODULE)
    end.

%% Calls that bind a type at once, as a channel's first calls of it do,
%% compile its rules once: the rules of Divides, here in a descriptor set
%% no other test makes, are logged as not evaluated once.
concurrent_bind() ->
    Other = trevrpc_protovalidate_test_ffi:descriptor_set(<<"other.proto">>),
    {ok, Validator} = trevrpc_protovalidate:new([Other, set()]),
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        config => #{pid => self()},
        filters => [{trevrpc, {fun logger_filters:domain/2, {log, sub, [trevrpc]}}}]
    }),
    try
        Self = self(),
        Binders = [
            spawn_link(fun() ->
                receive
                    go -> Self ! {bound, self(), Validator(<<"test.v1.Divides">>)}
                end
            end)
         || _ <- lists:seq(1, 16)
        ],
        [Binder ! go || Binder <- Binders],
        [
            receive
                {bound, Binder, Bound} -> ?assertMatch({ok, _}, Bound)
            after 10000 -> erlang:error(no_bind)
            end
         || Binder <- Binders
        ],
        ?assertMatch(#{phase := rules_not_evaluated}, receive_report()),
        ?assertEqual(none, receive_report(200))
    after
        ok = logger:remove_handler(?MODULE)
    end.

receive_report() -> receive_report(5000).

receive_report(Timeout) ->
    receive
        {report, Report} -> Report
    after Timeout -> none
    end.

log(#{msg := {report, Report}}, #{config := #{pid := Pid}}) -> Pid ! {report, Report};
log(_Event, _Config) -> ok.

%%% Descriptor sets

descriptor_sets_test_() ->
    cases([
        fun merge/0,
        fun no_sets/0,
        fun bad_sets/0,
        fun re2/0
    ]).

%% The files of several sets, each once: the types of both, and the rules of
%% the files they share.
merge() ->
    Other = trevrpc_protovalidate_test_ffi:descriptor_set(<<"other.proto">>),
    {ok, Validator} = trevrpc_protovalidate:new([set(), Other, set()]),
    {ok, CheckOther} = Validator(<<"test.v1.Other">>),
    ?assertMatch([#{rule_id := <<"uint32.gt">>}], violations(CheckOther(ignored, <<>>))),
    ?assertEqual(ok, CheckOther(ignored, <<8, 1>>)),
    {ok, Check} = Validator(?VALIDATED),
    ?assertMatch([#{rule_id := <<"string.min_len">>}], violations(Check(ignored, <<>>))).

%% No sets: no types, none checked.
no_sets() ->
    {ok, Validator} = trevrpc_protovalidate:new([]),
    ?assertEqual(none, Validator(?VALIDATED)).

bad_sets() ->
    ?assertEqual(
        {error, <<"a descriptor set does not decode">>},
        trevrpc_protovalidate:new([set(), <<"garbage">>])
    ),
    ?assertMatch({error, <<_/binary>>}, trevrpc_protovalidate:new([<<"garbage">>])),
    ?assertError(function_clause, trevrpc_protovalidate:new(set())).

%% RE2 needs the re2 package, which the tests do not have.
re2() ->
    ?assertMatch({error, <<_/binary>>}, trevrpc_protovalidate:new([set()], #{regex => re2})).

%%% A server and a channel

%% Requests and responses are their encoding, as the codec passes them on.
codec() -> #{decode => fun(Bin) -> Bin end, encode => fun(Bin) -> Bin end}.

routes() ->
    Route = #{request_type => ?VALIDATED, codec => codec()},
    #{
        ?UNARY => Route#{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end},
        ?CLIENT_STREAM => Route#{kind => client_streaming, handler => fun count/1}
    }.

count(Call) -> count(Call, 0).

count(Call, N) ->
    case trevrpc_call:recv(Call) of
        {ok, _} -> count(Call, N + 1);
        eof -> {ok, integer_to_binary(N)};
        {error, Status} -> {error, Status}
    end.

start_server(Credentials, Options) ->
    {ok, Server} = trevrpc_server:start(Options#{
        ip => {127, 0, 0, 1},
        cert => maps:get(cert, Credentials),
        key => maps:get(key, Credentials),
        tcp => false,
        routes => routes()
    }),
    {ok, Port} = trevrpc_server:port(Server),
    {Server, Port}.

start_channel(Credentials, Port, Options) ->
    {ok, Channel} = trevrpc_channel:start(Options#{
        host => {127, 0, 0, 1},
        port => Port,
        transport => quic,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    }),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

%% A server that checks requests, a channel to it that does not, and a
%% channel that checks them to a server that does not.
setup() ->
    {ok, _} = application:ensure_all_started(quic),
    logger:set_primary_config(level, none),
    Credentials = credentials(),
    Validator = validator(),
    {Checking, CheckingPort} = start_server(Credentials, #{validator => Validator}),
    {Trusting, TrustingPort} = start_server(Credentials, #{}),
    #{
        servers => [Checking, Trusting],
        server_checks => start_channel(Credentials, CheckingPort, #{}),
        client_checks => start_channel(Credentials, TrustingPort, #{validator => Validator})
    }.

cleanup(#{servers := Servers, server_checks := ServerChecks, client_checks := ClientChecks}) ->
    [trevrpc_channel:close(Channel) || Channel <- [ServerChecks, ClientChecks]],
    [trevrpc_server:stop(Server) || Server <- Servers],
    logger:set_primary_config(level, notice).

calls_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {
                Name ++ " (" ++ atom_to_list(Side) ++ ")",
                {timeout, 30, fun() -> Test(maps:get(Side, Env)) end}
            }
         || {Name, Side, Test} <- [
                {"valid request", server_checks, fun valid_call/1},
                {"valid request", client_checks, fun valid_call/1},
                {"invalid request", server_checks, fun invalid_call/1},
                {"invalid request", client_checks, fun invalid_call/1},
                {"invalid streamed request", server_checks, fun server_invalid_stream/1},
                {"invalid streamed request", client_checks, fun client_invalid_stream/1}
            ]
        ]
    end}.

unary(Channel, Request) ->
    case trevrpc_client:unary(Channel, ?UNARY, Request, opts()) of
        {ok, Response, _} -> {ok, Response};
        {error, Status} -> {error, Status}
    end.

%% The calls' deadline. The first call loads the call code of the client and
%% the server, 13 modules: on a machine as loaded as a full flake check makes
%% it, that took 3.4 to 5.2 s, and twice as loaded, up to 6.9 s, while each
%% later call took under 10 ms. 20 s covers the loading, within each case's
%% 30 s.
opts() -> #{timeout => 20000, request_type => ?VALIDATED}.

valid_call(Channel) ->
    ?assertEqual({ok, message(<<"hi">>)}, unary(Channel, message(<<"hi">>))).

invalid_call(Channel) ->
    ?assertMatch([#{rule_id := <<"string.min_len">>}], violations(unary(Channel, message(<<>>)))),
    ?assertMatch(
        [#{rule_id := <<"message.not_forbidden">>}],
        violations(unary(Channel, message(<<"forbidden">>)))
    ).

%% The server fails the call with the status of the message that breaks the
%% rules, which the handler's recv returns.
server_invalid_stream(Channel) ->
    {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, opts()),
    ok = trevrpc_client:send(Call, message(<<"a">>)),
    ok = trevrpc_client:send(Call, message(<<>>)),
    ?assertMatch(
        [#{rule_id := <<"string.min_len">>}], violations(trevrpc_client:close_and_recv(Call))
    ).

%% The client does not send the message that breaks the rules, and the call
%% goes on.
client_invalid_stream(Channel) ->
    {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, opts()),
    ok = trevrpc_client:send(Call, message(<<"a">>)),
    {invalid, Status} = trevrpc_client:send(Call, message(<<>>)),
    ?assertMatch([#{rule_id := <<"string.min_len">>}], violations({error, Status})),
    ok = trevrpc_client:send(Call, message(<<"b">>)),
    ?assertEqual({ok, <<"2">>}, trevrpc_client:close_and_recv(Call)).

%% A server certificate for localhost, and the CA that trusts it.
credentials() ->
    San = {'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}]},
    Key = [{key, {namedCurve, secp256r1}}, {digest, sha256}],
    #{server_config := Server, client_config := Client} = public_key:pkix_test_data(#{
        server_chain => #{root => Key, intermediates => [], peer => [{extensions, [San]} | Key]},
        client_chain => #{root => Key, intermediates => [], peer => Key}
    }),
    {KeyType, KeyDer} = proplists:get_value(key, Server),
    #{
        cert => proplists:get_value(cert, Server),
        key => public_key:der_decode(KeyType, KeyDer),
        cacerts => proplists:get_value(cacerts, Client)
    }.
