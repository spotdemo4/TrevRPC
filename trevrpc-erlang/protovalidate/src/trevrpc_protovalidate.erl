%% @doc protovalidate (https://protovalidate.com) request validation for
%% TrevRPC: a validator for the `validator' option of `trevrpc_server' and
%% `trevrpc_channel' (see {@link trevrpc_validator}) that checks request
%% messages against their `buf.validate' rules with the protovalidate
%% package, CEL rules included.
%%
%% The rules come from descriptor sets: the `descriptor_set/0' of the
%% service modules that protoc-gen-trevrpc-erlang generates for proto files
%% that import `buf/validate/validate.proto', or any encoded
%% `FileDescriptorSet' that holds the request types and every file they
%% import (`protoc --include_imports --descriptor_set_out').
%%
%% ```
%% {ok, Validator} = trevrpc_protovalidate:new([example_v1_greeter:descriptor_set()]),
%% {ok, Server} = trevrpc_server:start(#{
%%     %% ...
%%     routes => example_v1_greeter:routes(greeter_handler),
%%     validator => Validator
%% }),
%% %% Clients can check the requests they send with the same validator.
%% {ok, Channel} = trevrpc_channel:start(#{
%%     %% ...
%%     validator => Validator
%% }).
%% '''
%%
%% A request that breaks its rules fails with `invalid_argument' and a
%% `buf.validate.Violations' detail (see {@link trevrpc_violations}), as Go
%% and Rust servers fail it. A request whose rules cannot be evaluated for
%% its values, such as a division by a field that is 0, fails with
%% `internal'.
%%
%% A type's rules are compiled when the server starts, or when a channel's
%% first call of the type starts. Rules that cannot be compiled, such as a
%% CEL expression that does not parse, fail the server's start, or each
%% call of the type on the channel. A type the descriptor sets do not have
%% is not checked: give the validator the descriptor set of every file
%% whose types carry rules. Nor is a type without rules, directly or in a
%% message it holds: the validator answers `none' for it, so its routes and
%% calls cost nothing.
%%
%% A type's compiled rules are kept in `persistent_term', once per
%% descriptor set, `regex' backend and type, for as long as the node runs,
%% as protovalidate keeps the descriptors of each descriptor set: the
%% checks a validator gives out only name them, so that a server, which
%% gives each call's process the checks of its routes, and a channel, which
%% keeps them in ETS, copy a few words per call rather than the rules.
-module(trevrpc_protovalidate).

-export([new/1, new/2]).

%% @equiv new(DescriptorSets, #{})
-spec new([binary()]) -> {ok, trevrpc_validator:validator()} | {error, binary()}.
new(DescriptorSets) ->
    new(DescriptorSets, #{}).

%% @doc A validator of the request types in the encoded
%% `FileDescriptorSet's `DescriptorSets', with protovalidate's `Options':
%% `#{regex => re2}' runs `string.pattern' rules and `matches' calls on
%% RE2, through the re2 package, which the application then depends on
%% (see the protovalidate package). A file that more than one set has is
%% taken from the first. An error when a set does not decode, or the
%% options cannot be used, such as `re2' without the re2 package.
-spec new([binary()], protovalidate:options()) ->
    {ok, trevrpc_validator:validator()} | {error, binary()}.
new(DescriptorSets, Options) when is_list(DescriptorSets), is_map(Options) ->
    maybe
        {ok, DescriptorSet} ?= merge(DescriptorSets),
        {ok, Provider} ?= cel_expr_pb:provider(DescriptorSet),
        {ok, Validator} ?= protovalidate:new(Provider, Options),
        Key = {?MODULE, Provider, maps:get(regex, Options, re)},
        {ok, fun(Type) -> bind(Validator, Provider, Key, Type) end}
    end.

%% A type's check: none for a type the descriptor sets do not have, or one
%% without rules, directly or in a message it holds, so that its routes and
%% calls cost nothing, and for the others, the check of their compiled
%% rules, which it finds in `persistent_term' by `Key' and the type. Rules
%% that cannot be compiled raise, which fails the server's start or the
%% channel's calls of the type.
bind(Validator, Provider, Key, Type) ->
    case cel_expr_pb_descriptor:message(cel_expr_pb:pool(Provider), Type) of
        error ->
            none;
        {ok, _} ->
            TypeKey = erlang:append_element(Key, Type),
            case rules(TypeKey, Validator, Type) of
                none ->
                    none;
                _Compiled ->
                    {ok, fun(_Request, Encoded) -> check(persistent_term:get(TypeKey), Encoded) end}
            end
    end.

%% A type's stored rules, `none' for a type without any, which it compiles
%% and stores unless a validator of the same descriptor set and options
%% stored them first.
rules(TypeKey, Validator, Type) ->
    case persistent_term:get(TypeKey, undefined) of
        undefined -> keep(TypeKey, Validator, Type);
        Rules -> Rules
    end.

%% Compiles and stores a type's rules. The first compile of each type holds
%% a lock on this node, so that the first calls of a type on a channel,
%% which bind it at once, compile it once: another put under the key would
%% replace the stored rules, which makes the VM scan every process for
%% references to them.
keep(TypeKey, Validator, Type) ->
    global:trans(
        {TypeKey, self()},
        fun() ->
            case persistent_term:get(TypeKey, undefined) of
                undefined ->
                    Rules = compile(Validator, Type),
                    persistent_term:put(TypeKey, Rules),
                    Rules;
                Rules ->
                    Rules
            end
        end,
        [node()]
    ).

%% A type's compiled rules, or `none' when neither it nor a message it holds
%% has any, however deep, whose messages need no check. A rule that cannot
%% be compiled is a rule, which raises here or when a message reaches it.
compile(Validator, Type) ->
    case protovalidate:compile(Validator, Type) of
        {ok, Compiled} ->
            case protovalidate:has_rules(Compiled) of
                true ->
                    compiled(Type, Compiled),
                    Compiled;
                false ->
                    none
            end;
        {error, Message} ->
            erlang:error({protovalidate, Type, Message})
    end.

%% protovalidate compiles some rules only when a message reaches them, so an
%% empty message, the empty encoding, reaches them now: a rule that cannot
%% be compiled raises. A rule that compiles but cannot be evaluated for the
%% empty message's default values, such as a division by a field that is 0
%% by default, fails only the messages it cannot evaluate, as each check
%% finds; it is logged, as a rule that cannot be evaluated for any message
%% would fail every call of the type.
compiled(Type, Compiled) ->
    case protovalidate:validate(Compiled, <<>>) of
        {error, {compilation, Message}} ->
            erlang:error({protovalidate, Type, Message});
        {error, {runtime, Message}} ->
            trevrpc_log:log(warning, validator, rules_not_evaluated, #{
                request_type => Type, reason => Message
            });
        _ ->
            ok
    end.

check(Compiled, Encoded) ->
    case protovalidate:validate(Compiled, Encoded) of
        ok ->
            ok;
        {error, {validation, Violations}} ->
            {error, trevrpc_violations:status(Violations)};
        {error, {_Kind, Message}} ->
            {error, trevrpc_status:new(internal, failed(Message))}
    end.

%% The status message of a rule that cannot be evaluated, as Go's: it names
%% the reason, unless the reason is not UTF-8, as a status message must be.
failed(Reason) ->
    case trevrpc_pb:valid_utf8(Reason) of
        true -> <<"request validation failed: ", Reason/binary>>;
        false -> <<"request validation failed">>
    end.

%% One descriptor set of the files of `DescriptorSets', each file once.
merge([DescriptorSet]) when is_binary(DescriptorSet) ->
    {ok, DescriptorSet};
merge(DescriptorSets) ->
    try lists:foldl(fun add_files/2, {#{}, []}, DescriptorSets) of
        {_Names, Files} ->
            {ok,
                iolist_to_binary([trevrpc_pb:bytes_field(1, File) || File <- lists:reverse(Files)])}
    catch
        throw:malformed -> {error, <<"a descriptor set does not decode">>}
    end.

%% FileDescriptorSet: file 1; FileDescriptorProto: name 1.
add_files(DescriptorSet, Acc) when is_binary(DescriptorSet) ->
    Add = fun
        (1, {bytes, File}, {Names, Files} = Seen) ->
            Name = decoded(trevrpc_pb:decode_message(File, fun file_name/3, <<>>)),
            case is_map_key(Name, Names) of
                true -> Seen;
                false -> {Names#{Name => true}, [File | Files]}
            end;
        (_Number, _Value, Seen) ->
            Seen
    end,
    decoded(trevrpc_pb:decode_message(DescriptorSet, Add, Acc));
add_files(_DescriptorSet, _Acc) ->
    throw(malformed).

file_name(1, {bytes, Name}, _Name) -> Name;
file_name(_Number, _Value, Name) -> Name.

decoded({ok, Value}) -> Value;
decoded(error) -> throw(malformed).
