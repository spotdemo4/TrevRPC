%% The Gleam binding's calls into trevrpc_protovalidate: its
%% validator as a Gleam one, whose checks answer `{ok, nil}` or a Gleam
%% status.
-module(trevrpc_protovalidate_gleam_ffi).
-moduledoc false.

-export([new/2]).

-type gleam_validator() :: fun(
    (binary()) -> none | {some, fun((term(), binary()) -> {ok, nil} | {error, tuple()})}
).

-spec new([binary()], re | re2) -> {ok, gleam_validator()} | {error, binary()}.
new(DescriptorSets, Regex) ->
    case trevrpc_protovalidate:new(DescriptorSets, #{regex => Regex}) of
        {ok, Validator} -> {ok, gleam_validator(Validator)};
        {error, _} = Error -> Error
    end.

gleam_validator(Validator) ->
    fun(Type) ->
        case Validator(Type) of
            none ->
                none;
            {ok, Validate} ->
                {some, fun(Request, Encoded) ->
                    case Validate(Request, Encoded) of
                        ok -> {ok, nil};
                        {error, Status} -> {error, trevrpc_gleam_ffi:status(Status)}
                    end
                end}
        end
    end.
