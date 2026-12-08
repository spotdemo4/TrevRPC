-module(protoc_gen_trevrpc_gleam).
-moduledoc """
protoc-gen-trevrpc-gleam: the protoc plugin that generates Gleam
code for TrevRPC services, over the Gleam binding in trevrpc.

For every proto file it generates Gleam types for its messages, which a
gpb module encodes and decodes, and a module per service (see
`m:trevrpc_gen_gleam`). It builds on protoc-gen-trevrpc-erlang, which
it carries: the plugin protocol, gpb's definitions and modules, and the
checks and options of methods.

It takes no parameters, but for `messages_only` (given more than once,
it means the same), with which it writes gpb's modules alone, after the
same checks. Its error for others names them alone.

The `trevrpc` code generator carries a port of the rest of this plugin,
its built-in generator `trevrpc-gleam` (`cli/generators/src/gleam/` in
the repository), which writes everything this plugin writes but gpb's
modules: the Gleam modules, the shims and the services' modules. It runs
this plugin with `messages_only` beside it for those. Both run the same
checks, in the same order, so an error reads the same from either: a
change to the checks, the Gleam types, the shims or the service modules
here must be made there too, where `cli/tests/gleam_generator.rs` checks
that the two agree.
""".

-export([main/1, generate/1]).

-doc """
Runs the plugin: reads a `CodeGeneratorRequest` from standard input
and writes the `CodeGeneratorResponse`.
""".
-spec main([string()]) -> no_return().
main(_Args) ->
    trevrpc_gen_plugin:main(fun files/1).

-doc """
The `CodeGeneratorResponse` to a `CodeGeneratorRequest`. Failures
go in its `error` field, as protoc expects.
""".
-spec generate(binary()) -> iodata().
generate(Bin) ->
    trevrpc_gen_plugin:generate(fun files/1, Bin).

files(#{parameter := <<>>} = Request) ->
    trevrpc_gen_gleam:files(Request, all);
files(#{parameter := Parameter} = Request) ->
    %% The error names the parameters but `messages_only`, which `trevrpc` adds for this plugin
    %% beside its built-in generator: both then report the same error.
    case
        [Part || Part <- binary:split(Parameter, <<",">>, [global]), Part =/= <<"messages_only">>]
    of
        [] ->
            trevrpc_gen_gleam:files(Request, messages_only);
        Others ->
            {error,
                iolist_to_binary([
                    <<"protoc-gen-trevrpc-gleam takes no parameters but messages_only, got \"">>,
                    lists:join(<<",">>, Others),
                    <<"\"">>
                ])}
    end.
