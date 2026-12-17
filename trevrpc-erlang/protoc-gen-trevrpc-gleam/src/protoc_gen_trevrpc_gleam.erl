-module(protoc_gen_trevrpc_gleam).
-moduledoc """
protoc-gen-trevrpc-gleam: the protoc plugin that generates Gleam
code for TrevRPC services, over the Gleam binding in trevrpc.

For every proto file it generates Gleam types for its messages, which a
gpb module encodes and decodes, and a module per service (see
`m:trevrpc_gen_gleam`). It builds on protoc-gen-trevrpc-erlang, which
it carries: the plugin protocol, gpb's definitions and modules, and the
checks and options of methods.

It takes no parameters.
""".

-export([main/1, run/0, generate/1]).

-doc """
Runs the plugin: reads a `CodeGeneratorRequest` from standard input
and writes the `CodeGeneratorResponse`. With `--version`, it prints
its name and version instead (see `trevrpc_gen_plugin:version/1`).
""".
-spec main([string()]) -> no_return().
main(["--version" | _]) ->
    trevrpc_gen_plugin:print_version(protoc_gen_trevrpc_gleam);
main(_Args) ->
    trevrpc_gen_plugin:main(fun files/1).

-doc """
Runs the plugin from `gleam run -m protoc_gen_trevrpc_gleam/run`: with
a path after the module, it writes the response to that file, as
`trevrpc generate` asks, since `gleam run` passes on to standard output
what rebar3 prints while it builds the plugin's dependencies; without
one, to standard output, as `main/1` does. With `--version`, it prints
its name and version, as `main/1` does.
""".
-spec run() -> no_return().
run() ->
    case init:get_plain_arguments() of
        ["--version"] ->
            main(["--version"]);
        [Path] ->
            trevrpc_gen_plugin:main_to(fun files/1, Path);
        [] ->
            main([]);
        _ ->
            io:format(
                standard_error,
                "usage: gleam run -m protoc_gen_trevrpc_gleam/run [--version | RESPONSE]~n",
                []
            ),
            halt(2)
    end.

-doc """
The `CodeGeneratorResponse` to a `CodeGeneratorRequest`. Failures
go in its `error` field, as protoc expects.
""".
-spec generate(binary()) -> iodata().
generate(Bin) ->
    trevrpc_gen_plugin:generate(fun files/1, Bin).

files(#{parameter := <<>>} = Request) ->
    trevrpc_gen_gleam:files(Request);
files(#{parameter := Parameter}) ->
    {error, <<"protoc-gen-trevrpc-gleam takes no parameters, got \"", Parameter/binary, "\"">>}.
