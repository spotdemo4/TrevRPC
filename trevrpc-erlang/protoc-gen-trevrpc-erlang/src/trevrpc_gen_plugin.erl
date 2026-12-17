-module(trevrpc_gen_plugin).
-moduledoc """
The protoc plugin protocol, which protoc-gen-trevrpc-erlang,
protoc-gen-trevrpc-gleam and protoc-gen-trevrpc-elixir share: a
`CodeGeneratorRequest` on standard input, and the
`CodeGeneratorResponse` with the files a generator makes of it, or its
error, on standard output.
""".

-export([main/1, main_to/2, version/1, print_version/1, generate/2, options/3]).

-export_type([generator/0]).

%% Makes the files of a request, or fails with a message for protoc.
-type generator() :: fun(
    (trevrpc_gen_descriptor:request()) -> {ok, [{binary(), iodata()}]} | {error, binary()}
).

%% CodeGeneratorResponse.Feature: FEATURE_PROTO3_OPTIONAL. Editions are
%% not supported, so protoc refuses editions files.
-define(FEATURES, 1).

-doc """
Runs a plugin with `Generator`: reads the request from standard
input, writes the response, and halts.
""".
-spec main(generator()) -> no_return().
main(Generator) ->
    respond(Generator, fun(Response) -> file:write(standard_io, Response) end).

-doc """
Runs a plugin with `Generator` as `main/1` does, but writes the response
to the file `Path` instead of standard output, which a tool that starts
the plugin may write to as well: `gleam run` passes on what rebar3
prints while it builds a dependency.
""".
-spec main_to(generator(), file:name_all()) -> no_return().
main_to(Generator, Path) ->
    respond(Generator, fun(Response) -> file:write_file(Path, Response) end).

-spec respond(generator(), fun((iodata()) -> ok | {error, term()})) -> no_return().
respond(Generator, Write) ->
    ok = io:setopts(standard_io, [binary, {encoding, latin1}]),
    ok = Write(generate(Generator, read(<<>>))),
    halt(0).

read(Acc) ->
    case file:read(standard_io, 65536) of
        {ok, Data} -> read(<<Acc/binary, Data/binary>>);
        eof -> Acc
    end.

-doc """
The line a plugin answers `--version` with, which the trevrpc CLI reads
to check the plugin against the version a project pins: the name it
runs by, `App` with hyphens for underscores, and the `vsn` of the
application `App`, which bumper keeps current in its `.app.src` (and
Gleam takes from its `gleam.toml`), or `(devel)` if it has none.
""".
-spec version(atom()) -> binary().
version(App) ->
    Vsn =
        case application:load(App) of
            Loaded when Loaded =:= ok; Loaded =:= {error, {already_loaded, App}} ->
                case application:get_key(App, vsn) of
                    {ok, V} -> V;
                    undefined -> "(devel)"
                end;
            {error, _} ->
                "(devel)"
        end,
    Name = string:replace(atom_to_list(App), "_", "-", all),
    iolist_to_binary([Name, $\s, Vsn, $\n]).

-doc """
Answers `--version` for the plugin of the application `App`: writes
`version/1` to standard output, without reading standard input, and
halts.
""".
-spec print_version(atom()) -> no_return().
print_version(App) ->
    ok = io:put_chars(standard_io, version(App)),
    halt(0).

-doc """
The `CodeGeneratorResponse` to a `CodeGeneratorRequest`. Failures go
in its `error` field, as protoc expects.
""".
-spec generate(generator(), binary()) -> iodata().
generate(Generator, Bin) ->
    Response =
        maybe
            {ok, Request} ?= trevrpc_gen_descriptor:decode_request(Bin),
            {ok, Files} ?= generated(Generator, Request),
            #{supported_features => ?FEATURES, files => Files}
        else
            {error, Message} -> #{error => Message}
        end,
    trevrpc_gen_descriptor:encode_response(Response).

%% The files `Generator` makes of `Request`, or none when a file to generate
%% is an editions file: the response declares no editions support, so
%% protoc refuses the file with its own error, which a generator that ran
%% would not get to, as gpb can't read the file.
generated(Generator, #{files_to_generate := Names, files := Files} = Request) ->
    case [Name || #{name := Name, syntax := <<"editions">>} <- Files, lists:member(Name, Names)] of
        [] -> Generator(Request);
        [_ | _] -> {ok, []}
    end.

-doc """
The options of plugin parameter `Parameter`, `name=value` pairs
separated by commas (`--NAME_opt=...`): `Defaults` with each pair given
to `Option`, in order, which returns the options with the pair's value
or why the pair is invalid. `Option` gets `[Name, Value]`, or `[Name]`
for a pair without `=`.
""".
-spec options(binary(), Options, fun(([binary()], Options) -> {ok, Options} | {error, binary()})) ->
    {ok, Options} | {error, binary()}
when
    Options :: map().
options(Parameter, Defaults, Option) ->
    Pairs = [P || P <- binary:split(Parameter, <<",">>, [global]), P =/= <<>>],
    lists:foldl(
        fun
            (_Pair, {error, _} = Error) -> Error;
            (Pair, {ok, Options}) -> Option(binary:split(Pair, <<"=">>), Options)
        end,
        {ok, Defaults},
        Pairs
    ).
