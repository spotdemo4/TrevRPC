%% Helpers that the Erlang and the Gleam tests share.
-module(trevrpc_protovalidate_test_ffi).

-export([descriptor_set/1, run_tests/0]).

%% The descriptor set that protoc writes for `Proto', a file of test/proto,
%% with every file it imports, buf/validate/validate.proto from the
%% repository's interop/proto among them. The tests run in the package's
%% directory, and protoc must be on the PATH.
-spec descriptor_set(binary()) -> binary().
descriptor_set(Proto) ->
    Out = filename:join(scratch(), "set.binpb"),
    Protoc = os:find_executable("protoc"),
    false =/= Protoc orelse erlang:error(no_protoc),
    Port = open_port({spawn_executable, Protoc}, [
        {args, [
            "--include_imports",
            "--descriptor_set_out=" ++ Out,
            "-I",
            "test/proto",
            "-I",
            "../../interop/proto",
            binary_to_list(Proto)
        ]},
        exit_status,
        stderr_to_stdout,
        binary
    ]),
    {0, <<>>} = wait(Port, <<>>),
    {ok, Set} = file:read_file(Out),
    ok = file:del_dir_r(filename:dirname(Out)),
    Set.

wait(Port, Output) ->
    receive
        {Port, {data, Data}} -> wait(Port, <<Output/binary, Data/binary>>);
        {Port, {exit_status, Status}} -> {Status, Output}
    end.

%% A new directory under TMPDIR, or /tmp.
scratch() ->
    Dir = filename:join(
        os:getenv("TMPDIR", "/tmp"),
        "trevrpc_protovalidate_tests_" ++ integer_to_list(erlang:unique_integer([positive]))
    ),
    ok = filelib:ensure_path(Dir),
    Dir.

%% Runs the tests in trevrpc_protovalidate_test, with eunit's timeouts
%% scaled as gleeunit scales them, and halts with their result:
%% gleeunit.main() would run the eunit tests in test/ too, which rebar3
%% runs.
-spec run_tests() -> no_return().
run_tests() ->
    case eunit:test(trevrpc_protovalidate_test, [verbose, {scale_timeouts, 10}]) of
        ok -> erlang:halt(0);
        error -> erlang:halt(1)
    end.
