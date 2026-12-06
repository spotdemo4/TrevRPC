%% What the Gleam tests need from Erlang: running them, a self-signed
%% certificate for localhost in PEM files, waiting, watching a process by a
%% name it registers, quieting the logger, and HTTP requests.
-module(trevrpc_test_ffi).

-export([run_tests/0]).
-export([credentials/0, remove/1, sleep/1, register_self/1, is_alive/1, monitor/1, wait_down/2]).
-export([write_temporary/1, read_text/1, certificate_map/0]).
-export([quietly/1, has_tcp_info/0, monotonic_microseconds/0]).
-export([inbox/0, send/2, receive_within/1]).
-export([http_exchange/6, http_status_for/4, http_unfinished/3, http_upload_in_two/5]).

%% Runs the tests in trevrpc_test, with eunit's timeouts scaled as gleeunit
%% scales them, and halts with their result.
run_tests() ->
    case eunit:test(trevrpc_test, [verbose, {scale_timeouts, 10}]) of
        ok -> erlang:halt(0);
        error -> erlang:halt(1)
    end.

%% `Contents` in a file of a new directory: the file's path and the
%% directory's.
write_temporary(Contents) ->
    Dir = temporary_directory(),
    File = filename:join(Dir, "file"),
    ok = file:write_file(File, Contents),
    {list_to_binary(File), list_to_binary(Dir)}.

certificate_map() ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:self_signed(),
    {#{cert => Cert, key => Key}, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])}.

read_text(Path) ->
    {ok, Contents} = file:read_file(Path),
    Contents.

temporary_directory() ->
    Dir = filename:join(
        os:getenv("TMPDIR", "/tmp"),
        "trevrpc_test_" ++ integer_to_list(erlang:unique_integer([positive]))
    ),
    ok = filelib:ensure_path(Dir),
    Dir.

%% The certificate's and key's files, and the directory that holds them.
credentials() ->
    San = {'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}]},
    #{cert := Cert, key := Key} = public_key:pkix_test_root_cert("localhost", [
        {key, {namedCurve, secp256r1}}, {digest, sha256}, {extensions, [San]}
    ]),
    Dir = temporary_directory(),
    CertFile = filename:join(Dir, "cert.pem"),
    KeyFile = filename:join(Dir, "key.pem"),
    ok = file:write_file(CertFile, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])),
    ok = file:write_file(
        KeyFile, public_key:pem_encode([public_key:pem_entry_encode('ECPrivateKey', Key)])
    ),
    {list_to_binary(CertFile), list_to_binary(KeyFile), list_to_binary(Dir)}.

remove(Dir) ->
    ok = file:del_dir_r(Dir),
    nil.

sleep(Milliseconds) ->
    timer:sleep(Milliseconds),
    nil.

register_self(Name) ->
    true = register(binary_to_atom(Name), self()),
    nil.

is_alive(Name) ->
    whereis(binary_to_atom(Name)) =/= undefined.

%% Monitors the process registered as `Name`.
monitor(Name) ->
    erlang:monitor(process, binary_to_atom(Name)).

%% Whether the monitored process exits within `Timeout` milliseconds.
wait_down(Ref, Timeout) ->
    receive
        {'DOWN', Ref, process, _, _} -> true
    after Timeout ->
        erlang:demonitor(Ref, [flush]),
        false
    end.

%% The calling process, to which `send/2` sends what `receive_within/1`
%% takes there, as the hooks of the server's calls report to the test.
inbox() -> self().

send(Inbox, Message) ->
    Inbox ! {trevrpc_test, Message},
    nil.

receive_within(Timeout) ->
    receive
        {trevrpc_test, Message} -> {ok, Message}
    after Timeout -> {error, nil}
    end.

%% Sends a request over `Version` (`h3`, `h2` or `h1`) to the server on
%% `Port` of 127.0.0.1, on a connection of its own, and returns the response.
http_exchange(Version, Port, Method, Path, Headers, Body) ->
    Client = trevrpc_test_http:connect(Version, Port),
    {Status, ResponseHeaders, ResponseBody} = trevrpc_test_http:exchange(
        Client, trevrpc_test_http:request(Method, Path, Headers), Body
    ),
    trevrpc_test_http:close(Client),
    {Status, [{iolist_to_binary(N), iolist_to_binary(V)} || {N, V} <- ResponseHeaders],
        ResponseBody}.

%% Sends a GET for `Authority` over `Version` on a connection of its own
%% that sends the TLS server name `ServerName`, and returns the response's
%% status.
http_status_for(Version, Port, ServerName, Authority) ->
    Client = trevrpc_test_http:connect(Version, Port, binary_to_list(ServerName)),
    Request = lists:keystore(
        <<":authority">>,
        1,
        trevrpc_test_http:request(<<"GET">>, <<"/">>, []),
        {<<":authority">>, Authority}
    ),
    {Status, _, _} = trevrpc_test_http:exchange(Client, Request, <<>>),
    trevrpc_test_http:close(Client),
    Status.

%% Opens a request over HTTP/3 or HTTP/2 whose body never comes, and
%% returns the response's status.
http_unfinished(Version, Port, Path) ->
    Client = trevrpc_test_http:connect(Version, Port),
    {ok, Id} = trevrpc_test_http:open(
        Client, trevrpc_test_http:request(<<"POST">>, Path, []), false
    ),
    {Status, _, _} = trevrpc_test_http:response(Client, Id),
    trevrpc_test_http:close(Client),
    Status.

%% Sends a request body over HTTP/3 or HTTP/2 in two parts, the second only
%% once the response head arrived, and returns the response's status and
%% body.
http_upload_in_two(Version, Port, Path, First, Rest) ->
    Client = trevrpc_test_http:connect(Version, Port),
    {ok, Id} = trevrpc_test_http:open(
        Client, trevrpc_test_http:request(<<"POST">>, Path, []), false
    ),
    ok = trevrpc_test_http:send_data(Client, Id, First, false),
    {Status, _, <<>>, false} = trevrpc_test_http:response_head(Client, Id),
    ok = trevrpc_test_http:send_data(Client, Id, Rest, true),
    {Body, true} = trevrpc_test_http:body(Client, Id, <<>>),
    trevrpc_test_http:close(Client),
    {Status, Body}.

%% Whether the platform reports the stats of TCP connections (TCP_INFO),
%% which only Linux does.
-spec has_tcp_info() -> boolean().
has_tcp_info() -> os:type() =:= {unix, linux}.

%% Runs `Fun` with the logger off, for handlers that fail on purpose.
quietly(Fun) ->
    #{level := Level} = logger:get_primary_config(),
    ok = logger:set_primary_config(level, none),
    try
        Fun()
    after
        logger:set_primary_config(level, Level)
    end.

%% The reading message timing's times are of.
monotonic_microseconds() ->
    erlang:monotonic_time(microsecond).
