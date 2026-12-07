%% The Erlang interop server the tests run against, in their VM, with a
%% self-signed certificate for localhost.
-module(trevrpc_interop_test_server).

-export([start/0, stop/1]).

%% Starts trevrpc and the server, returning the server, the temporary
%% directory holding the certificate, and the client flags that reach the
%% server: --addr, --tcp-addr and --ca.
start() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    Dir = string:trim(os:cmd("mktemp -d")),
    San = {'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}]},
    #{cert := Cert, key := Key} = public_key:pkix_test_root_cert("localhost", [
        {key, {namedCurve, secp256r1}}, {digest, sha256}, {extensions, [San]}
    ]),
    CertFile = filename:join(Dir, "cert.pem"),
    KeyFile = filename:join(Dir, "key.pem"),
    ok = file:write_file(CertFile, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])),
    ok = file:write_file(
        KeyFile, public_key:pem_encode([public_key:pem_entry_encode('ECPrivateKey', Key)])
    ),
    {ok, Server} = trevrpc_interop:start_server(#{"cert" => CertFile, "key" => KeyFile}),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    #{
        server => Server,
        dir => Dir,
        flags => #{
            "addr" => "127.0.0.1:" ++ integer_to_list(Port),
            "tcp-addr" => "127.0.0.1:" ++ integer_to_list(TcpPort),
            "ca" => CertFile
        }
    }.

%% Stops the server and removes the directory.
stop(#{server := Server, dir := Dir}) ->
    ok = trevrpc_server:stop(Server),
    ok = file:del_dir_r(Dir).
