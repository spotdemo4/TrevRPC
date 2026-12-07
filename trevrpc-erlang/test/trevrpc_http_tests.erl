%% The HTTP mapping over HTTP/3 and HTTP/2, against the HTTP clients of
%% quic_h3 and erlang_h2 played by hand, as Cronet would: calls, the
%% refusals before a call is accepted, cancellation and the stream limit.
-module(trevrpc_http_tests).

-include_lib("eunit/include/eunit.hrl").

-define(UNARY, <<"/test.Echo/Unary">>).
-define(BIDI, <<"/test.Echo/Bidi">>).
-define(BLOCK, <<"/test.Echo/Block">>).
-define(SINK, <<"/test.Echo/Sink">>).
-define(TRAP, <<"/test.Echo/Trap">>).
-define(FLOOD, <<"/test.Echo/Flood">>).
-define(PEER, <<"/test.Echo/Peer">>).
-define(TRANSPORT, <<"/test.Echo/Transport">>).
-define(STATS, <<"/test.Echo/Stats">>).
-define(PRIORITY, <<"/test.Echo/Priority">>).
-define(WATCH, <<"/test.Echo/Watch">>).
-define(MAX_FRAME, 1 bsl 22).
-define(MEDIA_TYPE, <<"application/trevrpc">>).

-import(trevrpc_test_http, [
    h3_opts/0,
    close/1,
    open/3,
    cancel/2,
    send_data/4,
    exchange/3,
    response_head/2,
    body/3,
    header/2
]).

%%% Misdirected requests

misdirected_test_() ->
    Check = fun(Authority, ServerName) ->
        trevrpc_http:misdirected(Authority, trevrpc_http:server_name(ServerName))
    end,
    [
        ?_assertEqual(Want, Check(Authority, ServerName))
     || {Authority, ServerName, Want} <- [
            {<<"b.example">>, <<"a.example">>, true},
            {<<"b.example:443">>, <<"a.example">>, true},
            {<<"a.example.evil">>, <<"a.example">>, true},
            {<<"a.example">>, <<"a.example">>, false},
            {<<"a.example:8443">>, <<"a.example">>, false},
            {<<"A.Example.">>, <<"a.example">>, false},
            {<<"a.example.:443">>, <<"A.EXAMPLE">>, false},
            {<<"a.example">>, "a.example.", false},
            {<<"b.example">>, undefined, false},
            {<<"b.example">>, "", false},
            {<<"b.example">>, "127.0.0.1", false},
            {<<>>, <<"a.example">>, false},
            {<<"127.0.0.1:8080">>, <<"localhost">>, false},
            {<<"[::1]:8080">>, <<"localhost">>, false},
            {<<"[::1]">>, <<"localhost">>, false},
            {<<255, "A.example">>, <<"a.example">>, true},
            {<<"a.example">>, <<255, "A">>, true}
        ]
    ].

%%% Fixture

http_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {
                lists:flatten(io_lib:format("~s over ~s", [Name, Version])),
                {timeout, 30, fun() -> run(Test, Env#{version => Version}) end}
            }
         || Version <- [h3, h2],
            {Name, Test} <- [
                {"a unary call", fun unary_test/1},
                {"the call knows the client's address", fun peer_test/1},
                {"the call knows its transport", fun transport_test/1},
                {"the call reads its connection's stats", fun stats_test/1},
                {"the response stream takes the call's priority", fun priority_test/1},
                {"a server stream runs before FIN and takes priority updates",
                    fun priority_update_test/1},
                {"connection metadata is not kept", fun connection_metadata_test/1},
                {"a bidirectional call", fun bidi_test/1},
                {"other paths get 404", fun not_found_test/1},
                {"other methods get 405", fun method_test/1},
                {"other media types get 415", fun media_type_test/1},
                {"the admission decides", fun admission_test/1},
                {"a refused call ends with its STATUS", fun unimplemented_test/1},
                {"a reset cancels the call", fun reset_test/1},
                {"calls past the stream limit get 503", fun stream_limit_test/1},
                {"a call past its deadline ends with deadline_exceeded", fun deadline_test/1},
                {"a request without a body is invalid", fun empty_test/1},
                {"a call that does not read holds the client back", fun flow_control_test/1},
                {"a writer waits for a client that reads slowly", fun slow_reader_test/1},
                {"a reset frees a writer that waits", fun blocked_reset_test/1},
                {"shutdown sends GOAWAY, refuses and cancels calls", fun shutdown_test/1}
            ]
        ] ++
            [
                {"HTTP/2 responses advertise HTTP/3", fun() -> run(fun alt_svc_test/1, Env) end},
                {"native QUIC beside HTTP/3", fun() -> run(fun native_test/1, Env) end},
                {"an idle HTTP/2 connection is closed", fun() -> run(fun idle_test/1, Env) end},
                {"shutdown does not wait for a client that stops reading",
                    {timeout, 30, fun() ->
                        run(fun stalled_shutdown_test/1, Env#{version => h3})
                    end}},
                {"native connections stop unidirectional streams", fun() ->
                    run(fun native_uni_test/1, Env)
                end},
                {"HTTP is not offered unless enabled", fun() -> run(fun disabled_test/1, Env) end}
            ]
    end}.

%% Handlers and the admission report to the test that runs. The tests share
%% a process, so what earlier ones left behind goes first.
run(Test, Env) ->
    flush(),
    persistent_term:put(?MODULE, self()),
    Test(Env).

flush() ->
    receive
        _ -> flush()
    after 0 -> ok
    end.

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    Credentials = trevrpc_test_tls:credentials(),
    Admission = fun(#{headers := Headers} = Request) ->
        case lists:keyfind(<<"x-admission">>, 1, Headers) of
            {_, <<"deny">>} ->
                false;
            {_, <<"crash">>} ->
                error(crash);
            {_, <<"report">>} ->
                persistent_term:get(?MODULE) ! {admission, Request},
                true;
            false ->
                true
        end
    end,
    Server = start_server(Credentials, #{
        http_admission => Admission, max_streams_per_connection => 2
    }),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    #{credentials => Credentials, server => Server, port => Port, tcp_port => TcpPort}.

cleanup(#{server := Server}) ->
    trevrpc_server:stop(Server),
    persistent_term:erase(?MODULE),
    logger:set_primary_config(level, notice).

start_server(#{cert := Cert, key := Key}, Opts) ->
    {ok, Server} = trevrpc_server:start(
        maps:merge(
            #{
                ip => {127, 0, 0, 1},
                cert => Cert,
                key => Key,
                http => true,
                routes => routes()
            },
            Opts
        )
    ),
    Server.

routes() ->
    #{
        ?UNARY => #{
            kind => unary,
            handler => fun(Request, Call) ->
                Suffix = maps:get(<<"interop-suffix">>, trevrpc_call:metadata(Call), <<>>),
                {ok, <<Request/binary, Suffix/binary>>}
            end
        },
        ?BIDI => #{kind => bidirectional_streaming, handler => fun echo/1},
        %% Answers with the client's address, as the call knows it.
        ?PEER => #{
            kind => unary,
            handler => fun(_Request, Call) -> {ok, term_to_binary(trevrpc_call:peer(Call))} end
        },
        %% Answers with what the call travelled over, as the call knows it.
        ?TRANSPORT => #{
            kind => unary,
            handler => fun(_Request, Call) -> {ok, atom_to_binary(trevrpc_call:transport(Call))} end
        },
        %% Answers with the stats of its connection.
        ?STATS => trevrpc_test_stats:route(),
        %% Answers with the priority of its stream, which has a default.
        ?PRIORITY => #{
            kind => unary,
            priority => #{urgency => 5},
            handler => fun(_Request, Call) ->
                {ok, term_to_binary(trevrpc_test_priority:call_priority(Call))}
            end
        },
        %% Answers with the client's priority and its stream's, then again
        %% once the client's priority changed.
        ?WATCH => #{
            kind => server_streaming,
            handler => fun(_Request, Call) ->
                Report = fun() ->
                    Priority = trevrpc_call:request_priority(Call),
                    Stream = trevrpc_test_priority:call_priority(Call),
                    ok = trevrpc_call:send(Call, term_to_binary({Priority, Stream})),
                    Priority
                end,
                Wait = fun Wait(Seen) ->
                    case trevrpc_call:request_priority(Call) of
                        Seen ->
                            timer:sleep(1),
                            Wait(Seen);
                        _ ->
                            ok
                    end
                end,
                Wait(Report()),
                _ = Report(),
                ok
            end
        },
        %% Reports its start, then reads nothing.
        ?SINK => #{
            kind => client_streaming,
            handler => fun(_Call) ->
                Test = persistent_term:get(?MODULE),
                Test ! {blocked, self()},
                receive
                after infinity -> ok
                end
            end
        },
        %% Traps exits, so shutdown gives it the graceful shutdown timeout.
        ?TRAP => #{
            kind => unary,
            handler => fun(_Request, _Call) ->
                process_flag(trap_exit, true),
                Test = persistent_term:get(?MODULE),
                Test ! {blocked, self()},
                receive
                after infinity -> ok
                end
            end
        },
        %% Sends `Count` responses of `Size` bytes once told to go, reporting
        %% its start, and response number `Report` before it sends it (0 for
        %% none). It reports one response, not each: tens of thousands of
        %% reports would pile up in the test's mailbox, and every receive
        %% while it drains the flood would have to scan past them.
        ?FLOOD => #{
            kind => server_streaming,
            handler => fun(<<Count:32, Size:32, Report:32>>, Call) ->
                persistent_term:get(?MODULE) ! {flooding, self()},
                receive
                    go -> ok
                end,
                Message = binary:copy(<<"f">>, Size),
                Test = persistent_term:get(?MODULE),
                lists:foreach(
                    fun
                        (N) when N =:= Report ->
                            Test ! {sending, self(), N},
                            ok = trevrpc_call:send(Call, Message);
                        (_N) ->
                            ok = trevrpc_call:send(Call, Message)
                    end,
                    lists:seq(1, Count)
                )
            end
        },
        %% Reports its start, then waits to be stopped.
        ?BLOCK => #{
            kind => unary,
            handler => fun(_Request, _Call) ->
                Test = persistent_term:get(?MODULE),
                Test ! {blocked, self()},
                receive
                after infinity -> ok
                end
            end
        }
    }.

echo(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            echo(Call);
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.

%%% Tests

unary_test(Env) ->
    Client = connect(Env),
    {200, Headers, Body} = call(Client, ?UNARY, [<<"hello">>]),
    ?assertEqual(?MEDIA_TYPE, header(<<"content-type">>, Headers)),
    Frames = frames(Body),
    ?assertEqual([<<"hello">>], [M || {message, M} <- Frames]),
    ?assertMatch(#{code := ok}, status(Frames)),
    close(Client).

peer_test(Env) ->
    Client = connect(Env),
    {200, _, Body} = call(Client, ?PEER, [<<>>]),
    Frames = frames(Body),
    [Peer] = [binary_to_term(M) || {message, M} <- Frames],
    ?assertMatch({{127, 0, 0, 1}, Port} when is_integer(Port), Peer),
    close(Client).

%% Over HTTP/3, the response stream takes the request's priority, or else
%% the route's; HTTP/2 has no stream priorities.
priority_test(#{version := Version} = Env) ->
    Client = connect(Env),
    Call = fun(Fields) ->
        Request = trevrpc_wire:encode_request(Fields#{method => ?PRIORITY, kind => unary}),
        Body = [trevrpc_frame:encode(request, Request), trevrpc_frame:encode(message, <<>>)],
        {200, _, Response} = exchange(Client, post(?MEDIA_TYPE), iolist_to_binary(Body)),
        [Priority] = [binary_to_term(M) || {message, M} <- frames(Response)],
        Priority
    end,
    Asked = Call(#{priority => #{urgency => 1, incremental => true}}),
    Defaulted = Call(#{}),
    case Version of
        h3 ->
            ?assertEqual({1, true}, Asked),
            ?assertEqual({5, false}, Defaulted);
        h2 ->
            ?assertEqual(none, Asked),
            ?assertEqual(none, Defaulted)
    end,
    close(Client).

%% A server-streaming call runs with its client's FIN held back, and takes
%% the PRIORITY_UPDATE that follows: over HTTP/3 its stream does too, while
%% HTTP/2 has no stream priorities.
priority_update_test(#{version := Version} = Env) ->
    Client = connect(Env),
    {ok, Id} = open(Client, post(?MEDIA_TYPE), false),
    Request = trevrpc_wire:encode_request(#{
        method => ?WATCH, kind => server_streaming, priority => #{urgency => 6}
    }),
    ok = send_data(
        Client,
        Id,
        [trevrpc_frame:encode(request, Request), trevrpc_frame:encode(message, <<>>)],
        false
    ),
    {200, _, <<>>, false} = response_head(Client, Id),
    Stream = fun(Priority) ->
        case Version of
            h3 -> Priority;
            h2 -> none
        end
    end,
    [{message, First}] = read_frames(Client, Id, 1),
    ?assertEqual(
        {#{urgency => 6, incremental => false}, Stream({6, false})}, binary_to_term(First)
    ),
    Update = trevrpc_frame:encode_priority_update(#{urgency => 1, incremental => true}),
    ok = send_data(Client, Id, Update, false),
    {Body, true} = body(Client, Id, <<>>),
    [{message, Second} | _] = Rest = frames(Body),
    ?assertEqual({#{urgency => 1, incremental => true}, Stream({1, true})}, binary_to_term(Second)),
    ?assertMatch(#{code := ok}, status(Rest)),
    close(Client).

stats_test(#{version := Version} = Env) ->
    Client = connect(Env),
    {200, _, Body} = call(Client, ?STATS, [<<>>]),
    Frames = frames(Body),
    [Response] = [M || {message, M} <- Frames],
    Transport =
        case Version of
            h3 -> http3;
            h2 -> http2
        end,
    trevrpc_test_stats:check(trevrpc_test_stats:decode(Response), Transport),
    close(Client).

transport_test(#{version := Version} = Env) ->
    Client = connect(Env),
    {200, _, Body} = call(Client, ?TRANSPORT, [<<>>]),
    Frames = frames(Body),
    Expected =
        case Version of
            h3 -> <<"http3">>;
            h2 -> <<"http2">>
        end,
    ?assertEqual([Expected], [M || {message, M} <- Frames]),
    ?assertMatch(#{code := ok}, status(Frames)),
    close(Client).

%% A proxy may carry many clients' requests on one HTTP connection, so an
%% offer serves its own call, unconfirmed, and nothing is stored to refer to.
connection_metadata_test(Env) ->
    Client = connect(Env),
    Request = fun(Set) ->
        Fields = #{method => ?UNARY, kind => unary, connection_metadata => Set},
        Body = [
            trevrpc_frame:encode(request, trevrpc_wire:encode_request(Fields)),
            trevrpc_frame:encode(message, <<"a">>)
        ],
        {200, _, Response} = exchange(Client, post(?MEDIA_TYPE), iolist_to_binary(Body)),
        frames(Response)
    end,
    Offered = Request(#{id => 1, metadata => #{<<"interop-suffix">> => <<"!">>}}),
    ?assertEqual([], [Answer || {answer, Answer} <- Offered]),
    ?assertEqual([<<"a!">>], [M || {message, M} <- Offered]),
    ?assertMatch(
        #{code := invalid_argument, message := <<"unknown connection metadata set 1">>},
        status(Request(#{id => 1}))
    ),
    close(Client).

bidi_test(Env) ->
    Client = connect(Env),
    {ok, Id} = open(Client, post(?MEDIA_TYPE), false),
    ok = send_data(Client, Id, request_frame(?BIDI, bidirectional_streaming), false),
    {200, Headers, <<>>, false} = response_head(Client, Id),
    ?assertEqual(?MEDIA_TYPE, header(<<"content-type">>, Headers)),
    %% Each message comes back before the next is sent.
    lists:foreach(
        fun(N) ->
            Message = integer_to_binary(N),
            ok = send_data(Client, Id, trevrpc_frame:encode(message, Message), false),
            ?assertEqual([{message, Message}], read_frames(Client, Id, 1))
        end,
        lists:seq(1, 5)
    ),
    ok = send_data(Client, Id, <<>>, true),
    {Body, true} = body(Client, Id, <<>>),
    ?assertMatch(#{code := ok}, status(frames(Body))),
    close(Client).

not_found_test(Env) ->
    Client = connect(Env),
    ?assertMatch({404, _, _}, exchange(Client, post(<<"/other">>, ?MEDIA_TYPE, []), <<>>)),
    %% The query is not part of the path.
    {200, _, Body} = exchange(
        Client, post(<<"/trevrpc?x=1">>, ?MEDIA_TYPE, []), unary_body(?UNARY, <<"q">>)
    ),
    ?assertMatch(#{code := ok}, status(frames(Body))),
    close(Client).

method_test(Env) ->
    Client = connect(Env),
    {405, Headers, _} = exchange(Client, request(<<"PUT">>, <<"/trevrpc">>, ?MEDIA_TYPE, []), <<>>),
    ?assertEqual(<<"POST">>, header(<<"allow">>, Headers)),
    close(Client).

media_type_test(Env) ->
    Client = connect(Env),
    Body = unary_body(?UNARY, <<"m">>),
    lists:foreach(
        fun(Type) ->
            ?assertMatch({415, _, _}, exchange(Client, post(Type), Body), Type)
        end,
        [<<"application/grpc">>, <<"application/trevrpc; charset=utf-8">>, <<>>]
    ),
    Twice = [{<<"content-type">>, ?MEDIA_TYPE}],
    ?assertMatch({415, _, _}, exchange(Client, post(<<"/trevrpc">>, ?MEDIA_TYPE, Twice), Body)),
    %% Any case.
    ?assertMatch({200, _, _}, exchange(Client, post(<<"Application/TrevRPC">>), Body)),
    close(Client).

admission_test(#{version := Version} = Env) ->
    Client = connect(Env),
    Body = unary_body(?UNARY, <<"a">>),
    Request = fun(Value) -> post(<<"/trevrpc">>, ?MEDIA_TYPE, [{<<"x-admission">>, Value}]) end,
    ?assertMatch({403, _, _}, exchange(Client, Request(<<"deny">>), Body)),
    ?assertMatch({500, _, _}, exchange(Client, Request(<<"crash">>), Body)),
    ?assertMatch({200, _, _}, exchange(Client, Request(<<"report">>), Body)),
    receive
        {admission, Admitted} ->
            Protocol =
                case Version of
                    h3 -> <<"HTTP/3.0">>;
                    h2 -> <<"HTTP/2.0">>
                end,
            ?assertMatch(
                #{
                    method := <<"POST">>,
                    protocol := Protocol,
                    path := <<"/trevrpc">>,
                    authority := <<"localhost">>,
                    secure := true,
                    peer := {{127, 0, 0, 1}, _}
                },
                Admitted
            ),
            ?assertEqual([], [Name || {<<$:, _/binary>> = Name, _} <- maps:get(headers, Admitted)])
    after 1000 -> error(no_admission)
    end,
    close(Client).

unimplemented_test(Env) ->
    Client = connect(Env),
    {200, _, Body} = call(Client, <<"/test.Echo/Missing">>, [<<"x">>]),
    ?assertMatch(#{code := unimplemented}, status(frames(Body))),
    close(Client).

reset_test(Env) ->
    Client = connect(Env),
    {ok, Id} = open(Client, post(?MEDIA_TYPE), false),
    ok = send_data(Client, Id, unary_body(?BLOCK, <<"r">>), true),
    Handler =
        receive
            {blocked, Pid} -> Pid
        after 5000 -> error(not_started)
        end,
    Monitor = monitor(process, Handler),
    cancel(Client, Id),
    receive
        {'DOWN', Monitor, process, Handler, _} -> ok
    after 5000 -> error(not_cancelled)
    end,
    %% The connection carries on.
    ?assertMatch({200, _, _}, call(Client, ?UNARY, [<<"after">>])),
    close(Client).

stream_limit_test(Env) ->
    Client = connect(Env),
    Ids = [
        begin
            {ok, Id} = open(Client, post(?MEDIA_TYPE), false),
            ok = send_data(Client, Id, unary_body(?BLOCK, <<"b">>), true),
            receive
                {blocked, _} -> ok
            after 5000 -> error(not_started)
            end,
            Id
        end
     || _ <- [1, 2]
    ],
    ?assertMatch({503, _, _}, exchange(Client, post(?MEDIA_TYPE), unary_body(?UNARY, <<"x">>))),
    [cancel(Client, Id) || Id <- Ids],
    close(Client).

alt_svc_test(#{port := Port} = Env) ->
    Client = connect(Env#{version => h2}),
    Expected = iolist_to_binary(io_lib:format("h3=\":~b\"; ma=86400", [Port])),
    {200, Headers, _} = call(Client, ?UNARY, [<<"a">>]),
    ?assertEqual(Expected, header(<<"alt-svc">>, Headers)),
    {404, Refused, _} = exchange(Client, post(<<"/other">>, ?MEDIA_TYPE, []), <<>>),
    ?assertEqual(Expected, header(<<"alt-svc">>, Refused)),
    close(Client),
    %% HTTP/3 has nothing to advertise.
    H3 = connect(Env#{version => h3}),
    {200, H3Headers, _} = call(H3, ?UNARY, [<<"a">>]),
    ?assertEqual(<<>>, header(<<"alt-svc">>, H3Headers)),
    close(H3).

native_test(#{port := Port, credentials := #{cacerts := CaCerts}}) ->
    {ok, Channel} = trevrpc_channel:connect(
        #{host => "localhost", port => Port, cacerts => CaCerts, transport => quic}, 5000
    ),
    ?assertMatch(
        {ok, <<"native">>, _},
        trevrpc_client:unary(Channel, ?UNARY, <<"native">>, #{timeout => 5000})
    ),
    trevrpc_channel:close(Channel).

idle_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{connection_idle_timeout => 300}),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Client = connect(#{version => h2, tcp_port => TcpPort}),
    ?assertMatch({200, _, _}, call(Client, ?UNARY, [<<"i">>])),
    {h2, Conn} = Client,
    Monitor = monitor(process, Conn),
    receive
        {'DOWN', Monitor, process, Conn, _} -> ok
    after 5000 -> error(not_closed)
    end,
    trevrpc_server:stop(Server).

deadline_test(Env) ->
    Client = connect(Env),
    Request = trevrpc_wire:encode_request(#{method => ?BLOCK, timeout_nanos => 200000000}),
    Body = iolist_to_binary([
        trevrpc_frame:encode(request, Request), trevrpc_frame:encode(message, <<"d">>)
    ]),
    {200, _, Response} = exchange(Client, post(?MEDIA_TYPE), Body),
    ?assertMatch(#{code := deadline_exceeded}, status(frames(Response))),
    close(Client).

empty_test(Env) ->
    Client = connect(Env),
    %% END_STREAM on the HEADERS: the call fails at once, not at the initial
    %% request timeout.
    {ok, Id} = open(Client, post(?MEDIA_TYPE), true),
    {200, _, <<>>, false} = response_head(Client, Id),
    {Body, true} = body(Client, Id, <<>>),
    ?assertMatch(
        #{code := invalid_argument, message := <<"request stream ended before REQUEST">>},
        status(frames(Body))
    ),
    close(Client).

flow_control_test(#{credentials := Credentials} = Env) ->
    %% Streams receive one frame ahead: 1 KiB and its header.
    Server = start_server(Credentials, #{max_frame_size => 1024}),
    Client = connect(Env#{port => port(Server), tcp_port => tcp_port(Server)}),
    {ok, Id} = open(Client, post(?MEDIA_TYPE), false),
    ok = send_data(Client, Id, request_frame(?SINK, client_streaming), false),
    Sink =
        receive
            {blocked, Pid} -> Pid
        after 5000 -> error(not_started)
        end,
    %% Nothing reads past the REQUEST, so the client is held back: over
    %% HTTP/3 its 16 MiB send queue fills, over HTTP/2 a send waits 500 ms
    %% for the window.
    Chunk = binary:copy(<<0>>, 65536),
    ?assertEqual(held_back, push(Client, Id, Chunk, 320)),
    ok = stuck(Client, Id, Chunk),
    %% What reached the call so far is within the credit.
    {messages, Messages} = process_info(Sink, messages),
    Delivered = lists:sum([byte_size(Bin) || {trevrpc_stream, _, {data, Bin, _}} <- Messages]),
    ?assert(Delivered =< max_delivered(Env), Delivered),
    close(Client),
    trevrpc_server:stop(Server).

%% Over HTTP/3, a full send queue alone could be the client outpacing a
%% server that reads everything. The client stays held back across a round
%% trip, in which such a server would have granted more credit: what it has
%% sent does not grow, and the stream still refuses more. It sent no more
%% than the stream's credit.
stuck({quic_h3, Conn}, Id, Chunk) ->
    Quic = quic_h3:get_quic_conn(Conn),
    {ok, #{data_sent := Sent}} = quic:get_stats(Quic),
    ok = quic:send_ping(Quic),
    ok = acked(Quic, 250),
    ?assertMatch({ok, #{data_sent := Sent}}, quic:get_stats(Quic)),
    ?assertEqual({error, send_queue_full}, quic_h3:send_data(Conn, Id, Chunk, false)),
    %% One stream window, slid on by what the server did read: the
    %% request's HEADERS and its REQUEST frame, less than another window.
    ?assert(Sent =< 2 * trevrpc_quic:stream_window(1024), Sent),
    ok;
stuck({h2, _Conn}, _Id, _Chunk) ->
    ok.

%% Waits until nothing the client sent is unacknowledged.
acked(_Quic, 0) ->
    error(never_acked);
acked(Quic, N) ->
    case quic:get_send_queue_info(Quic) of
        {ok, #{in_flight := 0}} ->
            ok;
        _ ->
            timer:sleep(20),
            acked(Quic, N - 1)
    end.

%% How far ahead of a call that does not read its stream may get: one
%% frame. A request stream keeps its initial window, one frame, until the
%% call registers for it in manual flow control.
max_delivered(#{version := h2}) -> 2048;
max_delivered(#{version := h3}) -> trevrpc_quic:stream_window(1024).

%% Sends `Chunk` up to `N` times, and says whether the client was held
%% back before it sent them all: its send queue full (HTTP/3), or a send
%% that waited 500 ms for the window (HTTP/2).
push(_Client, _Id, _Chunk, 0) ->
    sent_all;
push({quic_h3, Conn} = Client, Id, Chunk, N) ->
    case quic_h3:send_data(Conn, Id, Chunk, false) of
        ok -> push(Client, Id, Chunk, N - 1);
        {error, send_queue_full} -> held_back
    end;
push({h2, Conn} = Client, Id, Chunk, N) ->
    case h2:send_data(Conn, Id, Chunk, false, #{block => 500}) of
        ok -> push(Client, Id, Chunk, N - 1);
        {error, timeout} -> held_back
    end.

slow_reader_test(#{credentials := Credentials, version := Version} = Env) ->
    Server = start_server(Credentials, #{}),
    Client = connect(Env#{port => port(Server), tcp_port => tcp_port(Server)}),
    %% The client reads nothing until the writer waits: over HTTP/3 once the
    %% connection's 16 MiB send queue is full, over HTTP/2 once the window
    %% is.
    Count = flood_count(Version),
    {ok, Flood} = open_manual(Client, post(?MEDIA_TYPE)),
    ok = send_data(Client, Flood, flood_body(Version), true),
    _ = await_waiting(Client, Flood, Version),
    %% A refused call's STATUS, too long to fit what is left of the queue,
    %% waits for it as well.
    Missing = <<"/test.Echo/", (binary:copy(<<"m">>, 1500))/binary>>,
    {ok, Refused} = open(Client, post(?MEDIA_TYPE), false),
    ok = send_data(Client, Refused, unary_body(Missing, <<"x">>), true),
    {Frames, RefusedStatus} = drain(
        Client, Flood, Refused, trevrpc_frame:reader(?MAX_FRAME), [], none
    ),
    ?assertEqual(Count, length([M || {message, M} <- Frames])),
    ?assertMatch(#{code := ok}, status(Frames)),
    ?assertMatch(#{code := unimplemented}, RefusedStatus),
    close(Client),
    trevrpc_server:stop(Server).

%% A flood of 1000-byte responses that fills what the writer waits for.
flood_body(Version) ->
    Request = <<(flood_count(Version)):32, 1000:32, (flood_report(Version)):32>>,
    unary_body(?FLOOD, Request, server_streaming).

%% Over HTTP/3 the 16 MiB send queue must fill, over HTTP/2 a 64 KiB window.
flood_count(h3) -> 20000;
flood_count(h2) -> 200.

%% The response the writer reports before it sends it, which await_waiting/3
%% waits for over HTTP/2. Over HTTP/3 it reports none.
flood_report(h3) -> 0;
flood_report(h2) -> 66.

%% Starts the flood on `Id` and returns once its writer waits. Over HTTP/3
%% it waits for quic_h3's send queue, which a trace of the writer shows: the
%% client's receive window, by which the queue drains, is erlang_quic's
%% default. Over HTTP/2 it waits for the client's 64 KiB window once it
%% starts the 66th response, whose end lies past it. Returns the writer.
await_waiting(Client, Id, Version) ->
    Writer =
        receive
            {flooding, Pid} -> Pid
        after 5000 -> error(not_started)
        end,
    {200, _, <<>>, false} = response_head(Client, Id),
    case Version of
        h3 ->
            Pattern = {trevrpc_stream, wait_send_ready, 5},
            {module, trevrpc_stream} = code:ensure_loaded(trevrpc_stream),
            _ = erlang:trace_pattern(Pattern, true, [local]),
            _ = erlang:trace(Writer, true, [call]),
            Writer ! go,
            Waited =
                receive
                    {trace, Writer, call, {trevrpc_stream, wait_send_ready, _}} -> ok
                after 10000 -> never_waited
                end,
            _ = erlang:trace(Writer, false, [call]),
            _ = erlang:trace_pattern(Pattern, false, [local]),
            ok = Waited,
            Writer;
        h2 ->
            Writer ! go,
            %% 66 responses of 1000 bytes and a 3-byte header end at 66198.
            Report = flood_report(h2),
            receive
                {sending, Writer, Report} -> ok
            after 10000 -> error(never_waited)
            end,
            Writer
    end.

%% Reads the whole response of `Flood`, returning its credit as it goes, and
%% the STATUS of `Refused` when it comes. The frames gather in reverse, as
%% appending each chunk's to tens of thousands read before would take time
%% quadratic in the flood.
drain(Client, Flood, Refused, Reader, Acc, RefusedStatus) ->
    drain(Client, Flood, Refused, Reader, Acc, RefusedStatus, <<>>).

drain(_Client, done, _Refused, _Reader, Acc, RefusedStatus, _Body) when RefusedStatus =/= none ->
    {lists:reverse(Acc), RefusedStatus};
drain({Tag, Conn} = Client, Flood, Refused, Reader, Acc, RefusedStatus, Body) ->
    receive
        {Tag, Conn, {data, Flood, Data, Fin}} ->
            %% A stream that ended is gone, and needs no credit.
            _ = consume(Client, Flood, byte_size(Data)),
            {ok, Frames, Next} = trevrpc_frame:feed(Data, Reader),
            Done =
                case Fin of
                    true -> done;
                    false -> Flood
                end,
            drain(Client, Done, Refused, Next, lists:reverse(Frames, Acc), RefusedStatus, Body);
        {Tag, Conn, {response, Refused, 200, _}} ->
            drain(Client, Flood, Refused, Reader, Acc, RefusedStatus, Body);
        {Tag, Conn, {data, Refused, Data, false}} ->
            drain(Client, Flood, Refused, Reader, Acc, RefusedStatus, <<Body/binary, Data/binary>>);
        {Tag, Conn, {data, Refused, Data, true}} ->
            Status = status(frames(<<Body/binary, Data/binary>>)),
            drain(Client, Flood, Refused, Reader, Acc, Status, <<>>)
    after 10000 -> error({stalled, length(Acc), RefusedStatus})
    end.

blocked_reset_test(#{credentials := Credentials, version := Version} = Env) ->
    Server = start_server(Credentials, #{}),
    Client = connect(Env#{port => port(Server), tcp_port => tcp_port(Server)}),
    {ok, Id} = open_manual(Client, post(?MEDIA_TYPE)),
    ok = send_data(Client, Id, flood_body(Version), true),
    Writer = await_waiting(Client, Id, Version),
    Monitor = monitor(process, Writer),
    cancel(Client, Id),
    receive
        {'DOWN', Monitor, process, Writer, _} -> ok
    after 5000 -> error(still_waiting)
    end,
    ?assertMatch({200, _, _}, call(Client, ?UNARY, [<<"after">>])),
    close(Client),
    trevrpc_server:stop(Server).

shutdown_test(#{credentials := Credentials} = Env) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 300}),
    {Tag, Conn} = Client = connect(Env#{port => port(Server), tcp_port => tcp_port(Server)}),
    {ok, Running} = open(Client, post(?MEDIA_TYPE), false),
    ok = send_data(Client, Running, unary_body(?TRAP, <<"t">>), true),
    Handler =
        receive
            {blocked, Pid} -> Pid
        after 5000 -> error(not_started)
        end,
    Monitor = monitor(process, Handler),
    %% The connection starts shutting down with a request on its way, which
    %% it takes before its GOAWAY, and then refuses.
    [Owner] = connections(Server),
    ok = sys:suspend(Owner),
    ok = trevrpc_server_conn:shutdown(Owner),
    {ok, Late} = open(Client, post(?MEDIA_TYPE), false),
    _ = send_data(Client, Late, unary_body(?UNARY, <<"late">>), true),
    ok = await_queued(Owner, 2, 100),
    ok = sys:resume(Owner),
    {503, _, _, _} = response_head(Client, Late),
    %% The client hears at once that no more requests are taken, and the
    %% call that ran is cut off at the graceful shutdown timeout.
    receive
        {Tag, Conn, {goaway, _}} -> ok;
        {Tag, Conn, {goaway, _, _}} -> ok;
        {Tag, Conn, {stream_reset, Running, _}} -> error(reset_before_goaway)
    after 5000 -> error(no_goaway)
    end,
    receive
        {Tag, Conn, {stream_reset, Running, _}} -> ok
    after 5000 -> error(not_reset)
    end,
    receive
        {'DOWN', Monitor, process, Handler, _} -> ok
    after 5000 -> error(not_cancelled)
    end,
    trevrpc_server:stop(Server).

stalled_shutdown_test(#{credentials := Credentials} = Env) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 300}),
    Client = connect(Env#{port => port(Server), tcp_port => tcp_port(Server)}),
    %% The client stops reading: the flood fills quic_h3's send queue, and a
    %% refused call's STATUS waits for it to drain.
    {ok, Flood} = open_manual(Client, post(?MEDIA_TYPE)),
    ok = send_data(Client, Flood, flood_body(h3), true),
    _ = await_waiting(Client, Flood, h3),
    Missing = <<"/test.Echo/", (binary:copy(<<"m">>, 1500))/binary>>,
    {ok, Refused} = open(Client, post(?MEDIA_TYPE), false),
    ok = send_data(Client, Refused, unary_body(Missing, <<"x">>), true),
    {200, _, _, false} = response_head(Client, Refused),
    %% Shutdown ends the connection at the graceful shutdown timeout, not
    %% when the server gives up on it 5 s later.
    Started = erlang:monotonic_time(millisecond),
    ok = trevrpc_server:stop(Server),
    Took = erlang:monotonic_time(millisecond) - Started,
    ?assert(Took < 3000, Took),
    close(Client).

%% The processes that own the server's connections. The server's state is
%% `#state{name, config, counters, connections, tcp}`.
connections(Server) ->
    maps:values(element(5, sys:get_state(Server))).

await_queued(_Pid, _Length, 0) ->
    error(not_queued);
await_queued(Pid, Length, N) ->
    case process_info(Pid, message_queue_len) of
        {message_queue_len, Queued} when Queued >= Length ->
            ok;
        _ ->
            timer:sleep(20),
            await_queued(Pid, Length, N - 1)
    end.

native_uni_test(#{port := Port}) ->
    Opts = maps:merge(trevrpc_quic:transport_opts(?MAX_FRAME, 4, 30000), #{verify => false}),
    {ok, Conn} = quic:connect("127.0.0.1", Port, Opts, self()),
    receive
        {quic, Conn, {connected, _}} -> ok
    after 5000 -> error(not_connected)
    end,
    {ok, Uni} = quic:open_unidirectional_stream(Conn),
    ok = quic:send_data(Conn, Uni, binary:copy(<<"u">>, 1000), false),
    receive
        {quic, Conn, {stop_sending, Uni, 1}} -> ok
    after 5000 -> error(not_stopped)
    end,
    %% The connection carries on.
    {ok, Id} = quic:open_stream(Conn),
    ok = quic:send_data(Conn, Id, unary_body(?UNARY, <<"n">>), true),
    ?assertMatch(#{code := ok}, status(frames(quic_response(Conn, Id, <<>>)))),
    quic:close(Conn, 0).

quic_response(Conn, Id, Acc) ->
    receive
        {quic, Conn, {stream_data, Id, Data, true}} ->
            <<Acc/binary, Data/binary>>;
        {quic, Conn, {stream_data, Id, Data, false}} ->
            quic_response(Conn, Id, <<Acc/binary, Data/binary>>)
    after 5000 -> error(no_response)
    end.

port(Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    Port.

tcp_port(Server) ->
    {ok, Port} = trevrpc_server:tcp_port(Server),
    Port.

disabled_test(#{credentials := #{cert := Cert, key := Key}}) ->
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1}, cert => Cert, key => Key, routes => routes()
    }),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    ?assertMatch({error, _}, quic_h3:connect("127.0.0.1", Port, h3_opts())),
    ?assertMatch({error, _}, h2:connect("127.0.0.1", TcpPort, #{verify => verify_none})),
    trevrpc_server:stop(Server).

%%% Requests

post(Type) ->
    post(<<"/trevrpc">>, Type, []).

post(Path, Type, Extra) ->
    request(<<"POST">>, Path, Type, Extra).

request(Method, Path, Type, Extra) ->
    Base = [
        {<<":method">>, Method},
        {<<":scheme">>, <<"https">>},
        {<<":authority">>, <<"localhost">>},
        {<<":path">>, Path}
    ],
    Base ++
        case Type of
            <<>> -> [];
            _ -> [{<<"content-type">>, Type}]
        end ++ Extra.

request_frame(Method) ->
    request_frame(Method, unary).

request_frame(Method, Kind) ->
    trevrpc_frame:encode(request, trevrpc_wire:encode_request(#{method => Method, kind => Kind})).

unary_body(Method, Message) ->
    unary_body(Method, Message, unary).

unary_body(Method, Message, Kind) ->
    iolist_to_binary([request_frame(Method, Kind), trevrpc_frame:encode(message, Message)]).

%% A call at the HTTP path that sends `Messages` and finishes.
call(Client, Method, Messages) ->
    Body = [request_frame(Method) | [trevrpc_frame:encode(message, M) || M <- Messages]],
    exchange(Client, post(?MEDIA_TYPE), iolist_to_binary(Body)).

frames(Body) ->
    {ok, Frames, Reader} = trevrpc_frame:feed(Body, trevrpc_frame:reader(?MAX_FRAME)),
    true = trevrpc_frame:at_boundary(Reader),
    Frames.

status(Frames) ->
    [Status] = [Payload || {status, Payload} <- Frames],
    {ok, Decoded} = trevrpc_wire:decode_status(Status),
    Decoded.

%%% Clients: trevrpc_test_http's, which send their events to the test
%%% process.

connect(#{version := h3, port := Port}) -> trevrpc_test_http:connect(h3, Port);
connect(#{version := h2, tcp_port := Port}) -> trevrpc_test_http:connect(h2, Port).

%% A request whose response the client credits only with consume/3.
open_manual({quic_h3, Conn}, Headers) ->
    quic_h3:request(Conn, Headers, #{end_stream => false, flow_control => manual});
open_manual({h2, Conn}, Headers) ->
    h2:request(Conn, Headers, #{end_stream => false, flow_control => manual}).

consume({quic_h3, Conn}, Id, Bytes) -> quic_h3:consume(Conn, Id, Bytes);
consume({h2, Conn}, Id, Bytes) -> h2:consume(Conn, Id, Bytes).

%% The next `N` frames of the response.
read_frames(Client, Id, N) ->
    read_frames(Client, Id, N, trevrpc_frame:reader(?MAX_FRAME), []).

read_frames(_Client, _Id, N, _Reader, Acc) when length(Acc) >= N ->
    Acc;
read_frames({Tag, Conn} = Client, Id, N, Reader, Acc) ->
    receive
        {Tag, Conn, {data, Id, Data, _Fin}} ->
            {ok, Frames, Next} = trevrpc_frame:feed(Data, Reader),
            read_frames(Client, Id, N, Next, Acc ++ Frames)
    after 5000 -> error({no_frames, Acc})
    end.
