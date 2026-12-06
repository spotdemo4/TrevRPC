%% A server's authorizer and interceptors: what they see, the order they
%% run in, the context they pass on, and the finish functions that report
%% how each call ended, however it ended.
-module(trevrpc_hooks_tests).

-include_lib("eunit/include/eunit.hrl").

%% The logger handler of with_reports/1, and the telemetry handler of
%% with_events/1.
-export([log/2, event/4]).

-define(UNARY, <<"/test.Hooks/Unary">>).
-define(FAIL, <<"/test.Hooks/Fail">>).
-define(SLEEP, <<"/test.Hooks/Sleep">>).
-define(STREAM, <<"/test.Hooks/Stream">>).
-define(BIDI, <<"/test.Hooks/Bidi">>).
-define(CONTEXT, <<"/test.Hooks/Context">>).
-define(TRANSPORT, <<"/test.Hooks/Transport">>).
-define(STATS, <<"/test.Hooks/Stats">>).
-define(UNKNOWN, <<"/test.Hooks/Unknown">>).
-define(CRASH, <<"/test.Hooks/Crash">>).
-define(PANIC, <<"/test.Hooks/Panic">>).
-define(GARBAGE, <<"/test.Hooks/Garbage">>).
-define(TRAP, <<"/test.Hooks/Trap">>).
-define(HOLD, <<"/test.Hooks/Hold">>).
-define(HOLD_STREAM, <<"/test.Hooks/HoldStream">>).
-define(TOKEN, <<"s3cret">>).

%%% The server

routes() ->
    #{
        ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end},
        ?FAIL => #{
            kind => unary,
            handler => fun(_Request, _Call) ->
                {error, trevrpc_status:new(internal, <<"database is down">>)}
            end
        },
        ?SLEEP => #{
            kind => unary,
            handler => fun(_Request, _Call) ->
                timer:sleep(infinity),
                {ok, <<>>}
            end
        },
        ?STREAM => #{
            kind => server_streaming,
            handler => fun(Request, Call) ->
                ok = trevrpc_call:send(Call, Request),
                ok = trevrpc_call:send(Call, Request),
                ok
            end
        },
        ?BIDI => #{kind => bidirectional_streaming, handler => fun echo/1},
        %% Hands its process to the test, which stops it from outside, as
        %% nothing a handler raises can.
        ?CRASH => #{
            kind => unary,
            handler => fun(_Request, Call) ->
                #{<<"x-test">> := Pid} = trevrpc_call:metadata(Call),
                binary_to_term(Pid) ! {handler, self()},
                timer:sleep(infinity),
                {ok, <<>>}
            end
        },
        %% Fails on what it got, which reports must not hold.
        ?PANIC => #{
            kind => unary, handler => fun(Request, _Call) -> error({badmatch, Request}) end
        },
        ?GARBAGE => #{kind => unary, handler => fun(Request, _Call) -> {weird, Request} end},
        %% Traps exits, so shutdown's graceful timeout runs out on it, and
        %% tells the test it does.
        ?TRAP => #{
            kind => unary,
            handler => fun(_Request, Call) ->
                process_flag(trap_exit, true),
                #{<<"x-test">> := Pid} = trevrpc_call:metadata(Call),
                binary_to_term(Pid) ! {trapping, self()},
                timer:sleep(infinity),
                {ok, <<>>}
            end
        },
        %% Hand their process to the test, then answer once it releases
        %% them: one with a single response, one with a single request.
        ?HOLD => #{
            kind => client_streaming,
            handler => fun(Call) ->
                hold(Call),
                {ok, <<"held">>}
            end
        },
        ?HOLD_STREAM => #{
            kind => server_streaming,
            handler => fun(_Request, Call) ->
                hold(Call),
                ok
            end
        },
        %% Answers with what the call travelled over, as the handler knows it.
        ?TRANSPORT => #{
            kind => unary,
            handler => fun(_Request, Call) ->
                {ok, atom_to_binary(trevrpc_call:transport(Call))}
            end
        },
        ?CONTEXT => #{
            kind => unary,
            handler => fun(_Request, Call) ->
                {ok, term_to_binary({trevrpc_call:context(Call), trevrpc_call:peer(Call)})}
            end
        },
        %% Answers with the stats of its connection.
        ?STATS => trevrpc_test_stats:route()
    }.

hold(Call) ->
    #{<<"x-test">> := Pid} = trevrpc_call:metadata(Call),
    binary_to_term(Pid) ! {holding, self()},
    receive
        release -> ok
    end.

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

%% Runs Test with a server that has the hooks of Opts and a channel to it
%% over native QUIC.
with_server(Opts, Test) ->
    with_server(quic, Opts, Test).

%% The same over `Transport`, `quic` or `tcp` (QMux over TLS). The
%% channel's own options go under `channel`.
with_server(Transport, Opts0, Test) ->
    {ChannelOpts, Opts} =
        case maps:take(channel, Opts0) of
            {Taken, Rest} -> {Taken, Rest};
            error -> {#{}, Opts0}
        end,
    {ok, _} = application:ensure_all_started(quic),
    Credentials = trevrpc_test_tls:credentials(),
    {ok, Server} = trevrpc_server:start(
        maps:merge(
            #{
                ip => {127, 0, 0, 1},
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                tcp => Transport =:= tcp,
                routes => routes()
            },
            Opts
        )
    ),
    {ok, Port} = trevrpc_server:port(Server),
    TcpPort =
        case Transport of
            tcp -> element(2, trevrpc_server:tcp_port(Server));
            quic -> Port
        end,
    {ok, Channel} = trevrpc_channel:start(ChannelOpts#{
        host => {127, 0, 0, 1},
        port => Port,
        tcp_port => TcpPort,
        transport => Transport,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    }),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    try
        Test(#{server => Server, channel => Channel})
    after
        trevrpc_channel:close(Channel),
        %% A test may have stopped it.
        try
            trevrpc_server:stop(Server)
        catch
            exit:_ -> ok
        end
    end.

unary(Channel, Method) ->
    unary(Channel, Method, #{}).

unary(Channel, Method, Opts) ->
    case trevrpc_client:unary(Channel, Method, <<"hi">>, maps:merge(#{timeout => 5000}, Opts)) of
        {ok, Response, _} -> {ok, Response};
        {error, Status} -> {error, Status}
    end.

%% An interceptor that reports each call it sees, and how it ended, to the
%% test process, tagged with `Name`.
recorder(Name) ->
    Test = self(),
    fun(Info) ->
        Test ! {intercepted, Name, Info},
        {ok, fun(Finished) -> Test ! {finished, Name, Finished} end}
    end.

finished(Name) ->
    receive
        {finished, Name, Finished} -> Finished
    after 5000 -> error({no_finish, Name})
    end.

intercepted(Name) ->
    receive
        {intercepted, Name, Info} -> Info
    after 5000 -> error({not_intercepted, Name})
    end.

%% No hook ran beyond those the test took, once something the code
%% provides showed that the call is over: hooks report before then. The
%% call's own stream messages, such as a late reset, may still arrive here,
%% the client's process.
nothing_more() ->
    receive
        {intercepted, _, _} = Message -> error({unexpected, Message});
        {finished, _, _} = Message -> error({unexpected, Message});
        authorized = Message -> error({unexpected, Message})
    after 0 -> ok
    end.

hooks_test_() ->
    logger:set_primary_config(level, none),
    [
        {Name, {timeout, 30, Test}}
     || {Name, Test} <- [
            {"authorizer hides which methods exist", fun hides_methods/0},
            {"authorizer sees the call over QUIC", fun() -> authorizer_info(quic) end},
            {"authorizer sees the call over QMux", fun() -> authorizer_info(tcp) end},
            {"handler knows its transport over QUIC", fun() -> handler_transport(quic) end},
            {"handler knows its transport over QMux", fun() -> handler_transport(tcp) end},
            {"handler reads its connection's stats over QUIC", fun() -> connection_stats(quic) end},
            {"handler reads its connection's stats over QMux", fun() -> connection_stats(tcp) end},
            {"channel reads its connection's stats over QUIC", fun() ->
                channel_connection_stats(quic)
            end},
            {"channel reads its connection's stats over QMux", fun() ->
                channel_connection_stats(tcp)
            end},
            {"a channel stopping during a QMux socket handover leaves nothing behind",
                fun qmux_handover_after_stop/0},
            {"authorizer runs on an admitted call", fun admitted_first/0},
            {"hook failures do not log the call's metadata", fun hook_logs/0},
            {"authorizer and interceptors pass a context on", fun context/0},
            {"authorizer that crashes", fun crashing_authorizer/0},
            {"authorizer that answers something else", fun malformed_authorizer/0},
            {"interceptors run in order, finish in reverse", fun order/0},
            {"interceptor that rejects the call", fun rejecting_interceptor/0},
            {"interceptor that crashes", fun crashing_interceptor/0},
            {"failed call", fun failed_call/0},
            {"streamed call", fun streamed_call/0},
            {"call past its deadline", fun deadline/0},
            {"call the client cancels", fun cancelled/0},
            {"call cut off by shutdown", fun shutdown/0},
            {"finish that crashes", fun crashing_finish/0},
            {"call process stopped from outside", fun crashed_call/0},
            {"call whose connection closes", fun closed_connection/0},
            {"call stopped while it writes its end", fun stopped_writing/0},
            {"telemetry: a call", fun telemetry_call/0},
            {"telemetry: an unknown method", fun telemetry_unknown/0},
            {"telemetry: a call over QMux", fun telemetry_qmux/0},
            {"telemetry: a call the authorizer rejects", fun telemetry_unauthorized/0},
            {"telemetry: a call the admission refuses", fun telemetry_refused/0},
            {"telemetry: a malformed REQUEST", fun telemetry_malformed/0},
            {"telemetry: a call past its deadline", fun telemetry_deadline/0},
            {"telemetry: a call whose deadline passes at once", fun telemetry_instant_deadline/0},
            {"telemetry: a call stopped while it writes its end", fun telemetry_stopped_writing/0},
            {"telemetry: a call whose connection closes", fun telemetry_closed_connection/0},
            {"telemetry: a call whose client stops reading before its end", fun telemetry_unsent/0},
            {"telemetry: off by default", fun telemetry_off/0},
            {"reports: handler failures", fun handler_reports/0},
            {"reports: an incomplete shutdown", fun shutdown_report/0},
            {"optimistic call refused and replayed", fun replayed/0},
            {"rate limit over QUIC", fun() -> rate_limited(quic) end},
            {"rate limit over QMux", fun() -> rate_limited(tcp) end}
        ]
    ].

hides_methods() ->
    with_server(#{authorizer => trevrpc_authorizer:bearer(?TOKEN)}, fun(#{channel := Channel}) ->
        %% Unauthenticated, a method the server has and one it does not
        %% fail alike.
        [
            ?assertMatch(
                {error, #{code := unauthenticated, message := <<"request is not authenticated">>}},
                unary(Channel, Method)
            )
         || Method <- [?UNARY, ?UNKNOWN]
        ],
        {ok, Bearer} = trevrpc_bearer:metadata(?TOKEN),
        ?assertEqual({ok, <<"hi">>}, unary(Channel, ?UNARY, #{metadata => Bearer})),
        ?assertMatch(
            {error, #{code := unimplemented}}, unary(Channel, ?UNKNOWN, #{metadata => Bearer})
        )
    end).

authorizer_info(Transport) ->
    Test = self(),
    Authorizer = fun(Info) ->
        Test ! {authorized, Info},
        ok
    end,
    with_server(Transport, #{authorizer => Authorizer}, fun(#{channel := Channel}) ->
        {ok, _} = unary(Channel, ?UNARY, #{metadata => #{<<"x-user">> => <<"ann">>}}),
        Info =
            receive
                {authorized, I} -> I
            end,
        ?assertMatch(
            #{
                method := ?UNARY,
                service := <<"test.Hooks">>,
                method_name := <<"Unary">>,
                kind := unary,
                metadata := #{<<"x-user">> := <<"ann">>},
                peer := {{127, 0, 0, 1}, Port},
                deadline := Deadline
            } when is_integer(Port) andalso is_integer(Deadline),
            Info
        ),
        ?assertEqual(expected_transport(Transport), maps:get(transport, Info)),
        ?assertEqual(expected_transport(Transport), trevrpc_channel:transport(Channel)),
        ?assertNot(is_map_key(context, Info))
    end).

%% The transport the channel of a test connected over, which the server
%% names the same.
expected_transport(quic) -> quic;
expected_transport(tcp) -> qmux.

handler_transport(Transport) ->
    with_server(Transport, #{}, fun(#{channel := Channel}) ->
        ?assertEqual(
            {ok, atom_to_binary(expected_transport(Transport))}, unary(Channel, ?TRANSPORT)
        )
    end).

%% A channel that stops while a QMux attempt's helper waits for it to take
%% the attempt's TCP socket leaves neither the helper nor its connection
%% behind. The test's own TLS server holds the handshake until the channel
%% is suspended, so the helper's handover is queued when the channel stops,
%% normally, which the link alone does not pass on.
qmux_handover_after_stop() ->
    {ok, _} = application:ensure_all_started(ssl),
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    KeyType = element(1, Key),
    {ok, Listen} = ssl:listen(0, [
        binary,
        {active, false},
        {ip, {127, 0, 0, 1}},
        {alpn_preferred_protocols, [trevrpc:qmux_alpn()]},
        {certs_keys, [#{cert => [Cert], key => {KeyType, public_key:der_encode(KeyType, Key)}}]}
    ]),
    {ok, {_, Port}} = ssl:sockname(Listen),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        transport => tcp,
        server_name => "localhost",
        cacerts => CaCerts
    }),
    {ok, Accepted} = ssl:transport_accept(Listen, 5000),
    ok = sys:suspend(Channel),
    {ok, _Server} = ssl:handshake(Accepted, 5000),
    {Helper, Tcp} = await_handover(Channel, erlang:monotonic_time(millisecond) + 5000),
    HelperMonitor = monitor(process, Helper),
    %% The TLS connection process owns the TCP socket, which closes when
    %% that process exits, after its `ssl:close/1` reply has reached the
    %% helper. The socket can outlive the helper briefly, so the test waits
    %% for the socket itself.
    TcpMonitor = monitor(port, Tcp),
    ok = sys:terminate(Channel, normal),
    receive
        {'DOWN', HelperMonitor, process, Helper, _} -> ok
    after 5000 -> error(helper_left)
    end,
    receive
        {'DOWN', TcpMonitor, port, Tcp, _} -> ok
    after 5000 -> error({tcp_left, erlang:port_info(Tcp)})
    end,
    ok = ssl:close(Listen).

await_handover(Channel, Deadline) ->
    {messages, Messages} = process_info(Channel, messages),
    case [{Helper, Tcp} || {qmux_tcp, _Ref, Helper, Tcp} <- Messages] of
        [Handover | _] ->
            Handover;
        [] ->
            ?assert(erlang:monotonic_time(millisecond) < Deadline),
            timer:sleep(5),
            await_handover(Channel, Deadline)
    end.

%% A channel reads the stats of its connection, which grow with what it sent
%% in between: a 64 KiB request. A closed channel has none.
channel_connection_stats(Transport) ->
    with_server(Transport, #{}, fun(#{channel := Channel}) ->
        Read = fun() ->
            trevrpc_test_stats:check(
                trevrpc_channel:connection_stats(Channel), expected_transport(Transport)
            )
        end,
        First = Read(),
        Size = 64 * 1024,
        %% The server answers once it has the whole request.
        {ok, _, _} = trevrpc_client:unary(
            Channel, ?TRANSPORT, binary:copy(<<"x">>, Size), #{timeout => 5000}
        ),
        Second = Read(),
        %% Off Linux, a QMux channel knows only its transport.
        _ = [
            ?assert(maps:get(packets_sent, Second) > maps:get(packets_sent, First))
         || is_map_key(packets_sent, First)
        ],
        _ = [
            ?assert(maps:get(bytes_sent, Second) >= maps:get(bytes_sent, First) + Size)
         || is_map_key(bytes_sent, First)
        ],
        ok = trevrpc_channel:close(Channel),
        ?assertEqual(none, trevrpc_channel:connection_stats(Channel))
    end).

%% Two calls read the stats of their connection, which grow with what the
%% server sent in between: the first call's response.
connection_stats(Transport) ->
    with_server(Transport, #{}, fun(#{channel := Channel}) ->
        Read = fun() ->
            {ok, Response} = unary(Channel, ?STATS),
            trevrpc_test_stats:check(
                trevrpc_test_stats:decode(Response), expected_transport(Transport)
            )
        end,
        First = Read(),
        Second = Read(),
        _ = [
            ?assert(maps:get(Key, Second) > maps:get(Key, First))
         || Key <- [packets_sent, bytes_sent], is_map_key(Key, First)
        ]
    end).

context() ->
    Test = self(),
    Authorizer = trevrpc_authorizer:chain([
        fun(_) -> {ok, #{user => <<"ann">>, role => guest}} end,
        fun(_) -> {ok, #{role => admin}} end
    ]),
    Interceptor = fun(#{context := Context}) ->
        Test ! {context, Context},
        {ok, undefined, #{span => 7}}
    end,
    Opts = #{authorizer => Authorizer, interceptors => [Interceptor, fun(_) -> ok end]},
    with_server(Opts, fun(#{channel := Channel}) ->
        {ok, Bin} = unary(Channel, ?CONTEXT),
        receive
            {context, Seen} -> ?assertEqual(#{user => <<"ann">>, role => admin}, Seen)
        end,
        {Context, Peer} = binary_to_term(Bin),
        ?assertEqual(#{user => <<"ann">>, role => admin, span => 7}, Context),
        ?assertMatch({{127, 0, 0, 1}, _}, Peer)
    end).

crashing_authorizer() ->
    Opts = #{authorizer => fun(_) -> error(boom) end, interceptors => [recorder(i)]},
    with_server(Opts, fun(#{channel := Channel}) ->
        ?assertMatch(
            {error, #{code := internal, message := <<"internal server error">>}},
            unary(Channel, ?UNARY)
        ),
        %% A call the authorizer rejected never reaches the interceptors.
        nothing_more()
    end).

malformed_authorizer() ->
    with_server(#{authorizer => fun(_) -> yes end}, fun(#{channel := Channel}) ->
        ?assertMatch({error, #{code := internal}}, unary(Channel, ?UNARY))
    end).

order() ->
    with_server(#{interceptors => [recorder(a), recorder(b)]}, fun(#{channel := Channel}) ->
        ?assertEqual({ok, <<"hi">>}, unary(Channel, ?UNARY)),
        #{method := ?UNARY, kind := unary, context := #{}} = intercepted(a),
        _ = intercepted(b),
        %% The last registered runs first.
        receive
            {finished, First, _} -> ?assertEqual(b, First)
        after 5000 -> error(no_finish)
        end,
        Finished = finished(a),
        ?assertMatch(
            #{
                method := ?UNARY,
                service := <<"test.Hooks">>,
                method_name := <<"Unary">>,
                kind := unary,
                status := #{code := ok},
                elapsed := Elapsed
            } when is_integer(Elapsed) andalso Elapsed >= 0,
            Finished
        ),
        nothing_more()
    end).

rejecting_interceptor() ->
    Reject = fun(_) -> {error, trevrpc_status:new(resource_exhausted, <<"slow down">>)} end,
    Opts = #{interceptors => [recorder(a), Reject, recorder(c)]},
    with_server(Opts, fun(#{channel := Channel}) ->
        ?assertMatch(
            {error, #{code := resource_exhausted, message := <<"slow down">>}},
            unary(Channel, ?UNARY)
        ),
        _ = intercepted(a),
        ?assertMatch(
            #{status := #{code := resource_exhausted, message := <<"slow down">>}}, finished(a)
        ),
        %% Later interceptors do not run.
        nothing_more()
    end).

crashing_interceptor() ->
    Opts = #{interceptors => [recorder(a), fun(_) -> exit(boom) end]},
    with_server(Opts, fun(#{channel := Channel}) ->
        ?assertMatch(
            {error, #{code := internal, message := <<"internal server error">>}},
            unary(Channel, ?UNARY)
        ),
        _ = intercepted(a),
        ?assertMatch(#{status := #{code := internal}}, finished(a))
    end).

failed_call() ->
    with_server(#{interceptors => [recorder(a)]}, fun(#{channel := Channel}) ->
        %% The client gets the masked message, finish functions the
        %% original.
        ?assertMatch(
            {error, #{code := internal, message := <<"internal server error">>}},
            unary(Channel, ?FAIL)
        ),
        _ = intercepted(a),
        ?assertMatch(
            #{status := #{code := internal, message := <<"database is down">>}}, finished(a)
        )
    end).

streamed_call() ->
    with_server(#{interceptors => [recorder(a)]}, fun(#{channel := Channel}) ->
        {ok, Call} = trevrpc_client:server_stream(Channel, ?STREAM, <<"x">>, #{timeout => 5000}),
        {ok, <<"x">>} = trevrpc_client:recv(Call),
        {ok, <<"x">>} = trevrpc_client:recv(Call),
        {eof, _} = trevrpc_client:recv(Call),
        _ = intercepted(a),
        ?assertMatch(#{kind := server_streaming, status := #{code := ok}}, finished(a))
    end).

deadline() ->
    with_server(#{interceptors => [recorder(a)]}, fun(#{channel := Channel}) ->
        %% The client resets the stream only once it reads past the
        %% deadline, so the server's deadline ends the call first.
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 200}),
        _ = intercepted(a),
        #{status := Status, elapsed := Elapsed} = finished(a),
        ?assertEqual(deadline_exceeded, trevrpc_status:code(Status)),
        ?assert(Elapsed >= 150000),
        ?assertMatch({error, #{code := deadline_exceeded}}, trevrpc_client:recv(Call))
    end).

cancelled() ->
    with_server(#{interceptors => [recorder(a)]}, fun(#{channel := Channel}) ->
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
        ok = trevrpc_client:send(Call, <<"x">>),
        {ok, <<"x">>} = trevrpc_client:recv(Call),
        _ = intercepted(a),
        ok = trevrpc_client:cancel(Call),
        ?assertMatch(#{status := #{code := cancelled}}, finished(a))
    end).

shutdown() ->
    Opts = #{interceptors => [recorder(a)], graceful_shutdown_timeout => 100},
    with_server(Opts, fun(#{channel := Channel, server := Server}) ->
        Test = self(),
        spawn(fun() -> Test ! {result, unary(Channel, ?SLEEP)} end),
        _ = intercepted(a),
        ok = trevrpc_server:stop(Server),
        ?assertMatch(#{status := #{code := unavailable}}, finished(a)),
        receive
            {result, Result} -> ?assertMatch({error, _}, Result)
        after 5000 -> error(no_result)
        end
    end).

crashing_finish() ->
    Crash = fun(_) -> {ok, fun(_) -> error(boom) end} end,
    %% `a` registers first, so its finish runs after the crashing one.
    with_server(#{interceptors => [recorder(a), Crash]}, fun(#{channel := Channel}) ->
        ?assertEqual({ok, <<"hi">>}, unary(Channel, ?UNARY)),
        _ = intercepted(a),
        ?assertMatch(#{status := #{code := ok}}, finished(a))
    end).

%% A call the server refuses for optimistic stream compression, as its
%% route does not decode stream-compressed requests, is replayed without
%% it: refused at admission, before the authorizer, so that both hooks see
%% it once.
replayed() ->
    Test = self(),
    Authorizer = fun(_) ->
        Test ! authorized,
        ok
    end,
    Opts = #{authorizer => Authorizer, interceptors => [recorder(a)]},
    with_server(Opts, fun(#{channel := Channel}) ->
        {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{
            timeout => 5000, compression => stream
        }),
        [ok = trevrpc_client:send(Call, <<"x">>) || _ <- lists:seq(1, 4)],
        ok = trevrpc_client:close_send(Call),
        [{ok, <<"x">>} = trevrpc_client:recv(Call) || _ <- lists:seq(1, 4)],
        {eof, _} = trevrpc_client:recv(Call),
        receive
            authorized -> ok
        after 5000 -> error(not_authorized)
        end,
        _ = intercepted(a),
        _ = finished(a),
        nothing_more()
    end).

%% The authorizer runs once the server admitted the call: a call it holds
%% takes its slot in the request limit, and a call to a method the server
%% does not have past that limit is refused like any other, so that it
%% tells the caller nothing.
admitted_first() ->
    Test = self(),
    Authorizer = fun(#{metadata := Metadata}) ->
        case Metadata of
            #{<<"x-hold">> := _} ->
                Test ! {holding, self()},
                receive
                    release -> ok
                end;
            #{} ->
                ok
        end
    end,
    Opts = #{authorizer => Authorizer, max_concurrent_requests => 1},
    with_server(Opts, fun(#{channel := Channel}) ->
        spawn(fun() ->
            Test ! {held, unary(Channel, ?UNARY, #{metadata => #{<<"x-hold">> => <<"1">>}})}
        end),
        Holder =
            receive
                {holding, Pid} -> Pid
            after 5000 -> error(not_holding)
            end,
        ?assertMatch(
            {error, #{code := unavailable, message := <<"too many concurrent RPCs">>}},
            unary(Channel, ?UNKNOWN)
        ),
        Holder ! release,
        receive
            {held, Held} -> ?assertEqual({ok, <<"hi">>}, Held)
        after 5000 -> error(not_released)
        end,
        ?assertMatch({error, #{code := unimplemented}}, unary(Channel, ?UNKNOWN))
    end).

%% A call the rate limit rejects reaches the client with the delay to
%% retry after, and the limit counts the client by its address.
rate_limited(Transport) ->
    {ok, Limiter} = trevrpc_rate_limit:start_link(#{
        policies => #{?UNARY => #{requests => 2, window => 60000}}
    }),
    Opts = #{interceptors => [trevrpc_rate_limit:interceptor(Limiter), recorder(a)]},
    try
        with_server(Transport, Opts, fun(#{channel := Channel}) ->
            ?assertEqual({ok, <<"hi">>}, unary(Channel, ?UNARY)),
            ?assertEqual({ok, <<"hi">>}, unary(Channel, ?UNARY)),
            _ = [intercepted(a) || _ <- [1, 2]],
            _ = [finished(a) || _ <- [1, 2]],
            {error, Status} = unary(Channel, ?UNARY),
            ?assertMatch(
                #{
                    code := resource_exhausted,
                    message := <<"rate limit exceeded: 2 requests per 60s">>
                },
                Status
            ),
            {ok, Delay} = trevrpc_status:retry_delay(Status),
            ?assert(Delay > 25000 andalso Delay =< 30000),
            %% Later interceptors do not see it, and other methods are not
            %% limited.
            nothing_more(),
            ?assertMatch({ok, _}, unary(Channel, ?CONTEXT)),
            ?assertMatch(#{method := ?CONTEXT}, intercepted(a)),
            ?assertMatch(#{method := ?CONTEXT}, finished(a))
        end)
    after
        trevrpc_rate_limit:stop(Limiter)
    end.

%% Runs Test with the runtime's reports at every level sent here, as
%% {report, Phase, Report, Meta, Text}, and none to the default handler.
with_reports(Test) ->
    Primary = logger:get_primary_config(),
    {ok, #{level := Default}} = logger:get_handler_config(default),
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        config => self(),
        level => all,
        filters => [{trevrpc, {fun logger_filters:domain/2, {log, sub, [trevrpc]}}}],
        filter_default => stop
    }),
    ok = logger:update_handler_config(default, level, none),
    ok = logger:set_primary_config(level, all),
    try
        Test()
    after
        ok = logger:remove_handler(?MODULE),
        ok = logger:update_handler_config(default, level, Default),
        ok = logger:set_primary_config(Primary)
    end.

log(#{level := Level, msg := {report, #{phase := Phase} = Report}, meta := Meta}, #{config := Pid}) ->
    #{report_cb := Format} = Meta,
    {Text, Args} = Format(Report),
    Pid ! {report, Phase, Report, Meta#{level => Level}, lists:flatten(io_lib:format(Text, Args))};
log(_Event, _Config) ->
    ok.

%% The next report of `Phase`, skipping others.
report(Phase) ->
    receive
        {report, Phase, Report, Meta, Text} -> {Report, Meta, Text}
    after 5000 -> error({no_report, Phase})
    end.

%% A hook gets the call's metadata, credentials included: what it raised or
%% returned is reported without them.
hook_logs() ->
    Authorizer = fun(#{metadata := Metadata}) ->
        case Metadata of
            #{<<"x-mode">> := <<"match">>} ->
                #{<<"absent">> := _} = Metadata,
                ok;
            #{<<"x-mode">> := <<"return">>} ->
                {weird, Metadata};
            #{} ->
                ok
        end
    end,
    Interceptor = fun(#{metadata := Metadata}) -> error({oops, Metadata}) end,
    with_reports(fun() ->
        with_server(
            #{authorizer => Authorizer, interceptors => [Interceptor]},
            fun(#{channel := Channel}) ->
                [
                    ?assertMatch(
                        {error, #{code := internal}},
                        unary(Channel, ?UNARY, #{
                            metadata => #{
                                <<"authorization">> => <<"Bearer s3cret">>, <<"x-mode">> => Mode
                            }
                        })
                    )
                 || Mode <- [<<"match">>, <<"return">>, <<"intercept">>]
                ]
            end
        ),
        {Match, MatchMeta, MatchText} = report(authorizer_panic),
        {Return, _, ReturnText} = report(invalid_response),
        {Intercept, _, InterceptText} = report(interceptor_panic),
        [
            ?assertEqual(nomatch, string:find(Text, "s3cret"))
         || Text <- [MatchText, ReturnText, InterceptText]
        ],
        ?assertMatch(
            #{
                method := ?UNARY,
                class := error,
                reason := badmatch,
                location := {trevrpc_hooks_tests, _, 1, _},
                stack := [_ | _]
            },
            Match
        ),
        ?assertMatch(#{domain := [trevrpc, server], level := error}, MatchMeta),
        ?assertMatch(#{source := authorizer, returned := {weird, 2}}, Return),
        ?assertMatch(#{reason := oops}, Intercept)
    end).

%% A call process that something stopped from outside ends with `internal`.
crashed_call() ->
    with_server(#{interceptors => [recorder(a)]}, fun(#{channel := Channel}) ->
        Test = self(),
        Metadata = #{<<"x-test">> => term_to_binary(Test)},
        spawn(fun() -> Test ! {result, unary(Channel, ?CRASH, #{metadata => Metadata})} end),
        _ = intercepted(a),
        Handler =
            receive
                {handler, Pid} -> Pid
            after 5000 -> error(no_handler)
            end,
        exit(Handler, boom),
        ?assertMatch(#{status := #{code := internal}}, finished(a)),
        receive
            {result, Result} -> ?assertMatch({error, #{code := internal}}, Result)
        after 5000 -> error(no_result)
        end
    end).

%% A call whose connection closes under it is cancelled.
closed_connection() ->
    with_server(#{interceptors => [recorder(a)]}, fun(#{channel := Channel}) ->
        {ok, _Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
        _ = intercepted(a),
        trevrpc_channel:close(Channel),
        ?assertMatch(#{status := #{code := cancelled}}, finished(a))
    end).

%% A call that the end of the graceful shutdown stops while it writes its
%% end reports the shutdown, not the `ok` it gave in its finish request.
stopped_writing() ->
    Opts = #{interceptors => [recorder(a)], graceful_shutdown_timeout => 200},
    with_server(Opts, fun(#{channel := Channel, server := Server}) ->
        stop_while_writing(Channel, Server, fun() ->
            _ = intercepted(a),
            ?assertMatch(#{status := #{code := unavailable}}, finished(a))
        end)
    end).

%% Stops `Server` while a call to ?HOLD writes its end, and runs `Check`
%% before the write can complete. A client that leaves the response unread
%% cannot hold the write back: erlang_quic queues up to 16 MiB beyond the
%% peer's window and returns at once. So the test suspends the server's
%% QUIC connection before it releases the handler, and waits until the
%% call's write is queued there. The call has asked to finish by then, so
%% only the end of the grace period stops it. The connection resumes once
%% `Check` returns, and the server's stop, which waits for the connection,
%% completes.
stop_while_writing(Channel, Server, Check) ->
    Test = self(),
    Opts = #{metadata => #{<<"x-test">> => term_to_binary(Test)}, timeout => 10000},
    {ok, Call} = trevrpc_client:client_stream(Channel, ?HOLD, Opts),
    ok = trevrpc_client:close_send(Call),
    Handler =
        receive
            {holding, Pid} -> Pid
        after 5000 -> error(not_holding)
        end,
    [Quic] = [Q || {quic, Q} <- tuple_to_list(sys:get_state(server_conn(Handler))), is_pid(Q)],
    ok = sys:suspend(Quic),
    try
        Handler ! release,
        queued(Quic, fun
            ({'$gen_call', _, {send_data, _, _, true}}) -> true;
            (_) -> false
        end),
        _ = spawn_link(fun() -> Test ! {stopped, trevrpc_server:stop(Server)} end),
        Check()
    after
        sys:resume(Quic)
    end,
    receive
        {stopped, Stopped} -> ok = Stopped
    after 10000 -> error(not_stopped)
    end.

%%% Telemetry

%% Runs Test with the server's call events sent here, as
%% {telemetry, start | stop, Measurements, Metadata}.
with_events(Test) ->
    Id = make_ref(),
    ok = telemetry:attach_many(
        Id,
        [[trevrpc, server, call, start], [trevrpc, server, call, stop]],
        fun ?MODULE:event/4,
        self()
    ),
    try
        Test()
    after
        telemetry:detach(Id)
    end.

event([trevrpc, server, call, Event], Measurements, Metadata, Test) ->
    Test ! {telemetry, Event, Measurements, Metadata}.

%% A call's two events, checked to belong together.
events() ->
    {Measured, Meta} =
        receive
            {telemetry, start, M, Md} -> {M, Md}
        after 5000 -> error(no_start)
        end,
    #{telemetry_span_context := Span} = Meta,
    receive
        {telemetry, stop, Stopped, #{telemetry_span_context := Span} = Ended} ->
            ?assertEqual(Meta, maps:remove(status, Ended)),
            ?assert(maps:get(duration, Stopped) >= 0),
            {Measured, Meta, Stopped, maps:get(status, Ended)}
    after 5000 -> error(no_stop)
    end.

%% No other event came.
no_more_events() ->
    receive
        {telemetry, _, _, _} = Event -> error({unexpected, Event})
    after 0 -> ok
    end.

telemetry_call() ->
    with_events(fun() ->
        with_server(#{telemetry => true}, fun(#{channel := Channel}) ->
            ?assertEqual({ok, <<"hi">>}, unary(Channel, ?UNARY)),
            {Start, Meta, Stop, Status} = events(),
            ?assertMatch(#{monotonic_time := _, system_time := _}, Start),
            ?assertMatch(
                #{
                    method := ?UNARY,
                    service := <<"test.Hooks">>,
                    method_name := <<"Unary">>,
                    kind := unary,
                    registered := true,
                    peer := {{127, 0, 0, 1}, _},
                    transport := quic
                },
                Meta
            ),
            ?assertMatch(#{request_body_len := 2, response_body_len := 2}, Stop),
            ?assertMatch(#{code := ok}, Status),
            no_more_events()
        end)
    end).

%% Over the TCP fallback the events name QMux, for the calls that run, the
%% ones the server rejects after they were admitted, and the ones whose
%% REQUEST it rejects before.
telemetry_qmux() ->
    with_events(fun() ->
        with_server(tcp, #{telemetry => true}, fun(#{channel := Channel}) ->
            ?assertEqual({ok, <<"hi">>}, unary(Channel, ?UNARY)),
            {_, Meta, _, _} = events(),
            ?assertMatch(#{registered := true, transport := qmux}, Meta),
            ?assertMatch({error, #{code := unimplemented}}, unary(Channel, ?UNKNOWN)),
            {_, Unknown, _, _} = events(),
            ?assertMatch(#{registered := false, transport := qmux}, Unknown),
            ?assertMatch({error, #{code := invalid_argument}}, unary(Channel, <<"nope">>)),
            {_, Malformed, _, _} = events(),
            ?assertMatch(#{registered := false, transport := qmux}, Malformed),
            no_more_events()
        end)
    end).

telemetry_unknown() ->
    with_events(fun() ->
        with_server(#{telemetry => true}, fun(#{channel := Channel}) ->
            ?assertMatch({error, #{code := unimplemented}}, unary(Channel, ?UNKNOWN)),
            {_, Meta, _, Status} = events(),
            ?assertMatch(#{method := ?UNKNOWN, registered := false, transport := quic}, Meta),
            ?assertMatch(#{code := unimplemented}, Status),
            no_more_events()
        end)
    end).

telemetry_unauthorized() ->
    with_events(fun() ->
        with_server(#{telemetry => true, authorizer => trevrpc_authorizer:bearer(?TOKEN)}, fun(
            #{channel := Channel}
        ) ->
            ?assertMatch({error, #{code := unauthenticated}}, unary(Channel, ?UNARY)),
            {_, #{registered := true, transport := quic}, _, Status} = events(),
            ?assertMatch(#{code := unauthenticated}, Status),
            no_more_events()
        end)
    end).

telemetry_refused() ->
    Test = self(),
    Authorizer = fun(#{metadata := Metadata}) ->
        case Metadata of
            #{<<"x-hold">> := _} ->
                Test ! {holding, self()},
                receive
                    release -> ok
                end;
            #{} ->
                ok
        end
    end,
    with_events(fun() ->
        Opts = #{telemetry => true, authorizer => Authorizer, max_concurrent_requests => 1},
        with_server(Opts, fun(#{channel := Channel}) ->
            spawn(fun() ->
                Test ! {held, unary(Channel, ?UNARY, #{metadata => #{<<"x-hold">> => <<"1">>}})}
            end),
            Holder =
                receive
                    {holding, Pid} -> Pid
                after 5000 -> error(not_holding)
                end,
            {telemetry, start, _, #{telemetry_span_context := Held}} =
                receive
                    {telemetry, start, _, _} = Started -> Started
                end,
            ?assertMatch({error, #{code := unavailable}}, unary(Channel, ?UNARY)),
            {_, _, _, Status} = events(),
            ?assertMatch(#{code := unavailable, message := <<"too many concurrent RPCs">>}, Status),
            Holder ! release,
            receive
                {held, _} -> ok
            end,
            receive
                {telemetry, stop, _, #{telemetry_span_context := Held, status := #{code := ok}}} ->
                    ok
            after 5000 -> error(no_stop)
            end,
            no_more_events()
        end)
    end).

telemetry_malformed() ->
    with_events(fun() ->
        with_server(#{telemetry => true}, fun(#{channel := Channel}) ->
            ?assertMatch({error, #{code := invalid_argument}}, unary(Channel, <<"nope">>)),
            {_, Meta, _, Status} = events(),
            ?assertMatch(
                #{
                    method := <<"nope">>,
                    service := <<>>,
                    method_name := <<>>,
                    registered := false,
                    transport := quic
                },
                Meta
            ),
            ?assertMatch(#{code := invalid_argument}, Status),
            no_more_events()
        end)
    end).

%% The connection emits the stop of a call it stopped, once.
telemetry_deadline() ->
    with_events(fun() ->
        with_server(#{telemetry => true}, fun(#{channel := Channel}) ->
            {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 200}),
            {_, #{kind := bidirectional_streaming}, Stop, Status} = events(),
            ?assertMatch(#{code := deadline_exceeded}, Status),
            ?assertMatch(#{request_body_len := 0, response_body_len := 0}, Stop),
            ?assertMatch({error, #{code := deadline_exceeded}}, trevrpc_client:recv(Call)),
            no_more_events()
        end)
    end).

%% A deadline that passes as soon as the call is admitted still pairs its
%% events: the connection emits both.
telemetry_instant_deadline() ->
    with_events(fun() ->
        with_server(#{telemetry => true}, fun(#{channel := Channel}) ->
            [
                begin
                    {ok, _Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 1}),
                    {_, _, _, Status} = events(),
                    ?assertMatch(#{code := deadline_exceeded}, Status)
                end
             || _ <- lists:seq(1, 20)
            ],
            no_more_events()
        end)
    end).

%% A call that the end of the graceful shutdown stops while it writes its
%% end reports once, from the connection, with the shutdown's status, not
%% the `ok` it gave in its finish request, which its client never got.
telemetry_stopped_writing() ->
    with_events(fun() ->
        Opts = #{telemetry => true, graceful_shutdown_timeout => 200},
        with_server(Opts, fun(#{channel := Channel, server := Server}) ->
            stop_while_writing(Channel, Server, fun() ->
                {_, _, _, Status} = events(),
                ?assertMatch(#{code := unavailable}, Status),
                no_more_events()
            end)
        end)
    end).

%% A call whose connection closes under it reports once, from the
%% connection's end.
telemetry_closed_connection() ->
    with_events(fun() ->
        with_server(#{telemetry => true}, fun(#{channel := Channel}) ->
            {ok, _Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
            receive
                {telemetry, start, _, _} = Started -> self() ! Started
            after 5000 -> error(no_start)
            end,
            trevrpc_channel:close(Channel),
            {_, _, _, Status} = events(),
            ?assertMatch(#{code := cancelled}, Status),
            no_more_events()
        end)
    end).

%% A call whose client stops reading before the call writes its end
%% reports `cancelled`, with the bytes of its messages, from its stop event
%% and to its finish functions: the write fails, and the call says so with
%% unsent/3. The test holds the connection while the call asks it to finish
%% and the client cancels, so that the write meets a stream that erlang_quic
%% already reset. QMux drops such a write without an error, so this is
%% native QUIC's alone.
telemetry_unsent() ->
    with_events(fun() ->
        with_server(#{telemetry => true, interceptors => [recorder(a)]}, fun(
            #{channel := Channel}
        ) ->
            Opts = #{metadata => #{<<"x-test">> => term_to_binary(self())}, timeout => 5000},
            {ok, Upload} = trevrpc_client:client_stream(Channel, ?HOLD, Opts),
            ok = trevrpc_client:close_send(Upload),
            unsent(Upload, #{request_body_len => 0, response_body_len => 4}),
            {ok, Download} = trevrpc_client:server_stream(Channel, ?HOLD_STREAM, <<"hi">>, Opts),
            unsent(Download, #{request_body_len => 2, response_body_len => 0}),
            nothing_more(),
            no_more_events()
        end)
    end).

unsent(Call, Bytes) ->
    _ = intercepted(a),
    Handler =
        receive
            {holding, Pid} -> Pid
        after 5000 -> error(not_holding)
        end,
    Conn = server_conn(Handler),
    ok = sys:suspend(Conn),
    Handler ! release,
    queued(Conn, fun
        ({'$gen_call', _, {finish, _, _, _}}) -> true;
        (_) -> false
    end),
    ok = trevrpc_client:cancel(Call),
    queued(Conn, fun
        ({quic, _, {stop_sending, _, _}}) -> true;
        (_) -> false
    end),
    ok = sys:resume(Conn),
    {_, _, Stop, Status} = events(),
    Cancelled = #{code => cancelled, message => <<"response stream closed">>},
    ?assertMatch(Cancelled, maps:with([code, message], Status)),
    ?assertEqual(Bytes, maps:with([request_body_len, response_body_len], Stop)),
    #{status := Finished} = finished(a),
    ?assertMatch(Cancelled, maps:with([code, message], Finished)).

%% The connection process of the call process `Handler`, which links them.
server_conn(Handler) ->
    {links, Links} = process_info(Handler, links),
    [Conn] = [
        P
     || P <- Links,
        is_pid(P),
        proc_lib:translate_initial_call(P) =:= {trevrpc_server_conn, init, 1}
    ],
    Conn.

%% Waits until the queue of `Pid`, which is suspended, holds a message that
%% `Match` takes.
queued(Pid, Match) ->
    queued(Pid, Match, 500).

queued(_Pid, _Match, 0) ->
    error(not_queued);
queued(Pid, Match, Tries) ->
    {messages, Messages} = process_info(Pid, messages),
    case lists:any(Match, Messages) of
        true ->
            ok;
        false ->
            timer:sleep(10),
            queued(Pid, Match, Tries - 1)
    end.

%% A server without telemetry emits no events, and still runs the finish
%% functions of its interceptors, which the connection runs where it would
%% have emitted the call's stop.
telemetry_off() ->
    with_events(fun() ->
        with_server(#{interceptors => [recorder(a)]}, fun(#{channel := Channel}) ->
            ?assertMatch({error, #{code := invalid_argument}}, unary(Channel, <<"nope">>)),
            ?assertEqual({ok, <<"hi">>}, unary(Channel, ?UNARY)),
            _ = intercepted(a),
            ?assertMatch(#{method := ?UNARY, status := #{code := ok}}, finished(a)),
            nothing_more(),
            no_more_events()
        end)
    end).

%%% Reports

%% Text from the client cannot add lines to a text log.
format_escapes_test() ->
    {Format, Args} = trevrpc_log:format(#{
        phase => misdirected_request,
        authority => <<"evil\nINJECTED \\ ", 1, " "/utf8, 233/utf8>>,
        raw => <<255, $\n>>
    }),
    Text = unicode:characters_to_binary(io_lib:format(Format, Args)),
    ?assertEqual(nomatch, binary:match(Text, <<"\n">>)),
    ?assertEqual(
        <<"trevrpc misdirected_request: authority=evil\\nINJECTED \\\\ \\x01 ", 233/utf8,
            " raw=<<\"", 255/utf8, "\\n\">>">>,
        Text
    ).

handler_reports() ->
    with_reports(fun() ->
        with_server(#{}, fun(#{channel := Channel}) ->
            Secret = #{metadata => #{<<"authorization">> => <<"Bearer s3cret">>}},
            ?assertMatch({error, #{code := internal}}, unary(Channel, ?PANIC, Secret)),
            ?assertMatch({error, #{code := internal}}, unary(Channel, ?FAIL)),
            ?assertMatch({error, #{code := internal}}, unary(Channel, ?GARBAGE, Secret))
        end),
        {Panic, Meta, PanicText} = report(handler_panic),
        ?assertMatch(#{domain := [trevrpc, server], level := error}, Meta),
        ?assertMatch(
            #{
                method := ?PANIC,
                class := error,
                reason := badmatch,
                location := {trevrpc_hooks_tests, _, 2, [_ | _]}
            },
            Panic
        ),
        ?assertEqual(nomatch, string:find(PanicText, "hi")),
        {Internal, _, _} = report(internal_error),
        ?assertMatch(#{method := ?FAIL, message := <<"database is down">>}, Internal),
        {Garbage, _, GarbageText} = report(invalid_response),
        ?assertMatch(#{method := ?GARBAGE, source := handler, returned := {weird, 2}}, Garbage),
        ?assertEqual(nomatch, string:find(GarbageText, "s3cret"))
    end).

shutdown_report() ->
    with_reports(fun() ->
        with_server(#{graceful_shutdown_timeout => 100}, fun(
            #{channel := Channel, server := Server}
        ) ->
            Test = self(),
            Metadata = #{<<"x-test">> => term_to_binary(Test)},
            spawn(fun() -> Test ! {result, unary(Channel, ?TRAP, #{metadata => Metadata})} end),
            receive
                {trapping, _} -> ok
            after 5000 -> error(not_trapping)
            end,
            ok = trevrpc_server:stop(Server)
        end),
        {Report, Meta, _} = report(shutdown_incomplete),
        ?assertMatch(#{calls := Calls} when Calls >= 1, Report),
        ?assertMatch(#{level := error}, Meta)
    end).

%%% Ready-made authorizers

info(Metadata) ->
    #{metadata => Metadata}.

metadata_value_test() ->
    Authorizer = trevrpc_authorizer:metadata_value(<<"X-Key">>, <<"v">>),
    ?assertEqual(ok, Authorizer(info(#{<<"x-key">> => <<"v">>}))),
    [
        ?assertMatch({error, #{code := unauthenticated}}, Authorizer(info(Metadata)))
     || Metadata <- [#{}, #{<<"x-key">> => <<"w">>}, #{<<"x-key">> => <<"vv">>}]
    ].

bearer_test() ->
    Authorizer = trevrpc_authorizer:bearer(?TOKEN),
    {ok, Bearer} = trevrpc_bearer:metadata(?TOKEN),
    ?assertEqual(ok, Authorizer(info(Bearer))),
    ?assertMatch(
        {error, #{code := unauthenticated}},
        Authorizer(info(#{<<"authorization">> => <<"Bearer other">>}))
    ).

chain_test() ->
    Deny = fun(_) -> {error, trevrpc_status:new(permission_denied, <<"no">>)} end,
    Never = fun(_) -> error(not_reached) end,
    ?assertEqual({ok, #{}}, (trevrpc_authorizer:chain([]))(info(#{}))),
    ?assertEqual(
        {ok, #{a => 2, b => 1}},
        (trevrpc_authorizer:chain([
            fun(_) -> {ok, #{a => 1, b => 1}} end, fun(_) -> ok end, fun(_) -> {ok, #{a => 2}} end
        ]))(
            info(#{})
        )
    ),
    ?assertMatch(
        {error, #{code := permission_denied}},
        (trevrpc_authorizer:chain([fun(_) -> ok end, Deny, Never]))(info(#{}))
    ).

invalid_options_test_() ->
    Credentials = trevrpc_test_tls:credentials(),
    Base = #{
        ip => {127, 0, 0, 1},
        cert => maps:get(cert, Credentials),
        key => maps:get(key, Credentials),
        tcp => false,
        routes => #{}
    },
    [
        ?_assertEqual({error, Error}, trevrpc_server:start(maps:merge(Base, Opts)))
     || {Opts, Error} <- [
            {#{authorizer => fun() -> ok end}, {invalid_option, authorizer}},
            {#{interceptors => fun(_) -> ok end}, {invalid_option, interceptors}},
            {#{telemetry => yes}, {invalid_option, telemetry}},
            {#{interceptors => [fun(_) -> ok end, nope]}, {invalid_option, interceptors}}
        ]
    ].
