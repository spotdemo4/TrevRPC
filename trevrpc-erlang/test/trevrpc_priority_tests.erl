%% Call priority: the priority option of calls, routes and handlers, and the
%% priority the call's streams take on native QUIC and QMux, as erlang_quic
%% and qmux report it.
-module(trevrpc_priority_tests).

-include_lib("eunit/include/eunit.hrl").

-define(REPORT, <<"/test.Priority/Report">>).
-define(DEFAULTED, <<"/test.Priority/Defaulted">>).
-define(WATCH, <<"/test.Priority/Watch">>).
-define(REPORT_UNARY, <<"/test.Priority/ReportUnary">>).

%%% Specs

new_test_() ->
    [
        ?_assertEqual({ok, #{urgency => 3, incremental => false}}, trevrpc_priority:new(#{})),
        ?_assertEqual(
            {ok, #{urgency => 0, incremental => true}},
            trevrpc_priority:new(#{urgency => 0, incremental => true})
        ),
        ?_assertEqual(
            {ok, #{urgency => 7, incremental => false}}, trevrpc_priority:new(#{urgency => 9})
        ),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => -1})),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => high})),
        ?_assertEqual(error, trevrpc_priority:new(#{incremental => yes})),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => 1, weight => 2})),
        ?_assertEqual(error, trevrpc_priority:new(3))
    ].

invalid_route_priority_test() ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:credentials(),
    Route = #{
        kind => bidirectional_streaming, handler => fun report/1, priority => #{urgency => -1}
    },
    ?assertEqual(
        {error, {route, ?REPORT, {invalid_priority, #{urgency => -1}}}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => Cert,
            key => Key,
            tcp => false,
            routes => #{?REPORT => Route}
        })
    ).

%%% Handing a request stream over

%% The reader of a server stream takes the frames its call read and did not
%% take, and every data event still in the call's mailbox, in order, with
%% their credit; the call keeps none of it, and its other events.
hand_over_test() ->
    Test = self(),
    Session = spawn_link(fun() -> fake_session(Test) end),
    Ref = make_ref(),
    Stream0 = trevrpc_stream:new(
        {qmux, Session, undefined}, 0, Ref, self(), trevrpc_frame:reader(64)
    ),
    Update = iolist_to_binary(update(1, false)),
    Message = iolist_to_binary(message(<<"m">>)),
    self() ! {trevrpc_stream, Ref, {data, <<Update/binary, Update/binary>>, false}},
    {ok, {priority_update, _}, Stream1} = trevrpc_stream:next_frame(Stream0, infinity),
    self() ! {trevrpc_stream, Ref, {data, Message, false}},
    self() ! {trevrpc_stream, Ref, send_ready},
    self() ! {trevrpc_stream, Ref, {data, Update, true}},
    {Reading, Writing} = trevrpc_stream:hand_over(Stream1),
    Frames = fun Frames(S) ->
        case trevrpc_stream:next_frame(S, 0) of
            {ok, Frame, Next} -> [Frame | Frames(Next)];
            {eof, _} -> []
        end
    end,
    ?assertEqual(
        [{priority_update, <<8, 1>>}, {message, <<"m">>}, {priority_update, <<8, 1>>}],
        Frames(Reading)
    ),
    ?assertEqual(
        ok,
        receive
            {trevrpc_stream, Ref, send_ready} -> ok
        after 0 -> none
        end
    ),
    %% The reader returns the credit of all three data events, as it reads
    %% or gives up; the writer returns none.
    ok = trevrpc_stream:release(Writing),
    ?assertEqual(0, consumed(0)),
    ok = trevrpc_stream:release(Reading),
    ?assertEqual(3 * byte_size(Update) + byte_size(Message), consumed(0)),
    unlink(Session),
    exit(Session, kill).

%% A QMux session that takes credit, and tells the test how much.
fake_session(Test) ->
    receive
        {'$gen_call', From, {consume, 0, Bytes}} ->
            Test ! {consumed, Bytes},
            gen_server:reply(From, ok),
            fake_session(Test)
    end.

consumed(Sum) ->
    receive
        {consumed, Bytes} -> consumed(Sum + Bytes)
    after 100 -> Sum
    end.

%%% Calls

priority_test_() ->
    [{atom_to_list(Transport), calls(Transport)} || Transport <- [quic, tcp]].

calls(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"a call's priority reaches both its streams", fun call_priority_test/1},
                {"a route's default applies to calls without one", fun route_default_test/1},
                {"a call's priority wins over its route's", fun call_over_route_test/1},
                {"a replayed call keeps its priority", fun replay_test/1},
                {"a handler changes its response's priority", fun handler_test/1},
                {"invalid priorities are refused", fun invalid_test/1},
                {"a server stream runs before FIN and takes priority updates",
                    fun update_server_stream_test/1},
                {"a server stream's client may send FIN after its updates",
                    fun update_then_fin_test/1},
                {"a handler's change and the client's updates: the latest wins",
                    fun latest_wins_test/1},
                {"a bidi call takes updates between its messages", fun update_bidi_test/1},
                {"a unary call takes an update before FIN", fun update_unary_test/1},
                {"a second request message fails a running server stream",
                    fun second_message_test/1},
                {"malformed and misplaced updates fail the call", fun invalid_update_test/1}
            ]
        ]
    end}.

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    Report = #{kind => bidirectional_streaming, handler => fun report/1},
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        cert => Cert,
        key => Key,
        routes => #{
            ?REPORT => Report,
            ?DEFAULTED => Report#{priority => #{urgency => 5, incremental => true}},
            ?WATCH => #{kind => server_streaming, handler => fun watch/2},
            ?REPORT_UNARY => #{kind => unary, handler => fun report_unary/2}
        }
    }),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        tcp_port => TcpPort,
        transport => Transport,
        server_name => "localhost",
        cacerts => CaCerts
    }),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    #{server => Server, channel => Channel, transport => Transport}.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

%% Answers each request: `report` with the call's request priority and its
%% response stream's priority, and a priority spec by setting it and
%% answering with what that returned and the stream's priority after.
report(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, <<"report">>} ->
            Stream = trevrpc_test_priority:call_priority(Call),
            ok = trevrpc_call:send(
                Call, term_to_binary({trevrpc_call:request_priority(Call), Stream})
            ),
            report(Call);
        {ok, Spec} ->
            Set =
                try
                    trevrpc_call:set_priority(Call, binary_to_term(Spec))
                catch
                    error:badarg -> badarg
                end,
            Stream = trevrpc_test_priority:call_priority(Call),
            ok = trevrpc_call:send(Call, term_to_binary({Set, Stream})),
            report(Call);
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.

%% "<reports>[:<urgency>]": sends the call's request priority and its
%% response stream's priority at once, and again each time the request
%% priority changes, until it sent `reports` of them. With an urgency, the
%% handler sets its response's priority to it first.
watch(Request, Call) ->
    Reports =
        case binary:split(Request, <<":">>) of
            [N] ->
                binary_to_integer(N);
            [N, U] ->
                ok = trevrpc_call:set_priority(Call, #{urgency => binary_to_integer(U)}),
                binary_to_integer(N)
        end,
    watch(Call, Reports - 1, watch_report(Call)).

watch(_Call, 0, _Seen) ->
    ok;
watch(Call, Left, Seen) ->
    case trevrpc_call:request_priority(Call) of
        Seen ->
            timer:sleep(1),
            watch(Call, Left, Seen);
        _ ->
            watch(Call, Left - 1, watch_report(Call))
    end.

watch_report(Call) ->
    Priority = trevrpc_call:request_priority(Call),
    ok = trevrpc_call:send(
        Call, term_to_binary({Priority, trevrpc_test_priority:call_priority(Call)})
    ),
    Priority.

report_unary(<<"report">>, Call) ->
    {ok,
        term_to_binary({
            trevrpc_call:request_priority(Call), trevrpc_test_priority:call_priority(Call)
        })}.

%% Sends a request and returns the handler's answer.
ask(Call, Request) ->
    ok = trevrpc_client:send(Call, Request),
    {ok, Answer} = trevrpc_client:recv(Call),
    binary_to_term(Answer).

finish(Call) ->
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({eof, _}, trevrpc_client:recv(Call)).

client_priority(Call) ->
    trevrpc_test_priority:stream_priority(trevrpc_client:stream(Call)).

%% A priority without `incremental` is not incremental, as in RFC 9218.
call_priority_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, #{priority => #{urgency => 6}}),
    ?assertEqual({6, false}, client_priority(Call)),
    ?assertEqual({#{urgency => 6, incremental => false}, {6, false}}, ask(Call, <<"report">>)),
    finish(Call).

%% The client's stream, given no priority, keeps its transport's default:
%% erlang_quic's urgency 3, not incremental (which erlang_quic ignores), or
%% qmux's urgency 3, incremental.
route_default_test(#{channel := Channel, transport := Transport}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?DEFAULTED, #{}),
    Default =
        case Transport of
            quic -> {3, false};
            tcp -> {3, true}
        end,
    ?assertEqual(Default, client_priority(Call)),
    ?assertEqual({undefined, {5, true}}, ask(Call, <<"report">>)),
    finish(Call).

call_over_route_test(#{channel := Channel}) ->
    Priority = #{urgency => 0, incremental => true},
    {ok, Call} = trevrpc_client:bidi(Channel, ?DEFAULTED, #{priority => Priority}),
    ?assertEqual({0, true}, client_priority(Call)),
    ?assertEqual({Priority, {0, true}}, ask(Call, <<"report">>)),
    finish(Call).

%% A call the server refuses for optimistic stream compression, which the
%% route does not decode, is replayed on a new stream, which takes the
%% call's priority, as does its REQUEST.
replay_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, #{
        priority => #{urgency => 4}, compression => stream
    }),
    First = trevrpc_stream:id(trevrpc_client:stream(Call)),
    ?assertEqual({#{urgency => 4, incremental => false}, {4, false}}, ask(Call, <<"report">>)),
    ?assertNotEqual(First, trevrpc_stream:id(trevrpc_client:stream(Call))),
    ?assertEqual({4, false}, client_priority(Call)),
    finish(Call).

handler_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, #{priority => #{urgency => 2}}),
    ?assertEqual({ok, {7, false}}, ask(Call, term_to_binary(#{urgency => 7}))),
    ?assertEqual({ok, {1, true}}, ask(Call, term_to_binary(#{urgency => 1, incremental => true}))),
    ?assertEqual({badarg, {1, true}}, ask(Call, term_to_binary(#{urgency => -1}))),
    %% The request's priority is what the client sent, and the client's
    %% stream keeps it.
    ?assertEqual({#{urgency => 2, incremental => false}, {1, true}}, ask(Call, <<"report">>)),
    ?assertEqual({2, false}, client_priority(Call)),
    finish(Call).

invalid_test(#{channel := Channel}) ->
    ?assertMatch(
        {error, #{code := invalid_argument, message := <<"invalid priority option">>}},
        trevrpc_client:bidi(Channel, ?REPORT, #{priority => #{urgency => -1}})
    ),
    ?assertMatch(
        {error, #{code := invalid_argument, message := <<"invalid priority option">>}},
        trevrpc_client:unary(Channel, ?REPORT, <<>>, #{priority => urgent})
    ),
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, #{priority => #{urgency => 100}}),
    ?assertEqual({7, false}, client_priority(Call)),
    finish(Call).

%%% Priority updates, which the client does not send yet: requests written by
%%% hand.

%% A stream of the channel's connection, read and written by the test
%% process.
raw(Channel) ->
    {ok, #{transport := Transport, id := Id, ref := Ref}} = trevrpc_channel:open_stream(
        Channel, infinity
    ),
    trevrpc_stream:new(Transport, Id, Ref, Channel, trevrpc_frame:reader(1 bsl 22)).

raw_send(Stream, Frames, Fin) ->
    {ok, Sent} = trevrpc_stream:send(Stream, Frames, Fin, infinity),
    Sent.

raw_done(Channel, Stream) ->
    trevrpc_channel:stream_done(Channel, trevrpc_stream:id(Stream), trevrpc_stream:ref(Stream)).

%% The next response message, as the term it encodes, or the STATUS, as its
%% code and message; HEADERS and ANSWER are skipped.
raw_next(Stream) ->
    case trevrpc_stream:next_frame(Stream, erlang:monotonic_time(millisecond) + 10000) of
        {ok, {message, Message}, Next} ->
            {{message, binary_to_term(Message)}, Next};
        {ok, {status, Payload}, Next} ->
            {ok, Status} = trevrpc_wire:decode_status(Payload),
            {maps:with([code, message], Status), Next};
        {ok, _, Next} ->
            raw_next(Next);
        Other ->
            error({unexpected, Other})
    end.

%% The STATUS, after any response messages.
raw_status(Stream) ->
    case raw_next(Stream) of
        {{message, _}, Next} -> raw_status(Next);
        Status -> Status
    end.

%% Reads the rest of the response, which ends after its STATUS, and returns
%% whether the server stopped the request side.
raw_stopped(Stream) ->
    case trevrpc_stream:next_frame(Stream, erlang:monotonic_time(millisecond) + 10000) of
        {eof, Ended} ->
            Ref = trevrpc_stream:ref(Ended),
            trevrpc_stream:stopped(Ended) orelse
                receive
                    {trevrpc_stream, Ref, {stop_sending, _}} -> true
                after 10000 -> false
                end;
        Other ->
            error({unexpected, Other})
    end.

request(Fields) ->
    trevrpc_frame:encode(
        request, trevrpc_wire:encode_request(Fields#{timeout_nanos => 20000000000})
    ).

message(Bin) ->
    trevrpc_frame:encode(message, Bin).

update(Urgency, Incremental) ->
    trevrpc_frame:encode_priority_update(#{urgency => Urgency, incremental => Incremental}).

-define(OK, #{code := ok}).
-define(INVALID(Text), #{code := invalid_argument, message := Text}).

%% The call runs once its message arrives, with the client's FIN held back,
%% and each update changes both the priority the handler reads and its
%% response stream's. The server stops the request side once it wrote its
%% STATUS, and the call still ends OK.
update_server_stream_test(#{channel := Channel}) ->
    S0 = raw_send(
        raw(Channel),
        [
            request(#{
                method => ?WATCH, kind => server_streaming, priority => #{urgency => 2}
            }),
            message(<<"3">>)
        ],
        false
    ),
    {M1, S1} = raw_next(S0),
    ?assertEqual({message, {#{urgency => 2, incremental => false}, {2, false}}}, M1),
    S2 = raw_send(S1, update(6, true), false),
    {M2, S3} = raw_next(S2),
    ?assertEqual({message, {#{urgency => 6, incremental => true}, {6, true}}}, M2),
    %% Grease between updates is skipped.
    S4 = raw_send(S3, [trevrpc_frame:encode_raw(16#21, <<"g">>), update(0, false)], false),
    {M3, S5} = raw_next(S4),
    ?assertEqual({message, {#{urgency => 0, incremental => false}, {0, false}}}, M3),
    {Status, S6} = raw_next(S5),
    ?assertMatch(?OK, Status),
    ?assert(raw_stopped(S6)),
    raw_done(Channel, S6).

%% A client that sends FIN after its updates ends the call as usual.
update_then_fin_test(#{channel := Channel}) ->
    S0 = raw_send(
        raw(Channel),
        [request(#{method => ?WATCH, kind => server_streaming}), message(<<"2">>)],
        false
    ),
    %% The stream keeps its transport's default (see route_default_test/1).
    {M1, S1} = raw_next(S0),
    ?assertMatch({message, {undefined, {3, _}}}, M1),
    S2 = raw_send(S1, update(5, false), true),
    {M2, S3} = raw_next(S2),
    ?assertEqual({message, {#{urgency => 5, incremental => false}, {5, false}}}, M2),
    {Status, S4} = raw_next(S3),
    ?assertMatch(?OK, Status),
    raw_done(Channel, S4).

%% The handler's change replaces the REQUEST's priority on its stream, and
%% the client's update after it replaces the handler's; the handler reads
%% only the client's priorities.
latest_wins_test(#{channel := Channel}) ->
    S0 = raw_send(
        raw(Channel),
        [
            request(#{method => ?WATCH, kind => server_streaming, priority => #{urgency => 4}}),
            message(<<"2:1">>)
        ],
        false
    ),
    {M1, S1} = raw_next(S0),
    ?assertEqual({message, {#{urgency => 4, incremental => false}, {1, false}}}, M1),
    S2 = raw_send(S1, update(6, false), false),
    {M2, S3} = raw_next(S2),
    ?assertEqual({message, {#{urgency => 6, incremental => false}, {6, false}}}, M2),
    {Status, S4} = raw_next(S3),
    ?assertMatch(?OK, Status),
    ?assert(raw_stopped(S4)),
    raw_done(Channel, S4).

%% Updates among a bidirectional call's requests are applied in order with
%% them, and never reach the handler as messages.
update_bidi_test(#{channel := Channel}) ->
    S0 = raw_send(
        raw(Channel),
        [
            request(#{
                method => ?REPORT, kind => bidirectional_streaming, priority => #{urgency => 2}
            }),
            update(6, true),
            message(<<"report">>),
            update(0, false),
            message(<<"report">>)
        ],
        true
    ),
    {M1, S1} = raw_next(S0),
    ?assertEqual({message, {#{urgency => 6, incremental => true}, {6, true}}}, M1),
    {M2, S2} = raw_next(S1),
    ?assertEqual({message, {#{urgency => 0, incremental => false}, {0, false}}}, M2),
    {Status, S3} = raw_next(S2),
    ?assertMatch(?OK, Status),
    raw_done(Channel, S3).

%% A unary call reads its request to FIN before it runs, applying an update
%% on the way.
update_unary_test(#{channel := Channel}) ->
    S0 = raw_send(
        raw(Channel),
        [
            request(#{method => ?REPORT_UNARY, priority => #{urgency => 5}}),
            message(<<"report">>),
            update(1, true)
        ],
        true
    ),
    {M1, S1} = raw_next(S0),
    ?assertEqual({message, {#{urgency => 1, incremental => true}, {1, true}}}, M1),
    {Status, S2} = raw_next(S1),
    ?assertMatch(?OK, Status),
    raw_done(Channel, S2).

%% A request message after the one a server stream runs with fails it, while
%% its handler runs.
second_message_test(#{channel := Channel}) ->
    S0 = raw_send(
        raw(Channel),
        [request(#{method => ?WATCH, kind => server_streaming}), message(<<"2">>)],
        false
    ),
    {{message, _}, S1} = raw_next(S0),
    S2 = raw_send(S1, message(<<"again">>), false),
    {Status, S3} = raw_next(S2),
    ?assertMatch(?INVALID(<<"request stream carried MESSAGE after the request message">>), Status),
    raw_done(Channel, S3).

invalid_update_test(#{channel := Channel}) ->
    Watch = request(#{method => ?WATCH, kind => server_streaming}),
    Malformed = trevrpc_frame:encode(priority_update, <<8>>),
    %% While the server stream runs.
    S0 = raw_send(raw(Channel), [Watch, message(<<"2">>)], false),
    {{message, _}, S1} = raw_next(S0),
    S2 = raw_send(S1, Malformed, false),
    {Status1, S3} = raw_next(S2),
    ?assertMatch(?INVALID(<<"malformed PRIORITY_UPDATE">>), Status1),
    raw_done(Channel, S3),
    %% Before its message, and on a bidirectional call, whose handler gets it.
    %% A server stream with a message to run with may send its response
    %% before it reads the rest.
    Bidi = request(#{method => ?REPORT, kind => bidirectional_streaming}),
    [
        begin
            {Status, Read} = raw_status(raw_send(raw(Channel), Frames, true)),
            ?assertMatch(?INVALID(Text), Status),
            raw_done(Channel, Read)
        end
     || {Frames, Text} <- [
            {[Watch, Malformed, message(<<"1">>)], <<"malformed PRIORITY_UPDATE">>},
            {[Bidi, message(<<"report">>), Malformed], <<"malformed PRIORITY_UPDATE">>},
            {
                [Bidi, trevrpc_frame:encode_datagram_count(0), update(1, false)],
                <<"request stream carried PRIORITY_UPDATE after DATAGRAM_COUNT">>
            },
            {
                [Watch, message(<<"1">>), trevrpc_frame:encode_stream_count(0), update(1, false)],
                <<"request stream carried PRIORITY_UPDATE after STREAM_COUNT">>
            }
        ]
    ].
