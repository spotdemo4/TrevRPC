%% 0-RTT early data over native QUIC: a channel that resumes a session sends
%% the calls of methods that take early data before its handshake completes;
%% the server runs them at once when it takes early data, and holds every
%% other call until the handshake completes, which a replay never does; a
%% server without early data rejects what a client offers anyway; and a call
%% the server rejected early is sent again, once.
%%
%% A relay between the channel and the server holds back the packets that
%% complete the channel's handshake until the test releases them, so nothing
%% here depends on how long anything takes: the tests wait for the server's
%% handlers to run, for its `early_data_held` reports, and for the channel's
%% own test events (see
%% trevrpc_channel:early_state/1).
-module(trevrpc_early_data_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("quic/include/quic.hrl").

-export([log/2]).

-define(SAFE, <<"/test.Early/Safe">>).
-define(UNSAFE, <<"/test.Early/Unsafe">>).
-define(WATCH, <<"/test.Early/Watch">>).
-define(HANG, <<"/test.Early/Hang">>).
-define(WAIT, 10000).

early_data_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(_) ->
        [
            {"opted-in calls run before the handshake, others wait",
                {timeout, 60, fresh(fun runs_only_opted_in_calls/0)}},
            {"a server without early data issues no 0-RTT tickets",
                {timeout, 60, fresh(fun server_without_early_data_issues_no_early_tickets/0)}},
            {"a server without early data rejects early calls, which are sent again",
                {timeout, 60, fresh(fun server_without_early_data_rejects_early_calls/0)}},
            {"calls the server rejected early are sent again",
                {timeout, 60, fresh(fun rejected_calls_are_sent_again/0)}},
            {"an early call cancelled before the handshake completes is reset at the server",
                {timeout, 60, fresh(fun early_call_cancelled_before_the_handshake/0)}},
            {"a rejection gives back the stream slots of the early calls",
                {timeout, 60, fresh(fun rejected_calls_give_back_their_stream_slots/0)}},
            {"a held open fails at its call's deadline",
                {timeout, 60, fresh(fun held_open_fails_at_its_deadline/0)}},
            {"held opens wait through the rest of the race",
                {timeout, 60, fresh(fun held_opens_wait_through_the_race/0)}},
            {"the channel recovers from a resumed handshake that never completes",
                {timeout, 60, fresh(fun recovers_from_a_handshake_that_never_completes/0)}},
            {"the server drops a held call whose connection closes",
                {timeout, 60, fresh(fun server_drops_a_held_call_whose_connection_closes/0)}},
            {"only unary and server-streaming routes take early data", fun route_validation/0}
        ]
    end}.

setup() ->
    {ok, _} = application:ensure_all_started(quic),
    %% The server's early_data_held reports are debug reports, which only
    %% this module's handler takes.
    #{level := Level} = logger:get_primary_config(),
    ok = logger:set_primary_config(level, debug),
    Handlers = [
        {Id, maps:get(level, Config, all)}
     || #{id := Id} = Config <- logger:get_handler_config(), Id =/= ?MODULE
    ],
    _ = [logger:set_handler_config(Id, level, notice) || {Id, _} <- Handlers],
    ok = logger:add_handler(?MODULE, ?MODULE, #{level => debug, config => #{pid => self()}}),
    {Level, Handlers}.

cleanup({Level, Handlers}) ->
    _ = logger:remove_handler(?MODULE),
    _ = [logger:set_handler_config(Id, level, HandlerLevel) || {Id, HandlerLevel} <- Handlers],
    logger:set_primary_config(level, Level).

%% The logger handler: tells the test process of each call the server held
%% until the handshake completed.
-doc false.
log(#{msg := {report, #{phase := early_data_held, method := Method}}}, #{config := #{pid := Pid}}) ->
    Pid ! {held, Method},
    ok;
log(_Event, _Config) ->
    ok.

%% A server whose handlers tell the test process when they run, as the
%% logger handler tells it of the calls the server holds.
start_server(Credentials, EarlyData) ->
    start_server(Credentials, EarlyData, #{}).

%% `Opts` adds to the server's options.
start_server(Credentials, EarlyData, Opts) ->
    Self = self(),
    ok = logger:update_handler_config(?MODULE, config, #{pid => Self}),
    Echo = fun(Name) ->
        fun(Request, Call) ->
            Self ! {early_data, Name, trevrpc_call:early_data(Call)},
            Self ! {ran, Name},
            {ok, Request}
        end
    end,
    trevrpc_test_support:start_server(
        Credentials,
        Opts#{
            early_data => EarlyData,
            routes => #{
                ?SAFE => #{kind => unary, handler => Echo(safe), early_data => true},
                ?UNSAFE => #{kind => unary, handler => Echo(unsafe)},
                %% Tells the test its process, then waits for the server to
                %% end it: when the client cancels the call.
                ?HANG => #{
                    kind => server_streaming,
                    early_data => true,
                    handler => fun(_Request, _Call) ->
                        Self ! {hanging, self()},
                        receive
                            never -> ok
                        end
                    end
                },
                ?WATCH => #{
                    kind => server_streaming,
                    early_data => true,
                    handler => fun(Request, Call) ->
                        Self ! {early_data, watch, trevrpc_call:early_data(Call)},
                        Self ! {ran, watch},
                        ok = trevrpc_call:send(Call, Request),
                        ok = trevrpc_call:send(Call, Request)
                    end
                }
            }
        },
        #{tcp => false}
    ).

%% Runs the test `Test` after dropping what a test before it that failed left
%% in the mailbox, its handlers' runs, the server's reports and the channel's
%% test events, so that the failure cannot fail this test too.
fresh(Test) ->
    fun() ->
        flush(),
        Test()
    end.

flush() ->
    receive
        {ran, _} -> flush();
        {held, _} -> flush();
        {trevrpc_channel_early, _, _} -> flush()
    after 0 -> ok
    end.

%% A channel with early data through `Relay`, once it holds a session ticket
%% that allows early data. `Opts` adds to or replaces its options.
primed_channel(Credentials, Relay) ->
    primed_channel(Credentials, Relay, #{}).

primed_channel(Credentials, Relay, Opts) ->
    persistent_term:put({trevrpc_channel, early_test}, self()),
    {ok, Channel} = trevrpc_channel:start(
        maps:merge(
            #{
                host => {127, 0, 0, 1},
                port => trevrpc_test_early_relay:port(Relay),
                transport => quic,
                server_name => "localhost",
                cacerts => maps:get(cacerts, Credentials),
                early_data => true
            },
            Opts
        )
    ),
    ok = trevrpc_channel:wait_until_ready(Channel, ?WAIT),
    ?assertMatch({ok, <<"prime">>, _}, trevrpc_client:unary(Channel, ?SAFE, <<"prime">>, #{})),
    ran(safe),
    %% The first call of a new connection waits for nothing.
    ?assertEqual(false, early_flag(safe)),
    %% The ticket follows the handshake.
    channel_event(Channel, ticket),
    Channel.

closed(Channel) ->
    trevrpc_channel:close(Channel),
    _ = persistent_term:erase({trevrpc_channel, early_test}),
    ok.

%% Closes the channel's connection, so that it reconnects through the relay,
%% resuming the session, and waits until the resumed connection takes calls
%% before its handshake completes.
resume(Channel) ->
    #{transport := {quic, Conn}} = trevrpc_channel:early_state(Channel),
    ok = quic:close(Conn, normal),
    channel_event(Channel, early).

%% Waits for the channel's test event `Event`.
channel_event(Channel, Event) ->
    receive
        {trevrpc_channel_early, Channel, Event} -> ok
    after ?WAIT -> error({no_channel_event, Event})
    end.

%% Checks that no handler ran more often than the test waited for: a call
%% made last runs after anything still on its way, whose runs the test
%% process then holds.
no_more_runs(Channel) ->
    ?assertMatch({ok, <<"last">>, _}, trevrpc_client:unary(Channel, ?SAFE, <<"last">>, #{})),
    ran(safe),
    ?assertEqual(false, early_flag(safe)),
    ?assertNot(ran_again()).

%% Makes a call in a process of its own, which sends the test process its
%% result, or how it failed.
spawn_call(Channel, Method, Request, Opts) ->
    Self = self(),
    Ref = make_ref(),
    spawn(fun() ->
        Result =
            try
                case Method of
                    ?WATCH ->
                        watch(Channel, Request, Opts);
                    _ ->
                        trevrpc_client:unary(
                            Channel, Method, Request, maps:merge(#{timeout => ?WAIT}, Opts)
                        )
                end
            catch
                Class:Reason -> {Class, Reason}
            end,
        Self ! {Ref, Result}
    end),
    Ref.

watch(Channel, Request, Opts) ->
    maybe
        {ok, Call} ?=
            trevrpc_client:server_stream(
                Channel, ?WATCH, Request, maps:merge(#{timeout => ?WAIT}, Opts)
            ),
        {ok, First} ?= trevrpc_client:recv(Call),
        {ok, Second} ?= trevrpc_client:recv(Call),
        {ok, [First, Second], trevrpc_client:recv(Call)}
    end.

result(Ref) ->
    receive
        {Ref, Result} -> Result
    after ?WAIT -> error(no_result)
    end.

ran(Name) ->
    receive
        {ran, Name} -> ok
    after ?WAIT -> error({not_run, Name})
    end.

%% The `early_data` flag the handler of `Name` saw in the call it ran, the
%% oldest not yet read.
early_flag(Name) ->
    receive
        {early_data, Name, Flag} -> Flag
    after ?WAIT -> error({no_early_flag, Name})
    end.

%% Whether a handler ran that the test did not wait for, among the runs that
%% reached the test process (see no_more_runs/1).
ran_again() ->
    receive
        {ran, _} -> true
    after 0 -> false
    end.

%% Whether a message is waiting already, without waiting for one.
waiting(Message) ->
    receive
        Message -> true
    after 0 -> false
    end.

runs_only_opted_in_calls() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay),
    try
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        Safe = spawn_call(Channel, ?SAFE, <<"safe">>, #{early_data => true}),
        Watch = spawn_call(Channel, ?WATCH, <<"watch">>, #{early_data => true}),
        %% A client that marks a call for early data when its method does
        %% not take it sends it early, but the server holds it.
        Lying = spawn_call(Channel, ?UNSAFE, <<"lying">>, #{early_data => true}),
        %% A call of a method that does not take early data waits for the
        %% handshake in the channel.
        Honest = spawn_call(Channel, ?UNSAFE, <<"honest">>, #{}),
        %% The early-data calls run while the handshake is held back;
        %% erlang_quic sends their responses once it completes.
        ran(safe),
        ran(watch),
        %% Both ran from early data: before the handshake completed.
        ?assertEqual(true, early_flag(safe)),
        ?assertEqual(true, early_flag(watch)),
        receive
            {held, ?UNSAFE} -> ok
        after ?WAIT -> error(not_held)
        end,
        ?assertNot(waiting({ran, unsafe})),
        ok = trevrpc_test_early_relay:release(Relay),
        ?assertMatch({ok, <<"safe">>, _}, result(Safe)),
        ?assertMatch({ok, [<<"watch">>, <<"watch">>], {eof, _}}, result(Watch)),
        ?assertMatch({ok, <<"lying">>, _}, result(Lying)),
        ?assertMatch({ok, <<"honest">>, _}, result(Honest)),
        ran(unsafe),
        ran(unsafe),
        %% Held calls ran after the handshake, so they are no early data,
        %% although the lying one was sent early.
        ?assertEqual(false, early_flag(unsafe)),
        ?assertEqual(false, early_flag(unsafe)),
        %% Each call ran once.
        no_more_runs(Channel),
        ?assertMatch(#{early := false, status := ready}, trevrpc_channel:early_state(Channel))
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% The tickets of a server without early data leave 0-RTT out, so a channel
%% that resumes with one sends everything after the handshake, and the
%% server has no early call to hold.
server_without_early_data_issues_no_early_tickets() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, false),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay),
    try
        ?assertEqual(0, ticket_early_data(Channel)),
        %% The resumed connection holds no 0-RTT keys, so a call that may go
        %% early waits for the handshake like any other.
        #{transport := {quic, Conn}} = trevrpc_channel:early_state(Channel),
        ok = quic:close(Conn, normal),
        ok = until_reconnected(Channel, Conn),
        ?assertMatch(#{early := false}, trevrpc_channel:early_state(Channel)),
        Safe = spawn_call(Channel, ?SAFE, <<"safe">>, #{early_data => true}),
        ?assertMatch({ok, <<"safe">>, _}, result(Safe)),
        ran(safe),
        ?assertEqual(false, early_flag(safe)),
        no_more_runs(Channel)
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% Early data that a client offers a server without early data anyway, with a
%% ticket that allows it, as one from before the server turned it off does,
%% is rejected while the session resumes, and the channel sends the call
%% again after the handshake. The server does not run it early, and its QUIC
%% connection says the early data was not accepted. (A server that accepts
%% early data and holds the call looks the same to the call, and a call of
%% the client's first 1-RTT flight can be held for a moment as well, so the
%% server's `early_data_held` reports tell nothing here.)
server_without_early_data_rejects_early_calls() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, false),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay),
    try
        allow_early_data(Channel),
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        Safe = spawn_call(Channel, ?SAFE, <<"safe">>, #{early_data => true}),
        ?assertNot(waiting({ran, safe})),
        ok = trevrpc_test_early_relay:release(Relay),
        ?assertMatch({ok, <<"safe">>, _}, result(Safe)),
        ran(safe),
        ?assertEqual(false, early_flag(safe)),
        #{transport := {quic, Resumed}} = trevrpc_channel:early_state(Channel),
        ?assertEqual(false, quic:early_data_accepted(Resumed)),
        no_more_runs(Channel)
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% Waits until the channel has a ready connection other than `Old`, for at
%% most ?WAIT ms. A connection without 0-RTT keys sends the channel's test
%% process no event, so this asks the channel.
until_reconnected(Channel, Old) ->
    until_reconnected(Channel, Old, erlang:monotonic_time(millisecond) + ?WAIT).

until_reconnected(Channel, Old, Deadline) ->
    case trevrpc_channel:early_state(Channel) of
        #{status := ready, transport := {quic, Conn}} when Conn =/= Old ->
            ok;
        State ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(10),
                    until_reconnected(Channel, Old, Deadline);
                false ->
                    error({not_reconnected, State})
            end
    end.

%% The early data allowance of the channel's session ticket.
ticket_early_data(Channel) ->
    #session_ticket{max_early_data = MaxEarlyData} = trevrpc_channel:session_ticket(Channel),
    MaxEarlyData.

%% Gives the channel's session ticket the early data allowance of a ticket
%% from a server that took early data.
allow_early_data(Channel) ->
    trevrpc_channel:update_session_ticket(Channel, fun(#session_ticket{} = Ticket) ->
        Ticket#session_ticket{max_early_data = 16#ffffffff}
    end).

rejected_calls_are_sent_again() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    %% Another server with the same certificate, which knows nothing of the
    %% session: it does a full handshake, rejecting the early data.
    Other = start_server(Credentials, true),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, OtherPort} = trevrpc_server:port(Other),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay),
    try
        ok = trevrpc_test_early_relay:retarget(Relay, OtherPort),
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        Safe = spawn_call(Channel, ?SAFE, <<"safe">>, #{early_data => true}),
        Watch = spawn_call(Channel, ?WATCH, <<"watch">>, #{early_data => true}),
        ok = trevrpc_test_early_relay:release(Relay),
        ?assertMatch({ok, <<"safe">>, _}, result(Safe)),
        ?assertMatch({ok, [<<"watch">>, <<"watch">>], {eof, _}}, result(Watch)),
        ran(safe),
        ran(watch),
        %% The other server never saw early data: the calls were sent again
        %% after its handshake.
        ?assertEqual(false, early_flag(safe)),
        ?assertEqual(false, early_flag(watch)),
        %% The connection serves calls as usual afterwards, and each call
        %% ran once.
        no_more_runs(Channel)
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server),
        trevrpc_server:stop(Other)
    end.

%% A call sent as early data takes its priority, and a client that cancels it
%% resets its stream in 0-RTT packets too, so the server ends the handler
%% before the handshake completes, which the relay holds back for the whole
%% test.
early_call_cancelled_before_the_handshake() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay),
    try
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        {ok, Call} = trevrpc_client:server_stream(Channel, ?HANG, <<"hang">>, #{
            timeout => ?WAIT, early_data => true, priority => #{urgency => 1, incremental => false}
        }),
        Handler =
            receive
                {hanging, Pid} -> Pid
            after ?WAIT -> error(not_run)
            end,
        Monitor = monitor(process, Handler),
        ok = trevrpc_client:cancel(Call),
        receive
            {'DOWN', Monitor, process, Handler, _} -> ok
        after ?WAIT -> error(handler_not_ended)
        end,
        %% The handshake never completed: the stream was reset early.
        ?assertMatch(#{early := true}, trevrpc_channel:early_state(Channel)),
        ok = trevrpc_test_early_relay:release(Relay),
        no_more_runs(Channel)
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% A server that rejects early data never saw the streams of the calls sent
%% early, and gives their stream slots back: the calls go again on the
%% first stream ids, within the few streams the server allows, where they
%% used to wait for stream credit that never came. The channel sent them on
%% the limits of the server that issued its ticket, which allow more. The
%% server may refuse a call for more concurrent calls than it allows, which
%% is no stall. A slot the channel did not give back shows as a call that
%% waits for stream credit until its timeout, which fails the test, since
%% every call must end in a result or that refusal.
rejected_calls_give_back_their_stream_slots() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    %% Two concurrent calls, so eight QUIC streams, for five calls sent early.
    Other = start_server(Credentials, true, #{max_streams_per_connection => 2}),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, OtherPort} = trevrpc_server:port(Other),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay),
    try
        ok = trevrpc_test_early_relay:retarget(Relay, OtherPort),
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        Calls = [
            spawn_call(Channel, ?SAFE, integer_to_binary(N), #{early_data => true})
         || N <- lists:seq(1, 5)
        ],
        ok = trevrpc_test_early_relay:release(Relay),
        Results = [result(Ref) || Ref <- Calls],
        Refused = {error, #{code => unavailable, message => <<"too many concurrent RPCs">>}},
        ?assertEqual([], [R || R <- Results, element(1, R) =/= ok, R =/= Refused]),
        %% Two calls at a time fit, and ran after the handshake.
        Ran = [R || {ok, _, _} = R <- Results],
        ?assert(length(Ran) >= 2),
        _ = [ran(safe) || _ <- Ran],
        _ = [?assertEqual(false, early_flag(safe)) || _ <- Ran],
        no_more_runs(Channel)
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server),
        trevrpc_server:stop(Other)
    end.

held_open_fails_at_its_deadline() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay),
    try
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        %% A call that may not go early waits for the handshake, which the
        %% relay holds back, but not past its deadline.
        Short = spawn_call(Channel, ?UNSAFE, <<"short">>, #{timeout => 200}),
        channel_event(Channel, held_open),
        ?assertMatch({error, #{code := deadline_exceeded}}, result(Short)),
        ok = trevrpc_test_early_relay:release(Relay),
        ?assertMatch(
            {ok, <<"after">>, _}, trevrpc_client:unary(Channel, ?UNSAFE, <<"after">>, #{})
        ),
        ran(unsafe),
        ?assertEqual(false, early_flag(unsafe))
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

held_opens_wait_through_the_race() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay, #{connect_timeout => 1000}),
    try
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        Held = spawn_call(Channel, ?UNSAFE, <<"held">>, #{}),
        channel_event(Channel, held_open),
        %% The resumed connection never completes its handshake: its attempt
        %% fails at the connect timeout, and a fresh QUIC attempt, which
        %% the relay lets through, wins the race. The held open waits for it.
        ok = trevrpc_test_early_relay:blackhole(Relay),
        ?assertMatch({ok, <<"held">>, _}, result(Held)),
        ran(unsafe),
        no_more_runs(Channel)
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

recovers_from_a_handshake_that_never_completes() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay, #{connect_timeout => 500}),
    try
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        Early = spawn_call(Channel, ?SAFE, <<"early">>, #{early_data => true}),
        Held = spawn_call(Channel, ?UNSAFE, <<"held">>, #{}),
        channel_event(Channel, held_open),
        %% The server runs the early call, but nothing it sends reaches the
        %% channel. The resumed attempt fails at the connect timeout, and so
        %% does the fresh one: the race ends without a connection, so the
        %% early call fails with its connection, and the held open fails.
        ran(safe),
        ?assertEqual(true, early_flag(safe)),
        ?assertMatch({error, #{code := unavailable}}, result(Early)),
        ?assertMatch({error, #{code := unavailable}}, result(Held)),
        %% Once packets pass again, the channel reconnects.
        ok = trevrpc_test_early_relay:release(Relay),
        ok = trevrpc_channel:wait_until_ready(Channel, ?WAIT),
        no_more_runs(Channel)
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

server_drops_a_held_call_whose_connection_closes() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true, #{connection_idle_timeout => 1000}),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Channel = primed_channel(Credentials, Relay),
    try
        ok = trevrpc_test_early_relay:hold(Relay),
        resume(Channel),
        _Lying = spawn_call(Channel, ?UNSAFE, <<"lying">>, #{early_data => true}),
        receive
            {held, ?UNSAFE} -> ok
        after ?WAIT -> error(not_held)
        end,
        %% Nothing reaches the server any more, so its connection closes at
        %% its idle timeout before the handshake completes, and ends the held
        %% call without running it.
        Conns = [
            monitor(process, Pid)
         || Pid <- processes(),
            proc_lib:translate_initial_call(Pid) =:= {trevrpc_server_conn, init, 1}
        ],
        ?assertNotEqual([], Conns),
        ok = trevrpc_test_early_relay:blackhole(Relay),
        _ = [
            receive
                {'DOWN', Monitor, process, _, _} -> ok
            after ?WAIT -> error(connection_not_closed)
            end
         || Monitor <- Conns
        ],
        ?assertNot(waiting({ran, unsafe}))
    after
        closed(Channel),
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

route_validation() ->
    Credentials = trevrpc_test_tls:credentials(),
    Handler = fun(_Call) -> {ok, <<>>} end,
    lists:foreach(
        fun(Kind) ->
            ?assertMatch(
                {error, {route, ?SAFE, {invalid_early_data, true}}},
                trevrpc_server:start(#{
                    ip => {127, 0, 0, 1},
                    cert => maps:get(cert, Credentials),
                    key => maps:get(key, Credentials),
                    tcp => false,
                    routes => #{?SAFE => #{kind => Kind, handler => Handler, early_data => true}}
                })
            )
        end,
        [client_streaming, bidirectional_streaming]
    ),
    ?assertMatch(
        {error, {route, ?SAFE, {invalid_early_data, yes}}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            tcp => false,
            routes => #{
                ?SAFE => #{kind => unary, handler => fun(_, _) -> {ok, <<>>} end, early_data => yes}
            }
        })
    ),
    ?assertMatch(
        {error, {invalid_option, early_data}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            tcp => false,
            early_data => yes,
            routes => #{}
        })
    ).
