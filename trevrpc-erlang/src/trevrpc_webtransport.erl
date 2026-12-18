%% The WebTransport session handler of a TrevRPC server: the
%% `webtransport_handler` of each session erlang-webtransport accepts, run
%% in the session's process, and the functions the rest of the server uses
%% to write to the session.
%%
%% The session's events go to the session's `trevrpc_server_conn` as
%% `{trevrpc_wt, Session, Event}` messages, with the events of the other
%% transports: `{stream_opened, Id}`, `{stream_data, Id, Data, Fin}`,
%% `{stream_reset, Id, Code}`, `{stop_sending, Id, Code}`,
%% `{stream_acked, Id}` and `{datagram, Payload}`. The first message,
%% `{established, Transport}`, tells the connection process its transport.
%%
%% == Message streams ==
%%
%% The client's unidirectional streams, which carry the message streams of its
%% calls, are events of the session like the bidirectional ones: the
%% connection process tells them apart by their IDs, and the session stops
%% them at once when asked.
%%
%% The server's own message streams, for the responses of droppable
%% directions, are opened by the session's `{open_stream, uni, <<>>, nofin,
%% Options}` action: `open_uni/2` hands the session the stream's priority,
%% and the action's `tag`, the writer's alias, brings the stream's ID back in
%% `handle_stream_opened/3`, which answers the writer, as does a failure of
%% the action in `handle_action_failed/3`. The action's `notify_acked`
%% option has the session tell the handler, in `handle_stream_acked/2`, when
%% the client has acknowledged all of the stream, as the connection of a native
%% QUIC call tells its owner, so that the stream counts against the sender's
%% budget until then; the handler passes that on to the connection process as
%% `{stream_acked, Id}`, like the `{stop_sending, Id, Code}` of a stream the
%% client stopped, which ends the wait as well. The sender of the call then
%% writes the message with `write_uni/3`, as it writes to a native QUIC
%% stream, and hears at once whether the session took it. One it refuses
%% for its send queue is not queued here: the stream stays open for the
%% sender to write again after `notify_send_ready/1` tells the connection
%% process when to try, or to reset, as `supersede` does. A refusal for
%% stream credit ends with `handle_stream_credit/2`, which tells the
%% connection process `{streams_available, uni}`, as a native QUIC
%% connection does. The stream's type and the session's ID, a few bytes
%% erlang-webtransport queues as it opens the stream, go out at the default
%% urgency before the priority applies; the message follows at its own.
%%
%% == Flow control ==
%%
%% The session runs with `flow_control => manual`, so erlang-webtransport
%% credits a stream's bytes to the client when the call reads them, as
%% `consume/3` says, and not when the callback returns. The callback
%% therefore never waits: every stream of the session shares its process,
%% and a call that reads slowly holds back its own client only, one stream
%% window ahead of what it read, as over native QUIC. Credit for the
%% session as a whole follows the same reads. Nothing needs the session to
%% be free to take a write either: writes are messages, handled by
%% `handle_info/2` as the session's actions, so the call that writes as it
%% reads cannot wait on the session while the session waits on it.
%%
%% erlang-webtransport keeps a stream until its bytes are all consumed. A
%% call that ends without reading what was sent to it, or whose process was
%% killed, has `forget/2` consume the rest.
%%
%% == Stopping a stream ==
%%
%% Firefox tears down the whole stream when it gets STOP_SENDING, a STATUS
%% it has not read yet included. So a stop is deferred, as by the Go and Rust
%% servers: what the client still sends is read and dropped until it
%% finishes or resets its side, and STOP_SENDING goes out only after a
%% second, or a mebibyte, of it. The `webtransport_stop_timeout`
%% application variable of `trevrpc` changes the second, for tests.
%%
%% A write the session refuses because its send queue is full waits in its
%% stream's queue, behind which the stream's later writes wait, and is
%% tried again shortly after: erlang-webtransport tells a handler no more
%% than that it failed.
-module(trevrpc_webtransport).
-moduledoc false.

-behaviour(webtransport_handler).

-export([
    init/3,
    origin_check/2,
    select_protocol/2,
    handle_stream/4,
    handle_stream_fin/4,
    handle_datagram/2,
    handle_stream_closed/3,
    handle_info/2,
    handle_action_failed/3,
    handle_stream_opened/3,
    handle_stream_acked/2,
    handle_stream_credit/2,
    terminate/2
]).
-export([
    send/5,
    send_async/4,
    open_uni/2,
    write_uni/3,
    notify_send_ready/1,
    consume/3,
    forget/2,
    reset_stream/3,
    stop_sending/3,
    send_datagram/2,
    drain/1,
    close/1
]).

-export_type([options/0]).

%% `conn`: the session's connection process; `quic`: the QUIC connection;
%% `session_id`: the CONNECT stream's ID.
-type options() :: #{
    conn := pid(),
    quic := pid(),
    session_id := non_neg_integer()
}.

-record(stream, {
    %% The peer finished or reset its side; we finished or reset ours.
    peer_done = false :: boolean(),
    local_done = false :: boolean(),
    %% Writes waiting for the session's send queue, oldest first, with the
    %% alias of the writer waiting for each, if one does.
    queue = queue:new() :: queue:queue({binary(), boolean(), reference() | noack}),
    %% The session refused the stream's last write; the queue waits for
    %% the retry.
    blocked = false :: boolean(),
    %% A stop deferred while the client may still read: its code, and the
    %% bytes dropped since.
    stopping :: {non_neg_integer(), non_neg_integer()} | undefined,
    %% A message stream the server opened (see `open_uni/2`): its writes are
    %% never queued here, as those of the calls' streams are. Its writer's
    %% alias, while the answer to its write is still to come, and why the
    %% session refused the write, if it did (see `write_uni/3`).
    message = false :: boolean(),
    writer :: reference() | undefined,
    refusal :: send_queue_full | closed | undefined
}).

-record(state, {
    conn :: pid(),
    %% How long a stopped stream is read before STOP_SENDING.
    stop_timeout :: non_neg_integer(),
    conn_monitor :: reference(),
    streams = #{} :: #{non_neg_integer() => #stream{}},
    %% The timer of the next retry of refused writes.
    retry :: reference() | undefined
}).

-define(PROTOCOL, <<"trevrpc-1">>).
%% How long a write the session refused waits before it is tried again.
-define(RETRY_INTERVAL, 5).
%% How long, and how many bytes, a stopped stream is read before
%% STOP_SENDING.
-define(STOP_TIMEOUT, 1000).
-define(STOP_LIMIT, 1048576).
%% More bytes than a stream can hold: `consume/3` takes no more than the
%% stream was given and has not had consumed yet.
-define(ALL, 16#3FFFFFFFFFFFFFFF).

%%% Writing to a session

-doc """
Writes `Data` to stream `Id` of `Session`, finishing it with `Fin`,
and waits up to `Timeout` for the session to take it.
""".
-spec send(pid(), non_neg_integer(), iodata(), boolean(), timeout()) -> ok | {error, term()}.
send(Session, Id, Data, Fin, Timeout) ->
    Alias = monitor(process, Session, [{alias, reply_demonitor}]),
    Session ! {trevrpc_wt, {send, Alias, Id, iolist_to_binary(Data), Fin}},
    receive
        {trevrpc_wt_sent, Alias, Result} ->
            Result;
        {'DOWN', Alias, process, _, _} ->
            {error, closed}
    after Timeout ->
        demonitor(Alias, [flush]),
        %% A write still queued is dropped; one the session took is sent.
        Session ! {trevrpc_wt, {cancel, Alias}},
        {error, timeout}
    end.

-doc "Writes `Data` to stream `Id` without waiting.".
-spec send_async(pid(), non_neg_integer(), iodata(), boolean()) -> ok.
send_async(Session, Id, Data, Fin) ->
    Session ! {trevrpc_wt, {send, noack, Id, iolist_to_binary(Data), Fin}},
    ok.

-doc """
Opens a unidirectional stream of `Session`, with `Priority` if there is one,
and returns its ID: `{error, stream_limit}` when the peer's stream credit is
used up, after which the connection process is told `{streams_available,
uni}`, and `{error, closed}` when the stream cannot be opened any more. The
connection process is told `{stream_acked, Id}` once the peer has
acknowledged all of the stream, up to its FIN, which `write_uni/3` writes.
""".
-spec open_uni(pid(), trevrpc_priority:priority() | undefined) ->
    {ok, non_neg_integer()} | {error, stream_limit | closed}.
open_uni(Session, Priority) ->
    Alias = monitor(process, Session, [{alias, reply_demonitor}]),
    Session ! {trevrpc_wt, {open_uni, Alias, Priority}},
    await(Alias).

-doc """
Writes `Data` on stream `Id`, opened with `open_uni/2`, with its FIN, as
one write, and returns once the session took it or refused it:
`{error, send_queue_full}` when its send queue has no room, after which the
stream is still open and `notify_send_ready/1` tells when to try again, and
`{error, closed}` when the stream is gone.
""".
-spec write_uni(pid(), non_neg_integer(), iodata()) -> ok | {error, send_queue_full | closed}.
write_uni(Session, Id, Data) ->
    Alias = monitor(process, Session, [{alias, reply_demonitor}]),
    Session ! {trevrpc_wt, {write_uni, Alias, Id, iolist_to_binary(Data)}},
    await(Alias).

await(Alias) ->
    receive
        {trevrpc_wt_sent, Alias, Result} ->
            Result;
        {'DOWN', Alias, process, _, _} ->
            {error, closed}
    end.

-doc """
Tells the session's connection process `send_ready` shortly: the writes
the session's send queue refused may be tried again.
""".
-spec notify_send_ready(pid()) -> ok.
notify_send_ready(Session) ->
    _ = erlang:send_after(?RETRY_INTERVAL, Session, {trevrpc_wt, send_ready}),
    ok.

-doc """
The call read `Bytes` more of stream `Id`: erlang-webtransport credits them
to the client. A cast to the session, so it never waits.
""".
-spec consume(pid(), non_neg_integer(), non_neg_integer()) -> ok.
consume(_Session, _Id, 0) ->
    ok;
consume(Session, Id, Bytes) ->
    webtransport:consume(Session, Id, Bytes).

-doc """
Nothing reads stream `Id` any more: the session consumes what it still
holds for it, so that the stream's credit goes back to the client.
""".
-spec forget(pid(), non_neg_integer()) -> ok.
forget(Session, Id) ->
    Session ! {trevrpc_wt, {forget, Id}},
    ok.

-spec reset_stream(pid(), non_neg_integer(), non_neg_integer()) -> ok.
reset_stream(Session, Id, Code) ->
    Session ! {trevrpc_wt, {reset_stream, Id, Code}},
    ok.

-spec stop_sending(pid(), non_neg_integer(), non_neg_integer()) -> ok.
stop_sending(Session, Id, Code) ->
    Session ! {trevrpc_wt, {stop_sending, Id, Code}},
    ok.

-doc """
Sends a session datagram, without waiting: one the connection
cannot send is dropped.
""".
-spec send_datagram(pid(), iodata()) -> ok.
send_datagram(Session, Payload) ->
    Session ! {trevrpc_wt, {send_datagram, iolist_to_binary(Payload)}},
    ok.

-doc """
Tells the client that the session takes no more calls
(WT_DRAIN_SESSION).
""".
-spec drain(pid()) -> ok.
drain(Session) ->
    Session ! {trevrpc_wt, drain},
    ok.

-doc "Closes the session.".
-spec close(pid()) -> ok.
close(Session) ->
    Session ! {trevrpc_wt, close},
    ok.

%%% webtransport_handler

-spec init(pid(), map(), options()) -> {ok, #state{}}.
init(Session, _Request, #{conn := Conn} = Opts) ->
    Transport = {wt, Session, maps:get(quic, Opts), quarter_size(maps:get(session_id, Opts))},
    Conn ! {trevrpc_wt, Session, {established, Transport}},
    {ok, #state{
        conn = Conn,
        conn_monitor = monitor(process, Conn),
        stop_timeout = application:get_env(trevrpc, webtransport_stop_timeout, ?STOP_TIMEOUT)
    }}.

%% The bytes of the quarter stream ID that prefixes each datagram of the
%% session.
quarter_size(SessionId) ->
    byte_size(qmux_varint:encode(SessionId div 4)).

%% The server's admission decided on the request before erlang-webtransport
%% saw it; without this callback, erlang-webtransport would refuse every
%% request with an `Origin`, which browsers always send.
-spec origin_check([{binary(), binary()}], options()) -> accept.
origin_check(_Headers, _Opts) ->
    accept.

%% A client that offers protocols must offer TrevRPC's; one that offers
%% none is a browser without the `protocols` option, taken as version 1.
-spec select_protocol([binary()], options()) -> {ok, binary()} | none | {reject, 400}.
select_protocol([], _Opts) ->
    none;
select_protocol(Offered, _Opts) ->
    case lists:member(?PROTOCOL, Offered) of
        true -> {ok, ?PROTOCOL};
        false -> {reject, 400}
    end.

-spec handle_stream(non_neg_integer(), bidi | uni, binary(), #state{}) -> result().
handle_stream(Id, Type, Data, State) ->
    deliver(Id, Type, Data, false, State).

-spec handle_stream_fin(non_neg_integer(), bidi | uni, binary(), #state{}) -> result().
handle_stream_fin(Id, Type, Data, State) ->
    deliver(Id, Type, Data, true, State).

-type result() :: {ok, #state{}} | {ok, #state{}, [webtransport_handler:action()]}.

-spec handle_datagram(binary(), #state{}) -> {ok, #state{}}.
handle_datagram(Payload, #state{conn = Conn} = State) ->
    Conn ! {trevrpc_wt, self(), {datagram, Payload}},
    {ok, State}.

-spec handle_stream_closed(non_neg_integer(), term(), #state{}) -> {ok, #state{}}.
handle_stream_closed(Id, {reset, Code}, #state{conn = Conn} = State) ->
    Conn ! {trevrpc_wt, self(), {stream_reset, Id, Code}},
    ok = settle_later(Id),
    {ok,
        update(Id, fun(Stream) -> Stream#stream{peer_done = true, stopping = undefined} end, State)};
handle_stream_closed(Id, {stop_sending, Code}, #state{conn = Conn} = State) ->
    Conn ! {trevrpc_wt, self(), {stop_sending, Id, Code}},
    ok = settle_later(Id),
    %% The peer reads no more: what waits to be written never will be.
    {ok, update(Id, fun(Stream) -> drop_queue(Stream#stream{local_done = true}) end, State)};
handle_stream_closed(_Id, _Reason, State) ->
    {ok, State}.

-spec handle_info(term(), #state{}) ->
    {ok, #state{}} | {ok, #state{}, [webtransport_handler:action()]}.
handle_info({trevrpc_wt, Op}, State) ->
    {Next, Actions} = op(Op, State),
    {ok, Next, Actions};
handle_info({timeout, Timer, retry}, #state{retry = Timer, streams = Streams} = State) ->
    Unblocked = maps:map(fun(_Id, Stream) -> Stream#stream{blocked = false} end, Streams),
    {Next, Actions} = flush(State#state{streams = Unblocked, retry = undefined}),
    {ok, Next, Actions};
handle_info({timeout, _Timer, {stop, Id}}, #state{streams = Streams} = State) ->
    case Streams of
        #{Id := #stream{stopping = {Code, _}, peer_done = false} = Stream} ->
            {ok, store(Id, Stream#stream{stopping = undefined}, State), [{stop_sending, Id, Code}]};
        #{} ->
            {ok, State}
    end;
handle_info({'DOWN', Monitor, process, _, _}, #state{conn_monitor = Monitor} = State) ->
    {ok, State, [{close_session, 0, <<>>}]};
handle_info(_Message, State) ->
    {ok, State}.

%% A write the session refused for its full send queue waits for the
%% retry, at the head of its stream's queue; its writer was told already.
%% Any other failure means the stream is gone. erlang-webtransport 0.5.18
%% runs a callback's actions as soon as the callback returns, calling this
%% for each that fails, before it handles another message: no later write
%% of the stream can go out ahead of the refused one. Its `open(info, ...)`
%% gives the message to `handle_info/2` and dispatches the actions in the
%% same event (webtransport_session.erl:561-570, handle_actions/2 at
%% :1983-1990, apply_do_result/3 at :2138-2141 and handle_action_failure/3
%% at :2146-2152), so the failure of a write is known before the
%% session's next message; but not that those next messages are none: the
%% messages the handler sends itself queue behind the ones that came before.
%% So what such a message needs to find, a message stream's refusal, is
%% kept on its stream, by ID, not in a slot of the handler.
-spec handle_action_failed(webtransport_handler:action(), term(), #state{}) -> {ok, #state{}}.
handle_action_failed({open_stream, uni, _Data, nofin, #{tag := Ack}}, Reason, State) ->
    %% The session opened no stream, or reset it: the writer hears why.
    reply(Ack, {error, open_error(Reason)}),
    {ok, State};
handle_action_failed({send, Id, _Data, fin} = Action, Reason, #state{streams = Streams} = State) ->
    case Streams of
        #{Id := #stream{message = true, writer = Writer} = Stream} when Writer =/= undefined ->
            %% The write of a message stream: its writer hears why, once
            %% `written` comes (see `op/2`). It is the writer's to try again,
            %% so nothing is queued here, which would write the message twice.
            {ok, store(Id, Stream#stream{refusal = open_error(Reason)}, State)};
        #{Id := #stream{message = true}} ->
            {ok, State};
        #{} ->
            handle_write_failed(Action, Reason, State)
    end;
handle_action_failed({send, _Id, _Data} = Action, Reason, State) ->
    handle_write_failed(Action, Reason, State);
handle_action_failed(_Action, _Reason, State) ->
    {ok, State}.

handle_write_failed({send, Id, Data}, Reason, State) ->
    {ok, refused(Id, Data, false, Reason, State)};
handle_write_failed({send, Id, Data, fin}, Reason, State) ->
    {ok, refused(Id, Data, true, Reason, State)}.

%% What a writer of a message stream hears of why the session refused it.
open_error(Reason) when Reason =:= stream_limit_reached; Reason =:= stream_limit ->
    stream_limit;
open_error(Reason) when Reason =:= send_queue_full; Reason =:= send_buffer_full ->
    send_queue_full;
open_error(_Reason) ->
    closed.

%% A message stream is open, with its first bytes queued: its writer is
%% told its ID, which the session's own actions for it need.
-spec handle_stream_opened(reference(), non_neg_integer(), #state{}) -> {ok, #state{}}.
handle_stream_opened(Ack, Id, State) ->
    reply(Ack, {ok, Id}),
    %% The client sends nothing on it.
    {ok, store(Id, #stream{peer_done = true, message = true}, State)}.

%% The client acknowledged all of a message stream, FIN included: the
%% connection process, whose call's sender waits for it, is told, as it is
%% when a native QUIC connection reports it. The stream is no longer the
%% handler's whether it is in its state or not.
-spec handle_stream_acked(non_neg_integer(), #state{}) -> {ok, #state{}}.
handle_stream_acked(Id, #state{conn = Conn} = State) ->
    Conn ! {trevrpc_wt, self(), {stream_acked, Id}},
    {ok, State}.

%% The peer granted more unidirectional streams, after a message stream was
%% refused for the lack of them: the connection process tells its senders.
-spec handle_stream_credit(bidi | uni, #state{}) -> {ok, #state{}}.
handle_stream_credit(uni, #state{conn = Conn} = State) ->
    Conn ! {trevrpc_wt, self(), {streams_available, uni}},
    {ok, State};
handle_stream_credit(_Type, State) ->
    {ok, State}.

-spec terminate(term(), #state{}) -> ok.
terminate(_Reason, #state{streams = Streams}) ->
    _ = maps:map(fun(_Id, Stream) -> drop_queue(Stream) end, Streams),
    ok.

%%% Receiving

deliver(Id, Type, Data, Fin, #state{conn = Conn, streams = Streams} = State) ->
    Stream =
        case Streams of
            #{Id := Known} ->
                Known;
            #{} ->
                Conn ! {trevrpc_wt, self(), {stream_opened, Id}},
                %% A unidirectional stream the client opened carries a message
                %% stream: we write nothing on it.
                #stream{local_done = Type =:= uni}
        end,
    Conn ! {trevrpc_wt, self(), {stream_data, Id, Data, Fin}},
    ok =
        case Fin of
            true -> settle_later(Id);
            false -> ok
        end,
    {Stopping, Actions} = dropped(Id, byte_size(Data), Fin, Stream#stream.stopping),
    Delivered = Stream#stream{
        peer_done = Stream#stream.peer_done orelse Fin,
        stopping = Stopping
    },
    case Actions of
        [] -> {ok, store(Id, Delivered, State)};
        _ -> {ok, store(Id, Delivered, State), Actions}
    end.

%% Data on a stream whose stop is deferred: the client finished, or sent
%% too much to wait any longer.
dropped(_Id, _Bytes, _Fin, undefined) ->
    {undefined, []};
dropped(_Id, _Bytes, true, _Stopping) ->
    {undefined, []};
dropped(Id, Bytes, false, {Code, Dropped}) when Dropped + Bytes > ?STOP_LIMIT ->
    {undefined, [{stop_sending, Id, Code}]};
dropped(_Id, Bytes, false, {Code, Dropped}) ->
    {{Code, Dropped + Bytes}, []}.

%%% Operations

op({send, Ack, Id, Data, Fin}, #state{streams = Streams} = State) ->
    case Streams of
        #{Id := #stream{local_done = false, blocked = false} = Stream} ->
            case queue:is_empty(Stream#stream.queue) of
                true ->
                    reply(Ack, ok),
                    {store(Id, sent(Id, Fin, Stream), State), [send_action(Id, Data, Fin)]};
                false ->
                    %% Behind a write that the next flush takes.
                    {queue(Id, Data, Fin, Ack, Stream, State), []}
            end;
        #{Id := #stream{local_done = false} = Stream} ->
            {queue(Id, Data, Fin, Ack, Stream, State), []};
        #{} ->
            reply(Ack, {error, closed}),
            {State, []}
    end;
op({open_uni, Ack, Priority}, State) ->
    %% The session asks to be told of the acknowledgement before it queues
    %% anything, so that no stream can be acknowledged first.
    Options = #{tag => Ack, notify_acked => true},
    {State, [{open_stream, uni, <<>>, nofin, with_priority(Priority, Options)}]};
op({write_uni, Ack, Id, Data}, #state{streams = Streams} = State) ->
    case Streams of
        #{Id := #stream{message = true, local_done = false, writer = undefined} = Stream} ->
            %% erlang-webtransport runs the action as soon as this callback
            %% returns (webtransport_session:open/3 gives the info message to
            %% handle_info/2, whose actions handle_actions/2 dispatches in the
            %% same event), and calls handle_action_failed/3 at once if it
            %% fails, before it handles another message. The answer is
            %% known by the time `written` comes, however many messages of
            %% other writers come between, each kept on its own stream.
            self() ! {trevrpc_wt, {written, Ack, Id}},
            {store(Id, Stream#stream{writer = Ack}, State), [{send, Id, Data, fin}]};
        #{} ->
            %% No message stream of ours, or one that is written or being
            %% written already.
            reply(Ack, {error, closed}),
            {State, []}
    end;
op({written, Ack, Id}, #state{streams = Streams} = State) ->
    case Streams of
        #{Id := #stream{writer = Ack, refusal = undefined} = Stream} ->
            reply(Ack, ok),
            {store(Id, sent(Id, true, Stream#stream{writer = undefined}), State), []};
        #{Id := #stream{writer = Ack, refusal = Reason} = Stream} ->
            %% The stream stays open for its writer to write again.
            reply(Ack, {error, Reason}),
            {store(Id, Stream#stream{writer = undefined, refusal = undefined}, State), []};
        #{} ->
            %% The stream is gone, with its writer's answer.
            reply(Ack, {error, closed}),
            {State, []}
    end;
op(send_ready, #state{conn = Conn} = State) ->
    Conn ! {trevrpc_wt, self(), send_ready},
    {State, []};
op({forget, Id}, State) ->
    ok = settle_later(Id),
    {State, [{consume, Id, ?ALL}]};
op({cancel, Alias}, #state{streams = Streams} = State) ->
    Cancelled = maps:map(
        fun(_Id, #stream{queue = Queue} = Stream) ->
            Stream#stream{queue = queue:filter(fun({_, _, Ack}) -> Ack =/= Alias end, Queue)}
        end,
        Streams
    ),
    {State#state{streams = Cancelled}, []};
op({reset_stream, Id, Code}, State) ->
    ok = settle_later(Id),
    Done = update(Id, fun(Stream) -> drop_queue(Stream#stream{local_done = true}) end, State),
    {Done, [{reset_stream, Id, Code}]};
op({stop_sending, Id, Code}, State) when Id band 2 =/= 0 ->
    %% A message stream, which carries no response a client could lose:
    %% stopped at once.
    {State, [{stop_sending, Id, Code}]};
op({stop_sending, Id, Code}, #state{streams = Streams} = State) ->
    case Streams of
        #{Id := #stream{peer_done = false, stopping = undefined} = Stream} ->
            _ = erlang:start_timer(State#state.stop_timeout, self(), {stop, Id}),
            {store(Id, Stream#stream{stopping = {Code, 0}}, State), []};
        #{} ->
            %% The client finished or reset its side, or is being stopped.
            {State, []}
    end;
op({send_datagram, Payload}, State) ->
    {State, [{send_datagram, Payload}]};
op(drain, State) ->
    {State, [drain_session]};
op(close, State) ->
    {State, [{close_session, 0, <<"server shutdown">>}]};
op(flush, State) ->
    flush(State);
op({settle, Id}, State) ->
    {settle(Id, State), []}.

with_priority(undefined, Options) ->
    Options;
with_priority(#{urgency := Urgency, incremental := Incremental}, Options) ->
    Options#{priority => {Urgency, Incremental}}.

send_action(Id, Data, false) -> {send, Id, Data};
send_action(Id, Data, true) -> {send, Id, Data, fin}.

%% A FIN on its way: the stream may be done once the session took it.
sent(Id, true, Stream) ->
    ok = settle_later(Id),
    Stream#stream{local_done = true};
sent(_Id, false, Stream) ->
    Stream.

queue(Id, Data, Fin, Ack, #stream{queue = Queue} = Stream, State) ->
    store(Id, Stream#stream{queue = queue:in({Data, Fin, Ack}, Queue)}, State).

%% Writes one queued write of each stream the session is not refusing,
%% and comes back for the next once the session took them: two writes of a
%% stream in one batch could be taken out of order, the second fitting
%% where the first did not.
flush(#state{streams = Streams} = State) ->
    {Next, Actions} = maps:fold(
        fun
            (Id, #stream{blocked = false, queue = Queue} = Stream, {Acc, Writes}) ->
                case queue:out(Queue) of
                    {{value, {Data, Fin, Ack}}, Rest} ->
                        reply(Ack, ok),
                        Taken = sent(Id, Fin, Stream#stream{queue = Rest}),
                        {store(Id, Taken, Acc), [send_action(Id, Data, Fin) | Writes]};
                    {empty, _} ->
                        {Acc, Writes}
                end;
            (_Id, _Stream, Acc) ->
                Acc
        end,
        {State, []},
        Streams
    ),
    _ =
        case Actions of
            [] -> ok;
            _ -> self() ! {trevrpc_wt, flush}
        end,
    {Next, Actions}.

refused(Id, Data, Fin, Reason, #state{streams = Streams} = State) when
    Reason =:= send_queue_full; Reason =:= send_buffer_full
->
    case Streams of
        #{Id := #stream{queue = Queue} = Stream} ->
            Refused = Stream#stream{
                queue = queue:in_r({Data, Fin, noack}, Queue),
                blocked = true,
                %% The FIN is not out yet.
                local_done = false
            },
            retry(store(Id, Refused, State));
        #{} ->
            State
    end;
refused(Id, _Data, _Fin, _Reason, State) ->
    %% The stream is gone; so are its queued writes.
    ok = settle_later(Id),
    update(Id, fun(Stream) -> drop_queue(Stream#stream{local_done = true}) end, State).

retry(#state{retry = undefined} = State) ->
    State#state{retry = erlang:start_timer(?RETRY_INTERVAL, self(), retry)};
retry(State) ->
    State.

drop_queue(#stream{queue = Queue} = Stream) ->
    _ = [reply(Ack, {error, closed}) || {_Data, _Fin, Ack} <- queue:to_list(Queue)],
    Stream#stream{queue = queue:new(), blocked = false}.

reply(noack, _Result) ->
    ok;
reply(Alias, Result) ->
    Alias ! {trevrpc_wt_sent, Alias, Result},
    ok.

%%% Bookkeeping

update(Id, Fun, #state{streams = Streams} = State) ->
    case Streams of
        #{Id := Stream} -> store(Id, Fun(Stream), State);
        #{} -> State
    end.

store(Id, Stream, #state{streams = Streams} = State) ->
    State#state{streams = Streams#{Id => Stream}}.

%% Asks to forget stream `Id` once the actions of this callback ran, if
%% both sides are finished by then with nothing left to write: a FIN the
%% session refused is written again first.
settle_later(Id) ->
    self() ! {trevrpc_wt, {settle, Id}},
    ok.

%% The session delivers nothing more for a stream whose both sides
%% finished.
settle(Id, #state{streams = Streams} = State) ->
    case Streams of
        #{Id := #stream{peer_done = true, local_done = true, blocked = false, queue = Queue}} ->
            case queue:is_empty(Queue) of
                true ->
                    State#state{streams = maps:remove(Id, Streams)};
                false ->
                    State
            end;
        #{} ->
            State
    end.
