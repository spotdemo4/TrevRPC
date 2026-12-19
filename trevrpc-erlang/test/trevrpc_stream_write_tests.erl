-module(trevrpc_stream_write_tests).

%% A write to a QUIC stream does not wait for the connection while the writer
%% is less than a window ahead of it.
%%
%% The connection's process answers every waiting write with a message of
%% its own, which a connection that streams small messages on many streams
%% spends a large part of its time on. A write that does not wait is a
%% message to the connection and no more. Every write past the window waits,
%% and so does the one that finishes the stream, so a stream that is gone, or
%% a connection whose send queue is full, is found at the next of them.

-include_lib("eunit/include/eunit.hrl").

-define(ID, 4).
%% The window, ?ASYNC_BYTES in trevrpc_stream.
-define(WINDOW, 4096).
%% Longer than any test, so that only the bytes close the window unless a
%% test shortens it: how fast the machine runs the writes does not matter.
-define(ASYNC_MS, 3600000).

%%% Which writes wait

the_first_write_waits_test() ->
    with_stream(fun(Stream, Log) ->
        {ok, _} = trevrpc_stream:send(Stream, <<"first">>, false, infinity),
        ?assertMatch([{call, ?ID, <<"first">>, false}], log(Log))
    end).

small_writes_after_it_do_not_wait_test() ->
    with_stream(fun(Stream0, Log) ->
        Stream = write_all(Stream0, [<<"a">>, <<"b">>, <<"c">>, <<"d">>]),
        ?assertEqual(
            [
                {call, ?ID, <<"a">>, false},
                {cast, ?ID, <<"b">>, false},
                {cast, ?ID, <<"c">>, false},
                {cast, ?ID, <<"d">>, false}
            ],
            log(Log)
        ),
        {ok, _} = trevrpc_stream:send(Stream, <<"e">>, false, infinity)
    end).

the_write_that_finishes_the_stream_waits_test() ->
    with_stream(fun(Stream0, Log) ->
        Stream = write_all(Stream0, [<<"a">>, <<"b">>]),
        {ok, _} = trevrpc_stream:send(Stream, <<"end">>, true, infinity),
        ?assertMatch(
            [
                {call, ?ID, <<"a">>, false},
                {cast, ?ID, <<"b">>, false},
                {call, ?ID, <<"end">>, true}
            ],
            log(Log)
        )
    end).

a_write_that_would_pass_the_window_waits_test() ->
    with_stream(fun(Stream0, Log) ->
        Chunk = binary:copy(<<"x">>, 3000),
        Stream = write_all(Stream0, [<<"a">>, Chunk, Chunk, Chunk]),
        %% The window counts the bytes written since the last write that
        %% waited: the second chunk would take them past it, so it waits,
        %% and the third goes on from there.
        ?assertMatch(
            [{call, _, _, _}, {cast, _, _, _}, {call, _, _, _}, {cast, _, _, _}], log(Log)
        ),
        {ok, _} = trevrpc_stream:send(Stream, <<"b">>, false, infinity)
    end).

a_write_larger_than_the_window_waits_test() ->
    with_stream(fun(Stream0, Log) ->
        Big = binary:copy(<<"x">>, ?WINDOW + 1),
        Stream = write_all(Stream0, [<<"a">>, Big, <<"b">>]),
        ?assertMatch([{call, _, _, _}, {call, _, _, _}, {cast, _, _, _}], log(Log)),
        {ok, _} = trevrpc_stream:send(Stream, <<"c">>, false, infinity)
    end).

a_stream_that_writes_slowly_waits_at_every_write_test() ->
    with_stream(fun(Stream0, Log) ->
        Stream = write_all(Stream0, [<<"a">>, <<"b">>]),
        %% A window of 0 ms has passed whenever the next write comes.
        {ok, _} = trevrpc_stream:send(
            trevrpc_stream:set_async_window(Stream, 0), <<"c">>, false, infinity
        ),
        ?assertMatch(
            [{call, _, <<"a">>, _}, {cast, _, <<"b">>, _}, {call, _, <<"c">>, _}], log(Log)
        )
    end).

%% The stream's reader may write after a helper process that writes for it,
%% and the two are in order only if the helper's write reached the
%% connection when it returned.
a_writer_for_another_process_always_waits_test() ->
    with_stream(fun(Stream0, Log) ->
        Monitor = erlang:monitor(process, self()),
        Stream = write_all(Stream0, [<<"a">>]),
        {ok, Stream1} = trevrpc_stream:send(Stream, <<"b">>, false, infinity, Monitor),
        {ok, _} = trevrpc_stream:send(Stream1, <<"c">>, false, infinity, Monitor),
        ?assertMatch(
            [{call, _, <<"a">>, _}, {call, _, <<"b">>, _}, {call, _, <<"c">>, _}], log(Log)
        )
    end).

%%% What reaches the connection

the_writes_reach_the_connection_in_order_test() ->
    with_stream(fun(Stream0, Log) ->
        Messages = [integer_to_binary(N) || N <- lists:seq(1, 40)],
        Stream = write_all(Stream0, Messages),
        {ok, _} = trevrpc_stream:send(Stream, <<"end">>, true, infinity),
        ?assertEqual(Messages ++ [<<"end">>], [Data || {_, _, Data, _} <- log(Log)])
    end).

an_iolist_is_written_as_one_binary_test() ->
    with_stream(fun(Stream0, Log) ->
        Stream = write_all(Stream0, [<<"a">>, [<<"he">>, [$l, <<"lo">>]]]),
        {ok, _} = trevrpc_stream:send(Stream, [<<"wor">>, <<"ld">>], true, infinity),
        ?assertEqual([<<"a">>, <<"hello">>, <<"world">>], [Data || {_, _, Data, _} <- log(Log)])
    end).

%%% What the writer is told

a_later_write_is_told_the_stream_is_gone_test() ->
    with_stream(
        fun(Stream0, _Log) ->
            Stream = write_all(Stream0, [<<"a">>, <<"b">>]),
            %% The ones that did not wait could not say. The one that
            %% finishes the stream does.
            ?assertMatch(
                {error, stream_closed, _},
                trevrpc_stream:send(Stream, <<"end">>, true, infinity)
            )
        end,
        {error, stream_closed}
    ).

%% A write that does not finish the stream, but waits because it would pass
%% the window, is told too.
a_write_past_the_window_is_told_the_stream_is_gone_test() ->
    with_stream(
        fun(Stream0, _Log) ->
            Stream = write_all(Stream0, [<<"a">>, <<"b">>]),
            ?assertMatch(
                {error, stream_closed, _},
                trevrpc_stream:send(Stream, binary:copy(<<"x">>, ?WINDOW), false, infinity)
            )
        end,
        {after_first, {error, stream_closed}}
    ).

%%% Helpers

%% Writes each message, which does not finish the stream.
write_all(Stream, Messages) ->
    lists:foldl(
        fun(Message, Acc) ->
            {ok, Next} = trevrpc_stream:send(Acc, Message, false, infinity),
            Next
        end,
        Stream,
        Messages
    ).

with_stream(Fun) ->
    with_stream(Fun, ok).

%% A stream of a connection that is a process that logs what it is asked to
%% write, as erlang_quic's connection process is asked, and answers the
%% writes that finish the stream with `Reply`, the others with `ok`; with
%% `{after_first, Reply}`, every write that waits after the first.
with_stream(Fun, Reply) ->
    Log = self(),
    Conn = spawn_link(fun() -> connection(Log, Reply) end),
    Stream = trevrpc_stream:set_async_window(
        trevrpc_stream:new(
            {quic, Conn}, ?ID, make_ref(), self(), trevrpc_frame:reader(1 bsl 22)
        ),
        ?ASYNC_MS
    ),
    try
        Fun(Stream, Conn)
    after
        unlink(Conn),
        exit(Conn, kill)
    end.

connection(Log, Reply) ->
    receive
        {'$gen_call', From, {send_data, Id, Data, Fin}} ->
            Log ! {logged, self(), {call, Id, Data, Fin}},
            gen_statem:reply(From, answer(Reply, Fin)),
            connection(Log, next(Reply));
        {'$gen_cast', {send_data_async, Id, Data, Fin}} ->
            Log ! {logged, self(), {cast, Id, Data, Fin}},
            connection(Log, Reply)
    end.

answer({error, _} = Error, true) -> Error;
answer({every, Error}, _Fin) -> Error;
answer(_Reply, _Fin) -> ok.

%% What the connection answers the writes after the first that waited.
next({after_first, Error}) -> {every, Error};
next(Reply) -> Reply.

%% What the connection was asked, in order, once it has taken everything the
%% writer sent: a write that waits is answered after the ones before it.
log(Conn) ->
    ok = gen_statem:call(Conn, {send_data, 0, <<>>, false}),
    collect(Conn).

collect(Conn) ->
    receive
        {logged, Conn, {call, 0, <<>>, false}} -> collect(Conn);
        {logged, Conn, Entry} -> [Entry | collect(Conn)]
    after 0 -> []
    end.
