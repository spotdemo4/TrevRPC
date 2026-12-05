%% @private The message streams of one call's flow, as the process that reads
%% the call reads them: the receivers of the streams being read, the streams
%% waiting their turn, and the messages read and not taken yet.
%%
%% {@link trevrpc_message_streams} routes a stream's bytes to the call as they
%% come off the connection, and {@link trevrpc_stream} hands them here as it
%% takes its events. At most 16 streams are read at a time, as many as a
%% sender has open per direction: fewer could stall a connection, since the
%% streams that are not read hold the connection's flow control credit. The
%% bytes of the others wait unread, with their credit, until a stream ends and
%% leaves room, so the call's receive queue bounds how many messages are read
%% ahead and nothing is dropped: only {@link take/2} ends a stream, and only
%% when the call takes its message does the next stream start.
%%
%% Each stream goes through a {@link trevrpc_message_stream} receiver, which
%% checks its frames against the call's limits: the frame size, and a budget
%% for its bytes, what is left of the call's cumulative limit. The bytes a
%% stream was charged are returned with its message, for the call to deduct
%% from the limit its message streams share.
%%
%% Every byte read is returned to the connection as credit at once. A
%% stream the call stops reading (its direction ended, the call ended, a
%% limit broke) is stopped with `STOP_SENDING' code 1 and ignored from then
%% on, and so is any that arrives after.
-module(trevrpc_message_stream_reader).

-export([new/2, event/3, take/2, stop/1, counted/1]).

-export_type([reader/0, event/0, failure/0]).

%% How many streams are read at a time.
-define(ACTIVE, 16).
-define(CANCELLED, 1).

-type event() :: {data, non_neg_integer(), binary(), boolean()} | {reset, non_neg_integer()}.

%% What fails the call.
-type failure() ::
    invalid
    | {frame_too_large, non_neg_integer()}
    | {body_too_large, non_neg_integer()}.

-record(reader, {
    transport :: trevrpc_transport:t(),
    max_frame :: non_neg_integer(),
    %% The streams being read.
    active = #{} :: #{non_neg_integer() => trevrpc_message_stream:receiver()},
    %% The streams that arrived while that many were being read, oldest
    %% first, and what they sent, newest first.
    waiting = queue:new() :: queue:queue(non_neg_integer()),
    held = #{} :: #{non_neg_integer() => [{binary(), boolean()}]},
    %% The messages of streams read to FIN that nothing took yet, and the
    %% bytes each was charged.
    ready = queue:new() :: queue:queue({trevrpc_datagram:message(), non_neg_integer()}),
    %% The streams read to FIN.
    counted = 0 :: non_neg_integer(),
    %% The streams that were stopped before they ended: what the router
    %% already sent of them, and still sends, is dropped.
    stopped = #{} :: #{non_neg_integer() => true},
    %% No stream is read any more.
    done = false :: boolean()
}).

-opaque reader() :: #reader{}.

%% @doc A reader of the message streams of a call on `Transport', whose
%% frames may be up to `MaxFrameSize' bytes.
-spec new(trevrpc_transport:t(), non_neg_integer()) -> reader().
new(Transport, MaxFrameSize) ->
    #reader{transport = Transport, max_frame = MaxFrameSize}.

%% @doc How many streams were read to FIN.
-spec counted(reader()) -> non_neg_integer().
counted(#reader{counted = Counted}) -> Counted.

%% @doc Takes an event the router sent: the bytes of a stream, or its reset.
%% `Budget' is what is left of the call's cumulative byte limit, for the
%% receiver of a stream that starts. A failure ends the call: the stream is
%% stopped, and the reader must read no more.
-spec event(event(), non_neg_integer() | infinity, reader()) ->
    {ok, reader()} | {error, failure(), reader()}.
event({data, Id, Bin, Fin}, _Budget, #reader{done = true} = Reader) ->
    {ok, drop(Id, Bin, Fin, Reader)};
event(
    {data, Id, Bin, Fin}, Budget, #reader{active = Active, held = Held, stopped = Stopped} = Reader
) ->
    case Active of
        #{Id := Receiver} ->
            read(Id, Bin, Fin, Receiver, Reader);
        #{} when is_map_key(Id, Stopped) ->
            {ok, drop(Id, Bin, Fin, Reader)};
        #{} ->
            case Held of
                #{Id := Events} ->
                    {ok, Reader#reader{held = Held#{Id := [{Bin, Fin} | Events]}}};
                #{} ->
                    start(Id, Bin, Fin, Budget, Reader)
            end
    end;
event({reset, Id}, _Budget, #reader{} = Reader) ->
    {ok, forget(Id, Reader)}.

%% A stream that starts is read at once if there is room and nothing waits,
%% and else waits for its turn.
start(Id, Bin, Fin, Budget, #reader{active = Active, waiting = Waiting, ready = Ready} = Reader) ->
    case map_size(Active) < ?ACTIVE andalso queue:is_empty(Waiting) andalso queue:is_empty(Ready) of
        true ->
            begin_read(Id, [{Bin, Fin}], Budget, Reader);
        false ->
            {ok, Reader#reader{
                waiting = queue:in(Id, Waiting),
                held = (Reader#reader.held)#{Id => [{Bin, Fin}]}
            }}
    end.

%% Reads the events a stream has sent so far, in order.
begin_read(Id, Events, Budget, #reader{max_frame = Max} = Reader) ->
    read_all(Id, Events, trevrpc_message_stream:new(Max, Budget), Reader).

read_all(_Id, [], _Receiver, Reader) ->
    {ok, Reader};
read_all(Id, [{Bin, Fin} | Rest], Receiver, Reader) ->
    case read(Id, Bin, Fin, Receiver, Reader) of
        {ok, Next} when Rest =:= [] ->
            {ok, Next};
        {ok, #reader{active = #{Id := More}} = Next} ->
            read_all(Id, Rest, More, Next);
        {ok, Next} ->
            %% It ended before the events that followed: they are of no stream.
            {ok, Next};
        {error, _, _} = Error ->
            Error
    end.

%% Reads `Bin' of stream `Id', whose receiver is `Receiver'.
read(Id, Bin, Fin, Receiver, #reader{active = Active, transport = Transport} = Reader) ->
    case trevrpc_message_stream:feed(Bin, Receiver) of
        {more, Next} ->
            _ = trevrpc_transport:consume(Transport, Id, byte_size(Bin)),
            case Fin of
                false -> {ok, Reader#reader{active = Active#{Id => Next}}};
                true -> finish(Id, Next, Reader#reader{active = maps:remove(Id, Active)})
            end;
        ignored ->
            %% No call's stream, as the router would have said: dropped.
            {ok, drop(Id, Bin, Fin, Reader#reader{active = maps:remove(Id, Active)})};
        Failure ->
            {error, failure(Failure),
                drop(Id, Bin, Fin, Reader#reader{active = maps:remove(Id, Active)})}
    end.

finish(
    _Id, Receiver, #reader{ready = Ready, counted = Counted} = Reader
) ->
    case trevrpc_message_stream:finish(Receiver) of
        {ok, _Flow, Message, Charged} ->
            {ok, Reader#reader{ready = queue:in({Message, Charged}, Ready), counted = Counted + 1}};
        ignored ->
            {ok, Reader};
        invalid ->
            {error, invalid, Reader}
    end.

failure(invalid) -> invalid;
failure({frame_too_large, _} = Failure) -> Failure;
failure({body_too_large, _} = Failure) -> Failure.

%% Takes the oldest message read, with the bytes it was charged, and starts
%% the streams that waited if there is room now. A failure of one of them
%% ends the call.
-spec take(non_neg_integer() | infinity, reader()) ->
    {ok, trevrpc_datagram:message(), non_neg_integer(), reader()}
    | none
    | {error, failure(), reader()}.
take(Budget, #reader{ready = Ready} = Reader) ->
    case queue:out(Ready) of
        {{value, {Message, Charged}}, Rest} ->
            case pump(Budget, Reader#reader{ready = Rest}) of
                {ok, Pumped} -> {ok, Message, Charged, Pumped};
                {error, Failure, Failed} -> {error, Failure, Failed}
            end;
        {empty, _} ->
            case pump(Budget, Reader) of
                {ok, #reader{ready = Pumped} = Next} ->
                    case queue:is_empty(Pumped) of
                        true -> none;
                        false -> take(Budget, Next)
                    end;
                {error, _, _} = Error ->
                    Error
            end
    end.

%% Starts the streams that waited, oldest first, while there is room and no
%% message is waiting for the call.
pump(Budget, #reader{done = false, active = Active, waiting = Waiting, ready = Ready} = Reader) ->
    case
        map_size(Active) < ?ACTIVE andalso queue:is_empty(Ready) andalso
            queue:out(Waiting)
    of
        {{value, Id}, Rest} ->
            Events = lists:reverse(maps:get(Id, Reader#reader.held)),
            Next = Reader#reader{waiting = Rest, held = maps:remove(Id, Reader#reader.held)},
            case begin_read(Id, Events, Budget, Next) of
                {ok, Read} -> pump(Budget, Read);
                {error, _, _} = Error -> Error
            end;
        _ ->
            {ok, Reader}
    end;
pump(_Budget, Reader) ->
    {ok, Reader}.

%% @doc Stops reading: the streams being read and those that wait are
%% stopped, and so is every stream that arrives from now on. The messages
%% already read stay for {@link take/2}.
-spec stop(reader()) -> reader().
stop(#reader{done = true} = Reader) ->
    Reader;
stop(#reader{active = Active, held = Held, stopped = Stopped, transport = Transport} = Reader) ->
    _ = [stop_sending(Transport, Id) || Id <- maps:keys(Active)],
    _ = [
        begin
            _ = stop_sending(Transport, Id),
            _ = trevrpc_transport:consume(
                Transport, Id, lists:sum([byte_size(Bin) || {Bin, _} <- Events])
            )
        end
     || Id := Events <- Held
    ],
    %% What they still send is dropped, and they are not stopped again.
    Reader#reader{
        active = #{},
        waiting = queue:new(),
        held = #{},
        stopped = maps:merge(Stopped, maps:from_keys(maps:keys(Active) ++ maps:keys(Held), true)),
        done = true
    }.

%% The peer reset stream `Id': it is dropped, whatever was read of it.
forget(
    Id,
    #reader{
        active = Active, held = Held, waiting = Waiting, stopped = Stopped, transport = Transport
    } =
        Reader
) ->
    case {Active, Held} of
        {#{Id := _}, _} ->
            Reader#reader{active = maps:remove(Id, Active)};
        _ when is_map_key(Id, Stopped) ->
            Reader#reader{stopped = maps:remove(Id, Stopped)};
        {_, #{Id := Events}} ->
            _ = trevrpc_transport:consume(
                Transport, Id, lists:sum([byte_size(Bin) || {Bin, _} <- Events])
            ),
            Reader#reader{
                held = maps:remove(Id, Held),
                waiting = queue:filter(fun(W) -> W =/= Id end, Waiting)
            };
        _ ->
            Reader
    end.

%% Drops `Bin', the bytes of a stream that is not read any more, and stops
%% the stream, once, unless it ended.
drop(Id, Bin, Fin, #reader{transport = Transport, stopped = Stopped} = Reader) ->
    case trevrpc_message_streams:discard(Transport, Id, Bin, Fin, is_map_key(Id, Stopped)) of
        true -> Reader#reader{stopped = Stopped#{Id => true}};
        false -> Reader#reader{stopped = maps:remove(Id, Stopped)}
    end.

stop_sending(Transport, Id) ->
    trevrpc_transport:stop_sending(Transport, Id, ?CANCELLED).
