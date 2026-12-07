%% The reader of the rest of a server-streaming call's request stream,
%% while its handler runs.
%%
%% A server dispatches a server-streaming call at its request message,
%% without waiting for the end of the request stream, so that the client
%% can hold the end back and send PRIORITY_UPDATE frames while the call
%% runs. The handler runs in the call process, which reads nothing while
%% it does, so this process takes the stream's data over (see
%% `trevrpc_server_conn:read_apart/4` and `trevrpc_stream:hand_over/1`)
%% and reads it as it arrives, with `trevrpc_call:read/2`, which applies
%% each PRIORITY_UPDATE as it is read: to the response stream, the call's
%% response message streams, and the client priority the handler reads.
%%
%% Anything else the request stream carries but its end, a second
%% request message or a malformed frame, is a protocol error, which fails
%% the running call through its connection (`trevrpc_server_conn:fail/4`),
%% as a deadline does. The call process stops this one once it wrote its
%% end (`stop/1`), and learns from it whether the request side ended, to
%% stop it if not. Either way this process gives back the credit of the
%% data it was sent and did not read, and it does the same if the call
%% process goes away first, however it ends, as when its connection
%% stops it.
-module(trevrpc_request_reader).
-moduledoc false.

-include("trevrpc_call.hrl").

-export([start/1, stop/1]).

-doc """
Starts reading the request stream of the call whose state is `State`,
from the calling process, the call's, and returns the state the call goes
on with: its stream for writing, and the reader. A call its connection
ended already goes on reading nothing.
""".
-spec start(#call_state{}) -> #call_state{}.
start(#call_state{stream = Stream} = State) ->
    Owner = self(),
    Writer = trevrpc_stream:writer(Stream),
    Pid = spawn(fun() -> init(Owner, Writer) end),
    Router = trevrpc_stream:router(Stream),
    case
        trevrpc_server_conn:read_apart(
            Router, trevrpc_stream:id(Stream), trevrpc_stream:ref(Stream), Pid
        )
    of
        ok ->
            {Reading, Writing} = trevrpc_stream:hand_over(Stream),
            Pid ! {?MODULE, handover, State#call_state{stream = Reading}},
            State#call_state{stream = Writing, request_reader = Pid};
        cancelled ->
            exit(Pid, kill),
            State
    end.

-doc """
Stops the reader, which gives back the credit of the data it holds:
`eof` if the request side ended, so that it needs no stop.
""".
-spec stop(pid()) -> eof | undefined.
stop(Pid) ->
    Alias = monitor(process, Pid, [{alias, reply_demonitor}]),
    Pid ! {?MODULE, stop, Alias},
    receive
        {Alias, End} -> End;
        {'DOWN', Alias, process, _, _} -> undefined
    end.

init(Owner, Writer) ->
    Monitor = monitor(process, Owner),
    receive
        {?MODULE, handover, State} ->
            read(State, Monitor);
        {'DOWN', Monitor, process, _, _} ->
            %% The data routed here before the call went.
            trevrpc_stream:release(Writer)
    end.

%% Reads what has arrived, then waits for more.
read(State, Monitor) ->
    case trevrpc_call:read(State, erlang:monotonic_time(millisecond)) of
        {{error, timeout}, Next} ->
            wait(Next, Monitor);
        {eof, Next} ->
            ended(Next, eof, Monitor);
        {{ok, {message, _}}, Next} ->
            fail(
                trevrpc_status:new(
                    invalid_argument, <<"request stream carried MESSAGE after the request message">>
                ),
                Next,
                Monitor
            );
        {{error, closed}, Next} ->
            %% The connection ends the call itself.
            ended(Next, undefined, Monitor);
        {{error, {reset, _}}, Next} ->
            ended(Next, undefined, Monitor);
        {{error, Reason}, Next} ->
            fail(trevrpc_call:read_status(Reason, Next), Next, Monitor)
    end.

wait(#call_state{stream = Stream} = State, Monitor) ->
    Ref = trevrpc_stream:ref(Stream),
    receive
        {trevrpc_stream, Ref, Event} ->
            read(State#call_state{stream = trevrpc_stream:event(Event, Stream)}, Monitor);
        {?MODULE, stop, Alias} ->
            stopped(State, undefined, Alias);
        {'DOWN', Monitor, process, _, _} ->
            trevrpc_stream:release(Stream)
    end.

fail(Status, #call_state{stream = Stream} = State, Monitor) ->
    trevrpc_server_conn:fail(
        trevrpc_stream:router(Stream), trevrpc_stream:id(Stream), trevrpc_stream:ref(Stream), Status
    ),
    ended(State, undefined, Monitor).

%% Nothing more is read: waits for the call to stop the reader, or to go.
ended(#call_state{stream = Stream} = State, End, Monitor) ->
    receive
        {?MODULE, stop, Alias} ->
            stopped(State, End, Alias);
        {'DOWN', Monitor, process, _, _} ->
            trevrpc_stream:release(Stream)
    end.

stopped(#call_state{stream = Stream}, End, Alias) ->
    Ended =
        case End =:= eof orelse trevrpc_stream:peer_finished(Stream) of
            true -> eof;
            false -> undefined
        end,
    trevrpc_stream:release(Stream),
    Alias ! {Alias, Ended},
    ok.
