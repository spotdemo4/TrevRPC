%% A `qmux_transport` over `gen_tcp` whose writes a test can hold: each send
%% asks the socket's gate first, which lets it go at once, or, once the test
%% called `hold/1`, keeps it until `release/1` and tells the test its size.
%% Holding a write makes it take as long as the test likes, which is what
%% sizes a session's write window (see qmux_window), and leaves the writer
%% blocked in it, as on a slow link.
-module(qmux_held_transport).

-behaviour(qmux_transport).

-export([messages/0, controlling_process/2, setopts/2, send/2, shutdown/2, close/1, peername/1]).
-export([gate/1, hold/1, let_go/1, release/1, held/1]).

messages() -> qmux_tcp:messages().

controlling_process(Socket, Pid) -> qmux_tcp:controlling_process(Socket, Pid).

setopts(Socket, Opts) -> qmux_tcp:setopts(Socket, Opts).

send(Socket, Data) ->
    Gate = persistent_term:get({?MODULE, Socket}),
    Ref = monitor(process, Gate),
    Gate ! {send, self(), Ref, iolist_size(Data)},
    receive
        {go, Ref} ->
            demonitor(Ref, [flush]),
            qmux_tcp:send(Socket, Data);
        {'DOWN', Ref, process, Gate, _} ->
            {error, closed}
    end.

shutdown(Socket, How) -> qmux_tcp:shutdown(Socket, How).

close(Socket) ->
    _ = persistent_term:erase({?MODULE, Socket}),
    qmux_tcp:close(Socket).

peername(Socket) -> qmux_tcp:peername(Socket).

%% A gate for Socket's writes, linked to the calling process, which it tells
%% of the writes it holds. It lets writes go until `hold/1`.
gate(Socket) ->
    Owner = self(),
    Gate = spawn_link(fun() -> gate_loop(Owner, pass, []) end),
    persistent_term:put({?MODULE, Socket}, Gate),
    Gate.

%% Holds the writes from now on.
hold(Gate) ->
    call(Gate, hold).

%% Lets the held writes go, in order, and holds those after them.
let_go(Gate) ->
    call(Gate, let_go).

%% Lets the held writes go, in order, and those after them.
release(Gate) ->
    call(Gate, release).

%% The size of the next write the gate holds.
held(Gate) ->
    receive
        {held, Gate, Size} -> Size
    after 5000 -> error(no_held_write)
    end.

call(Gate, Request) ->
    Ref = make_ref(),
    Gate ! {Request, self(), Ref},
    receive
        {Ref, ok} -> ok
    after 5000 -> error({gate_timeout, Request})
    end.

gate_loop(Owner, Mode, Held) ->
    receive
        {send, Writer, Ref, _Size} when Mode =:= pass ->
            Writer ! {go, Ref},
            gate_loop(Owner, Mode, Held);
        {send, Writer, Ref, Size} ->
            Owner ! {held, self(), Size},
            gate_loop(Owner, Mode, [{Writer, Ref} | Held]);
        {hold, From, Ref} ->
            From ! {Ref, ok},
            gate_loop(Owner, hold, Held);
        {let_go, From, Ref} ->
            go(Held),
            From ! {Ref, ok},
            gate_loop(Owner, hold, []);
        {release, From, Ref} ->
            go(Held),
            From ! {Ref, ok},
            gate_loop(Owner, pass, [])
    end.

go(Held) ->
    _ = [Writer ! {go, Ref} || {Writer, Ref} <- lists:reverse(Held)],
    ok.
