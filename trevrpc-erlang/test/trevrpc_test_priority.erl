%% The priority a call's stream has on its transport, as erlang_quic and
%% qmux report it, for the tests of call priority.
-module(trevrpc_test_priority).

-include("../src/trevrpc_call.hrl").

-export([call_priority/1, stream_priority/1]).

%% The priority of a server call's response stream, read in the call's
%% process from the state trevrpc_call keeps there.
call_priority(Call) ->
    #call_state{stream = Stream} = trevrpc_call:state(Call),
    stream_priority(Stream).

%% `{Urgency, Incremental}', or `none' on a transport without stream
%% priorities.
stream_priority(Stream) ->
    Id = trevrpc_stream:id(Stream),
    Reported =
        case trevrpc_stream:transport(Stream) of
            {quic, Conn} -> quic:get_stream_priority(Conn, Id);
            {qmux, Session, _} -> qmux:get_stream_priority(Session, Id);
            {h3, _H3, Quic} -> quic:get_stream_priority(Quic, Id);
            {wt, _Session, Quic, _} -> quic:get_stream_priority(Quic, Id);
            _ -> none
        end,
    case Reported of
        {ok, Priority} -> Priority;
        none -> none
    end.
