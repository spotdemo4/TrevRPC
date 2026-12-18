%% erlang_quic takes the options trevrpc_quic gives it, on both ends of a
%% connection.
-module(trevrpc_quic_tests).

-include_lib("eunit/include/eunit.hrl").

-define(MAX_FRAME, (1 bsl 22)).

%% Both ends of a connection get the options, which this checks reach them:
%%
%% - Their congestion controllers get no minimum recovery period, not
%%   erlang_quic's default of 100 ms. That recovery then ends once a packet
%%   sent during it is acknowledged is erlang_quic's behaviour
%%   (quic_cc_newreno and quic_cc_cubic), which the lossy benchmarks
%%   measure.
%% - Their processes get the minimum binary virtual heap the options give,
%%   not the VM's default of 46422 words, so a full send queue doesn't make
%%   every other collection a major one. The streaming benchmarks measure
%%   what that gains.
%% - Their disconnect timeout is the idle timeout, not erlang_quic's default
%%   of 16 s, so a connection that burst loss keeps from getting a probe and
%%   its acknowledgement through gets as long to recover as with quic-go and
%%   quinn (#837).
transport_opts_test_() ->
    %% Longer than the handshake waits below, so a slow handshake fails with
    %% their errors rather than eunit's default 5 s timeout.
    {timeout, 30, fun transport_opts/0}.

transport_opts() ->
    {ok, _} = application:ensure_all_started(quic),
    Self = self(),
    Credentials = trevrpc_test_tls:credentials(),
    Opts = trevrpc_quic:transport_opts(?MAX_FRAME, 4, 30000),
    Name = ?MODULE,
    {ok, _} = quic:start_server(
        Name,
        0,
        maps:merge(maps:with([cert, key], Credentials), Opts#{
            connection_handler => fun(Conn) ->
                Self ! {server_conn, Conn},
                {ok, Self}
            end
        })
    ),
    try
        {ok, Port} = quic:get_server_port(Name),
        {ok, Client} = quic:connect("127.0.0.1", Port, Opts#{verify => false}, self()),
        try
            receive
                {quic, Client, {connected, _}} -> ok
            after 10000 -> error(not_connected)
            end,
            Server =
                receive
                    {server_conn, Conn} -> Conn
                after 10000 -> error(no_server_connection)
                end,
            ?assertEqual(0, recovery_period(Client)),
            ?assertEqual(0, recovery_period(Server)),
            %% The VM rounds the minimum up to one of its heap sizes, 2097152
            %% words to 2487399 for instance.
            #{min_bin_vheap_size := Words} = Opts,
            ?assert(min_bin_vheap_size(Client) >= Words),
            ?assert(min_bin_vheap_size(Server) >= Words),
            ?assertEqual(30000, disconnect_timeout(Client)),
            ?assertEqual(30000, disconnect_timeout(Server))
        after
            quic:close(Client, 0)
        end
    after
        quic:stop_server(Name)
    end.

%% The minimum recovery period of a connection's congestion controller.
%% erlang_quic has no getter for it on the connection, so this finds the
%% controller (a `cc_wrapper` record, which `quic_cc:min_recovery_duration/1`
%% reads) among the fields of the connection's state. Should a release of
%% erlang_quic lay its state out differently, the test fails saying so
%% rather than about the option.
recovery_period(Conn) ->
    State =
        case sys:get_state(Conn) of
            {_StateName, Data} when is_tuple(Data) -> Data;
            Other -> error({unexpected_connection_state, Other})
        end,
    case [Field || Field <- tuple_to_list(State), is_record_tagged(Field, cc_wrapper)] of
        [CC] -> quic_cc:min_recovery_duration(CC);
        Found -> error({no_single_cc_wrapper_in_connection_state, length(Found)})
    end.

is_record_tagged(Field, Tag) ->
    is_tuple(Field) andalso tuple_size(Field) > 0 andalso element(1, Field) =:= Tag.

%% The disconnect timeout of a connection, a field of the `conn_cfg` record
%% in its state, which erlang_quic has no getter for either. The record is
%% private to erlang_quic, so this reads where the field is from the
%% record's definition in quic_connection's debug information, and fails
%% saying which part is missing should a release not have it.
disconnect_timeout(Conn) ->
    {_StateName, State} = sys:get_state(Conn),
    case [Field || Field <- tuple_to_list(State), is_record_tagged(Field, conn_cfg)] of
        [Cfg] -> element(record_index(quic_connection, conn_cfg, disconnect_timeout), Cfg);
        Found -> error({no_single_conn_cfg_in_connection_state, length(Found)})
    end.

%% The position of Field in a tuple of record Record, as Module defines it.
record_index(Module, Record, Field) ->
    {ok, {Module, [{debug_info, {debug_info_v1, Backend, Data}}]}} =
        beam_lib:chunks(code:which(Module), [debug_info]),
    {ok, Forms} = Backend:debug_info(erlang_v1, Module, Data, []),
    case [Fields || {attribute, _, record, {Name, Fields}} <- Forms, Name =:= Record] of
        [Fields] ->
            Names = [record_field_name(F) || F <- Fields],
            case string:str(Names, [Field]) of
                0 -> error({no_field_in_record, Record, Field});
                %% The record's tag comes first.
                Index -> Index + 1
            end;
        _ ->
            error({no_record_in_debug_info, Module, Record})
    end.

record_field_name({typed_record_field, Field, _Type}) -> record_field_name(Field);
record_field_name({record_field, _, {atom, _, Name}}) -> Name;
record_field_name({record_field, _, {atom, _, Name}, _Default}) -> Name.

%% The idle timeout bounds how long a connection waits for its peer: the
%% disconnect timeout follows it, none with none, and no shorter than the
%% second erlang_quic takes.
disconnect_timeout_test_() ->
    [
        ?_assertEqual(
            Expected,
            maps:get(disconnect_timeout, trevrpc_quic:transport_opts(?MAX_FRAME, 4, Idle))
        )
     || {Idle, Expected} <- [{30000, 30000}, {60000, 60000}, {500, 1000}, {infinity, infinity}]
    ].

min_bin_vheap_size(Conn) ->
    {min_bin_vheap_size, Words} = process_info(Conn, min_bin_vheap_size),
    Words.

%% Unidirectional streams: HTTP/3 needs three of the peer's whatever else the
%% connection does, and a WebTransport session takes as many as its calls, so
%% the room is the calls' and eight more, however few the calls are; the window
%% of each holds a frame, which message streams need, as the transport
%% parameters are the listener's, whatever ALPN a connection negotiates.
unidirectional_streams_test_() ->
    [
        ?_test(begin
            #{max_streams_uni := Uni, max_stream_data_uni := Window} =
                trevrpc_quic:transport_opts(?MAX_FRAME, Streams, 30000),
            ?assert(Uni >= Streams + 8),
            ?assert(Window >= ?MAX_FRAME)
        end)
     || Streams <- [1, 2, 4, 256]
    ].
