-module(trevrpc_bench_baseline_bench).
-moduledoc """
The `bench` subcommand: the load client of bench/baseline/README.md over
gRPC, on one grpcbox channel whose one HTTP/2 connection every worker
shares. It measures as the Go baseline does (bench/baseline/go/bench.go):
an operation counts when it finishes inside the window, whenever it
started; the messages of a stream count when they moved inside it.

Every call carries a deadline at the end of the window plus 10 s, as the
TrevRPC Erlang client's calls do: grpcbox's own default is 5 s for a
unary call, which a lossy link can exceed. With `--compression gzip`, the
channel compresses every request, and every call also sends
`grpc-accept-encoding: gzip`, which grpcbox's client leaves out, so that
the server compresses the responses too, as the other baselines' do.
`wire_bytes_per_msg` counts the bytes of the channel's TCP connection,
TLS records and HTTP/2 framing included.
""".

-export([run/1, flags/0]).

-ifdef(TEST).
-export([config/1]).
-endif.

-include_lib("chatterbox/include/http2.hrl").
-include_lib("grpcbox/include/grpcbox.hrl").

-define(CHANNEL, trevrpc_bench_baseline).
-define(SERVICE, 'trevrpc.interop.v1.Echo').
-define(UNARY, <<"/trevrpc.interop.v1.Echo/Unary">>).
-define(SERVER_STREAM, <<"/trevrpc.interop.v1.Echo/ServerStream">>).
-define(CLIENT_STREAM, <<"/trevrpc.interop.v1.Echo/ClientStream">>).
-define(BIDI, <<"/trevrpc.interop.v1.Echo/Bidi">>).
-define(DEF, #grpcbox_def{
    service = ?SERVICE,
    message_type = <<"trevrpc.interop.v1.EchoRequest">>,
    marshal_fun = fun(I) -> interop_pb:encode_msg(I, echo_request) end,
    unmarshal_fun = fun(B) -> interop_pb:decode_msg(B, echo_response) end
}).
-define(SECOND, 1000000000).
%% How long connecting and the TLS handshake may take, in milliseconds.
-define(CONNECT_TIMEOUT, 10000).
%% How long after the window a call may still run, in nanoseconds.
-define(DRAIN_GRACE, (10 * ?SECOND)).
%% How long a worker pauses after a failed operation, in milliseconds.
-define(ERROR_BACKOFF, 1).
-define(PAD_KEY, <<"bench-pad">>).
%% The largest --metadata-size, the largest value TrevRPC metadata allows.
-define(MAX_METADATA_SIZE, 8192).
-define(SCENARIOS, ["unary", "server-stream", "client-stream", "bidi"]).
-define(COMPRESSED_SCENARIOS, ["unary", "client-stream", "bidi"]).
%% grpcbox compresses with gzip only: its frame encoder throws on the
%% deflate and snappy it names.
-define(COMPRESSIONS, ["none", "gzip"]).

-record(config, {
    addr :: string(),
    host :: string(),
    port :: inet:port_number(),
    ca :: string(),
    server_name :: string(),
    scenario :: string(),
    size :: non_neg_integer(),
    concurrency :: pos_integer(),
    messages :: pos_integer(),
    metadata :: non_neg_integer(),
    duration :: float(),
    warmup :: float(),
    payload :: repeat | records,
    compression :: string(),
    slow_us :: non_neg_integer(),
    timeline_ms :: non_neg_integer()
}).

%% The measured window and the deadline of every call, in
%% erlang:monotonic_time(nanosecond) units; the window's start by the wall
%% clock, in microseconds since the epoch.
-record(window, {
    start :: integer(),
    'end' :: integer(),
    deadline :: integer(),
    start_unix_us :: integer(),
    slow_ns :: non_neg_integer(),
    bucket_ns :: non_neg_integer()
}).

%% What one worker measured: latencies in nanoseconds, the messages that
%% moved inside the window, its failed operations and the first reason,
%% the latencies above --slow-us, and the messages of each timeline bucket.
-record(tally, {
    latencies = [] :: [non_neg_integer()],
    messages = 0 :: non_neg_integer(),
    errors = 0 :: non_neg_integer(),
    first_error :: term(),
    slow = 0 :: non_neg_integer(),
    timeline = #{} :: #{non_neg_integer() => pos_integer()}
}).

%% What workers share: the messages delivered so far, by any worker, and the
%% wire samples at the start and the end of the window (see observe/2).
-record(shared, {
    delivered :: counters:counters_ref(),
    taken :: atomics:atomics_ref(),
    samples :: ets:tid(),
    socket :: port() | undefined
}).

-doc "The flags `bench` takes, without their `--`.".
-spec flags() -> [string()].
flags() ->
    [
        "addr",
        "tcp-addr",
        "ca",
        "server-name",
        "transport",
        "scenario",
        "size",
        "concurrency",
        "duration",
        "warmup",
        "messages",
        "metadata-size",
        "payload",
        "compression",
        "slow-us",
        "timeline-ms"
    ].

-doc "Connects, measures, and prints the result as one JSON line.".
-spec run(#{string() => string()}) -> 0.
run(Flags) ->
    Config = config(Flags),
    Shared = connect(Config),
    Window = window(Config),
    Tallies = measure(Config, Window, Shared),
    report_errors(Tallies),
    case summarize(Config, Window, {Tallies, wire(Shared)}) of
        {ok, Result} ->
            io:format("~s~n", [json:encode(Result)]),
            0;
        {error, Message} ->
            throw({error, Message})
    end.

-doc "The configuration of the command line, or a usage error.".
-spec config(#{string() => string()}) -> #config{}.
config(Flags) ->
    {Addr, Ca} =
        case Flags of
            #{"addr" := A, "ca" := C} -> {A, C};
            #{} -> throw({usage, "bench needs --addr and --ca"})
        end,
    {Host, Port} = address(Addr),
    Config = #config{
        addr = Addr,
        host = Host,
        port = Port,
        ca = Ca,
        server_name = maps:get("server-name", Flags, "localhost"),
        scenario = maps:get("scenario", Flags, ""),
        size = integer(Flags, "size", 64),
        concurrency = integer(Flags, "concurrency", 1),
        messages = integer(Flags, "messages", 100),
        metadata = integer(Flags, "metadata-size", 0),
        duration = number(Flags, "duration", 5.0),
        warmup = number(Flags, "warmup", 1.0),
        payload =
            case maps:get("payload", Flags, "repeat") of
                "repeat" -> repeat;
                "records" -> records;
                Other -> throw({usage, "--payload must be repeat or records, not " ++ Other})
            end,
        compression = maps:get("compression", Flags, "none"),
        slow_us = integer(Flags, "slow-us", 0),
        timeline_ms = integer(Flags, "timeline-ms", 0)
    },
    case maps:get("transport", Flags, "grpc") of
        "grpc" ->
            ok;
        Transport ->
            throw({usage, "unsupported --transport " ++ Transport ++ " (this binary speaks grpc)"})
    end,
    validate(Config).

validate(#config{scenario = Scenario} = Config) ->
    Checks = [
        {
            lists:member(Scenario, ?SCENARIOS),
            "--scenario must be one of " ++ lists:join(", ", ?SCENARIOS)
        },
        {
            Config#config.concurrency >= 1 andalso Config#config.messages >= 1,
            "--concurrency and --messages must be >= 1"
        },
        {
            Config#config.metadata =< ?MAX_METADATA_SIZE,
            "--metadata-size must be between 0 and " ++ integer_to_list(?MAX_METADATA_SIZE)
        },
        {Config#config.duration > 0, "--duration must be > 0 and --warmup >= 0"},
        {
            lists:member(Config#config.compression, ?COMPRESSIONS),
            "--compression must be one of " ++ lists:join(", ", ?COMPRESSIONS)
        },
        {
            Config#config.compression =:= "none" orelse
                lists:member(Scenario, ?COMPRESSED_SCENARIOS),
            "--compression " ++ Config#config.compression ++ " does not run the " ++ Scenario ++
                " scenario"
        }
    ],
    case [Message || {false, Message} <- Checks] of
        [] -> Config;
        [Message | _] -> throw({usage, lists:flatten(Message)})
    end.

address(Addr) ->
    case string:split(Addr, ":", trailing) of
        [Host, Port] when Host =/= "" ->
            try list_to_integer(Port) of
                P when P > 0, P =< 65535 -> {string:trim(Host, both, "[]"), P};
                _ -> throw({usage, "--addr needs a port"})
            catch
                error:badarg -> throw({usage, "--addr needs a port"})
            end;
        _ ->
            throw({usage, "--addr must be host:port"})
    end.

integer(Flags, Name, Default) ->
    case Flags of
        #{Name := Value} ->
            try list_to_integer(Value) of
                N when N >= 0 -> N;
                _ -> throw({usage, "--" ++ Name ++ " must be >= 0"})
            catch
                error:badarg -> throw({usage, "--" ++ Name ++ " must be an integer"})
            end;
        #{} ->
            Default
    end.

number(Flags, Name, Default) ->
    case Flags of
        #{Name := Value} ->
            N =
                try
                    binary_to_float(list_to_binary(Value))
                catch
                    error:badarg ->
                        try
                            float(list_to_integer(Value))
                        catch
                            error:badarg -> throw({usage, "--" ++ Name ++ " must be a number"})
                        end
                end,
            case N >= 0 of
                true -> N;
                false -> throw({usage, "--" ++ Name ++ " must be >= 0"})
            end;
        #{} ->
            Default
    end.

%% Starts the channel and waits until its connection is established, so
%% that connecting is never part of a measurement. A channel has one
%% subchannel, and so one HTTP/2 connection, per endpoint.
connect(#config{host = Host, port = Port} = Config) ->
    {ok, _} = application:ensure_all_started([ssl, grpcbox]),
    SslOpts = [
        {verify, verify_peer},
        {cacertfile, Config#config.ca},
        {server_name_indication, Config#config.server_name}
    ],
    Options =
        case Config#config.compression of
            "gzip" -> #{sync_start => true, encoding => gzip};
            "none" -> #{sync_start => true}
        end,
    {ok, _} = grpcbox_channel_sup:start_child(
        ?CHANNEL, [{https, Host, Port, SslOpts, #{socket_options => [{nodelay, true}]}}], Options
    ),
    Result =
        try grpcbox_channel:pick(?CHANNEL, unary) of
            {ok, {Subchannel, _}} -> grpcbox_subchannel:conn(Subchannel, ?CONNECT_TIMEOUT);
            Error -> Error
        catch
            Class:Reason -> {error, {Class, Reason}}
        end,
    case Result of
        {ok, _Conn, _Info} ->
            #shared{
                delivered = counters:new(1, [write_concurrency]),
                taken = atomics:new(2, []),
                samples = ets:new(samples, [public, set]),
                socket = socket(Host, Port)
            };
        {error, Why} ->
            throw({error, io_lib:format("could not connect to ~s: ~p", [Config#config.addr, Why])})
    end.

%% The channel's TCP socket: the only one of this VM connected to the
%% server's address, or undefined if there is none to count bytes of.
socket(Host, Port) ->
    {ok, Address} = inet:getaddr(Host, inet),
    Sockets = [
        Socket
     || Socket <- erlang:ports(),
        erlang:port_info(Socket, name) =:= {name, "tcp_inet"},
        inet:peername(Socket) =:= {ok, {Address, Port}}
    ],
    case Sockets of
        [Socket] -> Socket;
        _ -> undefined
    end.

window(Config) ->
    %% The two clocks read together, so that the window's start by the wall
    %% clock is the monotonic start's offset from them.
    Now = erlang:monotonic_time(nanosecond),
    Wall = erlang:system_time(microsecond),
    Start = Now + round(Config#config.warmup * ?SECOND),
    End = Start + round(Config#config.duration * ?SECOND),
    #window{
        start = Start,
        'end' = End,
        deadline = End + ?DRAIN_GRACE,
        start_unix_us = Wall + (Start - Now) div 1000,
        slow_ns = Config#config.slow_us * 1000,
        bucket_ns = Config#config.timeline_ms * 1000000
    }.

%% Runs every worker until the window ends, taking the wire samples at its
%% start and end, and returns their tallies.
measure(Config, #window{start = Start, 'end' = End, deadline = Deadline} = Window, Shared) ->
    Parent = self(),
    Workers = [
        spawn_link(fun() -> Parent ! {self(), work(Config, Index, Window, Shared)} end)
     || Index <- lists:seq(0, Config#config.concurrency - 1)
    ],
    sleep_until(Start),
    observe(Shared, Window, erlang:monotonic_time(nanosecond)),
    sleep_until(End),
    observe(Shared, Window, erlang:monotonic_time(nanosecond)),
    %% Every call ends by its deadline; a worker still running well after it
    %% is stuck, and counts nothing.
    Wait = (Deadline - erlang:monotonic_time(nanosecond)) div 1000000 + 5000,
    [
        receive
            {Worker, Tally} -> Tally
        after max(0, Wait) ->
            unlink(Worker),
            exit(Worker, kill),
            #tally{}
        end
     || Worker <- Workers
    ].

sleep_until(At) ->
    timer:sleep(max(0, ceil((At - erlang:monotonic_time(nanosecond)) / 1000000))).

%% Takes the sample of each boundary of the window that `Now` has passed,
%% unless it is taken: whoever first sees a boundary pass takes its sample,
%% the main process when its timer fires or a worker about to start an
%% operation, as the Go baseline does.
observe(#shared{} = Shared, #window{start = Start, 'end' = End}, Now) when Now >= Start ->
    take(Shared, 1),
    case Now >= End of
        true -> take(Shared, 2);
        false -> ok
    end;
observe(#shared{}, #window{}, _Now) ->
    ok.

take(#shared{taken = Taken, samples = Samples} = Shared, Boundary) ->
    case atomics:compare_exchange(Taken, Boundary, 0, 1) of
        ok ->
            ets:insert(
                Samples, {Boundary, bytes(Shared), counters:get(Shared#shared.delivered, 1)}
            );
        _ ->
            true
    end.

bytes(#shared{socket = undefined}) ->
    0;
bytes(#shared{socket = Socket}) ->
    case inet:getstat(Socket, [recv_oct, send_oct]) of
        {ok, Stats} -> lists:sum([Value || {_, Value} <- Stats]);
        {error, _} -> 0
    end.

%% The bytes the connection carried between the two samples and the messages
%% delivered between them, or none without a socket to count.
wire(#shared{socket = undefined}) ->
    none;
wire(#shared{samples = Samples}) ->
    case {ets:lookup(Samples, 1), ets:lookup(Samples, 2)} of
        {[{1, Bytes0, Messages0}], [{2, Bytes1, Messages1}]} ->
            {Bytes1 - Bytes0, Messages1 - Messages0};
        _ ->
            none
    end.

%% One worker: its calls carry the deadline and the bench-pad entry.
work(Config, Index, Window, Shared) ->
    Payload = trevrpc_bench_baseline_payload:new(
        Config#config.payload, Config#config.size, Index
    ),
    Ctx = context(Config, Window),
    State = init(Config, Ctx, #{payload => Payload, stream => undefined, next => 0}),
    loop(operation(Config, Ctx, Window), State, {Window, Shared}, #tally{}).

context(Config, #window{deadline = Deadline}) ->
    Native = erlang:convert_time_unit(Deadline, nanosecond, native),
    Ctx = ctx:with_deadline({Native, erlang:time_offset()}),
    Pad =
        case Config#config.metadata of
            0 -> #{};
            Size -> #{?PAD_KEY => binary:copy(<<"x">>, Size)}
        end,
    Accept =
        case Config#config.compression of
            "gzip" -> #{<<"grpc-accept-encoding">> => <<"gzip">>};
            "none" -> #{}
        end,
    case maps:merge(Pad, Accept) of
        Metadata when map_size(Metadata) =:= 0 -> Ctx;
        Metadata -> grpcbox_metadata:append_to_outgoing_ctx(Ctx, Metadata)
    end.

%% A bidi worker opens its stream before it starts, as the Go baseline's
%% does; one that fails reopens on its first operation.
init(#config{scenario = "bidi"}, Ctx, State) ->
    case open_bidi(Ctx) of
        {ok, Stream} -> State#{stream := Stream};
        {error, _} -> State
    end;
init(#config{}, _Ctx, State) ->
    State.

%% Runs operations back to back until the window ends. An operation counts,
%% and a failed one as an error, when it finishes inside the window,
%% whenever it started; the messages of one that succeeds count when they
%% moved inside the window.
loop(Operation, State, {Window, Shared} = Context, Tally) ->
    #window{start = Start, 'end' = End} = Window,
    Began = erlang:monotonic_time(nanosecond),
    observe(Shared, Window, Began),
    case Began >= End of
        true ->
            close(State),
            Tally;
        false ->
            Result = Operation(State, Shared#shared.delivered),
            case Result of
                {ok, Messages, [], _} ->
                    counters:add(Shared#shared.delivered, 1, Messages);
                _ ->
                    ok
            end,
            Finished = erlang:monotonic_time(nanosecond),
            Inside = Finished >= Start andalso Finished < End,
            case Result of
                {ok, Messages1, Moments, Next} ->
                    Counted =
                        case Inside of
                            true ->
                                Latency = Finished - Began,
                                slow(Window, Latency, Tally#tally{
                                    latencies = [Latency | Tally#tally.latencies]
                                });
                            false ->
                                Tally
                        end,
                    Moved =
                        case Moments of
                            [] when Inside ->
                                timeline(Window, Finished, Messages1, Counted#tally{
                                    messages = Counted#tally.messages + Messages1
                                });
                            [] ->
                                Counted;
                            _ ->
                                moved(Window, Moments, Counted)
                        end,
                    loop(Operation, Next, Context, Moved);
                {error, Reason, Next} ->
                    timer:sleep(?ERROR_BACKOFF),
                    Failed =
                        case Inside of
                            true -> failed(Reason, Tally);
                            false -> Tally
                        end,
                    loop(Operation, Next, Context, Failed)
            end
    end.

failed(Reason, #tally{errors = 0} = Tally) ->
    Tally#tally{errors = 1, first_error = Reason};
failed(_Reason, #tally{errors = Errors} = Tally) ->
    Tally#tally{errors = Errors + 1}.

moved(#window{start = Start, 'end' = End} = Window, Moments, Tally) ->
    lists:foldl(
        fun
            (At, #tally{messages = Messages} = Acc) when At >= Start, At < End ->
                timeline(Window, At, 1, Acc#tally{messages = Messages + 1});
            (_At, Acc) ->
                Acc
        end,
        Tally,
        Moments
    ).

slow(#window{slow_ns = Limit}, Latency, #tally{slow = Slow} = Tally) when
    Limit > 0, Latency > Limit
->
    Tally#tally{slow = Slow + 1};
slow(#window{}, _Latency, Tally) ->
    Tally.

timeline(
    #window{start = Start, bucket_ns = Bucket}, At, Messages, #tally{timeline = T} = Tally
) when
    Bucket > 0, Messages > 0
->
    Index = (At - Start) div Bucket,
    Tally#tally{timeline = T#{Index => maps:get(Index, T, 0) + Messages}};
timeline(#window{}, _At, _Messages, Tally) ->
    Tally.

close(#{stream := undefined}) -> ok;
close(#{stream := Stream}) -> grpcbox_client:close_send(Stream).

%% The operation of a scenario: a function of the worker's state and the
%% delivered counter that returns the messages it carried, when each moved
%% if it carried them one by one (a server stream's responses as they were
%% received, a client stream's requests as their sends returned), and the
%% next state; or why it failed and the next state.
operation(#config{scenario = "unary"}, Ctx, _Window) ->
    fun(#{payload := Payload} = State, _Delivered) ->
        {Message, Next} = trevrpc_bench_baseline_payload:next(Payload),
        State1 = State#{payload := Next},
        case
            grpcbox_client:unary(Ctx, ?UNARY, #{message => Message}, ?DEF, #{channel => ?CHANNEL})
        of
            {ok, Response, _} ->
                case check_size(Response, byte_size(Message)) of
                    ok -> {ok, 1, [], State1};
                    Error -> {error, Error, State1}
                end;
            Error ->
                {error, Error, State1}
        end
    end;
operation(#config{scenario = "server-stream", messages = Count}, Ctx, #window{deadline = Deadline}) ->
    fun(#{payload := Payload} = State, Delivered) ->
        flush(),
        {Message, Next} = trevrpc_bench_baseline_payload:next(Payload),
        State1 = State#{payload := Next},
        Request = #{message => Message, count => Count},
        case grpcbox_client:stream(Ctx, ?SERVER_STREAM, Request, ?DEF, #{channel => ?CHANNEL}) of
            {ok, Stream} ->
                case receive_all(Stream, byte_size(Message), Deadline, Delivered, []) of
                    {ok, Moments} when length(Moments) =:= Count ->
                        {ok, Count, lists:reverse(Moments), State1};
                    {ok, Moments} ->
                        {error, {received, length(Moments), want, Count}, State1};
                    Error ->
                        {error, Error, State1}
                end;
            Error ->
                {error, Error, State1}
        end
    end;
operation(#config{scenario = "client-stream", messages = Count}, Ctx, #window{deadline = Deadline}) ->
    fun(State, Delivered) ->
        flush(),
        case grpcbox_client:stream(Ctx, ?CLIENT_STREAM, ?DEF, #{channel => ?CHANNEL}) of
            {ok, Stream} ->
                {Sent, Moments, State1} = send_all(Stream, Count, State, Delivered, 0, []),
                grpcbox_client:close_send(Stream),
                case finish(Stream, Deadline) of
                    {ok, #{index := Count} = Response} ->
                        case check_size(Response, Sent) of
                            ok -> {ok, Count, lists:reverse(Moments), State1};
                            Error -> {error, Error, State1}
                        end;
                    {ok, Response} ->
                        {error, {counted, maps:get(index, Response, 0), want, Count}, State1};
                    Error ->
                        {error, Error, State1}
                end;
            Error ->
                {error, Error, State}
        end
    end;
operation(#config{scenario = "bidi"}, Ctx, #window{deadline = Deadline}) ->
    fun
        (#{stream := undefined} = State, _Delivered) ->
            case open_bidi(Ctx) of
                {ok, Stream} -> round_trip(State#{stream := Stream, next := 0}, Deadline);
                Error -> {error, Error, State}
            end;
        (State, _Delivered) ->
            round_trip(State, Deadline)
    end.

%% One request and its echo on the worker's Bidi stream, which a failure
%% cancels, for the next operation to open another.
round_trip(#{payload := Payload, stream := Stream, next := Index} = State, Deadline) ->
    {Message, Next} = trevrpc_bench_baseline_payload:next(Payload),
    State1 = State#{payload := Next},
    ok = grpcbox_client:send(Stream, #{message => Message}),
    Result =
        case grpcbox_client:recv_data(Stream, remaining(Deadline)) of
            {ok, #{index := Index} = Response} ->
                check_size(Response, byte_size(Message));
            {ok, Response} ->
                {echo_index, maps:get(index, Response, 0), want, Index};
            Error ->
                Error
        end,
    case Result of
        ok ->
            {ok, 1, [], State1#{next := Index + 1}};
        _ ->
            reset(Stream),
            {error, Result, State1#{stream := undefined}}
    end.

open_bidi(Ctx) ->
    flush(),
    grpcbox_client:stream(Ctx, ?BIDI, ?DEF, #{channel => ?CHANNEL}).

%% Cancels a stream that failed, which leaves the stream's messages to the
%% next flush.
reset(#{channel := Conn, stream_id := Id}) ->
    try
        chatterbox_h2_connection:rst_stream(Conn, Id, ?CANCEL)
    catch
        _:_ -> ok
    end,
    ok.

%% Receives a server stream's responses until it ends, noting when each
%% arrived.
receive_all(Stream, Size, Deadline, Delivered, Moments) ->
    case grpcbox_client:recv_data(Stream, remaining(Deadline)) of
        {ok, Response} ->
            case check_size(Response, Size) of
                ok ->
                    counters:add(Delivered, 1, 1),
                    At = erlang:monotonic_time(nanosecond),
                    receive_all(Stream, Size, Deadline, Delivered, [At | Moments]);
                Error ->
                    Error
            end;
        stream_finished ->
            {ok, Moments};
        Error ->
            Error
    end.

%% Sends a client stream's requests, noting when each send returned.
send_all(_Stream, 0, State, _Delivered, Sent, Moments) ->
    {Sent, Moments, State};
send_all(Stream, Count, #{payload := Payload} = State, Delivered, Sent, Moments) ->
    {Message, Next} = trevrpc_bench_baseline_payload:next(Payload),
    ok = grpcbox_client:send(Stream, #{message => Message}),
    counters:add(Delivered, 1, 1),
    At = erlang:monotonic_time(nanosecond),
    send_all(
        Stream, Count - 1, State#{payload := Next}, Delivered, Sent + byte_size(Message), [
            At | Moments
        ]
    ).

%% A client stream's response, once the call ended with OK.
finish(Stream, Deadline) ->
    case grpcbox_client:recv_data(Stream, remaining(Deadline)) of
        {ok, Response} ->
            case grpcbox_client:recv_trailers(Stream, remaining(Deadline)) of
                {ok, {<<"0">>, _, _}} -> {ok, Response};
                {ok, {Status, Message, _}} -> {status, Status, Message};
                Error -> Error
            end;
        stream_finished ->
            no_response;
        Error ->
            Error
    end.

%% Drops what finished streams left in the mailbox: grpcbox delivers each
%% stream's headers, trailers and end to the process that called, and
%% receives only what it is asked for.
flush() ->
    receive
        {headers, _, _} -> flush();
        {trailers, _, _} -> flush();
        {data, _, _} -> flush();
        {eos, _} -> flush();
        {'END_STREAM', _} -> flush();
        {'DOWN', _, process, _, _} -> flush()
    after 0 -> ok
    end.

remaining(Deadline) ->
    max(0, (Deadline - erlang:monotonic_time(nanosecond)) div 1000000).

check_size(Response, Want) ->
    case byte_size(maps:get(message, Response, <<>>)) of
        Want -> ok;
        Got -> {response_bytes, Got, want, Want}
    end.

%% Prints the first failed call of every worker that had one.
report_errors(Tallies) ->
    lists:foreach(
        fun
            ({Index, #tally{errors = Errors, first_error = First}}) when Errors > 0 ->
                io:format(standard_error, "worker ~b: ~b call(s) failed, first: ~0p~n", [
                    Index, Errors, First
                ]);
            (_) ->
                ok
        end,
        lists:zip(lists:seq(0, length(Tallies) - 1), Tallies)
    ).

-doc """
The JSON result of the tallies and the wire sample, or the error of a
window in which no operation completed, no message moved and none failed.
""".
summarize(Config, Window, {Tallies, Wire}) ->
    Latencies = list_to_tuple(lists:sort(lists:append([T#tally.latencies || T <- Tallies]))),
    Messages = lists:sum([T#tally.messages || T <- Tallies]),
    Errors = lists:sum([T#tally.errors || T <- Tallies]),
    Ops = tuple_size(Latencies),
    case {Ops, Messages, Errors} of
        {0, 0, 0} ->
            {error, "no operation completed inside the measured window"};
        _ ->
            Seconds = Config#config.duration,
            MsgsPerSec = Messages / Seconds,
            Result = #{
                scenario => list_to_binary(Config#config.scenario),
                transport => <<"grpc">>,
                size => Config#config.size,
                metadata_size => Config#config.metadata,
                concurrency => Config#config.concurrency,
                duration_s => Seconds,
                ops => Ops,
                msgs => Messages,
                errors => Errors,
                ops_per_sec => Ops / Seconds,
                msgs_per_sec => MsgsPerSec,
                bytes_per_sec => MsgsPerSec * Config#config.size,
                payload => atom_to_binary(Config#config.payload),
                compression => list_to_binary(Config#config.compression)
            },
            {ok,
                lists:foldl(fun(Add, Acc) -> Add(Acc) end, Result, [
                    fun(R) -> latency(R, Latencies) end,
                    fun(R) -> wire_bytes(R, Wire, Messages) end,
                    fun(R) -> slow_count(R, Config, Tallies) end,
                    fun(R) -> timeline_result(R, Config, Window, Tallies) end
                ])}
    end.

latency(Result, {}) ->
    Result;
latency(Result, Latencies) ->
    Result#{
        latency_us => #{
            p50 => percentile(Latencies, 0.50),
            p90 => percentile(Latencies, 0.90),
            p99 => percentile(Latencies, 0.99),
            p999 => percentile(Latencies, 0.999)
        }
    }.

%% The nearest-rank percentile, in microseconds.
percentile(Sorted, P) ->
    Rank = max(1, min(ceil(P * tuple_size(Sorted)), tuple_size(Sorted))),
    element(Rank, Sorted) / 1000.

%% A sampler starved until the window had passed sees no message; the
%% window's are then the only count there is.
wire_bytes(Result, none, _Messages) ->
    Result;
wire_bytes(Result, {Bytes, 0}, Messages) when Messages > 0 ->
    Result#{wire_bytes_per_msg => Bytes / Messages};
wire_bytes(Result, {_Bytes, 0}, _Messages) ->
    Result;
wire_bytes(Result, {Bytes, Delivered}, _Messages) ->
    Result#{wire_bytes_per_msg => Bytes / Delivered}.

slow_count(Result, #config{slow_us = 0}, _Tallies) ->
    Result;
slow_count(Result, #config{}, Tallies) ->
    Result#{slow => lists:sum([T#tally.slow || T <- Tallies])}.

timeline_result(Result, #config{timeline_ms = 0}, _Window, _Tallies) ->
    Result;
timeline_result(Result, #config{timeline_ms = Ms}, Window, Tallies) ->
    #window{start = Start, 'end' = End, bucket_ns = Bucket, start_unix_us = Unix} = Window,
    %% The window rounded to a microsecond first, as the Go baseline does.
    Width = ((End - Start + 500) div 1000) * 1000,
    Buckets = (Width + Bucket - 1) div Bucket,
    Counts = lists:foldl(
        fun(#tally{timeline = T}, Acc) ->
            maps:fold(
                fun(Index, Count, A) ->
                    I = min(Index, Buckets - 1),
                    A#{I => maps:get(I, A, 0) + Count}
                end,
                Acc,
                T
            )
        end,
        #{},
        Tallies
    ),
    Result#{
        timeline => #{
            start_unix_us => Unix,
            bucket_ms => Ms,
            msgs => [maps:get(I, Counts, 0) || I <- lists:seq(0, Buckets - 1)]
        }
    }.
