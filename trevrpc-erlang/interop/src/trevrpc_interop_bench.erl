-module(trevrpc_interop_bench).
-moduledoc """
The `bench` subcommand: the load client of bench/README.md. It
connects, runs one scenario from the start of the warmup to the end of the
measured window, and prints the result as one JSON line.

It runs every scenario and compression mode of the contract. It reports
no `wire_bytes_per_msg`: erlang_quic counts application bytes, not the
UDP payload the other clients count.
""".

-export([run/1, bench/1, flags/0]).

-ifdef(TEST).
-export([
    config/1,
    connect/1,
    loop/5,
    burst_loop/7,
    paced_tally/5,
    summarize/4,
    live_tally/4,
    live_request/1
]).
-export([connected_transport/2, watch/3, unwatch/1, failure/1, failures/1, failure_report/1]).
-endif.

-include("trevrpc_interop_bench.hrl").

-define(ECHO, trevrpc_interop_v1_echo).
-define(COMPRESSED_ECHO, trevrpc_interop_v1_compressed_echo).
-define(UNRELIABLE_ECHO, trevrpc_interop_v1_unreliable_echo).
-define(VALIDATION_BENCH, trevrpc_interop_v1_validation_bench).
-define(LIVE_BENCH, trevrpc_interop_v1_live_bench).
%% The most a frame's payload may hold, as the server allows.
-define(MAX_FRAME_PAYLOAD, 4194304).
%% How many times as large as a delta frame (--size) a keyframe of the video
%% scenarios is.
-define(KEYFRAME_SCALE, 4).
%% How long past the end of the window a live call stays open, so that the
%% frames due at the end of the window can still arrive, in nanoseconds.
-define(LIVE_GRACE, 500000000).
%% How long operations still running when the window ends get to finish
%% before their deadline cancels them, in milliseconds.
-define(GRACE_MS, 10000).
%% How long a worker pauses after a failed operation, so that a dead
%% connection does not turn into a busy loop.
-define(ERROR_BACKOFF_MS, 1).
%% The bulk call of paced-bulk and paced-background: a server stream of
%% 16 KiB responses, more than any run receives, so that the server always
%% has response data queued.
-define(BULK_MESSAGE_SIZE, 16384).
-define(BULK_MESSAGES, 1048576).
%% How long after its send a paced message's echo may arrive and still count
%% as delivered, in nanoseconds.
-define(PACED_DEADLINE, 500000000).
-define(BENCH_PAD, <<"bench-pad">>).
-define(MAX_METADATA_SIZE, 8192).
%% How many distinct reasons for failed operations the stderr breakdown
%% lists, as the Rust bench client's does.
-define(FAILURE_BREAKDOWN_LEN, 5).
-define(RECEIVED, <<"interop-received">>).
-define(SECOND, 1000000000).
%% The longest --pause, in seconds: a day, far longer than any window, as every
%% bench client takes it.
-define(MAX_PAUSE, 86400).

-define(SCENARIOS, [
    "unary",
    "server-stream",
    "client-stream",
    "bidi",
    "unreliable-server-stream",
    "unreliable-client-stream",
    "paced",
    "unreliable-paced",
    "paced-bulk",
    "paced-background",
    "burst-stream",
    "validation-unary",
    "validation-client-stream",
    "live",
    "live-droppable",
    "live-video",
    "live-video-layers",
    "live-video-urgent"
]).

-record(config, {
    flags :: #{string() => string()},
    transport :: quic | tcp,
    scenario :: string(),
    size :: non_neg_integer(),
    metadata :: non_neg_integer(),
    metadata_scope :: string(),
    concurrency :: pos_integer(),
    connections :: pos_integer(),
    messages :: pos_integer(),
    rate :: float(),
    pause :: float(),
    duration :: float(),
    warmup :: float(),
    payload :: repeat | records,
    compression :: string(),
    validation :: string(),
    client_validation :: boolean(),
    slow_us :: non_neg_integer(),
    timeline_ms :: non_neg_integer()
}).

-doc """
The flags the bench client takes, without their `--`: every one that `config/1`
reads. The command line refuses any other.
""".
-spec flags() -> [string()].
flags() ->
    [
        "addr",
        "ca",
        "server-name",
        "transport",
        "tcp-addr",
        "scenario",
        "size",
        "concurrency",
        "connections",
        "min-quic-connections",
        "max-quic-connections",
        "duration",
        "warmup",
        "messages",
        "rate",
        "pause",
        "metadata-size",
        "metadata-scope",
        "payload",
        "compression",
        "dictionary",
        "validation",
        "client-validation",
        "slow-us",
        "timeline-ms"
    ].

-doc "Runs the bench client and returns its exit status.".
-spec run(#{string() => string()}) -> non_neg_integer().
run(Flags) ->
    case bench(Flags) of
        {ok, Result} ->
            io:put_chars([json:encode(Result), $\n]),
            0;
        {error, {_Reason, Message}} ->
            %% On one line: run.py retries a client whose last line says it
            %% could not connect or completed no operation.
            io:format(standard_error, "bench: ~ts~n", [Message]),
            1
    end.

-doc """
Runs the scenario the flags describe and returns the result line's
fields, or why it measured nothing: `unconnected` if it could not connect,
`wrong_transport` if a channel connected over another transport than
--transport pins, `unmeasured` if no operation completed and no message
moved inside the window, each with the message the client prints. Bad
flags throw `{usage, Message}`. While it runs it logs to stderr every
change of a channel's state, and at the end why operations failed.
""".
-spec bench(#{string() => string()}) ->
    {ok, map()}
    | {error, {unconnected | wrong_transport | unmeasured, unicode:chardata()}}.
bench(Flags) ->
    Config = config(Flags),
    case connect(Config) of
        {ok, Channels} ->
            try
                maybe
                    {ok, Transport} ?= connected(Config, Channels),
                    measure(Config, Channels, Transport)
                end
            after
                lists:foreach(fun trevrpc_channel:close/1, Channels)
            end;
        {error, #{code := Code, message := Message}} ->
            {error, {unconnected, io_lib:format("could not connect: ~s: ~ts", [Code, Message])}}
    end.

%%% Configuration

config(Flags) ->
    Config = #config{
        flags = Flags,
        transport =
            case flag(Flags, "transport", "quic") of
                "quic" -> quic;
                "tcp" -> tcp;
                Other -> usage("unknown --transport ~s", [Other])
            end,
        scenario = flag(Flags, "scenario", ""),
        size = integer(Flags, "size", 64),
        metadata = integer(Flags, "metadata-size", 0),
        metadata_scope = flag(Flags, "metadata-scope", "call"),
        concurrency = integer(Flags, "concurrency", 1),
        connections = integer(Flags, "connections", 1),
        messages = integer(Flags, "messages", 100),
        rate = number(Flags, "rate", 100.0),
        pause = number(Flags, "pause", 1.0),
        duration = number(Flags, "duration", 5.0),
        warmup = number(Flags, "warmup", 1.0),
        payload =
            case flag(Flags, "payload", "repeat") of
                "repeat" -> repeat;
                "records" -> records;
                Other -> usage("unknown --payload ~s", [Other])
            end,
        compression = flag(Flags, "compression", "none"),
        validation = flag(Flags, "validation", "none"),
        client_validation =
            case flag(Flags, "client-validation", "off") of
                "off" -> false;
                "on" -> true;
                Other -> usage("unknown --client-validation ~s", [Other])
            end,
        slow_us = integer(Flags, "slow-us", 0),
        timeline_ms = integer(Flags, "timeline-ms", 0)
    },
    validate(Config),
    Config.

validate(#config{scenario = Scenario} = Config) ->
    lists:member(Scenario, ?SCENARIOS) orelse usage("unknown --scenario ~p", [Scenario]),
    case compression_scenarios(Config#config.compression) of
        unknown ->
            usage("unknown --compression ~p", [Config#config.compression]);
        all ->
            ok;
        Scenarios ->
            lists:member(Scenario, Scenarios) orelse
                usage("--compression ~s does not run the ~s scenario", [
                    Config#config.compression, Scenario
                ])
    end,
    uses_dictionary(Config) =:= maps:is_key("dictionary", Config#config.flags) orelse
        usage("--compression ~s and --dictionary go together", [Config#config.compression]),
    lists:member(Config#config.metadata_scope, ["call", "connection"]) orelse
        usage("unknown --metadata-scope ~p", [Config#config.metadata_scope]),
    lists:member(Config#config.validation, ["none", "standard", "cel"]) orelse
        usage("unknown --validation ~p", [Config#config.validation]),
    Config#config.validation =:= "none" orelse validated(Config) orelse
        usage("--validation ~s runs the validation scenarios only", [Config#config.validation]),
    not Config#config.client_validation orelse validated(Config) orelse
        usage("--client-validation on runs the validation scenarios only", []),
    live(Config) andalso Config#config.payload =/= repeat andalso
        usage("--payload records does not run the ~s scenario", [Scenario]),
    Checks = [
        {Config#config.size >= 0, "--size must not be negative"},
        {
            not live(Config) orelse Config#config.size =< ?MAX_FRAME_PAYLOAD,
            "--size must be at most 4194304 for the live scenarios"
        },
        {
            not video(Config) orelse Config#config.size * ?KEYFRAME_SCALE =< ?MAX_FRAME_PAYLOAD,
            io_lib:format(
                "--size must be at most ~b for the ~s scenario, whose keyframes are ~b times as large",
                [?MAX_FRAME_PAYLOAD div ?KEYFRAME_SCALE, Scenario, ?KEYFRAME_SCALE]
            )
        },
        {
            Config#config.metadata >= 0 andalso Config#config.metadata =< ?MAX_METADATA_SIZE,
            "--metadata-size must be between 0 and 8192"
        },
        {Config#config.concurrency >= 1, "--concurrency must be at least 1"},
        {
            Config#config.connections >= 1 andalso
                Config#config.connections =< Config#config.concurrency,
            "--connections must be between 1 and --concurrency"
        },
        {
            Config#config.messages >= 1 andalso Config#config.messages < 1 bsl 32,
            "--messages must be between 1 and 2^32-1"
        },
        {
            Config#config.rate > 0 andalso Config#config.rate =< 1.0e9,
            "--rate must be positive and at most 10^9"
        },
        {
            Config#config.pause >= 0 andalso Config#config.pause =< ?MAX_PAUSE,
            "--pause must be between 0 and 86400 seconds"
        },
        {Config#config.duration > 0, "--duration must be positive"},
        {Config#config.warmup >= 0, "--warmup must not be negative"},
        {Config#config.slow_us >= 0, "--slow-us must not be negative"},
        {Config#config.timeline_ms >= 0, "--timeline-ms must not be negative"}
    ],
    [usage(Message, []) || {false, Message} <- Checks],
    ok.

%% The scenarios each --compression mode runs. The stream modes call
%% CompressedEcho, whose streaming methods allow stream compression and whose
%% Unary allows compression without a dictionary.
compression_scenarios("none") -> all;
compression_scenarios("dictionary") -> ["unary", "client-stream", "bidi"];
compression_scenarios("stream") -> ["unary", "client-stream", "bidi"];
compression_scenarios("stream-zstd") -> ["unary", "client-stream", "bidi"];
compression_scenarios("stream-dictionary") -> ["unary", "client-stream", "bidi"];
compression_scenarios(_) -> unknown.

uses_dictionary(#config{compression = Mode}) ->
    Mode =:= "dictionary" orelse Mode =:= "stream-dictionary".

stream_compressed(#config{compression = Mode}) ->
    Mode =:= "stream" orelse Mode =:= "stream-zstd" orelse Mode =:= "stream-dictionary".

paced(#config{scenario = Scenario}) ->
    lists:member(Scenario, ["paced", "unreliable-paced", "paced-bulk", "paced-background"]).

%% The options of the bulk call that runs on every channel next to the
%% paced workers, or `none` for a scenario without one: paced-bulk leaves
%% it at the default priority, which the paced calls have too, and
%% paced-background makes it urgency 7, incremental.
bulk_options(#config{scenario = "paced-bulk"} = Config, Window) ->
    options(Config, Window);
bulk_options(#config{scenario = "paced-background"} = Config, Window) ->
    (options(Config, Window))#{priority => #{urgency => 7, incremental => true}};
bulk_options(#config{}, _Window) ->
    none.

%% Whether the scenario sends bursts separated by pauses.
burst(#config{scenario = Scenario}) ->
    Scenario =:= "burst-stream".

live(#config{scenario = Scenario} = Config) ->
    Scenario =:= "live" orelse Scenario =:= "live-droppable" orelse video(Config).

%% Whether the scenario is one of the live ones whose frames are video-shaped:
%% live-video, live-video-layers and live-video-urgent.
video(#config{scenario = "live-video" ++ _}) -> true;
video(#config{}) -> false.

%% The frames of a group of pictures of the video scenarios at `Rate` frames a
%% second: a keyframe a second, at least one.
video_gop(Rate) ->
    max(round(Rate), 1).

%% The mean payload of the scenario's messages: --size, but for the video
%% scenarios, whose keyframes are larger, the mean over a group of pictures.
mean_frame_size(#config{size = Size, rate = Rate} = Config) ->
    case video(Config) of
        true ->
            Gop = video_gop(Rate),
            Size * (Gop - 1 + ?KEYFRAME_SCALE) / Gop;
        false ->
            Size
    end.

-doc """
The request of the live scenarios' calls. The video scenarios ask for a
keyframe a second, `?KEYFRAME_SCALE` times as large as a delta frame:
live-video supersedes only the groups before each keyframe, live-video-layers
sheds layer 1 before each delta frame too, and live-video-urgent also sends
keyframes at urgency 0.
""".
-spec live_request(#config{}) -> map().
live_request(#config{size = Size, rate = Rate, scenario = Scenario} = Config) ->
    Request = #{size => Size, rate => Rate},
    case video(Config) of
        false ->
            Request;
        true ->
            Video = Request#{
                gop => video_gop(Rate),
                keyframe_size => Size * ?KEYFRAME_SCALE,
                shed =>
                    case Scenario of
                        "live-video" -> 'LIVE_SHED_KEYFRAMES';
                        _ -> 'LIVE_SHED_LAYERS'
                    end
            },
            case Scenario of
                "live-video-urgent" -> Video#{keyframe_urgency => 0};
                _ -> Video
            end
    end.

validated(#config{scenario = Scenario}) ->
    Scenario =:= "validation-unary" orelse Scenario =:= "validation-client-stream".

flag(Flags, Name, Default) ->
    maps:get(Name, Flags, Default).

integer(Flags, Name, Default) ->
    case Flags of
        #{Name := Value} ->
            try
                list_to_integer(Value)
            catch
                error:badarg -> usage("--~s: expected an integer, got ~p", [Name, Value])
            end;
        #{} ->
            Default
    end.

number(Flags, Name, Default) ->
    case Flags of
        #{Name := Value} ->
            case string:to_float(Value) of
                {Float, []} ->
                    Float;
                _ ->
                    try
                        float(list_to_integer(Value))
                    catch
                        error:badarg -> usage("--~s: expected a number, got ~p", [Name, Value])
                    end
            end;
        #{} ->
            Default
    end.

-spec usage(string(), list()) -> no_return().
usage(Format, Args) ->
    throw({usage, "bench: " ++ lists:flatten(io_lib:format(Format, Args))}).

%%% Running

%% One channel per --connections, each with its own connection, with the
%% bench-pad entry as its connection metadata under --metadata-scope
%% connection, with the validator that checks the requests of its calls under
%% --client-validation on, and without field compression under --compression
%% stream-zstd, which stream-compresses with zstd alone.
connect(#config{connections = Count, transport = Transport, flags = Flags} = Config) ->
    Pad =
        case Config of
            #config{metadata_scope = "connection", metadata = Size} when Size > 0 ->
                #{connection_metadata => pad(Size)};
            #config{} ->
                #{}
        end,
    Metadata =
        case Config#config.client_validation of
            true -> Pad#{validator => trevrpc_interop:validator()};
            false -> Pad
        end,
    Fields =
        case Config#config.compression of
            "stream-zstd" -> Metadata#{field_compression => false};
            _ -> Metadata
        end,
    %% The bulk call must share its connection with the paced calls.
    Opts =
        case Config#config.scenario of
            "paced-bulk" -> Fields#{max_quic_connections => 1};
            "paced-background" -> Fields#{max_quic_connections => 1};
            _ -> Fields
        end,
    connect(Count, Transport, Flags, Opts, []).

connect(0, _Transport, _Flags, _Opts, Channels) ->
    {ok, lists:reverse(Channels)};
connect(Count, Transport, Flags, Opts, Channels) ->
    case trevrpc_interop_client:connect(Flags, Transport, Opts) of
        {ok, Channel} ->
            connect(Count - 1, Transport, Flags, Opts, [Channel | Channels]);
        {error, _} = Error ->
            lists:foreach(fun trevrpc_channel:close/1, Channels),
            Error
    end.

%% The transport the channels connected over, which must be the one
%% --transport pins: the result reports it, rather than the transport the
%% channels are on when the run ends, which they may be reconnecting.
connected(#config{transport = Pinned}, Channels) ->
    connected_transport(Pinned, [trevrpc_channel:transport(Channel) || Channel <- Channels]).

%% The transport of channels on `Kinds`, given --transport `Pinned`: a
%% channel on none lost its connection before the run, which run.py retries
%% as a failed connect, and one on another transport fails the run.
connected_transport(Pinned, Kinds) ->
    Expected =
        case Pinned of
            quic -> quic;
            tcp -> qmux
        end,
    case lists:usort(Kinds) of
        [Expected] ->
            {ok, Expected};
        Distinct ->
            case lists:member(none, Distinct) of
                true ->
                    {error,
                        {unconnected,
                            "could not connect: a channel lost its connection before the run"}};
                false ->
                    {error,
                        {wrong_transport,
                            io_lib:format("--transport ~s connected over ~s", [
                                Pinned,
                                lists:join(" and ", [
                                    atom_to_list(Kind)
                                 || Kind <- Distinct, Kind =/= Expected
                                ])
                            ])}}
            end
    end.

measure(Config, Channels, Transport) ->
    %% The two clocks read together, so that the window's start by the wall
    %% clock is the monotonic start's offset from them.
    Now = erlang:monotonic_time(nanosecond),
    Wall = erlang:system_time(microsecond),
    Start = Now + round(Config#config.warmup * ?SECOND),
    End = Start + round(Config#config.duration * ?SECOND),
    Window = #window{
        start = Start,
        'end' = End,
        deadline = erlang:convert_time_unit(End, nanosecond, millisecond) + ?GRACE_MS,
        start_unix_us = Wall + (Start - Now) div 1000,
        slow_ns = Config#config.slow_us * 1000,
        bucket_ns = Config#config.timeline_ms * 1000000
    },
    Parent = self(),
    Count = length(Channels),
    Watcher = watch(Channels, Start, fun log/1),
    {Bulk, BulkReceived} =
        case bulk_options(Config, Window) of
            none ->
                {[], none};
            BulkOptions ->
                Received = counters:new(1, [write_concurrency]),
                {
                    [
                        spawn_link(fun() -> bulk(Channel, BulkOptions, Received) end)
                     || Channel <- Channels
                    ],
                    Received
                }
        end,
    Workers = [
        spawn_link(fun() ->
            Channel = lists:nth(1 + Index rem Count, Channels),
            Payload = trevrpc_interop_payload:new(
                Config#config.payload, Config#config.size, Index
            ),
            Parent ! {self(), work(Config, Channel, Payload, Window)}
        end)
     || Index <- lists:seq(0, Config#config.concurrency - 1)
    ],
    Tallies = [
        receive
            {Worker, Tally} -> Tally
        end
     || Worker <- Workers
    ],
    lists:foreach(
        fun(Pid) ->
            unlink(Pid),
            exit(Pid, kill)
        end,
        Bulk
    ),
    unwatch(Watcher),
    lists:foreach(fun log/1, failure_report(failures(Tallies))),
    with_bulk(summarize(Config, Window, Transport, Tallies), BulkReceived).

%% Adds to a result the responses the bulk calls received over the whole
%% run, warmup included, as `bulk_msgs`, so that a run whose bulk call never
%% moved fails in run.py instead of passing for paced.
with_bulk({ok, Result}, Received) when Received =/= none ->
    {ok, Result#{bulk_msgs => counters:get(Received, 1)}};
with_bulk(Summary, _Received) ->
    Summary.

%% Keeps one bulk call running on `Channel` until killed, reading its
%% responses as fast as they arrive and counting them in `Received`, and
%% opens another whenever one ends.
bulk(Channel, Options, Received) ->
    Request = #{
        message => binary:copy(<<"b">>, ?BULK_MESSAGE_SIZE), count => ?BULK_MESSAGES
    },
    Ended =
        case ?ECHO:server_stream(Channel, Request, Options) of
            {ok, Call} -> finish(Call, drain(Call, Received));
            Error -> Error
        end,
    case Ended of
        eof -> ok;
        _ -> timer:sleep(?ERROR_BACKOFF_MS)
    end,
    bulk(Channel, Options, Received).

drain(Call, Received) ->
    case trevrpc_client:recv(Call) of
        {ok, _Response} ->
            counters:add(Received, 1, 1),
            drain(Call, Received);
        {eof, _Trailers} ->
            eof;
        Other ->
            Other
    end.

%% Logs every change of the channels' states while the workers run, at its
%% time from the window's start (negative in the warmup), so that a run
%% whose connection was lost says when, and whether and over what the
%% channel came back. It only logs: a channel it cannot subscribe to is
%% left unwatched, and nothing it does fails the run. `Log` writes a line.
watch(Channels, Start, Log) ->
    Parent = self(),
    {Watcher, Monitor} = spawn_monitor(fun() ->
        Owner = monitor(process, Parent),
        Numbered = lists:zip(Channels, lists:seq(1, length(Channels))),
        Watched =
            #{
                Channel => {Number, subscribed}
             || {Channel, Number} <- Numbered, subscribed(Channel, Number, Log)
            },
        Parent ! {self(), watching},
        watching(Watched, Owner, Start, Log)
    end),
    receive
        {Watcher, watching} -> {Watcher, Monitor};
        {'DOWN', Monitor, process, Watcher, _Reason} -> none
    end.

subscribed(Channel, Number, Log) ->
    try trevrpc_channel:subscribe(Channel) of
        ok -> true
    catch
        exit:_ ->
            Log(io_lib:format("channel ~b: not watched: it did not answer", [Number])),
            false
    end.

%% The first state of each channel is the one it was in when subscribed,
%% logged only if it is not ready. The watcher ends with the process that
%% started it.
watching(Channels, Owner, Start, Log) ->
    receive
        {trevrpc_channel, Channel, State} when is_map_key(Channel, Channels) ->
            {Number, Last} = map_get(Channel, Channels),
            case {Last, State} of
                {subscribed, {ready, _}} -> ok;
                {Same, Same} -> ok;
                _ -> Log(state_line(Channel, Number, State, Start))
            end,
            watching(Channels#{Channel := {Number, State}}, Owner, Start, Log);
        {stop, From} ->
            From ! {self(), stopped};
        {'DOWN', Owner, process, _Pid, _Reason} ->
            ok
    end.

%% A ready channel's transport is read when its state is logged, so after a
%% quick reconnect it may be the next generation's, or `unknown` if the
%% channel does not answer.
state_line(Channel, Number, State, Start) ->
    At = (erlang:monotonic_time(nanosecond) - Start) / ?SECOND,
    Description =
        case State of
            {ready, Generation} ->
                Transport =
                    try
                        trevrpc_channel:transport(Channel)
                    catch
                        exit:_ -> unknown
                    end,
                io_lib:format("ready over ~s (generation ~b)", [Transport, Generation]);
            connecting ->
                "lost its connection, reconnecting";
            closed ->
                "closed"
        end,
    io_lib:format("channel ~b at ~.3f s: ~s", [Number, At, Description]).

unwatch(none) ->
    ok;
unwatch({Watcher, Monitor}) ->
    Watcher ! {stop, self()},
    receive
        {Watcher, stopped} -> demonitor(Monitor, [flush]);
        {'DOWN', Monitor, process, Watcher, _Reason} -> ok
    end,
    ok.

%% Writes a line of the client's log to stderr.
log(Line) ->
    io:put_chars(standard_error, ["bench: ", Line, $\n]).

%% The lines that say how many operations failed, and the most frequent
%% reasons, from failures/1.
failure_report([]) ->
    [];
failure_report(Failures) ->
    Total = lists:sum([Count || {_Reason, Count} <- Failures]),
    [
        io_lib:format("~b operations failed:", [Total])
        | [
            io_lib:format("  ~b x ~ts", [Count, Reason])
         || {Reason, Count} <- lists:sublist(Failures, ?FAILURE_BREAKDOWN_LEN)
        ]
    ].

%% The failures of every worker counted by reason, most frequent first.
failures(Tallies) ->
    Totals = lists:foldl(
        fun(#tally{failures = Failures}, Sum) ->
            maps:fold(
                fun(Reason, Count, Acc) ->
                    maps:update_with(Reason, fun(Total) -> Total + Count end, Count, Acc)
                end,
                Sum,
                Failures
            )
        end,
        #{},
        Tallies
    ),
    [{Reason, Count} || {_, Reason, Count} <- lists:sort([{-C, R, C} || R := C <- Totals])].

%% What one worker runs and measures.
work(Config, Channel, Payload, Window) ->
    case {paced(Config), live(Config), burst(Config)} of
        {true, false, false} ->
            paced(Config, Channel, Payload, Window);
        {false, true, false} ->
            live(Config, Channel, Window);
        {false, false, true} ->
            bursts(Config, Channel, Payload, Window);
        {false, false, false} ->
            loop(
                operation(Config, Channel, Window), init(Config, Payload), Window, #tally{}, clock()
            )
    end.

%% The monotonic time in nanoseconds (`now`) and a sleep in milliseconds
%% (`sleep`), which the loops read time and wait with, so that tests can
%% run them on a made-up clock.
clock() ->
    #{now => fun() -> erlang:monotonic_time(nanosecond) end, sleep => fun timer:sleep/1}.

%% A worker's state between operations: its payload, the fixed message of
%% the unreliable scenarios, and the Bidi call it keeps open.
init(#config{scenario = "unreliable-" ++ _}, Payload) ->
    {Message, Next} = trevrpc_interop_payload:next(Payload),
    #{payload => Next, message => Message, call => undefined};
init(_Config, Payload) ->
    #{payload => Payload, call => undefined}.

%% Runs the operation back to back until the window ends. An operation counts
%% when it finishes inside the window, whenever it started; the messages of
%% one that succeeds count when they moved inside it, whenever it finished.
%% `Clock` reads the monotonic time in nanoseconds (`now`) and sleeps for
%% milliseconds (`sleep`).
loop(Operation, State, #window{start = Start, 'end' = End} = Window, Tally, Clock) ->
    #{now := Now, sleep := Sleep} = Clock,
    Began = Now(),
    case Began >= End of
        true ->
            close(State),
            Tally;
        false ->
            Result = Operation(State),
            Finished = Now(),
            Inside = Finished >= Start andalso Finished < End,
            case Result of
                {ok, Messages, Lost, Moments, Next} ->
                    Finishing =
                        case Inside of
                            true ->
                                Latency = Finished - Began,
                                slow(Window, Latency, Tally#tally{
                                    latencies = [Latency | Tally#tally.latencies],
                                    lost = Tally#tally.lost + Lost
                                });
                            false ->
                                Tally
                        end,
                    Moved =
                        case Moments of
                            [] when Inside ->
                                timeline(Window, Finished, Messages, Finishing#tally{
                                    messages = Finishing#tally.messages + Messages
                                });
                            [] ->
                                Finishing;
                            _ ->
                                moved(Window, Moments, Finishing)
                        end,
                    loop(Operation, Next, Window, Moved, Clock);
                {error, Reason, Next} ->
                    Sleep(?ERROR_BACKOFF_MS),
                    Failed =
                        case Inside of
                            true -> failed(Reason, Tally);
                            false -> Tally
                        end,
                    loop(Operation, Next, Window, Failed, Clock)
            end
    end.

%% Counts the messages that moved at `Moments` inside the window.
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

%% Counts a counted latency that exceeds --slow-us.
slow(#window{slow_ns = Limit}, Latency, #tally{slow = Slow} = Tally) when
    Latency > Limit, Limit > 0
->
    Tally#tally{slow = Slow + 1};
slow(#window{}, _Latency, #tally{} = Tally) ->
    Tally.

%% Counts `Messages` delivered at `At` in its bucket of the timeline, if the
%% timeline is on and `At` is inside the window.
timeline(
    #window{start = Start, 'end' = End, bucket_ns = Bucket},
    At,
    Messages,
    #tally{timeline = Timeline} = Tally
) when Bucket > 0, At >= Start, At < End, Messages > 0 ->
    Index = (At - Start) div Bucket,
    Tally#tally{timeline = Timeline#{Index => maps:get(Index, Timeline, 0) + Messages}};
timeline(#window{}, _At, _Messages, #tally{} = Tally) ->
    Tally.

close(#{call := undefined}) -> ok;
close(#{call := Call}) -> trevrpc_client:cancel(Call).

%% The options every call carries: the deadline that ends what is left
%% after the window, and the bench-pad entry, unless the channel carries it
%% as connection metadata.
options(#config{metadata = 0}, #window{deadline = Deadline}) ->
    #{deadline => Deadline};
options(#config{metadata_scope = "connection"}, #window{deadline = Deadline}) ->
    #{deadline => Deadline};
options(#config{metadata = Size}, #window{deadline = Deadline}) ->
    #{deadline => Deadline, metadata => pad(Size)}.

pad(Size) ->
    #{?BENCH_PAD => binary:copy(<<"x">>, Size)}.

%% The operation of each scenario of bench/README.md: a function of the
%% worker's state that returns the application messages it carried and lost,
%% when each moved, and the next state, or why it failed (see failure/1) and
%% the next state. A stream notes the monotonic time of
%% each message it carried one by one: a response when it was received, a
%% request when its send returned. An operation that carries one message, or
%% learns how many it delivered only when it ends, notes none, and its
%% messages move when it finishes.
operation(#config{scenario = "unary"} = Config, Channel, Window) ->
    Service = service(Config),
    unary(fun Service:unary/3, fun echo_request/1, Config, Channel, Window);
operation(#config{scenario = "validation-unary"} = Config, Channel, Window) ->
    {Unary, _ClientStream} = validation_methods(Config),
    unary(Unary, fun bench_request/1, Config, Channel, Window);
operation(#config{scenario = "server-stream", messages = Count} = Config, Channel, Window) ->
    Options = options(Config, Window),
    fun(#{payload := Payload} = State) ->
        {Message, Next} = trevrpc_interop_payload:next(Payload),
        Request = #{message => Message, count => Count},
        case ?ECHO:server_stream(Channel, Request, Options) of
            {ok, Call} ->
                Received = finish(Call, receive_all(Call, byte_size(Message), 0, [])),
                case Received of
                    {ok, Count, Moments, _Trailers} ->
                        {ok, Count, 0, Moments, State#{payload := Next}};
                    {ok, Short, _Moments, _Trailers} ->
                        {error, responses(Short, Count), State#{payload := Next}};
                    Other ->
                        {error, failure(Other), State#{payload := Next}}
                end;
            Error ->
                {error, failure(Error), State#{payload := Next}}
        end
    end;
operation(#config{scenario = "client-stream"} = Config, Channel, Window) ->
    Service = service(Config),
    client_stream(fun Service:client_stream/2, fun echo_request/1, Config, Channel, Window);
operation(#config{scenario = "validation-client-stream"} = Config, Channel, Window) ->
    {_Unary, ClientStream} = validation_methods(Config),
    client_stream(ClientStream, fun bench_request/1, Config, Channel, Window);
operation(#config{scenario = "bidi"} = Config, Channel, Window) ->
    Service = service(Config),
    Options = options(Config, Window),
    fun(#{payload := Payload, call := Open} = State) ->
        {Message, Next} = trevrpc_interop_payload:next(Payload),
        Sent = byte_size(Message),
        maybe
            {ok, Call} ?=
                case Open of
                    undefined -> Service:bidi(Channel, Options);
                    _ -> {ok, Open}
                end,
            ok ?= trevrpc_client:send(Call, #{message => Message}),
            {ok, #{message := <<_:Sent/binary>>}} ?= trevrpc_client:recv(Call),
            {ok, 1, 0, [], State#{payload := Next, call := Call}}
        else
            Other ->
                close(State),
                {error, failure(Other), State#{payload := Next, call := undefined}}
        end
    end;
operation(
    #config{scenario = "unreliable-server-stream", messages = Count} = Config, Channel, Window
) ->
    Options = options(Config, Window),
    fun(#{message := Message} = State) ->
        Result =
            case ?UNRELIABLE_ECHO:bidi(Channel, Options) of
                {ok, Call} ->
                    finish(
                        Call,
                        maybe
                            ok ?= trevrpc_client:send(Call, #{message => Message, count => Count}),
                            ok ?= trevrpc_client:close_send(Call),
                            receive_all(Call, byte_size(Message), 0, [])
                        end
                    );
                Error ->
                    Error
            end,
        case Result of
            {ok, Received, Moments, _Trailers} when Received =< Count ->
                {ok, Received, Count - Received, Moments, State};
            {ok, Received, _Moments, _Trailers} ->
                {error, responses(Received, Count), State};
            Other ->
                {error, failure(Other), State}
        end
    end;
operation(
    #config{scenario = "unreliable-client-stream", messages = Count} = Config, Channel, Window
) ->
    Options = options(Config, Window),
    fun(#{message := Message} = State) ->
        Result =
            case ?UNRELIABLE_ECHO:bidi(Channel, Options) of
                {ok, Call} ->
                    finish(
                        Call,
                        maybe
                            ok ?= send_n(Call, #{message => Message}, Count),
                            ok ?= trevrpc_client:close_send(Call),
                            {ok, 0, [], Trailers} ?= receive_all(Call, byte_size(Message), 0, []),
                            received(Trailers)
                        end
                    );
                Error ->
                    Error
            end,
        case Result of
            {ok, Received} when is_integer(Received), Received =< Count ->
                {ok, Received, Count - Received, [], State};
            {ok, Received} when is_integer(Received) ->
                {error, received_count(Received, Count), State};
            {ok, Responses, _Moments, _Trailers} ->
                {error, responses(Responses, 0), State};
            Other ->
                {error, failure(Other), State}
        end
    end.

%% A unary operation: `Unary` called with the request `Request` makes of
%% each payload, whose message comes back.
unary(Unary, Request, Config, Channel, Window) ->
    Options = options(Config, Window),
    fun(#{payload := Payload} = State) ->
        {Message, Next} = trevrpc_interop_payload:next(Payload),
        Sent = byte_size(Message),
        case Unary(Channel, Request(Message), Options) of
            {ok, #{message := <<_:Sent/binary>>}, _} -> {ok, 1, 0, [], State#{payload := Next}};
            {ok, Reply, _} -> {error, failure({ok, Reply}), State#{payload := Next}};
            Error -> {error, failure(Error), State#{payload := Next}}
        end
    end.

%% A client-streaming operation: a call that `Open` opens sends `messages`
%% requests that `Request` makes of the payloads, whose messages come back
%% concatenated, with their count.
client_stream(Open, Request, #config{messages = Count} = Config, Channel, Window) ->
    Options = options(Config, Window),
    fun(#{payload := Payload} = State) ->
        case Open(Channel, Options) of
            {ok, Call} ->
                {Sent, Moments, Next} = send_payloads(Call, Request, Payload, Count, 0, []),
                Result = finish(
                    Call,
                    case Sent of
                        {error, _} -> Sent;
                        _ -> trevrpc_client:close_and_recv(Call)
                    end
                ),
                case Result of
                    {ok, #{index := Count, message := Echo}} when byte_size(Echo) =:= Sent ->
                        {ok, Count, 0, Moments, State#{payload := Next}};
                    _ ->
                        {error, failure(Result), State#{payload := Next}}
                end;
            Error ->
                {error, failure(Error), State}
        end
    end.

echo_request(Message) -> #{message => Message}.

%% The request the validation scenarios send, as bench/README.md has it:
%% values that keep every rule of StandardBenchRequest and CelBenchRequest,
%% and the payload in `message`, as the Go and Rust clients send it. The
%% three request types have the same encoding.
bench_request(Message) ->
    #{
        request_id => <<"0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20">>,
        email => <<"alice@example.com">>,
        region => <<"eu-west-1">>,
        quantity => 3,
        tags => [<<"checkout">>, <<"mobile">>, <<"beta">>],
        start_ms => 1790000000000,
        end_ms => 1790000060000,
        message => Message
    }.

%% The ValidationBench methods of --validation: those whose request type
%% carries its rules.
validation_methods(#config{validation = "none"}) ->
    {fun ?VALIDATION_BENCH:unary/3, fun ?VALIDATION_BENCH:client_stream/2};
validation_methods(#config{validation = "standard"}) ->
    {fun ?VALIDATION_BENCH:standard_unary/3, fun ?VALIDATION_BENCH:standard_client_stream/2};
validation_methods(#config{validation = "cel"}) ->
    {fun ?VALIDATION_BENCH:cel_unary/3, fun ?VALIDATION_BENCH:cel_client_stream/2}.

%% --client-validation as the result echoes it.
client_validation(#config{client_validation = true}) -> <<"on">>;
client_validation(#config{client_validation = false}) -> <<"off">>.

%% The service whose calls the compression mode uses.
service(Config) ->
    case stream_compressed(Config) of
        true -> ?COMPRESSED_ECHO;
        false -> ?ECHO
    end.

%% Counts an operation that failed with `Reason`.
failed(Reason, #tally{errors = Errors, failures = Failures} = Tally) ->
    Tally#tally{
        errors = Errors + 1,
        failures = maps:update_with(Reason, fun(Count) -> Count + 1 end, 1, Failures)
    }.

%% What a failed operation failed with, as the failure breakdown counts it:
%% a status by its code and message, a response that is not the echo by its
%% size, and anything else by its shape, never by what a message carried.
failure({error, Reason}) when is_binary(Reason) ->
    Reason;
failure({_, #{code := Code} = Status}) ->
    iolist_to_binary(io_lib:format("~s: ~ts", [Code, maps:get(message, Status, <<>>)]));
failure({eof, _Trailers}) ->
    <<"the call ended before its responses">>;
failure({ok, #{message := Message}}) when is_binary(Message) ->
    iolist_to_binary(
        io_lib:format("a response of ~b bytes that is not the echo", [byte_size(Message)])
    );
failure({ok, _Response}) ->
    <<"a response that is not the echo">>;
failure(Other) ->
    iolist_to_binary(io_lib:format("~0tP", [Other, 6])).

%% A stream of `Received` responses where `Expected` were due.
responses(Received, Expected) ->
    iolist_to_binary(io_lib:format("~b responses, expected ~b", [Received, Expected])).

%% A server that says it received more requests than were sent.
received_count(Received, Sent) ->
    iolist_to_binary(io_lib:format("the server received ~b of ~b requests", [Received, Sent])).

%% Cancels the call unless it already ended, and returns `Result`.
finish(Call, Result) ->
    trevrpc_client:cancel(Call),
    Result.

%% Reads responses of `Size` bytes until the call ends, noting when each
%% arrived.
receive_all(Call, Size, Received, Moments) ->
    case trevrpc_client:recv(Call) of
        {ok, #{message := <<_:Size/binary>>}} ->
            At = erlang:monotonic_time(nanosecond),
            receive_all(Call, Size, Received + 1, [At | Moments]);
        {eof, Trailers} ->
            {ok, Received, Moments, Trailers};
        Other ->
            Other
    end.

%% Sends `Count` requests, each with the payload's next message, noting when
%% each send returned, and returns how many bytes they carried, or the
%% failed send's error.
send_payloads(_Call, _Request, Payload, 0, Sent, Moments) ->
    {Sent, Moments, Payload};
send_payloads(Call, Request, Payload, Count, Sent, Moments) ->
    {Message, Next} = trevrpc_interop_payload:next(Payload),
    case trevrpc_client:send(Call, Request(Message)) of
        ok ->
            At = erlang:monotonic_time(nanosecond),
            send_payloads(
                Call, Request, Next, Count - 1, Sent + byte_size(Message), [At | Moments]
            );
        {_, Status} ->
            {{error, Status}, Moments, Next}
    end.

send_n(_Call, _Request, 0) ->
    ok;
send_n(Call, Request, Count) ->
    case trevrpc_client:send(Call, Request) of
        ok -> send_n(Call, Request, Count - 1);
        Error -> Error
    end.

%% How many requests the server received, from the status's trailing
%% metadata.
received(#{?RECEIVED := Value}) ->
    try binary_to_integer(Value) of
        Count when Count >= 0 -> {ok, Count};
        _ -> {error, <<"a negative ", ?RECEIVED/binary, " count">>}
    catch
        error:badarg -> {error, <<"an ", ?RECEIVED/binary, " count that is not a number">>}
    end;
received(#{}) ->
    {error, <<"no ", ?RECEIVED/binary, " count in the trailers">>}.

%%% The burst-stream scenario

%% A burst worker keeps one Echo.Bidi stream open, opened outside the timed
%% bursts, and asks for a burst of `messages` echoes with one request,
%% `{message, count}`, reads them, then leaves the stream idle for --pause
%% before the next request.
bursts(Config, Channel, Payload, Window) ->
    Options = options(Config, Window),
    Open = fun
        (#{call := undefined} = State) ->
            case ?ECHO:bidi(Channel, Options) of
                {ok, Call} -> {ok, State#{call := Call, sent := 0}};
                Error -> {error, failure(Error), State}
            end;
        (State) ->
            {ok, State}
    end,
    burst_loop(
        #{open => Open, burst => burst_operation(Config#config.messages), close => fun close/1},
        round(Config#config.pause * ?SECOND),
        #{payload => Payload, call => undefined, sent => 0},
        Window,
        #tally{},
        clock(),
        true
    ).

%% Runs bursts, each after a pause of `Pause` nanoseconds that a window's end
%% cuts short, until one would begin after the window.
%%
%% `Ops` has three operations on the worker's state: `open` makes sure its
%% stream is open, returning the state or why it could not (see failure/1),
%% `close` ends its stream, if it has one, and `burst` sends a request on it and reads the echoes, returning when
%% each arrived, or why it failed, in the state with no stream open. A burst
%% is one operation, from its request to its last echo, counted when it
%% finishes inside the window. Its echoes count as messages when they arrive
%% inside it, and each has a latency from the request to its arrival. The part of
%% each successful burst inside the window adds to the worker's busy time,
%% the only time that counts towards msgs_per_sec. A failed burst, or a
%% stream that did not open, counts one error if it ended inside the window,
%% and its messages do not count.
burst_loop(Ops, Pause, State, #window{'end' = End} = Window, Tally, Clock, First) ->
    #{now := Now, sleep := Sleep} = Clock,
    #{open := Open, close := Close} = Ops,
    First orelse sleep_until(Clock, min(Now() + Pause, End)),
    case Open(State) of
        {ok, Opened} ->
            burst_run(Ops, Pause, Opened, Window, Tally, Clock);
        {error, Reason, Next} ->
            At = Now(),
            Failed =
                case At >= Window#window.start andalso At < End of
                    true -> failed(Reason, Tally);
                    false -> Tally
                end,
            case Now() >= End of
                true ->
                    Close(Next),
                    Failed;
                false ->
                    Sleep(?ERROR_BACKOFF_MS),
                    burst_loop(Ops, Pause, Next, Window, Failed, Clock, false)
            end
    end.

burst_run(Ops, Pause, State, #window{start = Start, 'end' = End} = Window, Tally, Clock) ->
    #{now := Now, sleep := Sleep} = Clock,
    #{burst := Burst, close := Close} = Ops,
    Began = Now(),
    case Began >= End of
        true ->
            Close(State),
            Tally;
        false ->
            Result = Burst(State),
            Finished = Now(),
            Inside = Finished >= Start andalso Finished < End,
            case Result of
                {ok, Moments, Next} ->
                    Busy = max(min(Finished, End) - max(Began, Start), 0),
                    Moved = moved(Window, Moments, Tally#tally{busy = Tally#tally.busy + Busy}),
                    Counted =
                        case Inside of
                            true ->
                                lists:foldl(
                                    fun(At, Acc) ->
                                        Latency = At - Began,
                                        slow(Window, Latency, Acc#tally{
                                            latencies = [Latency | Acc#tally.latencies]
                                        })
                                    end,
                                    Moved#tally{operations = Moved#tally.operations + 1},
                                    Moments
                                );
                            false ->
                                Moved
                        end,
                    burst_loop(Ops, Pause, Next, Window, Counted, Clock, false);
                {error, Reason, Next} ->
                    Failed =
                        case Inside of
                            true -> failed(Reason, Tally);
                            false -> Tally
                        end,
                    Sleep(?ERROR_BACKOFF_MS),
                    burst_loop(Ops, Pause, Next, Window, Failed, Clock, false)
            end
    end.

%% Sleeps until the monotonic time `Until`, if it is after now.
sleep_until(#{now := Now, sleep := Sleep}, Until) ->
    case Until - Now() of
        Left when Left > 0 -> Sleep((Left + 999999) div 1000000);
        _ -> ok
    end.

%% The burst of `Count` echoes on the open stream of the state: the request
%% is the number `sent` on the stream, and its echoes must carry that index
%% and the size of its message. A stream that failed is cancelled, and the
%% state has none.
burst_operation(Count) ->
    fun(#{payload := Payload, call := Call, sent := Sent} = State) ->
        {Message, Next} = trevrpc_interop_payload:next(Payload),
        Result =
            case trevrpc_client:send(Call, #{message => Message, count => Count}) of
                ok -> burst_receive(Call, Count, byte_size(Message), Sent, []);
                Error -> {error, failure(Error)}
            end,
        case Result of
            {ok, Moments} ->
                {ok, Moments, State#{payload := Next, sent := Sent + 1}};
            {error, Reason} ->
                close(State),
                {error, Reason, State#{payload := Next, call := undefined}}
        end
    end.

%% Reads `Left` echoes of the request number `Index`, of `Size` bytes, noting
%% when each arrived. The stream ending inside the burst is a failure.
burst_receive(_Call, 0, _Size, _Index, Moments) ->
    {ok, Moments};
burst_receive(Call, Left, Size, Index, Moments) ->
    case trevrpc_client:recv(Call) of
        {ok, #{message := <<_:Size/binary>>, index := Index}} ->
            At = erlang:monotonic_time(nanosecond),
            burst_receive(Call, Left - 1, Size, Index, [At | Moments]);
        {ok, #{}} ->
            {error, <<"an echo of another request or of another size">>};
        Other ->
            {error, failure(Other)}
    end.

%%% Paced scenarios

%% A paced worker keeps one Bidi stream open, on UnreliableEcho, whose
%% messages may travel as datagrams, for unreliable-paced, and on Echo for
%% the other paced scenarios. It sends a request asking for one echo every interval,
%% from the start of the warmup until PACED_DEADLINE after the window, and
%% reads the echoes in between. Each message scheduled inside the window is
%% one operation: delivered, with the time from its send to its echo, if the
%% echo arrives within PACED_DEADLINE of the send, and lost otherwise.
paced(Config, Channel, Payload, #window{'end' = End} = Window) ->
    Interval = max(1, trunc(?SECOND / Config#config.rate)),
    Base = erlang:monotonic_time(nanosecond),
    Total = (End + ?PACED_DEADLINE - Base) div Interval + 1,
    Schedule = #{base => Base, interval => Interval, total => Total},
    Open =
        case Config#config.scenario of
            "unreliable-paced" -> fun(Options) -> ?UNRELIABLE_ECHO:bidi(Channel, Options) end;
            _ -> fun(Options) -> ?ECHO:bidi(Channel, Options) end
        end,
    {Sent, Echoed, Failed} = paced_streams(
        Open, options(Config, Window), Schedule, Window, Payload, 0, #{}, #{}, #tally{}
    ),
    paced_tally(Window, Schedule, Sent, Echoed, Failed).

%% A paced worker's tally, from when each message was sent and when its
%% first echo arrived, on top of `Failed`, which counts its failed streams.
paced_tally(
    #window{start = Start, 'end' = End} = Window,
    #{base := Base, interval := Interval, total := Total},
    Sent,
    Echoed,
    Failed
) ->
    lists:foldl(
        fun(Index, Tally) ->
            Scheduled = Base + Index * Interval,
            Delivered =
                case {Sent, Echoed} of
                    {#{Index := At}, #{Index := Arrived}} when
                        Arrived - At =< ?PACED_DEADLINE
                    ->
                        {ok, Arrived - At, Arrived};
                    _ ->
                        lost
                end,
            %% The timeline counts every message delivered in time at its
            %% echo's arrival, scheduled inside the window or not.
            Timed =
                case Delivered of
                    {ok, _, Arrival} -> timeline(Window, Arrival, 1, Tally);
                    lost -> Tally
                end,
            case Scheduled >= Start andalso Scheduled < End of
                false ->
                    Timed;
                true when Delivered =:= lost ->
                    Timed#tally{lost = Timed#tally.lost + 1};
                true ->
                    {ok, Rtt, _} = Delivered,
                    slow(Window, Rtt, Timed#tally{
                        latencies = [Rtt | Timed#tally.latencies],
                        messages = Timed#tally.messages + 1
                    })
            end
        end,
        Failed,
        lists:seq(0, Total - 1)
    ).

%% Opens streams until every scheduled message was sent: after a failure,
%% the messages whose time passed while the stream was down are lost, not
%% sent late. `Sent` and `Echoed` map each message's number to when it was
%% sent and when its first echo arrived; `Failed` counts the streams that
%% failed inside the window.
paced_streams(
    _Open, _Options, #{total := Total}, _Window, _Payload, Next, Sent, Echoed, Failed
) when
    Next >= Total
->
    {Sent, Echoed, Failed};
paced_streams(Open, Options, Schedule, Window, Payload, Next, Sent, Echoed, Failed) ->
    case Open(Options) of
        {ok, Call} ->
            case paced_stream(Call, Schedule, Payload, Next, Sent, Echoed) of
                {ok, Sent1, Echoed1} ->
                    {Sent1, Echoed1, Failed};
                {error, Reason, Payload1, Next1, Sent1, Echoed1} ->
                    trevrpc_client:cancel(Call),
                    paced_failed(
                        Open,
                        Options,
                        Schedule,
                        Window,
                        {Reason, Payload1, Next1},
                        Sent1,
                        Echoed1,
                        Failed
                    )
            end;
        Error ->
            paced_failed(
                Open,
                Options,
                Schedule,
                Window,
                {failure(Error), Payload, Next},
                Sent,
                Echoed,
                Failed
            )
    end.

paced_failed(Open, Options, Schedule, Window, {Reason, Payload, Next}, Sent, Echoed, Failed) ->
    #{base := Base, interval := Interval} = Schedule,
    #window{start = Start, 'end' = End} = Window,
    Now = erlang:monotonic_time(nanosecond),
    Counted =
        case Now >= Start andalso Now =< End of
            true -> failed(Reason, Failed);
            false -> Failed
        end,
    timer:sleep(?ERROR_BACKOFF_MS),
    Resume = max(Next, (erlang:monotonic_time(nanosecond) - Base) div Interval + 1),
    paced_streams(Open, Options, Schedule, Window, Payload, Resume, Sent, Echoed, Counted).

%% Sends the messages from `Next` on, each at its time, reading echoes while
%% it waits, then closes the request side and reads the rest.
paced_stream(Call, #{total := Total}, _Payload, Next, Sent, Echoed) when Next >= Total ->
    case trevrpc_client:close_send(Call) of
        ok -> paced_drain(Call, Total, Sent, Echoed);
        Error -> {error, failure(Error), undefined, Next, Sent, Echoed}
    end;
paced_stream(Call, Schedule, Payload, Next, Sent, Echoed) ->
    #{base := Base, interval := Interval} = Schedule,
    Now = erlang:monotonic_time(nanosecond),
    Due = Base + Next * Interval,
    case Now >= Due of
        true ->
            %% The echoes that already arrived first, so that a worker that
            %% fell behind its schedule, and sends without waiting, still
            %% reads them as they come, as the other runtimes' workers do on
            %% a receiver of their own.
            case paced_arrived(Call, Sent, Echoed) of
                {ok, Echoed1} ->
                    {Message, Payload1} = trevrpc_interop_payload:next(Payload),
                    Request = #{message => paced_message(Next, Message), count => 1},
                    At = erlang:monotonic_time(nanosecond),
                    case trevrpc_client:send(Call, Request) of
                        ok ->
                            paced_stream(
                                Call, Schedule, Payload1, Next + 1, Sent#{Next => At}, Echoed1
                            );
                        Error ->
                            {error, failure(Error), Payload1, Next + 1, Sent#{Next => At}, Echoed1}
                    end;
                {error, Reason, Echoed1} ->
                    {error, Reason, Payload, Next, Sent, Echoed1}
            end;
        false ->
            %% Rounded up, so that the worker waits instead of spinning
            %% through the last fraction of a millisecond: a send that goes
            %% a little late is timed from when it went.
            Wait = (Due - Now + 999999) div 1000000,
            case trevrpc_client:recv(Call, Wait) of
                timeout ->
                    paced_stream(Call, Schedule, Payload, Next, Sent, Echoed);
                {ok, #{message := Echo}} ->
                    case echoed(Echo, Sent, Echoed) of
                        {ok, Echoed1} ->
                            paced_stream(Call, Schedule, Payload, Next, Sent, Echoed1);
                        {error, Reason} ->
                            {error, Reason, Payload, Next, Sent, Echoed}
                    end;
                Ended ->
                    {error, failure(Ended), Payload, Next, Sent, Echoed}
            end
    end.

%% Records the echoes that already arrived, without waiting for more.
paced_arrived(Call, Sent, Echoed) ->
    case trevrpc_client:recv(Call, 0) of
        timeout ->
            {ok, Echoed};
        {ok, #{message := Echo}} ->
            case echoed(Echo, Sent, Echoed) of
                {ok, Echoed1} -> paced_arrived(Call, Sent, Echoed1);
                {error, Reason} -> {error, Reason, Echoed}
            end;
        Ended ->
            {error, failure(Ended), Echoed}
    end.

paced_drain(Call, Next, Sent, Echoed) ->
    case trevrpc_client:recv(Call) of
        {ok, #{message := Echo}} ->
            case echoed(Echo, Sent, Echoed) of
                {ok, Echoed1} -> paced_drain(Call, Next, Sent, Echoed1);
                {error, Reason} -> {error, Reason, undefined, Next, Sent, Echoed}
            end;
        {eof, _Trailers} ->
            {ok, Sent, Echoed};
        Error ->
            {error, failure(Error), undefined, Next, Sent, Echoed}
    end.

%% Records when the echo of the message it carries arrived, unless an echo
%% of it already did.
echoed(Echo, Sent, Echoed) ->
    Arrived = erlang:monotonic_time(nanosecond),
    case paced_sequence(Echo) of
        {ok, Sequence} when is_map_key(Sequence, Echoed) -> {ok, Echoed};
        {ok, Sequence} when is_map_key(Sequence, Sent) -> {ok, Echoed#{Sequence => Arrived}};
        _ -> {error, <<"an echo of no message sent">>}
    end.

%% The request message of paced message number `Sequence`: the number in
%% decimal and a space in place of the start of the payload.
paced_message(Sequence, Payload) ->
    Prefix = <<(integer_to_binary(Sequence))/binary, " ">>,
    case Payload of
        <<_:(byte_size(Prefix))/binary, Rest/binary>> -> <<Prefix/binary, Rest/binary>>;
        _ -> Prefix
    end.

paced_sequence(Echo) ->
    case binary:split(Echo, <<" ">>) of
        [Digits, _] ->
            try binary_to_integer(Digits) of
                Sequence when Sequence >= 0 -> {ok, Sequence};
                _ -> error
            catch
                error:badarg -> error
            end;
        _ ->
            error
    end.

%%% Live scenarios

%% A live worker makes one call of LiveBench for the whole run, from the
%% start of the warmup until LIVE_GRACE after the end of the window, so that
%% the frames due at the end of the window can still arrive, and reads its
%% frames, then cancels it. A call that fails counts an error if it
%% did so inside the window, and a new one replaces it. Afterwards the
%% arrivals become the staleness of the newest frame at every millisecond of
%% the window (the worker's latencies), the frames that arrived inside the
%% window (its messages) and the frames due inside it that never did (its
%% lost); see trevrpc_interop_live:analyze/4.
live(#config{} = Config, Channel, Window) ->
    Open =
        case Config#config.scenario of
            "live" -> fun ?LIVE_BENCH:frames/3;
            _ -> fun ?LIVE_BENCH:droppable_frames/3
        end,
    Request = live_request(Config),
    {Calls, Failed} = live_calls(
        Open, Channel, Request, options(Config, Window), Window, [], #tally{}
    ),
    live_tally(Config, Window, Calls, Failed).

live_calls(Open, Channel, Request, Options, #window{'end' = End} = Window, Calls, Failed) ->
    case erlang:monotonic_time(nanosecond) >= End + ?LIVE_GRACE of
        true ->
            {lists:reverse(Calls), Failed};
        false ->
            StartedUs = erlang:system_time(microsecond),
            case Open(Channel, Request, Options) of
                {ok, Call} ->
                    case live_receive(Call, Request, End + ?LIVE_GRACE, []) of
                        {stopped, Arrivals} ->
                            trevrpc_client:cancel(Call),
                            Ended = #{
                                started_us => StartedUs,
                                ended_us => undefined,
                                arrivals => lists:reverse(Arrivals)
                            },
                            {lists:reverse([Ended | Calls]), Failed};
                        {failed, Reason, Arrivals} ->
                            trevrpc_client:cancel(Call),
                            Ended = #{
                                started_us => StartedUs,
                                ended_us => erlang:system_time(microsecond),
                                arrivals => lists:reverse(Arrivals)
                            },
                            live_failed(
                                Open,
                                Channel,
                                Request,
                                Options,
                                Window,
                                [Ended | Calls],
                                Failed,
                                Reason
                            )
                    end;
                Error ->
                    live_failed(
                        Open, Channel, Request, Options, Window, Calls, Failed, failure(Error)
                    )
            end
    end.

live_failed(Open, Channel, Request, Options, Window, Calls, Failed, Reason) ->
    #window{start = Start, 'end' = End} = Window,
    Now = erlang:monotonic_time(nanosecond),
    Counted =
        case Now >= Start andalso Now =< End of
            true -> failed(Reason, Failed);
            false -> Failed
        end,
    %% A dead connection must not turn into a busy loop.
    timer:sleep(?ERROR_BACKOFF_MS),
    live_calls(Open, Channel, Request, Options, Window, Calls, Counted).

%% Reads the frames of `Call` until the monotonic time `End`, noting when each
%% arrived by the wall clock, newest first, or until the call fails.
live_receive(Call, Request, End, Arrivals) ->
    case End - erlang:monotonic_time(nanosecond) of
        Left when Left > 0 ->
            %% Rounded up, so that the worker waits instead of spinning
            %% through the last fraction of a millisecond.
            case trevrpc_client:recv(Call, (Left + 999999) div 1000000) of
                timeout ->
                    live_receive(Call, Request, End, Arrivals);
                {ok, #{index := Index, due_unix_us := Due, payload := Payload}} ->
                    At = erlang:system_time(microsecond),
                    Size = trevrpc_interop_live:frame_size(Request, Index),
                    case Payload of
                        <<_:Size/binary>> ->
                            live_receive(Call, Request, End, [{At, Index, Due} | Arrivals]);
                        _ ->
                            Reason = iolist_to_binary(
                                io_lib:format("frame ~b carries ~b bytes, want ~b", [
                                    Index, byte_size(Payload), Size
                                ])
                            ),
                            {failed, Reason, Arrivals}
                    end;
                Ended ->
                    {failed, failure(Ended), Arrivals}
            end;
        _ ->
            {stopped, Arrivals}
    end.

%% A live worker's tally: `Failed`, which counts its failed calls, with the
%% staleness samples (in nanoseconds), frames and losses of `Calls`. The frames
%% of a video scenario count once they can be decodable, at the time they could
%% be, and the tally has the latencies of the keyframes due inside the window,
%% and how many of them never arrived (see trevrpc_interop_live:keyframes/5).
live_tally(Config, #window{start = Start, 'end' = End} = Window, Calls, Failed) ->
    StartUs = Window#window.start_unix_us,
    Span = {StartUs, StartUs + (End - Start) div 1000},
    {Counted, Keyframes, KeyframesLost} =
        case video(Config) of
            true ->
                Gop = video_gop(Config#config.rate),
                Decodable = [
                    Call#{arrivals := trevrpc_interop_live:decodable(maps:get(arrivals, Call), Gop)}
                 || Call <- Calls
                ],
                %% The call the worker cancelled had until the grace period after
                %% the window to deliver its frames.
                {_, CutoffUs} = Span,
                {Latencies, Missing} = trevrpc_interop_live:keyframes(
                    Decodable,
                    Gop,
                    Span,
                    CutoffUs + ?LIVE_GRACE div 1000,
                    Config#config.rate
                ),
                {Decodable, [Us * 1000 || Us <- Latencies], Missing};
            false ->
                {Calls, [], 0}
        end,
    Analysis = trevrpc_interop_live:analyze(
        Counted, Span, Config#config.rate, Config#config.slow_us
    ),
    #{staleness := Staleness, slow := Slow, arrived := Arrived, lost := Lost} = Analysis,
    Tally = Failed#tally{
        latencies = [Age * 1000 || Age <- Staleness],
        keyframes = Keyframes,
        keyframes_lost = KeyframesLost,
        messages = length(Arrived),
        lost = Lost,
        slow = Slow
    },
    lists:foldl(
        fun(Offset, Acc) -> timeline(Window, Start + Offset * 1000, 1, Acc) end, Tally, Arrived
    ).

%%% Result

summarize(Config, Window, Transport, Tallies) ->
    Latencies = lists:sort(lists:append([T#tally.latencies || T <- Tallies])),
    Messages = lists:sum([T#tally.messages || T <- Tallies]),
    Lost = lists:sum([T#tally.lost || T <- Tallies]),
    Errors = lists:sum([T#tally.errors || T <- Tallies]),
    Operations = lists:sum([T#tally.operations || T <- Tallies]),
    Busy = lists:sum([T#tally.busy || T <- Tallies]) / ?SECOND,
    Seconds = Config#config.duration,
    Samples = length(Latencies),
    case {Samples, Messages} of
        {0, 0} ->
            {error,
                {unmeasured,
                    io_lib:format(
                        "no operation completed in the ~ss measured window (~b failed)", [
                            float_to_list(Seconds, [short]), Errors
                        ]
                    )}};
        {_, _} ->
            %% A live worker's samples are staleness, one per millisecond,
            %% not operations: its operations are the frames it received.
            %% A burst worker's samples are one per echo, and its operations
            %% the bursts. Only the time in bursts counts towards its
            %% messages per second: the messages over each worker's mean
            %% busy time, a worker's rate within its bursts times the workers.
            Ops =
                case {live(Config), burst(Config)} of
                    {true, false} -> Messages;
                    {false, true} -> Operations;
                    {false, false} -> Samples
                end,
            MsgsPerSec =
                case burst(Config) of
                    false -> Messages / Seconds;
                    true when Busy > 0 -> Messages / (Busy / Config#config.concurrency);
                    true -> 0.0
                end,
            Fields = #{
                scenario => list_to_binary(Config#config.scenario),
                transport => atom_to_binary(Transport),
                size => Config#config.size,
                metadata_size => Config#config.metadata,
                metadata_scope => list_to_binary(Config#config.metadata_scope),
                connections => Config#config.connections,
                concurrency => Config#config.concurrency,
                duration_s => Seconds,
                ops => Ops,
                msgs => Messages,
                errors => Errors,
                lost => Lost,
                ops_per_sec => Ops / Seconds,
                msgs_per_sec => MsgsPerSec,
                bytes_per_sec => MsgsPerSec * mean_frame_size(Config),
                payload => atom_to_binary(Config#config.payload),
                compression => list_to_binary(Config#config.compression)
            },
            %% Without an operation that finished inside the window there is
            %% no latency, only the messages that moved there.
            Result =
                case Samples of
                    0 ->
                        Fields;
                    _ ->
                        Sorted = list_to_tuple(Latencies),
                        Fields#{
                            latency_us => #{
                                p50 => percentile_us(Sorted, 0.50),
                                p90 => percentile_us(Sorted, 0.90),
                                p99 => percentile_us(Sorted, 0.99),
                                p999 => percentile_us(Sorted, 0.999)
                            }
                        }
                end,
            %% Only the video scenarios have keyframes: those due in the
            %% window, including the ones that never arrived, which count
            %% until the end of their call.
            Keyframes =
                case video(Config) of
                    true -> lists:sort(lists:append([T#tally.keyframes || T <- Tallies]));
                    false -> []
                end,
            Timed =
                case Keyframes of
                    [] ->
                        Result;
                    _ ->
                        Frames = list_to_tuple(Keyframes),
                        Result#{
                            keyframe_us => #{
                                p50 => percentile_us(Frames, 0.50),
                                p90 => percentile_us(Frames, 0.90),
                                p99 => percentile_us(Frames, 0.99),
                                p999 => percentile_us(Frames, 0.999)
                            }
                        }
                end,
            Keyed =
                case video(Config) of
                    true ->
                        Timed#{
                            keyframes => length(Keyframes),
                            keyframes_lost => lists:sum([T#tally.keyframes_lost || T <- Tallies])
                        };
                    false ->
                        Timed
                end,
            Paced =
                case paced(Config) orelse live(Config) of
                    true -> Keyed#{rate => Config#config.rate};
                    false -> Keyed
                end,
            Bursts =
                case burst(Config) of
                    true -> Paced#{pause_s => Config#config.pause, busy_s => Busy};
                    false -> Paced
                end,
            Validated =
                case validated(Config) of
                    true ->
                        Bursts#{
                            validation => list_to_binary(Config#config.validation),
                            client_validation => client_validation(Config)
                        };
                    false ->
                        Bursts
                end,
            Slow =
                case Window#window.slow_ns of
                    0 -> Validated;
                    _ -> Validated#{slow => lists:sum([T#tally.slow || T <- Tallies])}
                end,
            {ok,
                case Window#window.bucket_ns of
                    0 -> Slow;
                    _ -> Slow#{timeline => timeline_result(Window, Tallies)}
                end}
    end.

%% The `timeline` field: the workers' buckets added up, one count for each
%% bucket of the window, the last one possibly partial.
timeline_result(#window{start = Start, 'end' = End, bucket_ns = Bucket} = Window, Tallies) ->
    Buckets = (End - Start + Bucket - 1) div Bucket,
    Counts = lists:foldl(
        fun(#tally{timeline = Timeline}, Sum) ->
            maps:fold(
                fun(Index, Count, Acc) -> Acc#{Index => maps:get(Index, Acc, 0) + Count} end,
                Sum,
                Timeline
            )
        end,
        #{},
        Tallies
    ),
    #{
        start_unix_us => Window#window.start_unix_us,
        bucket_ms => Bucket div 1000000,
        msgs => [maps:get(Index, Counts, 0) || Index <- lists:seq(0, Buckets - 1)]
    }.

%% The nearest-rank percentile `P` of the sorted latencies, in microseconds.
percentile_us(Sorted, P) ->
    Rank = max(1, ceil(P * tuple_size(Sorted))),
    element(Rank, Sorted) / 1000.
