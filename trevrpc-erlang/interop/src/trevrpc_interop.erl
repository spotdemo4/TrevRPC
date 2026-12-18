-module(trevrpc_interop).
-moduledoc """
The Erlang interop executable; see interop/README.md for the contract.

```text
trevrpc-interop-erlang server --cert <pem> --key <pem> [--host 127.0.0.1] [--port 0]
                              [--web-root <dir>] [--dictionary <file>]
trevrpc-interop-erlang client --addr <host:port> --ca <pem> [--server-name localhost]
                              [--transport quic|tcp|auto] [--tcp-addr <host:port>]
                              [--expect-transport quic|qmux] [--dictionary <file>]
                              [--scenarios <name,...>] [--early-addr <host:port>]
trevrpc-interop-erlang bench  --addr <host:port> --ca <pem> [--server-name localhost]
                              --transport quic|tcp [--tcp-addr <host:port>] --scenario <name>
                              [--size N] [--concurrency N] [--connections N]
                              [--min-quic-connections N] [--max-quic-connections N]
                              [--duration S]
                              [--warmup S] [--messages N] [--rate N] [--metadata-size N]
                              [--metadata-scope call] [--payload repeat|records]
                              [--compression MODE] [--dictionary <file>]
                              [--validation none|standard|cel] [--client-validation off|on]
                              [--slow-us N] [--timeline-ms N]
```

The `bench` subcommand is the load client of bench/README.md (see
`m:trevrpc_interop_bench`).

The runtime serves native QUIC, QMux over TLS, WebTransport, QMux over
WebSocket and the HTTP mapping over HTTP/3 and HTTP/2, with the files of
`--web-root` through its HTTP fallback (see `m:trevrpc_interop_web`),
and calls native QUIC and QMux over TLS. The server reports the
scenarios it supports; the client reports the scenarios it does not
implement as skipped.
""".

-export([main/0, server_scenarios/0, compression/1, start_server/1, validator/0]).

-define(STREAM_RECEIVED, <<"interop-stream-compressed-received">>).
%% How many of those requests arrived field-compressed, which a server that
%% implements field compression reports next to them.
-define(FIELD_RECEIVED, <<"interop-field-compressed-received">>).
-define(PRIORITY_UPDATE, <<"interop-priority-update">>).
%% How long Echo.ServerStream waits for the priority interop-priority-update
%% names, and how often it reads the priority meanwhile, in milliseconds.
-define(PRIORITY_WAIT, 5000).
-define(PRIORITY_POLL, 2).

-doc """
The scenarios this server passes; clients skip the others. Every scenario of
interop/README.md but `editions`, whose service the runtime cannot serve
until gpb can represent editions files (see `m:trevrpc_interop_client`), and
`early-data`: erlang_quic 3.4.0 drops a 0-RTT datagram that arrives right
behind the connection's Initial, so an early call can reach this server only
after the handshake (#1181). The server serves `EarlyDataEcho` all the same.
`interop/harness.py` allows exactly these skips.
""".
-spec server_scenarios() -> [binary()].
server_scenarios() ->
    [
        <<"unary">>,
        <<"unary-metadata">>,
        <<"unary-error">>,
        <<"unary-retry-delay">>,
        <<"unary-large">>,
        <<"client-stream">>,
        <<"server-stream">>,
        <<"server-stream-error">>,
        <<"bidi">>,
        <<"bidi-error">>,
        <<"unary-headers">>,
        <<"server-stream-headers">>,
        <<"unreliable">>,
        <<"droppable">>,
        <<"droppable-tagged">>,
        <<"compressed">>,
        <<"compressed-stream">>,
        <<"refused-stream">>,
        <<"compressed-plain">>,
        <<"connection-metadata">>,
        <<"validation">>,
        <<"transport">>,
        <<"priority">>,
        <<"priority-update">>
    ].

-doc "Runs the command line after `-extra`.".
-spec main() -> no_return().
main() ->
    %% Diagnostics go to stderr; stdout carries only the contract's lines.
    _ = logger:remove_handler(default),
    ok = logger:add_handler(default, logger_std_h, #{config => #{type => standard_error}}),
    halt(
        try
            {ok, _} = application:ensure_all_started(trevrpc),
            run(init:get_plain_arguments())
        catch
            throw:{usage, Message} ->
                io:format(standard_error, "~ts~n", [Message]),
                2;
            Class:Reason:Stack ->
                io:format(standard_error, "error: ~p~n", [{Class, Reason, Stack}]),
                1
        end
    ).

run(["server" | Args]) ->
    server(flags(Args, ["cert", "key", "host", "port", "web-root", "dictionary"]));
run(["client" | Args]) ->
    trevrpc_interop_client:run(
        flags(Args, [
            "addr",
            "ca",
            "server-name",
            "transport",
            "tcp-addr",
            "expect-transport",
            "dictionary",
            "scenarios",
            "early-addr"
        ])
    );
run(["bench" | Args]) ->
    trevrpc_interop_bench:run(flags(Args, trevrpc_interop_bench:flags()));
run(_) ->
    throw({usage, "usage: trevrpc-interop-erlang (server|client|bench) [--flag value]..."}).

flags(Args, Allowed) ->
    flags(Args, Allowed, #{}).

flags([], _Allowed, Flags) ->
    Flags;
flags(["--" ++ Name, Value | Rest], Allowed, Flags) ->
    case lists:member(Name, Allowed) of
        true -> flags(Rest, Allowed, Flags#{Name => Value});
        false -> throw({usage, "unknown flag --" ++ Name})
    end;
flags([Arg | _], _Allowed, _Flags) ->
    throw({usage, "unexpected argument " ++ Arg}).

%%% Server

server(#{"cert" := _, "key" := _} = Flags) ->
    {ok, Server} = start_server(Flags),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Ready = #{
        native => Port,
        http3 => Port,
        webtransport => Port,
        qmux => TcpPort,
        http2 => TcpPort,
        websocket => TcpPort,
        scenarios => server_scenarios()
    },
    io:put_chars(json:encode(Ready)),
    io:nl(),
    %% Runs until stdin reaches EOF; SIGTERM stops the whole VM.
    wait_stdin(),
    ok = trevrpc_server:stop(Server),
    0;
server(_Flags) ->
    throw({usage, "server: --cert and --key are required"}).

-doc """
Starts the server of the `server` subcommand's flags, serving the
services of interop/proto.
""".
-spec start_server(#{string() => string()}) -> {ok, pid()} | ignore | {error, term()}.
start_server(#{"cert" := Cert, "key" := Key} = Flags) ->
    {ok, Host} = inet:parse_address(maps:get("host", Flags, "127.0.0.1")),
    %% The browser runner's page comes from an origin of its own, or from
    %% --web-root through the fallback, so every origin is admitted.
    Fallback =
        case Flags of
            #{"web-root" := Root} -> #{http_fallback => trevrpc_interop_web:handler(Root)};
            #{} -> #{}
        end,
    trevrpc_server:start(Fallback#{
        ip => Host,
        port => list_to_integer(maps:get("port", Flags, "0")),
        certfile => Cert,
        keyfile => Key,
        routes => routes(),
        compression => compression(Flags),
        http => true,
        webtransport => true,
        webtransport_admission => fun(_Request) -> true end,
        validator => validator(),
        %% EarlyDataEcho's route takes early data, which the server runs
        %% only for the routes that do.
        early_data => true
    }).

-doc """
The validator of ValidatedEcho's and ValidationBench's request types, which
the server checks requests with and the bench client checks them with under
--client-validation on: only ValidatedRequest and ValidationBench's
StandardBenchRequest and CelBenchRequest have rules, and the other routes'
request types are not in the descriptor sets.
""".
-spec validator() -> trevrpc_validator:validator().
validator() ->
    {ok, Validator} = trevrpc_protovalidate:new([
        trevrpc_interop_v1_validated_echo:descriptor_set(),
        trevrpc_interop_v1_validation_bench:descriptor_set()
    ]),
    Validator.

wait_stdin() ->
    case io:get_line("") of
        eof -> ok;
        {error, _} -> ok;
        _ -> wait_stdin()
    end.

-doc """
The compression settings of --dictionary: that dictionary, for the
Echo message types.
""".
-spec compression(#{string() => string()}) -> trevrpc_zstd:settings().
compression(#{"dictionary" := Path}) ->
    {ok, Data} = file:read_file(Path),
    #{
        dictionaries => [
            #{
                data => Data,
                messages => [
                    <<"trevrpc.interop.v1.EchoRequest">>, <<"trevrpc.interop.v1.EchoResponse">>
                ]
            }
        ]
    };
compression(#{}) ->
    #{}.

%% The services of interop/proto, from the generated modules: their routes
%% carry each method's message types, compression and codec.
routes() ->
    Echo = #{
        unary => fun unary/2,
        client_stream => fun client_stream/1,
        server_stream => fun server_stream/2,
        bidi => fun bidi/1
    },
    Compressed = #{
        unary => fun unary/2,
        bidi => fun(Call) -> counted(Call, fun bidi/1) end,
        client_stream => fun(Call) -> counted(Call, fun client_stream/1) end,
        plain => fun plain/2
    },
    %% RefusingEcho drops its stream compression, as a server built from a
    %% schema without COMPRESSION_STREAM would, so it refuses every
    %% optimistic call.
    Refusing = maps:map(
        fun(_Path, Route) -> maps:remove(compression, Route) end,
        trevrpc_interop_v1_refusing_echo:routes(#{client_stream => fun client_stream/1})
    ),
    %% ValidatedEcho and ValidationBench answer as Echo does; the validator
    %% checks their requests first.
    Validated = #{unary => fun unary/2, client_stream => fun client_stream/1},
    Bench = Validated#{
        standard_unary => fun unary/2,
        standard_client_stream => fun client_stream/1,
        cel_unary => fun unary/2,
        cel_client_stream => fun client_stream/1
    },
    lists:foldl(fun maps:merge/2, #{}, [
        trevrpc_interop_v1_echo:routes(Echo),
        trevrpc_interop_v1_compressed_echo:routes(Compressed),
        Refusing,
        trevrpc_interop_v1_unreliable_echo:routes(#{bidi => fun unreliable/1}),
        trevrpc_interop_v1_droppable_echo:routes(#{bidi => fun droppable/1}),
        trevrpc_interop_v1_early_data_echo:routes(#{unary => fun early_data/2}),
        trevrpc_interop_v1_validated_echo:routes(Validated),
        trevrpc_interop_v1_validation_bench:routes(Bench),
        trevrpc_interop_v1_live_bench:routes(trevrpc_interop_live)
    ]).

unary(#{message := Message} = Request, Call) ->
    start(Call),
    case failure(Request) of
        none ->
            Suffix = maps:get(<<"interop-suffix">>, trevrpc_call:metadata(Call), <<>>),
            Result = ok(Call, response(<<Message/binary, Suffix/binary>>, 0)),
            transport_trailer(Call),
            priority_trailer(Call),
            Result;
        Status ->
            {error, Status}
    end.

%% EarlyDataEcho.Unary: answers like Echo.Unary without a failure or a suffix,
%% and its OK end always carries trailing metadata {interop-early-data: "1"}
%% when the call ran from 0-RTT early data, else "0", alongside the
%% trailers above.
early_data(#{message := Message}, Call) ->
    start(Call),
    Result = ok(Call, response(Message, 0)),
    Flag =
        case trevrpc_call:early_data(Call) of
            true -> <<"1">>;
            false -> <<"0">>
        end,
    trevrpc_call:set_trailers(
        Call, (trevrpc_call:trailers(Call))#{<<"interop-early-data">> => Flag}
    ),
    Result.

%% Echo.Unary's OK end carries trailing metadata {interop-transport: name},
%% the call's transport, when the request metadata has interop-transport,
%% alongside the trailers above.
transport_trailer(Call) ->
    case trevrpc_call:metadata(Call) of
        #{<<"interop-transport">> := _} ->
            Name = atom_to_binary(trevrpc_call:transport(Call)),
            trevrpc_call:set_trailers(
                Call, (trevrpc_call:trailers(Call))#{<<"interop-transport">> => Name}
            );
        #{} ->
            ok
    end.

%% Echo.Unary's OK end carries trailing metadata {interop-priority: value},
%% the priority the request carries, when the request metadata has
%% interop-priority: `u=<urgency>`, followed by `, i` for an incremental
%% call, or `none` for a request without one.
priority_trailer(Call) ->
    case trevrpc_call:metadata(Call) of
        #{<<"interop-priority">> := _} ->
            trevrpc_call:set_trailers(
                Call, (trevrpc_call:trailers(Call))#{<<"interop-priority">> => priority(Call)}
            );
        #{} ->
            ok
    end.

%% The call's priority as the handler reads it now, the latest the client
%% sent, in its REQUEST or in a PRIORITY_UPDATE, in interop-priority's form.
priority(Call) ->
    priority_value(trevrpc_call:request_priority(Call)).

priority_value(undefined) ->
    <<"none">>;
priority_value(#{urgency := Urgency, incremental := true}) ->
    <<"u=", (integer_to_binary(Urgency))/binary, ", i">>;
priority_value(#{urgency := Urgency, incremental := false}) ->
    <<"u=", (integer_to_binary(Urgency))/binary>>.

%% Runs an Echo handler, adding to an OK end's trailing metadata how many
%% requests arrived stream-compressed and how many field-compressed.
counted(Call, Handler) ->
    case Handler(Call) of
        {error, _} = Error ->
            Error;
        Result ->
            #{stream := Stream, field := Field} = trevrpc_call:compressed_received(Call),
            trevrpc_call:set_trailers(
                Call,
                (trevrpc_call:trailers(Call))#{
                    ?STREAM_RECEIVED => integer_to_binary(Stream),
                    ?FIELD_RECEIVED => integer_to_binary(Field)
                }
            ),
            Result
    end.

%% Echoes the text, with trailing metadata saying whether the request
%% arrived compressed without a dictionary.
plain(#{text := Text}, Call) ->
    #{plain := Plain} = trevrpc_call:compressed_received(Call),
    trevrpc_call:set_trailers(Call, #{
        <<"interop-plain-compressed-received">> => integer_to_binary(Plain)
    }),
    {ok, #{text => Text}}.

client_stream(Call) ->
    start(Call),
    client_stream(Call, [], 0).

client_stream(Call, Messages, Count) ->
    case trevrpc_call:recv(Call) of
        {ok, #{message := Message} = Request} ->
            case failure(Request) of
                none -> client_stream(Call, [Message | Messages], Count + 1);
                Status -> {error, Status}
            end;
        eof ->
            ok(Call, response(iolist_to_binary(lists:reverse(Messages)), Count));
        {error, Status} ->
            {error, Status}
    end.

server_stream(Request, Call) ->
    start(Call),
    case trevrpc_call:metadata(Call) of
        #{?PRIORITY_UPDATE := Target} -> priority_stream(Call, Target);
        #{} -> echo_stream(Request, Call)
    end.

echo_stream(#{message := Message, count := Count} = Request, Call) ->
    Sent = send_responses(Call, Message, Count),
    case {Sent, failure(Request)} of
        {ok, none} -> ok(Call);
        {ok, Status} -> {error, Status};
        {Error, _} -> Error
    end.

%% Echo.ServerStream with interop-priority-update `Target`, ignoring the
%% request's fields: the call's priority as response 0, then, once the
%% priority reads `Target` or PRIORITY_WAIT has passed, the priority then as
%% response 1. Polling stands in for a notification the runtime does not
%% give a handler.
priority_stream(Call, Target) ->
    Deadline = erlang:monotonic_time(millisecond) + ?PRIORITY_WAIT,
    maybe
        ok ?= trevrpc_call:send(Call, response(priority(Call), 0)),
        ok ?= trevrpc_call:send(Call, response(await_priority(Call, Target, Deadline), 1)),
        ok(Call)
    end.

await_priority(Call, Target, Deadline) ->
    case priority(Call) of
        Target ->
            Target;
        Priority ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true ->
                    Priority;
                false ->
                    timer:sleep(?PRIORITY_POLL),
                    await_priority(Call, Target, Deadline)
            end
    end.

%% Echo.Bidi (and CompressedEcho.Bidi): max(count, 1) responses per request,
%% each `{message, index}` with `index` the number of the request, counting
%% from 0. With interop-priority-update, one response per request instead,
%% whose message is the call's priority as the handler reads that request:
%% a PRIORITY_UPDATE before a request is applied before it is read.
bidi(Call) ->
    start(Call),
    Answer =
        case trevrpc_call:metadata(Call) of
            #{?PRIORITY_UPDATE := _} -> fun priority_answer/3;
            #{} -> fun echo_answer/3
        end,
    bidi(Call, Answer, 0).

bidi(Call, Answer, Index) ->
    case trevrpc_call:recv(Call) of
        {ok, Request} ->
            case Answer(Call, Request, Index) of
                ok -> bidi(Call, Answer, Index + 1);
                Error -> Error
            end;
        eof ->
            ok(Call);
        {error, Status} ->
            {error, Status}
    end.

echo_answer(Call, #{message := Message, count := Count} = Request, Index) ->
    case failure(Request) of
        none -> send_copies(Call, response(Message, Index), max(Count, 1));
        Status -> {error, Status}
    end.

priority_answer(Call, _Request, Index) ->
    trevrpc_call:send(Call, response(priority(Call), Index)).

%% Sends `Response` `Count` times.
send_copies(_Call, _Response, 0) ->
    ok;
send_copies(Call, Response, Count) ->
    case trevrpc_call:send(Call, Response) of
        ok -> send_copies(Call, Response, Count - 1);
        Error -> Error
    end.

%% Sends `Count` responses carrying `Message`, numbered from 0, making each
%% as it goes: the bench's bulk call asks for a million, and a list of them
%% all would take the handler hundreds of milliseconds and a heap of tens of
%% megabytes to build before the first one left.
send_responses(Call, Message, Count) ->
    send_responses(Call, Message, 0, Count, #{}).

send_responses(_Call, _Message, Index, Count, _Options) when Index >= Count ->
    ok;
send_responses(Call, Message, Index, Count, Options) ->
    case trevrpc_call:send(Call, response(Message, Index), Options) of
        ok -> send_responses(Call, Message, Index + 1, Count, Options);
        Error -> Error
    end.

%% Every method sends headers {interop-header: v} before its first response
%% when the request metadata has interop-header.
start(Call) ->
    case trevrpc_call:metadata(Call) of
        #{<<"interop-header">> := Value} ->
            ok = trevrpc_call:send_headers(Call, #{<<"interop-header">> => Value});
        #{} ->
            ok
    end.

%% An OK end carries trailing metadata {interop-trailer: v} under the same
%% condition.
ok(Call) ->
    trailers(Call),
    ok.

ok(Call, Response) ->
    trailers(Call),
    {ok, Response}.

trailers(Call) ->
    case trevrpc_call:metadata(Call) of
        #{<<"interop-header">> := Value} ->
            trevrpc_call:set_trailers(Call, #{<<"interop-trailer">> => Value});
        #{} ->
            ok
    end.

%% The status a request with a fail_code asks for. RESOURCE_EXHAUSTED
%% carries a RetryInfo of 1.5 s.
failure(#{fail_code := 0}) ->
    none;
failure(#{fail_code := 8, fail_message := Message}) ->
    trevrpc_status:with_retry_delay(trevrpc_status:new(resource_exhausted, Message), 1500);
failure(#{fail_code := Code, fail_message := Message}) ->
    trevrpc_status:new(trevrpc_status:from_int(Code), Message);
%% ValidatedEcho's and ValidationBench's requests, which have no fail_code.
failure(#{}) ->
    none.

%% UnreliableEcho.Bidi: `count` responses per request as it arrives, then
%% how many requests arrived, and how many of them as datagrams.
unreliable(Call) ->
    unreliable(Call, 0).

unreliable(Call, Received) ->
    case trevrpc_call:recv(Call) of
        {ok, #{message := Message, count := Count}} ->
            case send_responses(Call, Message, Count) of
                ok -> unreliable(Call, Received + 1);
                Error -> Error
            end;
        eof ->
            trevrpc_call:set_trailers(Call, #{
                <<"interop-received">> => integer_to_binary(Received),
                <<"interop-datagrams-received">> =>
                    integer_to_binary(trevrpc_call:datagrams_received(Call))
            }),
            ok;
        {error, Status} ->
            {error, Status}
    end.

%% DroppableEcho.Bidi: `count` responses per request as it arrives, after
%% superseding the responses still being written if the request says so, those
%% it selects with supersede_before_group and supersede_from_layer if either is
%% set and else all of them, each response tagged with the request's group and
%% layer, and with the request's urgency as their own if it sets one. Then how
%% many requests arrived, and how many of them on message streams. Over WebTransport the responses stay on the call's stream, which
%% has nothing to supersede.
droppable(Call) ->
    droppable(Call, 0).

droppable(Call, Received) ->
    case trevrpc_call:recv(Call) of
        {ok, #{message := Message, count := Count, supersede := Supersede} = Request} ->
            ok =
                case Supersede of
                    true -> trevrpc_call:supersede(Call, supersede_filters(Request));
                    false -> ok
                end,
            Options = maps:merge(
                #{
                    group => maps:get(group, Request, 0),
                    layer => min(maps:get(layer, Request, 0), 255)
                },
                maps:with([urgency], Request)
            ),
            case send_responses(Call, Message, 0, Count, Options) of
                ok -> droppable(Call, Received + 1);
                Error -> Error
            end;
        eof ->
            trevrpc_call:set_trailers(Call, #{
                <<"interop-received">> => integer_to_binary(Received),
                <<"interop-message-streams-received">> =>
                    integer_to_binary(trevrpc_call:message_streams_received(Call))
            }),
            ok;
        {error, Status} ->
            {error, Status}
    end.

%% The filters a superseding DroppableEcho request asks for: none, which
%% supersedes every response, unless it sets supersede_before_group or
%% supersede_from_layer.
supersede_filters(Request) ->
    Before = maps:get(supersede_before_group, Request, 0),
    From = maps:get(supersede_from_layer, Request, 0),
    [{before_group, Before} || Before =/= 0] ++ [{from_layer, min(From, 255)} || From =/= 0].

response(Message, Index) ->
    #{message => Message, index => Index}.
